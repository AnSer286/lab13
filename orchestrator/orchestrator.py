"""Оркестратор мультиагентной системы рекомендаций (ЛР 13, вариант 4).

Отправляет задачи агентам через NATS по схеме request/reply, ждёт результат с
таймаутом и приводит ошибки агентов к понятным исключениям.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from pathlib import Path
from typing import Any

import nats
from nats.aio.client import Client as NatsClient
from nats.errors import NoRespondersError
from nats.errors import TimeoutError as NatsTimeoutError

SUBJECT_SIMILAR_FIND = "agents.similar.find"
DEFAULT_NATS_URL = "nats://127.0.0.1:4222"
DEFAULT_TIMEOUT = 5.0
LOGGER_NAME = "orchestrator"
# Не более трёх попыток отправки одной задачи (задание 6).
MAX_ATTEMPTS = 3
# Пауза перед повтором растёт линейно, чтобы не долбить упавшего агента.
RETRY_BACKOFF = 0.2


def setup_logging(
    log_file: str | Path | None = None,
    level: int = logging.INFO,
    name: str = LOGGER_NAME,
) -> logging.Logger:
    """Настроить логгер: уровни INFO/ERROR, вывод в консоль и (опционально) в файл."""
    logger = logging.getLogger(name)
    logger.setLevel(level)
    # Старые обработчики нужно именно закрыть, а не просто отцепить: иначе
    # открытый файл лога утекает и «схлопывается» при сборке мусора.
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    formatter = logging.Formatter(
        "%(asctime)s %(levelname)-5s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)
    logger.addHandler(console)

    if log_file is not None:
        path = Path(log_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(path, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    # Не дублируем записи в корневой логгер.
    logger.propagate = False
    return logger


class AgentError(RuntimeError):
    """Агент ответил, но сообщил об ошибке обработки задачи."""


class AgentTimeoutError(AgentError):
    """Агент не ответил за отведённое время."""


class AgentUnavailableError(AgentError):
    """На тему никто не подписан — ни одного живого агента."""


class Orchestrator:
    """Управляет отправкой задач агентам и получением результатов."""

    def __init__(
        self,
        servers: str = DEFAULT_NATS_URL,
        timeout: float = DEFAULT_TIMEOUT,
        logger: logging.Logger | None = None,
    ) -> None:
        self.servers = servers
        self.timeout = timeout
        self.logger = logger or logging.getLogger(LOGGER_NAME)
        self._nc: NatsClient | None = None
        # Метрики: сколько задач отправлено, сколько удалось, сколько нет.
        self.tasks_sent = 0
        self.tasks_succeeded = 0
        self.tasks_failed = 0
        self.tasks_retried = 0

    def stats(self) -> dict[str, int]:
        """Снимок счётчиков обработанных задач."""
        return {
            "sent": self.tasks_sent,
            "succeeded": self.tasks_succeeded,
            "failed": self.tasks_failed,
            "retried": self.tasks_retried,
        }

    # --- жизненный цикл соединения ---------------------------------------

    async def connect(self) -> None:
        self._nc = await nats.connect(self.servers)

    async def close(self) -> None:
        if self._nc is not None and not self._nc.is_closed:
            await self._nc.close()
        self._nc = None

    async def __aenter__(self) -> "Orchestrator":
        await self.connect()
        return self

    async def __aexit__(self, *_exc_info: object) -> None:
        await self.close()

    # --- отправка задач ---------------------------------------------------

    @staticmethod
    def build_task(task_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Собрать задачу с уникальным идентификатором."""
        return {"id": str(uuid.uuid4()), "type": task_type, "payload": payload}

    async def send_task(
        self,
        subject: str,
        task_type: str,
        payload: dict[str, Any],
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Отправить задачу агенту и дождаться результата.

        Raises:
            RuntimeError: оркестратор не подключён.
            AgentTimeoutError: агент не ответил за timeout секунд.
            AgentUnavailableError: подписчиков на теме нет.
            AgentError: агент вернул success=false.
            json.JSONDecodeError: агент вернул не-JSON.
        """
        if self._nc is None:
            raise RuntimeError("оркестратор не подключён: вызовите connect()")

        task = self.build_task(task_type, payload)
        deadline = self.timeout if timeout is None else timeout

        self.tasks_sent += 1
        self.logger.info(
            "задача отправлена: id=%s type=%s subject=%s", task["id"], task_type, subject
        )

        try:
            message = await self._nc.request(
                subject, json.dumps(task).encode(), timeout=deadline
            )
        except NoRespondersError as exc:
            self.tasks_failed += 1
            self.logger.error("нет агентов на теме %s (задача %s)", subject, task["id"])
            raise AgentUnavailableError(
                f"нет агентов, подписанных на {subject}"
            ) from exc
        except (NatsTimeoutError, asyncio.TimeoutError) as exc:
            self.tasks_failed += 1
            self.logger.error(
                "таймаут %.1f с по задаче %s (тема %s)", deadline, task["id"], subject
            )
            raise AgentTimeoutError(
                f"задача {task['id']} не выполнена за {deadline} с"
            ) from exc

        result: dict[str, Any] = json.loads(message.data)
        if not result.get("success", False):
            self.tasks_failed += 1
            self.logger.error(
                "агент %s вернул ошибку по задаче %s: %s",
                result.get("agent", "?"), task["id"], result.get("error"),
            )
            raise AgentError(result.get("error", "агент не сообщил причину"))

        self.tasks_succeeded += 1
        self.logger.info(
            "задача %s выполнена агентом %s", task["id"], result.get("agent", "?")
        )
        return result

    async def send_task_with_retry(
        self,
        subject: str,
        task_type: str,
        payload: dict[str, Any],
        timeout: float | None = None,
        max_attempts: int = MAX_ATTEMPTS,
    ) -> dict[str, Any]:
        """Отправить задачу, повторяя попытку при сбое агента.

        Повторяются только временные сбои — таймаут и отсутствие подписчиков.
        Ошибку обработки (AgentError) агент вернул осознанно: повтор её не
        исправит, поэтому она пробрасывается сразу.

        Число попыток ограничено сверху MAX_ATTEMPTS.
        """
        attempts = min(max(1, max_attempts), MAX_ATTEMPTS)
        last_error: AgentError | None = None

        for attempt in range(1, attempts + 1):
            try:
                return await self.send_task(subject, task_type, payload, timeout=timeout)
            except (AgentTimeoutError, AgentUnavailableError) as exc:
                last_error = exc
                if attempt < attempts:
                    self.tasks_retried += 1
                    self.logger.info(
                        "повтор попытки %d из %d по теме %s: %s",
                        attempt + 1, attempts, subject, exc,
                    )
                    await asyncio.sleep(RETRY_BACKOFF * attempt)

        self.logger.error(
            "задача не выполнена за %d попыток по теме %s", attempts, subject
        )
        if last_error is None:
            # Недостижимо: цикл либо возвращает результат, либо запоминает ошибку.
            # Проверяем явно, а не через assert: с ключом -O ассерты вырезаются.
            raise AgentError("задача не выполнена по неизвестной причине")
        raise last_error

    # --- прикладной метод предметной области ------------------------------

    async def find_similar_users(
        self,
        user_id: str,
        top_n: int = 3,
        timeout: float | None = None,
        max_attempts: int = MAX_ATTEMPTS,
    ) -> list[dict[str, Any]]:
        """Найти похожих пользователей через агента similar-users."""
        result = await self.send_task_with_retry(
            SUBJECT_SIMILAR_FIND,
            "similar_users",
            {"user_id": user_id, "top_n": top_n},
            timeout=timeout,
            max_attempts=max_attempts,
        )
        return result.get("output", [])


async def _demo() -> None:
    import os

    url = os.getenv("NATS_URL", DEFAULT_NATS_URL)
    async with Orchestrator(servers=url) as orchestrator:
        neighbours = await orchestrator.find_similar_users("u1", top_n=3)
        print(f"Похожие на u1: {neighbours}")


if __name__ == "__main__":
    asyncio.run(_demo())
