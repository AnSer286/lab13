"""Оркестратор мультиагентной системы рекомендаций (ЛР 13, вариант 4).

Отправляет задачи агентам через NATS по схеме request/reply, ждёт результат с
таймаутом и приводит ошибки агентов к понятным исключениям.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any

import nats
from nats.aio.client import Client as NatsClient
from nats.errors import NoRespondersError
from nats.errors import TimeoutError as NatsTimeoutError

SUBJECT_SIMILAR_FIND = "agents.similar.find"
DEFAULT_NATS_URL = "nats://127.0.0.1:4222"
DEFAULT_TIMEOUT = 5.0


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
    ) -> None:
        self.servers = servers
        self.timeout = timeout
        self._nc: NatsClient | None = None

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

        try:
            message = await self._nc.request(
                subject, json.dumps(task).encode(), timeout=deadline
            )
        except NoRespondersError as exc:
            raise AgentUnavailableError(
                f"нет агентов, подписанных на {subject}"
            ) from exc
        except (NatsTimeoutError, asyncio.TimeoutError) as exc:
            raise AgentTimeoutError(
                f"задача {task['id']} не выполнена за {deadline} с"
            ) from exc

        result: dict[str, Any] = json.loads(message.data)
        if not result.get("success", False):
            raise AgentError(result.get("error", "агент не сообщил причину"))
        return result

    # --- прикладной метод предметной области ------------------------------

    async def find_similar_users(
        self,
        user_id: str,
        top_n: int = 3,
        timeout: float | None = None,
    ) -> list[dict[str, Any]]:
        """Найти похожих пользователей через агента similar-users."""
        result = await self.send_task(
            SUBJECT_SIMILAR_FIND,
            "similar_users",
            {"user_id": user_id, "top_n": top_n},
            timeout=timeout,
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
