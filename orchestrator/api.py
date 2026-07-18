"""REST API поверх оркестратора (ЛР 13, задание 8).

HTTP-запрос -> оркестратор -> агенты через NATS -> ответ клиенту.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from orchestrator import (
    DEFAULT_NATS_URL,
    MAX_ATTEMPTS,
    AgentError,
    AgentTimeoutError,
    AgentUnavailableError,
    Orchestrator,
    setup_logging,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Держим одно подключение к NATS на всё время жизни приложения."""
    logger = setup_logging(log_file=os.getenv("LOG_FILE"), name="api")
    orchestrator = Orchestrator(
        servers=os.getenv("NATS_URL", DEFAULT_NATS_URL),
        timeout=float(os.getenv("AGENT_TIMEOUT", "5.0")),
        logger=logger,
    )
    await orchestrator.connect()
    app.state.orchestrator = orchestrator
    logger.info("API подключён к NATS: %s", orchestrator.servers)
    try:
        yield
    finally:
        await orchestrator.close()
        logger.info("API отключён от NATS")


app = FastAPI(
    title="Мультиагентная система рекомендаций",
    version="1.0.0",
    description="HTTP-фасад: запрос уходит агентам через NATS и возвращает результат.",
    lifespan=lifespan,
)


class SimilarUsersRequest(BaseModel):
    """Тело запроса на поиск похожих пользователей."""

    user_id: str = Field(..., min_length=1, max_length=64, examples=["u1"])
    top_n: int = Field(3, ge=1, le=50, description="Сколько соседей вернуть")


class SimilarUser(BaseModel):
    user_id: str
    similarity: float


class SimilarUsersResponse(BaseModel):
    user_id: str
    agent: str
    neighbours: list[SimilarUser]


def _orchestrator(app_: FastAPI) -> Orchestrator:
    orchestrator = getattr(app_.state, "orchestrator", None)
    if orchestrator is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="оркестратор не инициализирован",
        )
    return orchestrator


@app.get("/health", tags=["service"])
def health() -> dict[str, str]:
    """Живость самого API (не агентов)."""
    return {"status": "ok"}


@app.get("/stats", tags=["service"])
def stats() -> dict[str, int]:
    """Счётчики задач, отправленных агентам."""
    return _orchestrator(app).stats()


@app.post(
    "/recommendations/similar",
    response_model=SimilarUsersResponse,
    tags=["recommendations"],
)
async def similar_users(request: SimilarUsersRequest) -> SimilarUsersResponse:
    """Найти пользователей, похожих на указанного.

    Ошибки агентов раскладываются по смыслу: нет агентов — 503, не ответили
    вовремя — 504, задача не может быть выполнена (например, неизвестный
    пользователь) — 422.
    """
    orchestrator = _orchestrator(app)
    try:
        result: dict[str, Any] = await orchestrator.send_task_with_retry(
            "agents.similar.find",
            "similar_users",
            {"user_id": request.user_id, "top_n": request.top_n},
            max_attempts=MAX_ATTEMPTS,
        )
    except AgentUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"агенты недоступны: {exc}",
        ) from exc
    except AgentTimeoutError as exc:
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=f"агент не ответил вовремя: {exc}",
        ) from exc
    except AgentError as exc:
        # Числовой код вместо константы: HTTP_422_UNPROCESSABLE_ENTITY в свежей
        # Starlette переименована и её использование даёт DeprecationWarning,
        # а старое имя есть не во всех версиях.
        raise HTTPException(
            status_code=422,
            detail=f"задача не выполнена: {exc}",
        ) from exc

    return SimilarUsersResponse(
        user_id=request.user_id,
        agent=result.get("agent", "?"),
        neighbours=[SimilarUser(**item) for item in result.get("output", [])],
    )
