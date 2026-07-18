"""Задание 9: модульные тесты оркестратора на моках NATS.

Здесь нет ни брокера, ни агентов — клиент NATS подменён моком. Тесты быстрые
и проверяют именно логику оркестратора: что он кладёт в сообщение, как
разбирает ответ и как классифицирует сбои.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from nats.errors import NoRespondersError
from nats.errors import TimeoutError as NatsTimeoutError

from orchestrator import (
    SUBJECT_SIMILAR_FIND,
    AgentError,
    AgentTimeoutError,
    AgentUnavailableError,
    Orchestrator,
)


def _reply(payload: dict) -> MagicMock:
    """Смоделировать ответное сообщение NATS."""
    message = MagicMock()
    message.data = json.dumps(payload).encode()
    return message


def _orchestrator_with_mock(reply=None, side_effect=None) -> tuple[Orchestrator, AsyncMock]:
    orchestrator = Orchestrator(servers="nats://mock:4222", timeout=1.0)
    client = AsyncMock()
    if side_effect is not None:
        client.request.side_effect = side_effect
    else:
        client.request.return_value = reply
    orchestrator._nc = client
    return orchestrator, client


# --- формирование задачи ---------------------------------------------------


def test_build_task_has_unique_ids():
    first = Orchestrator.build_task("similar_users", {"user_id": "u1"})
    second = Orchestrator.build_task("similar_users", {"user_id": "u1"})

    assert first["id"] != second["id"]
    assert first["type"] == "similar_users"
    assert first["payload"] == {"user_id": "u1"}


@pytest.mark.asyncio
async def test_send_task_publishes_expected_message():
    orchestrator, client = _orchestrator_with_mock(
        _reply({"success": True, "task_id": "x", "agent": "a", "output": []})
    )

    await orchestrator.send_task(
        SUBJECT_SIMILAR_FIND, "similar_users", {"user_id": "u1", "top_n": 2}
    )

    client.request.assert_awaited_once()
    args, kwargs = client.request.call_args
    subject, raw = args[0], args[1]
    sent = json.loads(raw)

    assert subject == SUBJECT_SIMILAR_FIND
    assert sent["type"] == "similar_users"
    assert sent["payload"] == {"user_id": "u1", "top_n": 2}
    assert sent["id"], "задача ушла без идентификатора"
    assert kwargs["timeout"] == 1.0


@pytest.mark.asyncio
async def test_explicit_timeout_overrides_default():
    orchestrator, client = _orchestrator_with_mock(
        _reply({"success": True, "task_id": "x", "agent": "a", "output": []})
    )

    await orchestrator.send_task(
        SUBJECT_SIMILAR_FIND, "similar_users", {"user_id": "u1"}, timeout=7.5
    )

    assert client.request.call_args.kwargs["timeout"] == 7.5


# --- разбор ответа ---------------------------------------------------------


@pytest.mark.asyncio
async def test_successful_reply_is_parsed():
    payload = {
        "success": True,
        "task_id": "t-1",
        "agent": "agent-7",
        "output": [{"user_id": "u2", "similarity": 0.9}],
    }
    orchestrator, _ = _orchestrator_with_mock(_reply(payload))

    neighbours = await orchestrator.find_similar_users("u1", max_attempts=1)

    assert neighbours == [{"user_id": "u2", "similarity": 0.9}]
    assert orchestrator.stats()["succeeded"] == 1


@pytest.mark.asyncio
async def test_agent_failure_becomes_agent_error():
    orchestrator, _ = _orchestrator_with_mock(
        _reply({"success": False, "task_id": "t", "agent": "a", "error": "unknown user"})
    )

    with pytest.raises(AgentError, match="unknown user"):
        await orchestrator.send_task(SUBJECT_SIMILAR_FIND, "similar_users", {})

    assert orchestrator.stats()["failed"] == 1


@pytest.mark.asyncio
async def test_reply_without_success_flag_is_treated_as_failure():
    """Отсутствие поля success — не повод считать задачу выполненной."""
    orchestrator, _ = _orchestrator_with_mock(_reply({"task_id": "t", "agent": "a"}))

    with pytest.raises(AgentError):
        await orchestrator.send_task(SUBJECT_SIMILAR_FIND, "similar_users", {})


@pytest.mark.asyncio
async def test_non_json_reply_raises_decode_error():
    message = MagicMock()
    message.data = b"not a json at all"
    orchestrator, _ = _orchestrator_with_mock(message)

    with pytest.raises(json.JSONDecodeError):
        await orchestrator.send_task(SUBJECT_SIMILAR_FIND, "similar_users", {})


# --- классификация сбоев ---------------------------------------------------


@pytest.mark.asyncio
async def test_no_responders_becomes_unavailable():
    orchestrator, _ = _orchestrator_with_mock(side_effect=NoRespondersError())

    with pytest.raises(AgentUnavailableError):
        await orchestrator.send_task(SUBJECT_SIMILAR_FIND, "similar_users", {})


@pytest.mark.asyncio
async def test_nats_timeout_becomes_agent_timeout():
    orchestrator, _ = _orchestrator_with_mock(side_effect=NatsTimeoutError())

    with pytest.raises(AgentTimeoutError):
        await orchestrator.send_task(SUBJECT_SIMILAR_FIND, "similar_users", {})


@pytest.mark.asyncio
async def test_retry_uses_three_attempts_on_mock():
    orchestrator, client = _orchestrator_with_mock(side_effect=NatsTimeoutError())

    with pytest.raises(AgentTimeoutError):
        await orchestrator.find_similar_users("u1")

    assert client.request.await_count == 3, "ожидались три попытки отправки"


# --- жизненный цикл соединения ---------------------------------------------


@pytest.mark.asyncio
async def test_connect_and_close_use_client():
    client = AsyncMock()
    client.is_closed = False

    with patch("orchestrator.nats.connect", AsyncMock(return_value=client)) as connect:
        async with Orchestrator(servers="nats://mock:4222"):
            connect.assert_awaited_once_with("nats://mock:4222")

    client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_close_is_safe_without_connection():
    orchestrator = Orchestrator(servers="nats://mock:4222")
    await orchestrator.close()  # не должно падать
    assert orchestrator._nc is None
