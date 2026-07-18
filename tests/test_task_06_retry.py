"""Задание 6: повторные попытки при сбое агента и таймаут ожидания."""

from __future__ import annotations

import nats
import pytest

from orchestrator import (
    MAX_ATTEMPTS,
    AgentError,
    AgentTimeoutError,
    AgentUnavailableError,
    Orchestrator,
    setup_logging,
)


@pytest.mark.asyncio
async def test_retry_succeeds_after_transient_failures(nats_url, monkeypatch):
    """Два временных сбоя подряд — третья попытка проходит."""
    orchestrator = Orchestrator(servers=nats_url)
    calls = {"count": 0}

    async def flaky_send_task(*_args, **_kwargs):
        calls["count"] += 1
        if calls["count"] < 3:
            raise AgentTimeoutError("временный сбой")
        return {"success": True, "output": [], "task_id": "t", "agent": "a"}

    monkeypatch.setattr(orchestrator, "send_task", flaky_send_task)

    result = await orchestrator.send_task_with_retry("subj", "type", {})
    assert result["success"] is True
    assert calls["count"] == 3, "должно быть ровно три попытки"
    assert orchestrator.stats()["retried"] == 2


@pytest.mark.asyncio
async def test_business_error_is_not_retried(nats_url, monkeypatch):
    """Ошибку обработки агент вернул осознанно — повтор её не исправит."""
    orchestrator = Orchestrator(servers=nats_url)
    calls = {"count": 0}

    async def failing_send_task(*_args, **_kwargs):
        calls["count"] += 1
        raise AgentError("unknown user")

    monkeypatch.setattr(orchestrator, "send_task", failing_send_task)

    with pytest.raises(AgentError, match="unknown user"):
        await orchestrator.send_task_with_retry("subj", "type", {})

    assert calls["count"] == 1, "бизнес-ошибка не должна повторяться"
    assert orchestrator.stats()["retried"] == 0


@pytest.mark.asyncio
async def test_attempts_are_capped(nats_url, monkeypatch):
    """Сколько ни проси — попыток не больше MAX_ATTEMPTS."""
    orchestrator = Orchestrator(servers=nats_url)
    calls = {"count": 0}

    async def always_timeout(*_args, **_kwargs):
        calls["count"] += 1
        raise AgentTimeoutError("всегда таймаут")

    monkeypatch.setattr(orchestrator, "send_task", always_timeout)

    with pytest.raises(AgentTimeoutError):
        await orchestrator.send_task_with_retry("subj", "type", {}, max_attempts=10)

    assert calls["count"] == MAX_ATTEMPTS == 3


@pytest.mark.asyncio
async def test_single_attempt_when_requested(nats_url, monkeypatch):
    orchestrator = Orchestrator(servers=nats_url)
    calls = {"count": 0}

    async def always_timeout(*_args, **_kwargs):
        calls["count"] += 1
        raise AgentTimeoutError("таймаут")

    monkeypatch.setattr(orchestrator, "send_task", always_timeout)

    with pytest.raises(AgentTimeoutError):
        await orchestrator.send_task_with_retry("subj", "type", {}, max_attempts=1)

    assert calls["count"] == 1


@pytest.mark.asyncio
async def test_no_agents_retries_then_fails(nats_url, tmp_path):
    """Живой NATS без агентов: три попытки, затем осмысленная ошибка."""
    logger = setup_logging(log_file=tmp_path / "retry.log", name="retry-live")
    async with Orchestrator(servers=nats_url, timeout=1.0, logger=logger) as orchestrator:
        with pytest.raises(AgentUnavailableError):
            await orchestrator.find_similar_users("u1")
        stats = orchestrator.stats()

    assert stats["sent"] == MAX_ATTEMPTS
    assert stats["retried"] == MAX_ATTEMPTS - 1
    assert stats["succeeded"] == 0

    for handler in logger.handlers:
        handler.flush()
    content = (tmp_path / "retry.log").read_text(encoding="utf-8")
    assert "повтор попытки" in content
    assert "не выполнена за 3 попыток" in content


@pytest.mark.asyncio
async def test_timeout_when_agent_never_answers(nats_url, tmp_path):
    """Подписчик есть, но молчит — оркестратор должен выйти по таймауту."""
    silent = await nats.connect(nats_url)
    received: list[bytes] = []

    async def swallow(msg):
        received.append(msg.data)  # получили и намеренно не отвечаем

    await silent.subscribe("agents.similar.find", cb=swallow)
    await silent.flush()

    logger = setup_logging(log_file=tmp_path / "timeout.log", name="timeout-live")
    try:
        async with Orchestrator(
            servers=nats_url, timeout=0.5, logger=logger
        ) as orchestrator:
            with pytest.raises(AgentTimeoutError):
                await orchestrator.find_similar_users("u1")
            stats = orchestrator.stats()
    finally:
        await silent.close()

    assert stats["sent"] == MAX_ATTEMPTS, "таймаут — временный сбой, его повторяют"
    assert stats["failed"] == MAX_ATTEMPTS
    assert len(received) == MAX_ATTEMPTS, "каждая попытка реально ушла в сеть"

    for handler in logger.handlers:
        handler.flush()
    assert "таймаут" in (tmp_path / "timeout.log").read_text(encoding="utf-8")
