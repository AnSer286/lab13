"""Задание 5: логирование и метрики оркестратора."""

from __future__ import annotations

import logging

import pytest

from orchestrator import AgentError, Orchestrator, setup_logging


def test_setup_logging_writes_to_console_and_file(tmp_path):
    log_file = tmp_path / "logs" / "orchestrator.log"
    logger = setup_logging(log_file=log_file, name="test-orchestrator")

    logger.info("информационное сообщение")
    logger.error("сообщение об ошибке")
    for handler in logger.handlers:
        handler.flush()

    assert log_file.exists(), "файл лога не создан (каталог должен создаваться сам)"
    content = log_file.read_text(encoding="utf-8")
    assert "INFO" in content
    assert "ERROR" in content
    assert "информационное сообщение" in content
    assert "сообщение об ошибке" in content

    # Оба назначения: консоль и файл.
    handler_types = {type(h).__name__ for h in logger.handlers}
    assert "StreamHandler" in handler_types
    assert "FileHandler" in handler_types


def test_setup_logging_does_not_duplicate_handlers(tmp_path):
    """Повторный вызов не должен плодить обработчики (дубли в логе)."""
    log_file = tmp_path / "orchestrator.log"
    first = setup_logging(log_file=log_file, name="dup-test")
    count_after_first = len(first.handlers)
    second = setup_logging(log_file=log_file, name="dup-test")

    assert first is second
    assert len(second.handlers) == count_after_first


def test_debug_is_filtered_by_default(tmp_path):
    log_file = tmp_path / "orchestrator.log"
    logger = setup_logging(log_file=log_file, name="level-test")
    logger.debug("это не должно попасть в лог")
    logger.info("а это должно")
    for handler in logger.handlers:
        handler.flush()

    content = log_file.read_text(encoding="utf-8")
    assert "не должно попасть" not in content
    assert "а это должно" in content


def test_counters_start_at_zero():
    orchestrator = Orchestrator()
    stats = orchestrator.stats()
    # Проверяем значения, а не точный состав словаря: новые счётчики не должны
    # ломать этот тест.
    assert set(stats) >= {"sent", "succeeded", "failed"}
    assert all(value == 0 for value in stats.values())


@pytest.mark.asyncio
async def test_counters_track_success_and_failure(nats_url, start_agents, tmp_path):
    start_agents(1)
    logger = setup_logging(log_file=tmp_path / "run.log", name="counter-test")

    async with Orchestrator(servers=nats_url, timeout=5.0, logger=logger) as orchestrator:
        await orchestrator.find_similar_users("u1", top_n=2)
        await orchestrator.find_similar_users("u1", top_n=1)

        with pytest.raises(AgentError):
            await orchestrator.find_similar_users("ghost")

        stats = orchestrator.stats()

    assert (stats["sent"], stats["succeeded"], stats["failed"]) == (3, 2, 1)

    for handler in logger.handlers:
        handler.flush()
    content = (tmp_path / "run.log").read_text(encoding="utf-8")
    assert "задача отправлена" in content
    assert "выполнена агентом" in content
    assert "вернул ошибку" in content


@pytest.mark.asyncio
async def test_unavailable_agent_is_counted_as_failure(nats_url, tmp_path):
    logger = setup_logging(log_file=tmp_path / "run.log", name="unavailable-test")
    async with Orchestrator(servers=nats_url, timeout=2.0, logger=logger) as orchestrator:
        with pytest.raises(AgentError):
            # Одна попытка: тест про подсчёт сбоя, а не про повторы (задание 6).
            await orchestrator.find_similar_users("u1", max_attempts=1)
        stats = orchestrator.stats()

    assert (stats["sent"], stats["succeeded"], stats["failed"]) == (1, 0, 1)

    for handler in logger.handlers:
        handler.flush()
    assert "нет агентов" in (tmp_path / "run.log").read_text(encoding="utf-8")


def test_logging_level_constant_is_info():
    logger = setup_logging(name="level-const-test")
    assert logger.level == logging.INFO
