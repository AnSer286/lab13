"""Задание 4: проверка доставки сообщений между оркестратором и агентом.

Тесты работают на настоящем nats-server и настоящем Go-агенте — сообщения
реально ходят через брокер.
"""

from __future__ import annotations

import pytest

from orchestrator import (
    AgentError,
    AgentUnavailableError,
    Orchestrator,
)

pytestmark = pytest.mark.asyncio


async def test_task_reaches_agent_and_result_returns(nats_url, start_agents):
    start_agents(1)
    async with Orchestrator(servers=nats_url, timeout=5.0) as orchestrator:
        neighbours = await orchestrator.find_similar_users("u1", top_n=3)

    assert neighbours, "агент вернул пустой список соседей"
    assert len(neighbours) <= 3
    ids = [n["user_id"] for n in neighbours]
    assert "u1" not in ids, "пользователь не может быть себе соседом"
    # Сортировка по убыванию сходства сохраняется через сеть.
    similarities = [n["similarity"] for n in neighbours]
    assert similarities == sorted(similarities, reverse=True)


async def test_result_carries_task_id_and_agent(nats_url, start_agents):
    start_agents(1)
    async with Orchestrator(servers=nats_url, timeout=5.0) as orchestrator:
        result = await orchestrator.send_task(
            "agents.similar.find", "similar_users", {"user_id": "u1", "top_n": 2}
        )

    assert result["success"] is True
    assert result["task_id"], "агент не вернул идентификатор задачи"
    assert result["agent"], "агент не представился"
    assert len(result["output"]) <= 2


async def test_agent_error_is_delivered_back(nats_url, start_agents):
    start_agents(1)
    async with Orchestrator(servers=nats_url, timeout=5.0) as orchestrator:
        with pytest.raises(AgentError, match="unknown user"):
            await orchestrator.find_similar_users("ghost")


async def test_no_agents_gives_unavailable(nats_url):
    """Брокер жив, но подписчиков нет — отдельный класс ошибки."""
    async with Orchestrator(servers=nats_url, timeout=2.0) as orchestrator:
        with pytest.raises(AgentUnavailableError):
            await orchestrator.find_similar_users("u1")


async def test_send_task_requires_connection(nats_url):
    orchestrator = Orchestrator(servers=nats_url)
    with pytest.raises(RuntimeError, match="не подключён"):
        await orchestrator.find_similar_users("u1")


async def test_many_sequential_tasks_all_delivered(nats_url, start_agents):
    """Подряд идущие задачи не теряются и не путаются между собой."""
    start_agents(1)
    async with Orchestrator(servers=nats_url, timeout=5.0) as orchestrator:
        task_ids = set()
        for _ in range(10):
            result = await orchestrator.send_task(
                "agents.similar.find", "similar_users", {"user_id": "u1", "top_n": 1}
            )
            assert result["success"] is True
            task_ids.add(result["task_id"])

    assert len(task_ids) == 10, "идентификаторы задач должны быть уникальны"
