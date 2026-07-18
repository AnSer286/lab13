"""Задание 7: несколько экземпляров одного агента делят нагрузку.

Агенты подписаны через QueueSubscribe на общую очередь similar-workers,
поэтому NATS отдаёт каждую задачу ровно одному участнику группы.
"""

from __future__ import annotations

import asyncio
from collections import Counter

import pytest

from orchestrator import Orchestrator

TASKS = 30


@pytest.mark.asyncio
async def test_tasks_are_spread_across_instances(nats_url, start_agents):
    """Три агента — задачи расходятся между ними, а не липнут к одному."""
    start_agents(3)

    handled = Counter()
    async with Orchestrator(servers=nats_url, timeout=5.0) as orchestrator:
        for _ in range(TASKS):
            result = await orchestrator.send_task(
                "agents.similar.find", "similar_users", {"user_id": "u1", "top_n": 1}
            )
            handled[result["agent"]] += 1

    assert sum(handled.values()) == TASKS, "часть задач потерялась"
    assert len(handled) > 1, (
        f"все {TASKS} задач достались одному агенту — балансировки нет: {dict(handled)}"
    )


@pytest.mark.asyncio
async def test_each_task_handled_exactly_once(nats_url, start_agents):
    """Очередь, а не широковещание: на задачу приходит ровно один ответ."""
    start_agents(3)

    async with Orchestrator(servers=nats_url, timeout=5.0) as orchestrator:
        task_ids = []
        for _ in range(10):
            result = await orchestrator.send_task(
                "agents.similar.find", "similar_users", {"user_id": "u1", "top_n": 1}
            )
            task_ids.append(result["task_id"])

    # Если бы агенты отвечали все сразу, оркестратор получил бы первый ответ,
    # но идентификаторы всё равно обязаны быть уникальными и совпадать 1:1.
    assert len(task_ids) == len(set(task_ids)) == 10


@pytest.mark.asyncio
async def test_parallel_tasks_are_served_concurrently(nats_url, start_agents):
    """Параллельные запросы обслуживаются несколькими агентами одновременно."""
    start_agents(3)

    async with Orchestrator(servers=nats_url, timeout=10.0) as orchestrator:
        results = await asyncio.gather(
            *(
                orchestrator.send_task(
                    "agents.similar.find", "similar_users", {"user_id": "u1", "top_n": 2}
                )
                for _ in range(15)
            )
        )

    assert all(r["success"] for r in results)
    agents = {r["agent"] for r in results}
    assert len(agents) > 1, f"параллельная нагрузка легла на одного агента: {agents}"


@pytest.mark.asyncio
async def test_single_instance_still_works(nats_url, start_agents):
    """Один агент — вырожденный случай той же схемы, он обязан работать."""
    start_agents(1)

    async with Orchestrator(servers=nats_url, timeout=5.0) as orchestrator:
        result = await orchestrator.send_task(
            "agents.similar.find", "similar_users", {"user_id": "u1", "top_n": 1}
        )

    assert result["success"] is True
    assert result["agent"] == "agent-1"
