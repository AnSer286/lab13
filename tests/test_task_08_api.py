"""Задание 8: REST API поверх оркестратора.

Запросы идут по цепочке HTTP -> оркестратор -> NATS -> Go-агент и обратно.
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def api_client(nats_url, monkeypatch):
    """TestClient с приложением, подключённым к тестовому NATS."""
    monkeypatch.setenv("NATS_URL", nats_url)
    monkeypatch.setenv("AGENT_TIMEOUT", "5.0")
    from api import app

    # Контекстный менеджер запускает lifespan — иначе подключения к NATS не будет.
    with TestClient(app) as client:
        yield client


def test_health_does_not_need_agents(api_client):
    response = api_client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_similar_users_end_to_end(api_client, start_agents):
    start_agents(1)
    response = api_client.post(
        "/recommendations/similar", json={"user_id": "u1", "top_n": 3}
    )

    assert response.status_code == 200
    body = response.json()
    assert body["user_id"] == "u1"
    assert body["agent"], "в ответе нет имени агента"
    assert 1 <= len(body["neighbours"]) <= 3
    similarities = [n["similarity"] for n in body["neighbours"]]
    assert similarities == sorted(similarities, reverse=True)


def test_unknown_user_is_422(api_client, start_agents):
    start_agents(1)
    response = api_client.post(
        "/recommendations/similar", json={"user_id": "ghost", "top_n": 3}
    )
    assert response.status_code == 422
    assert "unknown user" in response.json()["detail"]


def test_no_agents_is_503(api_client):
    """Агентов не запускали — API обязан честно сказать 503, а не 500."""
    response = api_client.post(
        "/recommendations/similar", json={"user_id": "u1", "top_n": 3}
    )
    assert response.status_code == 503
    assert "агенты недоступны" in response.json()["detail"]


@pytest.mark.parametrize(
    "payload",
    [
        {"user_id": "", "top_n": 3},        # пустой идентификатор
        {"user_id": "u1", "top_n": 0},      # top_n меньше минимума
        {"user_id": "u1", "top_n": 999},    # top_n больше максимума
        {"top_n": 3},                       # нет обязательного поля
    ],
)
def test_invalid_request_is_422(api_client, payload):
    assert api_client.post("/recommendations/similar", json=payload).status_code == 422


def test_stats_reflect_sent_tasks(api_client, start_agents):
    start_agents(1)
    before = api_client.get("/stats").json()
    api_client.post("/recommendations/similar", json={"user_id": "u1", "top_n": 1})
    after = api_client.get("/stats").json()

    assert after["sent"] == before["sent"] + 1
    assert after["succeeded"] == before["succeeded"] + 1


def test_openapi_schema_lists_endpoint(api_client):
    schema = api_client.get("/openapi.json").json()
    assert "/recommendations/similar" in schema["paths"]
    assert "/health" in schema["paths"]
