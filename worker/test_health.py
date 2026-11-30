"""Worker health checks database readiness."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main


def request(path, method="GET"):
    messages = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        messages.append(message)

    asyncio.run(main.health({"type": "http", "method": method, "path": path}, receive, send))
    assert messages[1] == {"type": "http.response.body", "body": b""}
    return messages[0]["status"]


@pytest.mark.parametrize("unavailable", [False, True])
def test_health_checks_database(monkeypatch, unavailable):
    one = AsyncMock(side_effect=main.EncoreError("database unavailable") if unavailable else None)
    query = Mock(return_value=SimpleNamespace(one=one))
    monkeypatch.setattr(main, "jobs", SimpleNamespace(query=query))

    assert request("/healthz") == (503 if unavailable else 204)
    query.assert_called_once_with("SELECT 1")
    one.assert_awaited_once()


def test_health_is_get_only():
    assert request("/healthz", "POST") == 404
