import asyncio
from unittest.mock import Mock

import httpx
import pytest

import main


@pytest.mark.parametrize("jobs,worker,expected", [
    (204, 204, 204),
    (503, 204, 503),
    (204, 503, 503),
    (204, httpx.ConnectError("offline"), 503),
])
def test_aggregate_health(monkeypatch, jobs, worker, expected):
    requests = []

    def client(service, **kwargs):
        def respond(request):
            requests.append((service, request.url.path))
            result = {"jobs": jobs, "worker": worker}[service]
            if isinstance(result, Exception):
                raise result
            return httpx.Response(result)

        return httpx.AsyncClient(
            base_url=f"http://{service}", transport=httpx.MockTransport(respond), **kwargs,
        )

    monkeypatch.setattr(main.services, "client", Mock(side_effect=client))
    messages = []

    async def send(message):
        messages.append(message)

    asyncio.run(main.app({"type": "http", "method": "GET", "path": "/healthz"}, None, send))
    assert sorted(requests) == [("jobs", "/healthz"), ("worker", "/healthz")]
    assert messages == [
        {"type": "http.response.start", "status": expected, "headers": []},
        {"type": "http.response.body", "body": b""},
    ]
