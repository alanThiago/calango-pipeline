import httpx
import pytest

from calango import extract
from calango.config import ApiSettings
from calango.extract import Entity, ExtractError, fetch_entity_with_settings


@pytest.mark.parametrize(
    ("statuses", "payload", "expected_calls", "error"),
    [
        ([200], [{"id": 1}], 1, None),
        ([503, 200], [{"id": 1}], 2, None),
        ([429, 200], [{"id": 1}], 2, None),
        ([None, 200], [{"id": 1}], 2, None),
        ([503] * 3, [], 3, "HTTP 503"),
        ([404], [], 1, "HTTP 404"),
        ([200], {"id": 1}, 1, "expected a list"),
        ([200], [{}], 1, "expected a list"),
        ([200], [1], 1, "expected a list"),
    ],
)
def test_fetch_entity(monkeypatch, statuses, payload, expected_calls, error):
    requests = []
    delays = []
    client = httpx.Client

    def respond(request):
        requests.append(request)
        status = statuses[len(requests) - 1]
        if status is None:
            raise httpx.ConnectError("offline", request=request)
        return httpx.Response(status, json=payload)

    settings = ApiSettings(
        _env_file=None,
        base_url="https://example.test",
        max_retries=2,
        user_agent="calango-pipeline",
    )
    monkeypatch.setattr(extract.time, "sleep", delays.append)
    monkeypatch.setattr(extract.random, "uniform", lambda low, high: 0.25)
    monkeypatch.setattr(
        extract.httpx,
        "Client",
        lambda **kwargs: client(transport=httpx.MockTransport(respond), **kwargs),
    )

    if error is None:
        assert fetch_entity_with_settings(Entity.USERS, settings) == payload
    else:
        with pytest.raises(ExtractError, match=error):
            fetch_entity_with_settings(Entity.USERS, settings)

    assert len(requests) == expected_calls
    assert delays == [0.75, 1.25][: expected_calls - 1]
    for request in requests:
        assert str(request.url) == "https://example.test/users"
        assert request.headers["Accept"] == "application/json"
        assert request.headers["User-Agent"] == "calango-pipeline"
