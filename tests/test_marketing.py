import pytest
import requests

from pipeline import marketing


class Reply:
    def __init__(self, code, body=None, headers=None):
        self.status_code, self._body, self.headers = code, body, headers or {}

    def json(self):
        return self._body

    def raise_for_status(self):
        raise requests.HTTPError(str(self.status_code))


@pytest.fixture
def server(monkeypatch):
    """Queue up replies; record how long the client chose to wait."""
    state = {"replies": [], "sleeps": []}

    def get(*args, **kwargs):
        reply = state["replies"].pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply
    monkeypatch.setattr(marketing.requests, "get", get)
    monkeypatch.setattr(marketing.time, "sleep", state["sleeps"].append)
    return state


def test_retries_transient_failures_and_honours_retry_after(server):
    server["replies"] = [Reply(500), Reply(429, headers={"Retry-After": "9"}),
                         requests.ConnectionError(), Reply(200, {"ok": 1})]
    assert marketing.get_json("u", {}) == {"ok": 1}
    assert len(server["sleeps"]) == 3 and server["sleeps"][1] == 9


def test_client_errors_are_not_retried(server):
    server["replies"] = [Reply(404)]
    with pytest.raises(requests.HTTPError):
        marketing.get_json("u", {})
    assert server["sleeps"] == []


def test_gives_up_eventually(server):
    server["replies"] = [Reply(500)] * 3
    with pytest.raises(RuntimeError, match="after 3 attempts"):
        marketing.get_json("u", {}, attempts=3)
