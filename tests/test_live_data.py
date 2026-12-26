"""Tests for plato-live-data — tile fetching with a deterministic offline fallback."""
import json
import urllib.error
import urllib.request

import pytest

from plato_live_data import LiveDataReader


class FakeResponse:
    def __init__(self, payload):
        self._payload = json.dumps(payload).encode()

    def read(self):
        return self._payload

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture
def reader():
    return LiveDataReader(base_url="http://localhost:8847")


def test_base_url_is_normalised():
    assert LiveDataReader(base_url="http://localhost:8847/").base_url == "http://localhost:8847"


def test_fetch_tiles_parses_list(reader, monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen",
                        lambda req, timeout=None: FakeResponse([{"content": "hello"}]))
    assert reader.fetch_tiles() == [{"content": "hello"}]


def test_fetch_tiles_parses_tiles_key(reader, monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen",
                        lambda req, timeout=None: FakeResponse({"tiles": [{"content": "hello"}]}))
    assert reader.fetch_tiles() == [{"content": "hello"}]


def test_fetch_tiles_falls_back_to_demo(reader, monkeypatch):
    def boom(req, timeout=None):
        raise urllib.error.URLError("offline")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    tiles = reader.fetch_tiles()
    assert len(tiles) == 5
    assert all("content" in t for t in tiles)


def test_fetch_tiles_respects_limit(reader, monkeypatch):
    def boom(req, timeout=None):
        raise urllib.error.URLError("offline")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    assert len(reader.fetch_tiles(limit=2)) == 2


def test_fetch_tiles_sends_query_params(reader, monkeypatch):
    seen = {}

    def capture(req, timeout=None):
        seen["url"] = req.full_url
        return FakeResponse([])

    monkeypatch.setattr(urllib.request, "urlopen", capture)
    reader.fetch_tiles(limit=7, domain="constraint", min_confidence=0.5)
    assert "limit=7" in seen["url"]
    assert "domain=constraint" in seen["url"]
    assert "min_confidence=0.5" in seen["url"]


def test_fetch_dcs_returns_empty_on_error(reader, monkeypatch):
    def boom(req, timeout=None):
        raise urllib.error.URLError("offline")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    assert reader.fetch_dcs() == []


def test_fetch_dcs_parses_locks(reader, monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen",
                        lambda req, timeout=None: FakeResponse({"locks": [{"lock_id": "1"}]}))
    assert reader.fetch_dcs() == [{"lock_id": "1"}]


def test_server_status_offline(reader, monkeypatch):
    def boom(req, timeout=None):
        raise urllib.error.URLError("offline")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    assert reader.server_status() == {"status": "offline", "url": "http://localhost:8847"}


def test_server_status_parses_payload(reader, monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen",
                        lambda req, timeout=None: FakeResponse({"status": "ok"}))
    assert reader.server_status() == {"status": "ok"}
