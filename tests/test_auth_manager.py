"""AuthManager unit tests: header resolution, file/env loading, OAuth caching."""
import json
import os

import pytest

from core.auth_manager import AuthManager, AuthProfile


def test_header_resolution_per_type():
    am = AuthManager({
        "key": AuthProfile(id="key", type="api_key", header_name="X-API-Key", api_key="secret"),
        "basic": AuthProfile(id="basic", type="basic", username="u", password="p"),
        "bearer": AuthProfile(id="bearer", type="bearer_static", token="tok"),
        "none": AuthProfile(id="none", type="none"),
    })
    assert am.get_headers(None) == {}
    assert am.get_headers("key") == {"X-API-Key": "secret"}
    assert am.get_headers("bearer") == {"Authorization": "Bearer tok"}
    assert am.get_headers("none") == {}
    assert am.get_headers("basic")["Authorization"].startswith("Basic ")


def test_unknown_profile_raises():
    am = AuthManager({})
    assert am.has_profile("nope") is False
    with pytest.raises(ValueError):
        am.get_headers("nope")


def test_from_file_reads_profiles(tmp_path):
    path = tmp_path / "auth.json"
    path.write_text(json.dumps({"profiles": [
        {"id": "x", "type": "api_key", "header_name": "H", "api_key": "V"},
    ]}))
    am = AuthManager.from_file(str(path))
    assert am.list_profile_ids() == ["x"]
    assert am.get_headers("x") == {"H": "V"}


def test_from_file_missing_is_empty(tmp_path):
    assert AuthManager.from_file(str(tmp_path / "absent.json")).list_profile_ids() == []


def test_from_env_and_load_env_overrides_file(tmp_path, monkeypatch):
    path = tmp_path / "auth.json"
    path.write_text(json.dumps({"profiles": [
        {"id": "a", "type": "bearer_static", "token": "file"},
        {"id": "only_file", "type": "bearer_static", "token": "f"},
    ]}))
    monkeypatch.setenv("INT_AUTH_PROFILES", json.dumps({"profiles": [
        {"id": "a", "type": "bearer_static", "token": "env"},
        {"id": "only_env", "type": "api_key", "header_name": "K", "api_key": "v"},
    ]}))
    am = AuthManager.load(str(path))
    assert am.get_headers("a") == {"Authorization": "Bearer env"}      # env wins
    assert am.get_headers("only_file") == {"Authorization": "Bearer f"}
    assert am.get_headers("only_env") == {"K": "v"}


def test_from_env_invalid_json_raises(monkeypatch):
    monkeypatch.setenv("INT_AUTH_PROFILES", "{not json")
    with pytest.raises(ValueError):
        AuthManager.from_env()


def test_default_path_is_repo_relative():
    p = AuthManager.default_path()
    assert os.path.isabs(p)
    assert p.endswith(os.path.join("config", "auth_profiles.json"))


def test_oauth_token_cached_and_invalidated(monkeypatch):
    calls = {"n": 0}

    class _Resp:
        def __init__(self, body):
            self._body = body

        def raise_for_status(self):
            return None

        def json(self):
            return self._body

    def fake_post(url, data=None, timeout=None):
        calls["n"] += 1
        return _Resp({"access_token": f"t{calls['n']}", "expires_in": 3600})

    monkeypatch.setattr("core.auth_manager.requests.post", fake_post)
    am = AuthManager({"o": AuthProfile(
        id="o", type="oauth2_client_credentials",
        token_url="https://example/token", client_id="i", client_secret="s")})

    assert am.get_headers("o") == {"Authorization": "Bearer t1"}
    assert am.get_headers("o") == {"Authorization": "Bearer t1"}   # served from cache
    assert calls["n"] == 1
    am.invalidate("o")
    assert am.get_headers("o") == {"Authorization": "Bearer t2"}
    assert calls["n"] == 2
