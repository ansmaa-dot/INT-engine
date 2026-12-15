"""
Resolves credentials for any HTTP-facing node (destination, poller, webhook
verification). Profiles are loaded once at startup from
``config/auth_profiles.json`` (git-ignored, resolved relative to the repo, not
the process CWD) and optionally merged with JSON in the ``INT_AUTH_PROFILES``
environment variable (env entries override file entries by profile id) — NEVER
from the channel definitions in the database, so channel configs stay safe to
inspect/export without leaking secrets. Channel rows only ever store an
``auth_profile_id`` reference.
"""
import base64
import json
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Optional

import requests

#: Default profile file: ``<repo>/config/auth_profiles.json``, resolved relative
#: to the repository (not the process CWD) so daemons started from another
#: working directory still find it.
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_PATH = os.path.join(_REPO_ROOT, "config", "auth_profiles.json")

#: Optional JSON env override, merged over the file (by profile id; env wins).
ENV_VAR = "INT_AUTH_PROFILES"


@dataclass
class AuthProfile:
    id: str
    type: str  # "none" | "api_key" | "basic" | "bearer_static" | "oauth2_client_credentials"
    header_name: Optional[str] = None
    api_key: Optional[str] = None
    username: Optional[str] = None
    password: Optional[str] = None
    token: Optional[str] = None
    token_url: Optional[str] = None
    client_id: Optional[str] = None
    client_secret: Optional[str] = None
    scope: Optional[str] = None

    @classmethod
    def from_dict(cls, d: dict) -> "AuthProfile":
        return cls(**{k: d.get(k) for k in cls.__dataclass_fields__})


def _parse_profiles(entries, source: str) -> dict[str, "AuthProfile"]:
    """Turn a list of profile dicts into ``{id: AuthProfile}``.

    Accepts either a bare list or the ``{"profiles": [...]}`` shape used by the
    file; raises ``ValueError`` (never leaking secret values) on malformed input.
    """
    if not isinstance(entries, list):
        raise ValueError(f"{source}: 'profiles' must be a JSON array")
    profiles: dict[str, AuthProfile] = {}
    for i, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise ValueError(f"{source}: profile {i} must be a JSON object")
        pid = entry.get("id")
        if not pid:
            raise ValueError(f"{source}: profile {i} is missing 'id'")
        profiles[str(pid)] = AuthProfile.from_dict(entry)
    return profiles


class _CachedToken:
    __slots__ = ("token", "expires_at")

    def __init__(self, token: str, expires_at: float):
        self.token = token
        self.expires_at = expires_at

    def is_valid(self, skew_s: int = 60) -> bool:
        return time.time() < (self.expires_at - skew_s)


class AuthManager:
    def __init__(self, profiles: Optional[dict] = None):
        self._profiles: dict[str, AuthProfile] = profiles or {}
        self._token_cache: dict[str, _CachedToken] = {}
        self._locks: dict[str, threading.Lock] = {}
        self._locks_guard = threading.Lock()

    @classmethod
    def from_file(cls, path: Optional[str] = None) -> "AuthManager":
        """Load profiles from *path* (default: the repo's auth_profiles.json).

        A missing file yields an empty manager (the app still boots); malformed
        JSON or a bad profile list raises ``ValueError``.
        """
        path = path or DEFAULT_PATH
        if not os.path.exists(path):
            return cls({})
        with open(path, "r") as f:
            raw = json.load(f)
        entries = raw.get("profiles", []) if isinstance(raw, dict) else raw
        return cls(_parse_profiles(entries, f"auth file {path!r}"))

    @classmethod
    def from_env(cls, var: str = ENV_VAR) -> "AuthManager":
        """Load profiles from JSON in environment variable *var*.

        Expected shape: ``{"profiles": [ {...}, ... ]}`` (a bare JSON list is
        also accepted). Unset/empty var yields an empty manager; malformed JSON
        raises ``ValueError`` without echoing any secret values.
        """
        raw = os.environ.get(var)
        if not raw:
            return cls({})
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as e:
            raise ValueError(f"{var} is not valid JSON: {e.msg}") from e
        entries = data.get("profiles", []) if isinstance(data, dict) else data
        return cls(_parse_profiles(entries, var))

    @classmethod
    def load(cls, path: Optional[str] = None, env_var: str = ENV_VAR) -> "AuthManager":
        """File profiles merged with env profiles (env wins by profile id)."""
        mgr = cls.from_file(path)
        mgr._profiles.update(cls.from_env(env_var)._profiles)
        return mgr

    @staticmethod
    def default_path() -> str:
        """Absolute path to the default profiles file."""
        return DEFAULT_PATH

    def list_profile_ids(self) -> list[str]:
        return list(self._profiles.keys())

    def has_profile(self, profile_id: str) -> bool:
        return profile_id in self._profiles

    def _lock_for(self, profile_id: str) -> threading.Lock:
        with self._locks_guard:
            if profile_id not in self._locks:
                self._locks[profile_id] = threading.Lock()
            return self._locks[profile_id]

    def invalidate(self, profile_id: str) -> None:
        self._token_cache.pop(profile_id, None)

    def get_headers(self, profile_id: Optional[str]) -> dict:
        if not profile_id:
            return {}
        profile = self._profiles.get(profile_id)
        if profile is None:
            raise ValueError(f"unknown auth profile: {profile_id}")

        if profile.type == "none":
            return {}
        if profile.type == "api_key":
            return {profile.header_name or "X-API-Key": profile.api_key}
        if profile.type == "basic":
            raw = f"{profile.username}:{profile.password}".encode()
            return {"Authorization": f"Basic {base64.b64encode(raw).decode()}"}
        if profile.type == "bearer_static":
            return {"Authorization": f"Bearer {profile.token}"}
        if profile.type == "oauth2_client_credentials":
            token = self._get_oauth_token(profile)
            return {"Authorization": f"Bearer {token}"}
        raise ValueError(f"unknown auth type: {profile.type}")

    def _get_oauth_token(self, profile: AuthProfile) -> str:
        # one lock per profile: prevents a burst of concurrent requests all
        # hitting an expired token from each firing their own refresh call
        lock = self._lock_for(profile.id)
        with lock:
            cached = self._token_cache.get(profile.id)
            if cached and cached.is_valid():
                return cached.token

            data = {
                "grant_type": "client_credentials",
                "client_id": profile.client_id,
                "client_secret": profile.client_secret,
            }
            if profile.scope:
                data["scope"] = profile.scope

            resp = requests.post(profile.token_url, data=data, timeout=10)
            resp.raise_for_status()
            body = resp.json()

            token = body["access_token"]
            expires_in = body.get("expires_in", 3600)
            self._token_cache[profile.id] = _CachedToken(token, time.time() + expires_in)
            return token
