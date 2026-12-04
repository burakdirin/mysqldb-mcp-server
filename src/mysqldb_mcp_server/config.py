"""Server configuration, read from MYSQL_* environment variables."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, get_args

SslMode = Literal["DISABLED", "PREFERRED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY"]

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


class ConfigError(ValueError):
    """The environment holds a missing or invalid setting."""


@dataclass(frozen=True)
class Config:
    host: str
    user: str
    port: int = 3306
    password: str = field(default="", repr=False)
    database: str | None = None
    ssl_mode: SslMode = "PREFERRED"
    ssl_ca: str | None = None
    allow_write: bool = False
    query_timeout: int = 30
    max_rows: int = 1000

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Config":
        ssl_ca = env.get("MYSQL_SSL_CA", "").strip() or None
        if ssl_ca and not Path(ssl_ca).is_file():
            raise ConfigError(f"MYSQL_SSL_CA must name a CA certificate file, got {ssl_ca!r}")
        ssl_mode = _get_ssl_mode(env, has_ca=bool(ssl_ca))
        if ssl_ca and ssl_mode not in ("VERIFY_CA", "VERIFY_IDENTITY"):
            raise ConfigError(
                "MYSQL_SSL_CA is only used to verify the server, so MYSQL_SSL_MODE must be "
                f"VERIFY_CA or VERIFY_IDENTITY with it, got {ssl_mode}"
            )
        return cls(
            host=_get_required(env, "MYSQL_HOST"),
            user=_get_required(env, "MYSQL_USER"),
            port=_get_int(env, "MYSQL_PORT", default=3306, maximum=65535),
            password=env.get("MYSQL_PASSWORD", ""),
            database=env.get("MYSQL_DATABASE", "").strip() or None,
            ssl_mode=ssl_mode,
            ssl_ca=ssl_ca,
            allow_write=_get_bool(env, "MYSQL_ALLOW_WRITE", default=False),
            query_timeout=_get_int(env, "MYSQL_QUERY_TIMEOUT", default=30, maximum=3600),
            max_rows=_get_int(env, "MYSQL_MAX_ROWS", default=1000, maximum=100_000),
        )


def _get_required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} is required")
    return value


def _get_ssl_mode(env: Mapping[str, str], *, has_ca: bool) -> SslMode:
    # As in the mysql client, a CA without an explicit mode means VERIFY_CA.
    raw = env.get("MYSQL_SSL_MODE", "").strip().upper() or ("VERIFY_CA" if has_ca else "PREFERRED")
    for mode in get_args(SslMode):
        if raw == mode:
            return mode
    raise ConfigError(f"MYSQL_SSL_MODE must be one of {', '.join(get_args(SslMode))}, got {raw!r}")


def _get_bool(env: Mapping[str, str], name: str, *, default: bool) -> bool:
    raw = env.get(name, "").strip().lower()
    if not raw:
        return default
    if raw in _TRUE:
        return True
    if raw in _FALSE:
        return False
    raise ConfigError(f"{name} must be true or false, got {raw!r}")


def _get_int(env: Mapping[str, str], name: str, *, default: int, maximum: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    digits = raw.isascii() and raw.isdigit() and len(raw) <= len(str(maximum))
    if not digits or not 1 <= int(raw) <= maximum:
        raise ConfigError(f"{name} must be a whole number from 1 to {maximum}, got {raw!r}")
    return int(raw)
