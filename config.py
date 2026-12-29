import os
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


def _env(*names: str, default: str = "") -> str:
    """Return the first environment variable present in os.environ (allows explicit empty override)."""
    for name in names:
        if name in os.environ:
            return os.environ[name]
    return default


def _env_non_empty(*names: str, default: str = "") -> str:
    """Return the first non-empty environment variable value."""
    for name in names:
        val = os.environ.get(name, "").strip()
        if val:
            return val
    return default


class Config:
    # Database (prefers dedicated DATA_PULSE_DATABASE_URL, falls back to legacy DATABASE_URL)
    DATABASE_URL = _env_non_empty(
        "DATA_PULSE_DATABASE_URL",
        "DATABASE_URL",
        default="postgresql://datapulse:datapulse_pass@localhost:5432/datapulse_db",
    )

    # Redis (explicit empty DATA_PULSE_REDIS_URL disables Redis cleanly with L1 in-memory cache only)
    REDIS_URL = _env("DATA_PULSE_REDIS_URL", "REDIS_URL", default="").strip()

    PORT = int(_env_non_empty("DATA_PULSE_PORT", "PORT", default="5000"))

    # Higher cache TTL reduces Upstash/Redis command volume significantly
    REDIS_CACHE_TTL = int(
        _env_non_empty("DATA_PULSE_REDIS_CACHE_TTL_SECONDS", "REDIS_CACHE_TTL", default="60")
    )

    # Disabled by default: single-worker in-memory dispatch uses ZERO Redis Pub/Sub commands
    REDIS_PUBSUB_ENABLED = (
        _env_non_empty("DATA_PULSE_REDIS_PUBSUB_ENABLED", "REDIS_PUBSUB_ENABLED", default="false").lower()
        in ("true", "1", "yes")
    )

    # Background telemetry simulator (pauses completely when idle — zero idle DB/Redis usage)
    SIMULATOR_ENABLED = (
        _env_non_empty("DATA_PULSE_SIMULATOR_ENABLED", "SIMULATOR_ENABLED", default="true").lower()
        in ("true", "1", "yes")
    )
    SIMULATOR_INTERVAL_SEC = float(
        _env_non_empty("DATA_PULSE_SIMULATOR_ACTIVE_INTERVAL_SEC", "SIMULATOR_INTERVAL_SEC", default="15.0")
    )
    SIMULATOR_IDLE_INTERVAL_SEC = float(
        _env_non_empty("DATA_PULSE_SIMULATOR_IDLE_INTERVAL_SEC", "SIMULATOR_IDLE_INTERVAL_SEC", default="60.0")
    )
    SIMULATOR_ACTIVE_WINDOW_SEC = float(
        _env_non_empty("DATA_PULSE_SIMULATOR_ACTIVE_WINDOW_SEC", default="180.0")
    )
