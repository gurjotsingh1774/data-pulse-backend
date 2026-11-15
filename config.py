import os
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

class Config:
    DATABASE_URL = os.getenv(
        "DATA_PULSE_DATABASE_URL",
        os.getenv(
            "DATABASE_URL",
            "postgresql://datapulse:datapulse_pass@localhost:5432/datapulse_db"
        )
    )
    REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    PORT = int(os.getenv("PORT", 5000))
    REDIS_CACHE_TTL = int(os.getenv("REDIS_CACHE_TTL", 20))
    REDIS_PUBSUB_ENABLED = os.getenv("REDIS_PUBSUB_ENABLED", "true").lower() in ("true", "1", "yes")
    SIMULATOR_ENABLED = os.getenv("SIMULATOR_ENABLED", "true").lower() in ("true", "1", "yes")
    SIMULATOR_INTERVAL_SEC = float(os.getenv("SIMULATOR_INTERVAL_SEC", "15.0"))
    SIMULATOR_IDLE_INTERVAL_SEC = float(os.getenv("SIMULATOR_IDLE_INTERVAL_SEC", "60.0"))
