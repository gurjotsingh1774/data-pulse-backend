import json
import hashlib
import time
import threading
from functools import wraps
from config import Config

try:
    import redis
except ImportError:
    redis = None

class RedisService:
    def __init__(self):
        self.redis_client = None
        self._l1_cache = {}  # key -> (value, expiry_timestamp)
        self._l1_lock = threading.Lock()
        self._l1_max_items = 500

        # Circuit breaker state to protect Upstash / Redis limits
        self._circuit_open = False
        self._circuit_cooldown_until = 0.0
        self._circuit_reason = ""
        self._circuit_lock = threading.Lock()

        # Health check cache to prevent high-frequency PING commands on /health
        self._last_health_status = "uninitialized"
        self._last_health_check_time = 0.0
        self._health_check_interval = 60.0  # seconds

        # Local in-process pub/sub subscribers for SSE (zero Redis commands)
        self._local_subscribers = set()
        self._local_subscribers_lock = threading.Lock()

        self._init_client()

    def _init_client(self):
        try:
            if redis is None:
                print("[RedisService] 'redis' package not installed. Running with in-memory L1 cache.")
                self.redis_client = None
                return

            redis_url = (Config.REDIS_URL or "").strip()
            if not redis_url or redis_url.lower() in ("none", "false", "disabled", ""):
                print("[RedisService] Redis disabled via configuration. Using in-memory L1 cache only.")
                self.redis_client = None
                return

            ssl_kwargs = {}
            if redis_url.startswith("rediss://"):
                ssl_kwargs["ssl_cert_reqs"] = None

            self.redis_client = redis.Redis.from_url(
                redis_url,
                decode_responses=True,
                socket_connect_timeout=3,
                socket_timeout=3,
                retry_on_timeout=False,
                **ssl_kwargs
            )
            self.redis_client.ping()
            self._last_health_status = "healthy"
            self._last_health_check_time = time.time()
            print(f"[RedisService] Connected successfully to Redis at {redis_url[:20]}...")
        except Exception as e:
            print(f"[RedisService] Warning: Could not connect to Redis: {e}. Running with in-memory L1 cache.")
            self._handle_redis_error(e, "connect")
            self.redis_client = None

    def is_circuit_open(self) -> bool:
        with self._circuit_lock:
            if not self._circuit_open:
                return False
            now = time.time()
            if now >= self._circuit_cooldown_until:
                # Cooldown expired - transition to half-open
                self._circuit_open = False
                print("[RedisService] Circuit breaker cooldown expired. Resuming Redis requests.")
                return False
            return True

    def _handle_redis_error(self, error: Exception, operation: str):
        err_str = str(error).lower()
        is_quota_limit = any(term in err_str for term in [
            "daily limit", "request limit", "quota", "max daily",
            "rate limit", "over quota", "too many requests", "exceeded"
        ])

        with self._circuit_lock:
            self._circuit_open = True
            if is_quota_limit:
                # Upstash daily request limit reached: back off for 10 minutes to protect quota
                self._circuit_cooldown_until = time.time() + 600
                self._circuit_reason = f"Upstash daily quota/rate limit reached during {operation}: {error}"
                print(f"[RedisService] ⚠️ Upstash limit reached during {operation}. Pausing Redis calls for 10 minutes. Fallback to in-memory L1 cache.")
            else:
                # General network / connection error: back off for 60 seconds
                self._circuit_cooldown_until = time.time() + 60
                self._circuit_reason = f"Connection error during {operation}: {error}"
                print(f"[RedisService] Redis {operation} error: {error}. Backing off for 60s.")

    def check_health(self) -> str:
        """Cached health check to prevent spamming PING on every /health HTTP request."""
        now = time.time()
        if now - self._last_health_check_time < self._health_check_interval:
            return self._last_health_status

        if self.is_circuit_open():
            self._last_health_status = f"degraded ({self._circuit_reason})"
            self._last_health_check_time = now
            return self._last_health_status

        if not self.redis_client:
            self._last_health_status = "offline/disabled (in-memory L1 active)"
            self._last_health_check_time = now
            return self._last_health_status

        try:
            self.redis_client.ping()
            self._last_health_status = "healthy"
        except Exception as e:
            self._handle_redis_error(e, "ping")
            self._last_health_status = f"unhealthy ({e})"

        self._last_health_check_time = now
        return self._last_health_status

    def generate_cache_key(self, query_name: str, kwargs: dict) -> str:
        serialized_args = json.dumps(kwargs, sort_keys=True, default=str)
        hash_digest = hashlib.md5(f"{query_name}:{serialized_args}".encode('utf-8')).hexdigest()
        return f"datapulse:cache:{query_name}:{hash_digest}"

    def get_cached(self, key: str):
        now = time.time()

        # 1. Check L1 in-memory cache first (zero Redis commands)
        with self._l1_lock:
            entry = self._l1_cache.get(key)
            if entry:
                val, exp = entry
                if exp > now:
                    return val
                else:
                    self._l1_cache.pop(key, None)

        # 2. Check L2 Redis cache if circuit is closed
        if not self.redis_client or self.is_circuit_open():
            return None

        try:
            cached_data = self.redis_client.get(key)
            if cached_data:
                parsed = json.loads(cached_data)
                # Populate L1 cache with remaining TTL or default
                with self._l1_lock:
                    self._l1_cache[key] = (parsed, now + Config.REDIS_CACHE_TTL)
                return parsed
        except Exception as e:
            self._handle_redis_error(e, "get")

        return None

    def set_cached(self, key: str, value: any, ttl: int = None):
        if ttl is None:
            ttl = Config.REDIS_CACHE_TTL
        now = time.time()

        # 1. Always store in L1 in-memory cache
        with self._l1_lock:
            if len(self._l1_cache) >= self._l1_max_items:
                expired = [k for k, (_, exp) in self._l1_cache.items() if exp <= now]
                if expired:
                    for k in expired:
                        self._l1_cache.pop(k, None)
                else:
                    self._l1_cache.pop(next(iter(self._l1_cache)), None)
            self._l1_cache[key] = (value, now + ttl)

        # 2. Store in Redis L2 if circuit is closed
        if not self.redis_client or self.is_circuit_open():
            return

        try:
            self.redis_client.set(key, json.dumps(value, default=str), ex=ttl)
        except Exception as e:
            self._handle_redis_error(e, "set")

    def invalidate_cache(self, pattern: str = "datapulse:cache:*"):
        """Clears local L1 cache and safely removes tracked keys without KEYS * scanning."""
        with self._l1_lock:
            self._l1_cache.clear()

        if not self.redis_client or self.is_circuit_open():
            return

        try:
            # Use SCAN instead of KEYS * to avoid blocking Redis or consuming huge command quotas
            cursor = 0
            keys_to_del = []
            while True:
                cursor, keys = self.redis_client.scan(cursor=cursor, match=pattern, count=50)
                keys_to_del.extend(keys)
                if cursor == 0 or len(keys_to_del) >= 100:
                    break
            if keys_to_del:
                self.redis_client.delete(*keys_to_del)
        except Exception as e:
            self._handle_redis_error(e, "invalidate")

    def register_local_subscriber(self, queue_or_callback):
        with self._local_subscribers_lock:
            self._local_subscribers.add(queue_or_callback)

    def unregister_local_subscriber(self, queue_or_callback):
        with self._local_subscribers_lock:
            self._local_subscribers.discard(queue_or_callback)

    def active_subscriber_count(self) -> int:
        with self._local_subscribers_lock:
            return len(self._local_subscribers)

    def publish_event(self, channel: str, message: dict):
        # 1. Dispatch locally to in-process subscribers with zero Redis commands
        with self._local_subscribers_lock:
            subs = list(self._local_subscribers)

        for sub in subs:
            try:
                if callable(sub):
                    sub(channel, message)
                elif hasattr(sub, "put_nowait"):
                    sub.put_nowait((channel, message))
            except Exception:
                pass

        # 2. If Redis PubSub is disabled or circuit is open, stop here
        if not Config.REDIS_PUBSUB_ENABLED or not self.redis_client or self.is_circuit_open():
            return

        # 3. Publish to Redis for multi-instance sync
        try:
            self.redis_client.publish(channel, json.dumps(message, default=str))
        except Exception as e:
            self._handle_redis_error(e, "publish")

redis_service = RedisService()

def cached_resolver(query_name: str, ttl: int = None):
    if ttl is None:
        ttl = Config.REDIS_CACHE_TTL

    def decorator(fn):
        @wraps(fn)
        def wrapper(parent, info, **kwargs):
            cache_key = redis_service.generate_cache_key(query_name, kwargs)
            cached_res = redis_service.get_cached(cache_key)
            if cached_res is not None:
                return cached_res

            result = fn(parent, info, **kwargs)
            redis_service.set_cached(cache_key, result, ttl)
            return result
        return wrapper
    return decorator
