import asyncio
import json
from ariadne import SubscriptionType
from config import Config
from services.redis_service import redis_service

subscription = SubscriptionType()

@subscription.source("metricStream")
async def metric_stream_source(obj, info, service=None):
    pubsub = None
    if Config.REDIS_PUBSUB_ENABLED and redis_service.redis_client and not redis_service.is_circuit_open():
        try:
            pubsub = redis_service.redis_client.pubsub()
            pubsub.subscribe("telemetry:stream")
            while not redis_service.is_circuit_open():
                msg = pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("type") == "message":
                    try:
                        data = json.loads(msg["data"])
                        if not service or data.get("sourceService") == service:
                            yield data
                    except Exception:
                        pass
                await asyncio.sleep(0.5)
        except Exception as e:
            redis_service._handle_redis_error(e, "subscription:metricStream")
        finally:
            if pubsub:
                try:
                    pubsub.close()
                except Exception:
                    pass

    # Fallback in-memory stream if Redis Pub/Sub is disabled, unavailable, or quota is exceeded
    while True:
        await asyncio.sleep(5)
        yield None

@subscription.field("metricStream")
def metric_stream_resolver(metric, info, service=None):
    return metric

@subscription.source("anomalyAlertStream")
async def anomaly_alert_stream_source(obj, info):
    pubsub = None
    if Config.REDIS_PUBSUB_ENABLED and redis_service.redis_client and not redis_service.is_circuit_open():
        try:
            pubsub = redis_service.redis_client.pubsub()
            pubsub.subscribe("telemetry:alerts")
            while not redis_service.is_circuit_open():
                msg = pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("type") == "message":
                    try:
                        yield json.loads(msg["data"])
                    except Exception:
                        pass
                await asyncio.sleep(0.5)
        except Exception as e:
            redis_service._handle_redis_error(e, "subscription:anomalyAlertStream")
        finally:
            if pubsub:
                try:
                    pubsub.close()
                except Exception:
                    pass

    # Fallback in-memory stream if Redis Pub/Sub is disabled, unavailable, or quota is exceeded
    while True:
        await asyncio.sleep(5)
        yield None

@subscription.field("anomalyAlertStream")
def anomaly_alert_stream_resolver(alert, info):
    return alert
