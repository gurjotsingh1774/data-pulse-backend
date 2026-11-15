import os
import json
import time
import random
import queue
import threading
from flask import Flask, request, jsonify, Response
from flask_cors import CORS
from ariadne import load_schema_from_path, make_executable_schema, graphql_sync, explorer
from config import Config
from database import init_db, SessionLocal
from models import OperationalMetric
from resolvers import query, mutation, subscription
from services.redis_service import redis_service

app = Flask(__name__)
CORS(app, resources={r"/*": {"origins": "*"}}, supports_credentials=True)

_simulator_started = False
_simulator_lock = threading.Lock()
_last_activity_time = time.time()

def record_activity():
    global _last_activity_time
    _last_activity_time = time.time()

@app.before_request
def track_request_activity():
    record_activity()

def start_background_simulator():
    global _simulator_started
    if app.config.get("TESTING", False) or not Config.SIMULATOR_ENABLED:
        return
    with _simulator_lock:
        if _simulator_started:
            return
        _simulator_started = True

    def run_sim():
        from services.seed_data import generate_metric_payload, SERVICES
        from resolvers.mutations import process_single_ingestion
        print(f"[DataPulse Simulator] Background telemetry simulator started (active: {Config.SIMULATOR_INTERVAL_SEC}s, idle: {Config.SIMULATOR_IDLE_INTERVAL_SEC}s).")
        while True:
            try:
                # Dynamic pacing: run faster when users are active, throttle when idle
                has_active_listeners = redis_service.active_subscriber_count() > 0
                is_recent_activity = (time.time() - _last_activity_time) < 180  # 3 minutes

                if has_active_listeners or is_recent_activity:
                    sleep_interval = Config.SIMULATOR_INTERVAL_SEC
                else:
                    # Idle backoff to conserve database writes and Redis command quotas
                    sleep_interval = Config.SIMULATOR_IDLE_INTERVAL_SEC

                time.sleep(sleep_interval)

                db = SessionLocal()
                try:
                    service = random.choice(SERVICES)
                    payload = generate_metric_payload(service)
                    process_single_ingestion(db, payload)
                finally:
                    db.close()
            except Exception as e:
                print(f"[Simulator Warning] {e}")

    sim_thread = threading.Thread(target=run_sim, daemon=True)
    sim_thread.start()

@app.after_request
def add_cors_headers(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, X-Requested-With, Accept"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS, PUT, DELETE"
    return response

@app.errorhandler(Exception)
def handle_exception(e):
    print(f"[DataPulse API Error] Unhandled Exception: {e}")
    response = jsonify({
        "error": "Internal Server Error",
        "message": str(e)
    })
    response.status_code = 500
    response.headers["Access-Control-Allow-Origin"] = "*"
    return response

# Load GraphQL Schema & Executable Schema
schema_path = os.path.join(os.path.dirname(__file__), "schema.graphql")
type_defs = load_schema_from_path(schema_path)
schema = make_executable_schema(type_defs, query, mutation, subscription)

# Auto-initialize database tables on app startup
try:
    init_db()
    print("[DataPulse API] Database tables initialized successfully.")
    start_background_simulator()
except Exception as e:
    print(f"[DataPulse API] Database init warning: {e}")

@app.route("/", methods=["GET", "HEAD"])
def root():
    return {"status": "ok", "service": "DataPulse API"}, 200

@app.route("/health", methods=["GET", "OPTIONS"])
def health_check():
    if request.method == "OPTIONS":
        return Response(status=200)

    db_status = "healthy"
    try:
        db = SessionLocal()
        try:
            db.query(OperationalMetric).first()
        finally:
            db.close()
    except Exception as e:
        db_status = f"unhealthy ({e})"

    # Cached Redis health check (max 1 ping per 60s) to protect Upstash quota
    redis_status = redis_service.check_health()

    return jsonify({
        "status": "online",
        "service": "DataPulse Operations API",
        "database": db_status,
        "redis": redis_status,
        "timestamp": time.time()
    }), 200

@app.route("/graphql", methods=["GET", "OPTIONS"])
def graphql_explorer():
    if request.method == "OPTIONS":
        return Response(status=200)
    return explorer.ExplorerGraphiQL().html(None), 200

@app.route("/graphql", methods=["POST", "OPTIONS"])
def graphql_server():
    if request.method == "OPTIONS":
        return Response(status=200)
    data = request.get_json()
    success, result = graphql_sync(
        schema,
        data,
        context_value={"request": request},
        debug=app.debug
    )
    status_code = 200 if success else 400
    return jsonify(result), status_code

@app.route("/events", methods=["GET", "OPTIONS"])
def sse_events():
    if request.method == "OPTIONS":
        res = Response(status=200)
        res.headers["Access-Control-Allow-Origin"] = "*"
        res.headers["Access-Control-Allow-Headers"] = "*"
        res.headers["Access-Control-Allow-Methods"] = "GET, OPTIONS"
        return res

    def event_stream():
        record_activity()
        yield ": ping\n\n"

        if not app.config.get("TESTING", False):
            start_background_simulator()

        # In-memory event queue for local event delivery (zero Redis commands)
        client_q = queue.Queue(maxsize=100)

        def on_local_event(channel, msg):
            if channel == "telemetry:stream":
                try:
                    client_q.put_nowait(msg)
                except queue.Full:
                    pass

        redis_service.register_local_subscriber(on_local_event)

        # Send latest metric from database immediately upon connection
        try:
            db = SessionLocal()
            try:
                latest = db.query(OperationalMetric).order_by(OperationalMetric.created_at.desc()).first()
                if latest:
                    yield f"data: {json.dumps(latest.to_dict())}\n\n"
            finally:
                db.close()
        except Exception as e:
            print(f"[SSE Init Warning] {e}")

        # Redis PubSub listener thread if available and circuit is closed
        redis_pubsub = None
        stop_pubsub = threading.Event()

        if (
            Config.REDIS_PUBSUB_ENABLED
            and redis_service.redis_client
            and not redis_service.is_circuit_open()
        ):
            def listen_redis():
                nonlocal redis_pubsub
                try:
                    redis_pubsub = redis_service.redis_client.pubsub()
                    redis_pubsub.subscribe("telemetry:stream")
                    while not stop_pubsub.is_set():
                        msg = redis_pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                        if msg and msg.get("type") == "message":
                            try:
                                data = json.loads(msg["data"]) if isinstance(msg["data"], str) else msg["data"]
                                client_q.put_nowait(data)
                            except (queue.Full, Exception):
                                pass
                except Exception as err:
                    redis_service._handle_redis_error(err, "sse_pubsub")
                finally:
                    if redis_pubsub:
                        try:
                            redis_pubsub.close()
                        except Exception:
                            pass

            pubsub_thread = threading.Thread(target=listen_redis, daemon=True)
            pubsub_thread.start()

        last_ping = time.time()
        try:
            while True:
                try:
                    # Wait up to 2 seconds for a new telemetry event from local queue
                    item = client_q.get(timeout=2.0)
                    yield f"data: {json.dumps(item)}\n\n"
                    last_ping = time.time()
                except queue.Empty:
                    pass

                # Send keepalive ping every 10 seconds to keep proxy / SSE connection active
                if time.time() - last_ping > 10.0:
                    yield ": keepalive\n\n"
                    last_ping = time.time()
        except GeneratorExit:
            pass
        finally:
            stop_pubsub.set()
            redis_service.unregister_local_subscriber(on_local_event)
            if redis_pubsub:
                try:
                    redis_pubsub.close()
                except Exception:
                    pass

    res = Response(event_stream(), content_type="text/event-stream")
    res.headers["Access-Control-Allow-Origin"] = "*"
    res.headers["Cache-Control"] = "no-cache"
    res.headers["Connection"] = "keep-alive"
    res.headers["X-Accel-Buffering"] = "no"
    return res

if __name__ == "__main__":
    print(f"[DataPulse Backend] Starting server on port {Config.PORT}...")
    app.run(host="0.0.0.0", port=Config.PORT, debug=True)
