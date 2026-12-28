import base64
import json
import logging
import os
import random
import sqlite3
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": record.levelname,
            "service": "orders-api",
            "message": record.getMessage(),
        }
        if hasattr(record, "extra_fields"):
            payload.update(record.extra_fields)
        return json.dumps(payload)


handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("orders-api")
logger.setLevel(logging.INFO)
logger.handlers = [handler]

DB_PATH = os.getenv("ORDERS_DB_PATH", "/tmp/orders.db")
API_TOKEN = os.getenv("ORDERS_API_TOKEN", "dev-local-token")
INITIAL_ORDER_COUNT = int(os.getenv("INITIAL_ORDER_COUNT", "1000000"))
RATE_LIMIT_RPS = int(os.getenv("RATE_LIMIT_RPS", "5"))
BG_MUTATION_INTERVAL_SEC = int(os.getenv("BG_MUTATION_INTERVAL_SEC", "15"))

CHAOS_CONFIG: Dict[str, Any] = {
    "enabled": os.getenv("CHAOS_ENABLED", "true").lower() == "true",
    "rate_429": float(os.getenv("CHAOS_429_RATE", "0.10")),
    "rate_5xx": float(os.getenv("CHAOS_5XX_RATE", "0.03")),
    "rate_slow": float(os.getenv("CHAOS_SLOW_RATE", "0.01")),
    "slow_seconds": float(os.getenv("CHAOS_SLOW_SECONDS", "31.0")),
    "rate_duplicate": float(os.getenv("CHAOS_DUP_RATE", "0.05")),
    "seed": int(os.getenv("CHAOS_SEED", "42")),
}

rng = random.Random(CHAOS_CONFIG["seed"])
db_lock = threading.Lock()
rate_lock = threading.Lock()
token_timestamps: Dict[str, deque] = {}
stop_bg_event = threading.Event()

CURRENCIES = ["USD", "EUR", "GBP", "INR"]
STATUSES = ["placed", "completed", "cancelled", "refunded"]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def get_db_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def seed_initial_orders() -> None:
    conn = get_db_conn()
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode = WAL;")
    cur.execute("PRAGMA synchronous = NORMAL;")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS orders (
            order_id TEXT PRIMARY KEY,
            customer_id TEXT NOT NULL,
            order_status TEXT NOT NULL,
            order_total REAL NOT NULL,
            currency TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_orders_updated ON orders(updated_at, order_id);")
    conn.commit()

    existing = cur.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    if existing >= INITIAL_ORDER_COUNT:
        logger.info("Database already seeded", extra={"extra_fields": {"count": existing}})
        conn.close()
        return

    logger.info("Seeding synthetic orders dataset", extra={"extra_fields": {"target": INITIAL_ORDER_COUNT}})
    local_rng = random.Random(202612)
    base_time = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    batch_size = 50000
    batch: List[tuple] = []

    for i in range(1, INITIAL_ORDER_COUNT + 1):
        order_id = f"ORD-{i:07d}"
        # ~5% marketplace customer skew (CUST-000001), plus 50 unknown customers (CUST-200001..200050)
        r = local_rng.random()
        if r < 0.05:
            customer_id = "CUST-000001"
        elif r < 0.052:
            customer_id = f"CUST-{local_rng.randint(200001, 200050):06d}"
        else:
            customer_id = f"CUST-{local_rng.randint(2, 200000):06d}"

        day_offset = local_rng.randint(0, 59)
        sec_offset = local_rng.randint(0, 86399)
        created_dt = base_time - timedelta(days=day_offset, seconds=sec_offset)
        update_lag = local_rng.randint(0, min(86400 * 5, day_offset * 86400 + sec_offset))
        updated_dt = created_dt + timedelta(seconds=update_lag)

        status_roll = local_rng.random()
        if status_roll < 0.72:
            status = "completed"
        elif status_roll < 0.88:
            status = "placed"
        elif status_roll < 0.95:
            status = "cancelled"
        else:
            status = "refunded"

        currency = CURRENCIES[i % 4]
        total = round(local_rng.uniform(15.0, 1850.0), 2)
        batch.append(
            (
                order_id,
                customer_id,
                status,
                total,
                currency,
                created_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                updated_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            )
        )

        if len(batch) >= batch_size:
            cur.executemany("INSERT OR IGNORE INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)", batch)
            conn.commit()
            batch.clear()

    if batch:
        cur.executemany("INSERT OR IGNORE INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)", batch)
        conn.commit()

    total_seeded = cur.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    conn.close()
    logger.info("Seed complete", extra={"extra_fields": {"seeded_rows": total_seeded}})


def background_mutator() -> None:
    next_seq = INITIAL_ORDER_COUNT + 1
    bg_rng = random.Random(999)
    while not stop_bg_event.wait(BG_MUTATION_INTERVAL_SEC):
        try:
            now_str = utc_now_iso()
            with db_lock:
                conn = get_db_conn()
                cur = conn.cursor()
                # Insert 5 new orders
                new_rows = []
                for _ in range(5):
                    oid = f"ORD-{next_seq:07d}"
                    next_seq += 1
                    cid = "CUST-000001" if bg_rng.random() < 0.05 else f"CUST-{bg_rng.randint(2, 200000):06d}"
                    new_rows.append(
                        (oid, cid, "placed", round(bg_rng.uniform(20.0, 1200.0), 2), bg_rng.choice(CURRENCIES), now_str, now_str)
                    )
                cur.executemany("INSERT OR IGNORE INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)", new_rows)

                # Mutate 5 existing orders up to 30 days old
                cutoff = (datetime.now(timezone.utc) - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
                candidates = cur.execute(
                    "SELECT order_id, order_status FROM orders WHERE created_at >= ? ORDER BY RANDOM() LIMIT 5",
                    (cutoff,),
                ).fetchall()
                for row in candidates:
                    curr_st = row["order_status"]
                    if curr_st == "placed":
                        next_st = "completed"
                    elif curr_st == "completed":
                        next_st = bg_rng.choice(["refunded", "cancelled"])
                    else:
                        continue
                    cur.execute(
                        "UPDATE orders SET order_status = ?, updated_at = ? WHERE order_id = ?",
                        (next_st, now_str, row["order_id"]),
                    )
                conn.commit()
                conn.close()
        except Exception as exc:
            logger.error("Background mutation error", extra={"extra_fields": {"error": str(exc)}})


@asynccontextmanager
async def lifespan(app: FastAPI):
    seed_initial_orders()
    t = threading.Thread(target=background_mutator, daemon=True)
    t.start()
    yield
    stop_bg_event.set()


app = FastAPI(
    title="Upstream Orders API",
    version="1.0.0",
    description="Simulated e-commerce Orders REST API with cursor pagination and configurable chaos.",
    lifespan=lifespan,
)


def verify_bearer_token(
    authorization: Optional[str] = Header(default=None),
    x_api_token: Optional[str] = Header(default=None),
) -> str:
    token = x_api_token
    if not token and authorization and authorization.startswith("Bearer "):
        token = authorization.split(" ", 1)[1].strip()
    if not token or token != API_TOKEN:
        raise HTTPException(status_code=401, detail="Missing or invalid API bearer token")
    return token


def enforce_rate_limit(token: str) -> None:
    now = time.monotonic()
    with rate_lock:
        dq = token_timestamps.setdefault(token, deque())
        while dq and now - dq[0] >= 1.0:
            dq.popleft()
        if len(dq) >= RATE_LIMIT_RPS:
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded (max 5 req/s per token)",
                headers={"Retry-After": "1"},
            )
        dq.append(now)


def encode_token(updated_at: str, order_id: str, prev_last: Optional[Dict[str, Any]] = None) -> str:
    payload = {"u": updated_at, "o": order_id}
    if prev_last:
        payload["dup"] = prev_last
    return base64.urlsafe_b64encode(json.dumps(payload).encode()).decode()


def decode_token(token_str: str) -> Dict[str, Any]:
    try:
        raw = base64.urlsafe_b64decode(token_str.encode()).decode()
        return json.loads(raw)
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid page_token") from exc


class ChaosUpdate(BaseModel):
    enabled: Optional[bool] = None
    rate_429: Optional[float] = None
    rate_5xx: Optional[float] = None
    rate_slow: Optional[float] = None
    slow_seconds: Optional[float] = None
    rate_duplicate: Optional[float] = None
    seed: Optional[int] = None


class OrderStatusPatch(BaseModel):
    order_status: str
    updated_at: Optional[str] = None


@app.get("/healthz")
def healthz() -> Dict[str, str]:
    return {"status": "ok", "service": "orders-api"}


@app.get("/v1/orders")
def list_orders(
    request: Request,
    response: Response,
    updated_after: str = Query(..., description="Inclusive ISO-8601 UTC lower bound"),
    updated_before: str = Query(..., description="Exclusive ISO-8601 UTC upper bound"),
    page_size: int = Query(500, ge=1, le=2000),
    page_token: Optional[str] = Query(None),
    token: str = Depends(verify_bearer_token),
) -> Dict[str, Any]:
    correlation_id = request.headers.get("X-Correlation-ID", str(uuid.uuid4()))
    response.headers["X-Correlation-ID"] = correlation_id

    enforce_rate_limit(token)

    if CHAOS_CONFIG["enabled"]:
        roll = rng.random()
        if roll < CHAOS_CONFIG["rate_429"]:
            logger.warning("Injecting 429 chaos", extra={"extra_fields": {"correlation_id": correlation_id}})
            return JSONResponse(
                status_code=429,
                content={"detail": "Injected chaos 429 Too Many Requests"},
                headers={"Retry-After": "2", "X-Correlation-ID": correlation_id},
            )
        if roll < CHAOS_CONFIG["rate_429"] + CHAOS_CONFIG["rate_5xx"]:
            code = rng.choice([500, 503])
            logger.warning("Injecting 5xx chaos", extra={"extra_fields": {"status": code, "correlation_id": correlation_id}})
            return JSONResponse(
                status_code=code,
                content={"detail": f"Injected chaos {code} Server Error"},
                headers={"X-Correlation-ID": correlation_id},
            )
        if roll < CHAOS_CONFIG["rate_429"] + CHAOS_CONFIG["rate_5xx"] + CHAOS_CONFIG["rate_slow"]:
            logger.warning("Injecting latency chaos", extra={"extra_fields": {"correlation_id": correlation_id}})
            time.sleep(CHAOS_CONFIG["slow_seconds"])

    cursor_data = decode_token(page_token) if page_token else None

    with db_lock:
        conn = get_db_conn()
        if cursor_data:
            rows = conn.execute(
                """
                SELECT order_id, customer_id, order_status, order_total, currency, created_at, updated_at
                FROM orders
                WHERE updated_at >= ? AND updated_at < ?
                  AND (updated_at > ? OR (updated_at = ? AND order_id > ?))
                ORDER BY updated_at ASC, order_id ASC
                LIMIT ?
                """,
                (updated_after, updated_before, cursor_data["u"], cursor_data["u"], cursor_data["o"], page_size + 1),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT order_id, customer_id, order_status, order_total, currency, created_at, updated_at
                FROM orders
                WHERE updated_at >= ? AND updated_at < ?
                ORDER BY updated_at ASC, order_id ASC
                LIMIT ?
                """,
                (updated_after, updated_before, page_size + 1),
            ).fetchall()
        conn.close()

    has_more = len(rows) > page_size
    page_rows = [dict(r) for r in rows[:page_size]]

    # Prepend duplicate record carried over from previous page when chaos triggers
    if cursor_data and "dup" in cursor_data:
        page_rows.insert(0, cursor_data["dup"])

    next_token = None
    if has_more and page_rows:
        last = page_rows[-1]
        dup_record = last if (CHAOS_CONFIG["enabled"] and rng.random() < CHAOS_CONFIG["rate_duplicate"]) else None
        next_token = encode_token(last["updated_at"], last["order_id"], dup_record)

    logger.info(
        "Served orders page",
        extra={
            "extra_fields": {
                "correlation_id": correlation_id,
                "returned": len(page_rows),
                "has_more": has_more,
            }
        },
    )
    return {"data": page_rows, "next_page_token": next_token}


@app.post("/v1/admin/chaos")
def update_chaos(cfg: ChaosUpdate, token: str = Depends(verify_bearer_token)) -> Dict[str, Any]:
    updates = cfg.model_dump(exclude_none=True)
    CHAOS_CONFIG.update(updates)
    if "seed" in updates:
        rng.seed(updates["seed"])
    logger.info("Chaos config updated", extra={"extra_fields": {"chaos": CHAOS_CONFIG}})
    return {"chaos": CHAOS_CONFIG}


@app.post("/v1/admin/orders/{order_id}/status")
def mutate_order_status(
    order_id: str,
    patch: OrderStatusPatch,
    token: str = Depends(verify_bearer_token),
) -> Dict[str, Any]:
    if patch.order_status not in STATUSES:
        raise HTTPException(status_code=400, detail=f"Status must be one of {STATUSES}")
    new_updated = patch.updated_at or utc_now_iso()
    with db_lock:
        conn = get_db_conn()
        cur = conn.cursor()
        cur.execute(
            "UPDATE orders SET order_status = ?, updated_at = ? WHERE order_id = ?",
            (patch.order_status, new_updated, order_id),
        )
        if cur.rowcount == 0:
            conn.close()
            raise HTTPException(status_code=404, detail=f"Order {order_id} not found")
        conn.commit()
        row = dict(cur.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone())
        conn.close()
    logger.info("Order mutated via admin endpoint", extra={"extra_fields": {"order_id": order_id, "status": patch.order_status}})
    return row