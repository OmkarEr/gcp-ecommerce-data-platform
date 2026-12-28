import argparse
import hashlib
import json
import logging
import os
import random
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

import google.auth.transport.requests
import google.oauth2.id_token
import requests
from google.api_core.exceptions import NotFound, PreconditionFailed
from google.cloud import storage


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": record.levelname,
            "service": "orders-extractor",
            "message": record.getMessage(),
        }
        if hasattr(record, "extra_fields"):
            payload.update(record.extra_fields)
        return json.dumps(payload)


handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("orders-extractor")
logger.setLevel(logging.INFO)
logger.handlers = [handler]

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class ExtractionError(RuntimeError):
    """Raised when extraction fails after bounded retries or receives a non-retryable error."""


def compute_extraction_window(
    logical_date: Optional[str] = None,
    window_hours: int = 1,
    updated_after: Optional[str] = None,
    updated_before: Optional[str] = None,
) -> Tuple[str, str]:
    """Derive deterministic [updated_after, updated_before) bounds from logical_date."""
    if updated_after and updated_before:
        return updated_after, updated_before
    if not logical_date:
        raise ValueError("Either logical_date or both updated_after and updated_before must be provided")

    cleaned = logical_date.strip().replace("Z", "+00:00")
    if len(cleaned) == 10:
        start_dt = datetime.strptime(cleaned, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    else:
        start_dt = datetime.fromisoformat(cleaned)
        if start_dt.tzinfo is None:
            start_dt = start_dt.replace(tzinfo=timezone.utc)
        else:
            start_dt = start_dt.astimezone(timezone.utc)

    end_dt = start_dt + timedelta(hours=window_hours)
    return start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"), end_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def safe_window_key(updated_after: str, updated_before: str) -> str:
    raw = f"{updated_after}__{updated_before}"
    return re.sub(r"[^A-Za-z0-9_.-]", "_", raw)


class DistributedRateLimiter:
    """Client-side rate limiter with optional GCS optimistic-locking across parallel workers."""

    def __init__(
        self,
        max_rps: float = 4.0,
        gcs_client: Optional[storage.Client] = None,
        bucket_name: Optional[str] = None,
        lock_object: str = "coordination/orders_api_rate_limit.json",
        sleep_fn: Callable[[float], None] = time.sleep,
        now_fn: Callable[[], float] = time.time,
    ) -> None:
        self.max_rps = max_rps
        self.min_interval = 1.0 / max_rps if max_rps > 0 else 0.0
        self.gcs_client = gcs_client
        self.bucket_name = bucket_name
        self.lock_object = lock_object
        self.sleep_fn = sleep_fn
        self.now_fn = now_fn
        self._last_local_call = 0.0

    def acquire(self) -> None:
        if self.gcs_client and self.bucket_name:
            self._acquire_distributed()
        else:
            self._acquire_local()

    def _acquire_local(self) -> None:
        if self.min_interval <= 0:
            return
        now = self.now_fn()
        elapsed = now - self._last_local_call
        if elapsed < self.min_interval:
            self.sleep_fn(self.min_interval - elapsed)
        self._last_local_call = self.now_fn()

    def _acquire_distributed(self) -> None:
        bucket = self.gcs_client.bucket(self.bucket_name)
        blob = bucket.blob(self.lock_object)
        max_per_sec = max(1, int(self.max_rps))

        while True:
            now = self.now_fn()
            current_sec = int(now)
            try:
                blob.reload()
                state = json.loads(blob.download_as_text())
                generation = blob.generation
            except NotFound:
                state = {"sec": current_sec, "count": 0}
                generation = 0

            if state.get("sec") == current_sec:
                if state.get("count", 0) >= max_per_sec:
                    wait_time = (current_sec + 1.0) - now + random.uniform(0.02, 0.12)
                    if wait_time > 0:
                        self.sleep_fn(wait_time)
                    continue
                new_state = {"sec": current_sec, "count": state["count"] + 1}
            else:
                new_state = {"sec": current_sec, "count": 1}

            try:
                blob.upload_from_string(
                    json.dumps(new_state),
                    content_type="application/json",
                    if_generation_match=generation,
                )
                return
            except PreconditionFailed:
                # Another parallel backfill worker claimed the slot first; retry immediately
                self.sleep_fn(random.uniform(0.01, 0.05))


class OrdersApiClient:
    def __init__(
        self,
        base_url: str,
        api_token: str,
        rate_limiter: DistributedRateLimiter,
        session: Optional[requests.Session] = None,
        id_token_provider: Optional[Callable[[str], str]] = None,
        max_retries: int = 6,
        base_backoff: float = 1.0,
        max_backoff: float = 30.0,
        timeout_sec: float = 35.0,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_token = api_token
        self.rate_limiter = rate_limiter
        self.session = session or requests.Session()
        self.id_token_provider = id_token_provider
        self.max_retries = max_retries
        self.base_backoff = base_backoff
        self.max_backoff = max_backoff
        self.timeout_sec = timeout_sec
        self.sleep_fn = sleep_fn

    def _build_headers(self, correlation_id: str) -> Dict[str, str]:
        headers = {
            "X-API-Token": self.api_token,
            "X-Correlation-ID": correlation_id,
        }
        if self.id_token_provider:
            id_token = self.id_token_provider(self.base_url)
            if id_token:
                headers["Authorization"] = f"Bearer {id_token}"
        else:
            headers["Authorization"] = f"Bearer {self.api_token}"
        return headers

    def fetch_page(
        self,
        updated_after: str,
        updated_before: str,
        page_size: int,
        page_token: Optional[str],
        correlation_id: str,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "updated_after": updated_after,
            "updated_before": updated_before,
            "page_size": page_size,
        }
        if page_token:
            params["page_token"] = page_token

        for attempt in range(self.max_retries + 1):
            self.rate_limiter.acquire()
            headers = self._build_headers(correlation_id)
            try:
                resp = self.session.get(
                    f"{self.base_url}/v1/orders",
                    params=params,
                    headers=headers,
                    timeout=self.timeout_sec,
                )
            except requests.RequestException as exc:
                if attempt >= self.max_retries:
                    raise ExtractionError(f"Network error after {attempt + 1} attempts: {exc}") from exc
                delay = min(self.max_backoff, self.base_backoff * (2 ** attempt)) + random.uniform(0.05, 0.5)
                logger.warning(
                    "Transient network error; backing off",
                    extra={"extra_fields": {"correlation_id": correlation_id, "attempt": attempt + 1, "sleep_sec": round(delay, 2)}},
                )
                self.sleep_fn(delay)
                continue

            if resp.status_code == 200:
                return resp.json()

            if resp.status_code not in RETRYABLE_STATUS_CODES:
                raise ExtractionError(f"Non-retryable HTTP {resp.status_code}: {resp.text[:200]}")

            if attempt >= self.max_retries:
                raise ExtractionError(f"Retry budget exhausted after HTTP {resp.status_code}")

            retry_after_raw = resp.headers.get("Retry-After")
            retry_after = float(retry_after_raw) if retry_after_raw and retry_after_raw.replace(".", "", 1).isdigit() else 0.0
            exp_delay = min(self.max_backoff, self.base_backoff * (2 ** attempt))
            delay = max(retry_after, exp_delay) + random.uniform(0.05, 0.5)
            logger.warning(
                "Retryable API response; backing off",
                extra={
                    "extra_fields": {
                        "correlation_id": correlation_id,
                        "status_code": resp.status_code,
                        "attempt": attempt + 1,
                        "sleep_sec": round(delay, 2),
                    }
                },
            )
            self.sleep_fn(delay)

        raise ExtractionError("Unexpected exit from retry loop")


class GcsExtractionStorage:
    """Manages crash-resumable checkpoints and atomic publication to GCS."""

    def __init__(self, client: storage.Client, bucket_name: str) -> None:
        self.bucket = client.bucket(bucket_name)
        self.bucket_name = bucket_name

    def load_checkpoint(self, window_key: str) -> Optional[Dict[str, Any]]:
        blob = self.bucket.blob(f"checkpoints/orders/{window_key}/state.json")
        if not blob.exists():
            return None
        return json.loads(blob.download_as_text())

    def save_checkpoint_page(
        self,
        window_key: str,
        page_num: int,
        payload: Dict[str, Any],
        next_page_token: Optional[str],
        total_records: int,
        run_id: str,
    ) -> None:
        page_blob = self.bucket.blob(f"checkpoints/orders/{window_key}/pages/page_{page_num:05d}.json")
        page_blob.upload_from_string(json.dumps(payload), content_type="application/json")

        state = {
            "window_key": window_key,
            "last_completed_page": page_num,
            "next_page_token": next_page_token,
            "total_records": total_records,
            "run_id": run_id,
            "status": "IN_PROGRESS",
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        state_blob = self.bucket.blob(f"checkpoints/orders/{window_key}/state.json")
        state_blob.upload_from_string(json.dumps(state, indent=2), content_type="application/json")

    def publish_atomic(
        self,
        partition_date: str,
        window_key: str,
        total_pages: int,
        total_records: int,
        updated_after: str,
        updated_before: str,
        run_id: str,
    ) -> Dict[str, Any]:
        pub_prefix = f"landing/orders/dt={partition_date}/window={window_key}"
        hasher = hashlib.sha256()

        for p in range(1, total_pages + 1):
            src_blob = self.bucket.blob(f"checkpoints/orders/{window_key}/pages/page_{p:05d}.json")
            raw_bytes = src_blob.download_as_bytes()
            hasher.update(raw_bytes)
            dst_blob = self.bucket.blob(f"{pub_prefix}/page_{p:05d}.json")
            dst_blob.upload_from_string(raw_bytes, content_type="application/json")

        manifest = {
            "dataset": "orders",
            "partition_date": partition_date,
            "window_key": window_key,
            "updated_after": updated_after,
            "updated_before": updated_before,
            "page_count": total_pages,
            "row_count": total_records,
            "sha256_checksum": hasher.hexdigest(),
            "run_id": run_id,
            "published_at": datetime.now(timezone.utc).isoformat(),
        }
        # Write _SUCCESS marker LAST so partial runs are never visible downstream
        success_blob = self.bucket.blob(f"{pub_prefix}/_SUCCESS")
        success_blob.upload_from_string(json.dumps(manifest, indent=2), content_type="application/json")

        # Mark checkpoint completed so a subsequent rerun is a clean no-op
        done_state = {**manifest, "status": "COMPLETED"}
        self.bucket.blob(f"checkpoints/orders/{window_key}/state.json").upload_from_string(
            json.dumps(done_state, indent=2), content_type="application/json"
        )
        return manifest


def run_extraction(
    api_client: OrdersApiClient,
    store: Any,
    updated_after: str,
    updated_before: str,
    page_size: int = 500,
    run_id: Optional[str] = None,
    simulate_crash_after_page: Optional[int] = None,
) -> Dict[str, Any]:
    run_id = run_id or f"ext-{uuid.uuid4().hex[:10]}"
    window_key = safe_window_key(updated_after, updated_before)
    partition_date = updated_after[:10]

    ckpt = store.load_checkpoint(window_key)
    if ckpt and ckpt.get("status") == "COMPLETED":
        logger.info("Window already completed; skipping duplicate extraction", extra={"extra_fields": {"window_key": window_key, "run_id": run_id}})
        return ckpt

    if ckpt and ckpt.get("status") == "IN_PROGRESS":
        page_num = int(ckpt["last_completed_page"])
        next_token = ckpt["next_page_token"]
        total_records = int(ckpt["total_records"])
        logger.info(
            "Resuming interrupted extraction from checkpoint",
            extra={"extra_fields": {"window_key": window_key, "resume_after_page": page_num, "run_id": run_id}},
        )
    else:
        page_num = 0
        next_token = None
        total_records = 0

    while True:
        page_num += 1
        payload = api_client.fetch_page(
            updated_after=updated_after,
            updated_before=updated_before,
            page_size=page_size,
            page_token=next_token,
            correlation_id=run_id,
        )
        records = payload.get("data", [])
        next_token = payload.get("next_page_token")
        total_records += len(records)

        store.save_checkpoint_page(
            window_key=window_key,
            page_num=page_num,
            payload=payload,
            next_page_token=next_token,
            total_records=total_records,
            run_id=run_id,
        )

        if simulate_crash_after_page and page_num >= simulate_crash_after_page:
            logger.error(
                "Simulating abrupt process termination before publication",
                extra={"extra_fields": {"page_num": page_num, "run_id": run_id}},
            )
            raise SystemExit(137)

        if not next_token:
            break

    manifest = store.publish_atomic(
        partition_date=partition_date,
        window_key=window_key,
        total_pages=page_num,
        total_records=total_records,
        updated_after=updated_after,
        updated_before=updated_before,
        run_id=run_id,
    )
    logger.info("Extraction published atomically", extra={"extra_fields": manifest})
    return manifest


def fetch_gcp_id_token(audience: str) -> str:
    try:
        auth_req = google.auth.transport.requests.Request()
        return google.oauth2.id_token.fetch_id_token(auth_req, audience)
    except Exception:
        return ""


def main() -> None:
    parser = argparse.ArgumentParser(description="Incremental Orders API Extractor")
    parser.add_argument("--logical-date", default=os.getenv("LOGICAL_DATE"))
    parser.add_argument("--window-hours", type=int, default=int(os.getenv("WINDOW_HOURS", "1")))
    parser.add_argument("--updated-after", default=os.getenv("UPDATED_AFTER"))
    parser.add_argument("--updated-before", default=os.getenv("UPDATED_BEFORE"))
    parser.add_argument("--page-size", type=int, default=int(os.getenv("PAGE_SIZE", "500")))
    parser.add_argument("--run-id", default=os.getenv("RUN_ID"))
    parser.add_argument("--simulate-crash-after-page", type=int, default=None)
    args = parser.parse_args()

    api_url = os.environ["ORDERS_API_URL"]
    api_token = os.environ["ORDERS_API_TOKEN"]
    raw_bucket = os.environ["RAW_BUCKET"]
    max_rps = float(os.getenv("MAX_RPS", "4.0"))

    updated_after, updated_before = compute_extraction_window(
        logical_date=args.logical_date,
        window_hours=args.window_hours,
        updated_after=args.updated_after,
        updated_before=args.updated_before,
    )

    gcs_client = storage.Client()
    limiter = DistributedRateLimiter(max_rps=max_rps, gcs_client=gcs_client, bucket_name=raw_bucket)
    api_client = OrdersApiClient(
        base_url=api_url,
        api_token=api_token,
        rate_limiter=limiter,
        id_token_provider=fetch_gcp_id_token,
    )
    store = GcsExtractionStorage(gcs_client, raw_bucket)

    run_extraction(
        api_client=api_client,
        store=store,
        updated_after=updated_after,
        updated_before=updated_before,
        page_size=args.page_size,
        run_id=args.run_id,
        simulate_crash_after_page=args.simulate_crash_after_page,
    )


if __name__ == "__main__":
    main()