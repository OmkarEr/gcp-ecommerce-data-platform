import os
import sys
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock

import pytest
import requests

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../../services/orders-extractor")))

from extractor import (  # noqa: E402
    DistributedRateLimiter,
    ExtractionError,
    OrdersApiClient,
    compute_extraction_window,
    run_extraction,
)


class InMemoryExtractionStore:
    def __init__(self) -> None:
        self.checkpoints: Dict[str, Dict[str, Any]] = {}
        self.checkpoint_pages: Dict[str, Dict[int, Dict[str, Any]]] = {}
        self.published: Dict[str, Dict[str, Any]] = {}

    def load_checkpoint(self, window_key: str) -> Optional[Dict[str, Any]]:
        return self.checkpoints.get(window_key)

    def save_checkpoint_page(
        self,
        window_key: str,
        page_num: int,
        payload: Dict[str, Any],
        next_page_token: Optional[str],
        total_records: int,
        run_id: str,
    ) -> None:
        self.checkpoint_pages.setdefault(window_key, {})[page_num] = payload
        self.checkpoints[window_key] = {
            "window_key": window_key,
            "last_completed_page": page_num,
            "next_page_token": next_page_token,
            "total_records": total_records,
            "run_id": run_id,
            "status": "IN_PROGRESS",
        }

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
        pages = [self.checkpoint_pages[window_key][p] for p in range(1, total_pages + 1)]
        manifest = {
            "partition_date": partition_date,
            "window_key": window_key,
            "page_count": total_pages,
            "row_count": total_records,
            "pages": pages,
            "status": "COMPLETED",
        }
        self.published[window_key] = manifest
        self.checkpoints[window_key] = manifest
        return manifest


def _mock_response(status_code: int, json_body: Dict[str, Any], headers: Optional[Dict[str, str]] = None) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_body
    resp.text = str(json_body)
    resp.headers = headers or {}
    return resp


def test_compute_extraction_window_from_logical_date() -> None:
    start, end = compute_extraction_window(logical_date="2026-12-27T04:00:00Z", window_hours=1)
    assert start == "2026-12-27T04:00:00Z"
    assert end == "2026-12-27T05:00:00Z"

    d_start, d_end = compute_extraction_window(logical_date="2026-12-27", window_hours=24)
    assert d_start == "2026-12-27T00:00:00Z"
    assert d_end == "2026-12-28T00:00:00Z"


def test_retry_honors_retry_after_and_fails_on_401() -> None:
    sleeps: List[float] = []
    session = MagicMock()
    session.get.side_effect = [
        _mock_response(429, {"detail": "rate limit"}, headers={"Retry-After": "3"}),
        _mock_response(503, {"detail": "unavailable"}),
        _mock_response(200, {"data": [{"order_id": "ORD-1"}], "next_page_token": None}),
    ]

    limiter = DistributedRateLimiter(max_rps=100.0, sleep_fn=sleeps.append)
    client = OrdersApiClient(
        base_url="http://mock-api",
        api_token="tok",
        rate_limiter=limiter,
        session=session,
        sleep_fn=sleeps.append,
    )

    data = client.fetch_page("2026-12-27T00:00:00Z", "2026-12-27T01:00:00Z", 500, None, "cid-1")
    assert len(data["data"]) == 1
    assert sleeps[0] >= 3.0  # Honored Retry-After: 3

    # Non-retryable 401 must fail immediately without retry
    session.get.reset_mock()
    session.get.side_effect = [_mock_response(401, {"detail": "unauthorized"})]
    with pytest.raises(ExtractionError, match="Non-retryable HTTP 401"):
        client.fetch_page("2026-12-27T00:00:00Z", "2026-12-27T01:00:00Z", 500, None, "cid-2")
    assert session.get.call_count == 1


def test_crash_at_page_50_of_75_then_rerun_is_identical_to_clean_run() -> None:
    total_pages = 75

    def make_session() -> MagicMock:
        sess = MagicMock()

        def fake_get(url: str, params: Dict[str, Any], headers: Dict[str, str], timeout: float) -> MagicMock:
            tok = params.get("page_token")
            page_idx = 1 if tok is None else int(tok.split("-")[1])
            next_tok = f"tok-{page_idx + 1}" if page_idx < total_pages else None
            return _mock_response(
                200,
                {
                    "data": [{"order_id": f"ORD-{page_idx:04d}"}],
                    "next_page_token": next_tok,
                },
            )

        sess.get.side_effect = fake_get
        return sess

    limiter = DistributedRateLimiter(max_rps=1000.0, sleep_fn=lambda _: None)

    # 1. Clean uninterrupted run
    clean_store = InMemoryExtractionStore()
    clean_client = OrdersApiClient("http://mock", "tok", limiter, session=make_session(), sleep_fn=lambda _: None)
    clean_manifest = run_extraction(
        clean_client, clean_store, "2026-12-27T00:00:00Z", "2026-12-27T01:00:00Z", page_size=1
    )

    # 2. Interrupted run killed at page 50 of 75
    crash_store = InMemoryExtractionStore()
    crash_client = OrdersApiClient("http://mock", "tok", limiter, session=make_session(), sleep_fn=lambda _: None)
    with pytest.raises(SystemExit):
        run_extraction(
            crash_client,
            crash_store,
            "2026-12-27T00:00:00Z",
            "2026-12-27T01:00:00Z",
            page_size=1,
            simulate_crash_after_page=50,
        )

    # Verify nothing was published from the partial run
    assert crash_store.published == {}

    # 3. Rerun resumes from page 51 and produces identical output to clean run
    resumed_manifest = run_extraction(
        crash_client, crash_store, "2026-12-27T00:00:00Z", "2026-12-27T01:00:00Z", page_size=1
    )
    assert resumed_manifest["page_count"] == clean_manifest["page_count"] == 75
    assert resumed_manifest["row_count"] == clean_manifest["row_count"] == 75
    assert resumed_manifest["pages"] == clean_manifest["pages"]

    # 4. Subsequent rerun is an idempotent no-op
    noop_manifest = run_extraction(
        crash_client, crash_store, "2026-12-27T00:00:00Z", "2026-12-27T01:00:00Z", page_size=1
    )
    assert noop_manifest["row_count"] == 75