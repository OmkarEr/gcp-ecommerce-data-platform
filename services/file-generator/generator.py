import argparse
import csv
import hashlib
import io
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import google.auth.transport.requests
import google.oauth2.id_token
import requests
from faker import Faker
from google.cloud import storage


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": record.levelname,
            "service": "file-generator",
            "message": record.getMessage(),
        }
        if hasattr(record, "extra_fields"):
            payload.update(record.extra_fields)
        return json.dumps(payload)


handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("file-generator")
logger.setLevel(logging.INFO)
logger.handlers = [handler]

RAW_BUCKET = os.getenv("RAW_BUCKET", "")
ORDERS_API_URL = os.getenv("ORDERS_API_URL", "")
ORDERS_API_TOKEN = os.getenv("ORDERS_API_TOKEN", "")
NUM_CUSTOMERS = int(os.getenv("NUM_CUSTOMERS", "200000"))
NUM_PRODUCTS = int(os.getenv("NUM_PRODUCTS", "5000"))
DEFAULT_MALFORMED_RATE = float(os.getenv("MALFORMED_RATE", "0.0005"))
CHAOS_SEED = int(os.getenv("CHAOS_SEED", "42"))

REGIONS = ["NA", "EU", "UK", "APAC"]
SEGMENTS = ["retail", "vip", "enterprise", "smb"]
CATEGORIES = ["Electronics", "Home", "Apparel", "Sports", "Books", "Beauty"]
LOYALTY_TIERS = ["Bronze", "Silver", "Gold", "Platinum"]


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def upload_atomic_with_success(
    client: storage.Client,
    bucket_name: str,
    object_path: str,
    content_bytes: bytes,
    content_type: str,
    row_count: int,
    logical_date: str,
    schema_mode: str,
    run_id: str,
) -> Dict[str, Any]:
    bucket = client.bucket(bucket_name)
    checksum = sha256_bytes(content_bytes)

    data_blob = bucket.blob(object_path)
    data_blob.upload_from_string(content_bytes, content_type=content_type)

    directory = object_path.rsplit("/", 1)[0]
    manifest = {
        "file_path": f"gs://{bucket_name}/{object_path}",
        "row_count": row_count,
        "sha256_checksum": checksum,
        "logical_date": logical_date,
        "schema_mode": schema_mode,
        "run_id": run_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    success_path = f"{directory}/_SUCCESS"
    success_blob = bucket.blob(success_path)
    success_blob.upload_from_string(json.dumps(manifest, indent=2), content_type="application/json")

    logger.info(
        "Published file and _SUCCESS marker",
        extra={"extra_fields": {"run_id": run_id, "path": object_path, "rows": row_count, "checksum": checksum}},
    )
    return manifest


def fetch_orders_for_date(logical_date: str) -> List[Dict[str, Any]]:
    if not ORDERS_API_URL:
        return []
    start_ts = f"{logical_date}T00:00:00Z"
    end_dt = datetime.strptime(logical_date, "%Y-%m-%d").replace(tzinfo=timezone.utc) + timedelta(days=1)
    end_ts = end_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    try:
        auth_req = google.auth.transport.requests.Request()
        id_token = google.oauth2.id_token.fetch_id_token(auth_req, ORDERS_API_URL)
    except Exception:
        id_token = ""

    headers = {"X-API-Token": ORDERS_API_TOKEN}
    if id_token:
        headers["Authorization"] = f"Bearer {id_token}"

    orders: Dict[str, Dict[str, Any]] = {}
    page_token: Optional[str] = None
    while True:
        params: Dict[str, Any] = {
            "updated_after": start_ts,
            "updated_before": end_ts,
            "page_size": 2000,
        }
        if page_token:
            params["page_token"] = page_token
        resp = requests.get(f"{ORDERS_API_URL}/v1/orders", params=params, headers=headers, timeout=45)
        if resp.status_code == 429:
            time.sleep(float(resp.headers.get("Retry-After", "1")))
            continue
        if resp.status_code >= 500:
            time.sleep(0.5)
            continue
        resp.raise_for_status()
        payload = resp.json()
        for row in payload.get("data", []):
            orders[row["order_id"]] = row
        page_token = payload.get("next_page_token")
        if not page_token:
            break
    return list(orders.values())


def build_order_items_csv(
    logical_date: str,
    malformed_rate: float,
    schema_mode: str,
    is_correction: bool,
    seed: int,
) -> Tuple[bytes, int]:
    rng = random.Random(seed + hash(logical_date) % 100000 + (777 if is_correction else 0))
    orders = fetch_orders_for_date(logical_date)
    if not orders:
        orders = [
            {
                "order_id": f"ORD-{i:07d}",
                "order_total": round(rng.uniform(25.0, 900.0), 2),
                "updated_at": f"{logical_date}T12:00:00Z",
            }
            for i in range(1, 2001)
        ]

    price_col = "price" if schema_mode == "breaking" else "unit_price"
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["order_id", "item_id", "product_id", "quantity", price_col, "updated_at"])

    valid_rows = 0
    item_seq = 1
    ts_str = f"{logical_date} 14:30:00" if is_correction else f"{logical_date} 01:45:00"

    for idx, order in enumerate(orders):
        # Leave ~1% of orders without items yet so 'items pending' state is exercised
        if idx % 100 == 99 and not is_correction:
            continue

        total = float(order["order_total"])
        # ~1% intentional mismatch on initial run; corrections fix mismatches
        if idx % 100 == 50 and not is_correction:
            total = round(total + 15.00, 2)

        num_lines = 1 if total < 100 else 2
        if num_lines == 1:
            qty = 2 if (int(round(total * 100)) % 2 == 0 and total > 40) else 1
            unit_price = round(total / qty, 2)
            lines = [(qty, unit_price)]
        else:
            part1 = round(total * 0.6, 2)
            part2 = round(total - part1, 2)
            lines = [(1, part1), (1, part2)]

        for qty, u_price in lines:
            # 10 products sold before appearing in catalog (P15001..P15010)
            if idx % 250 == 10:
                prod_id = f"P{rng.randint(15001, 15010)}"
            else:
                prod_id = f"P{rng.randint(10001, 10000 + NUM_PRODUCTS)}"

            if rng.random() < malformed_rate:
                corrupt_type = rng.choice(["bad_num", "missing_col", "broken_quote"])
                if corrupt_type == "bad_num":
                    writer.writerow([order["order_id"], f"ITEM-{item_seq:08d}", prod_id, "NOT_A_NUM", u_price, ts_str])
                elif corrupt_type == "missing_col":
                    writer.writerow([order["order_id"], f"ITEM-{item_seq:08d}", prod_id, qty])
                else:
                    buf.write(f'{order["order_id"]},ITEM-{item_seq:08d},"UNCLOSED_QUOTE,{qty},{u_price},{ts_str}\n')
            else:
                writer.writerow([order["order_id"], f"ITEM-{item_seq:08d}", prod_id, qty, f"{u_price:.2f}", ts_str])
                valid_rows += 1
            item_seq += 1

    # Add 10 orphan items for orders not yet returned by orders-api ('order pending')
    for k in range(1, 11):
        orphan_oid = f"ORD-9999{k:03d}"
        writer.writerow([orphan_oid, f"ITEM-{item_seq:08d}", "P10001", 1, "99.00", ts_str])
        item_seq += 1
        valid_rows += 1

    return buf.getvalue().encode("utf-8"), valid_rows


def build_customers_csv(
    logical_date: str,
    schema_mode: str,
    include_late_customers: bool,
    seed: int,
) -> Tuple[bytes, int]:
    fake = Faker()
    Faker.seed(seed)
    first_names = [fake.first_name() for _ in range(1000)]
    last_names = [fake.last_name() for _ in range(1000)]
    streets = [fake.street_address().replace("\n", " ") for _ in range(1000)]
    cities = [fake.city() for _ in range(500)]
    domains = ["example.com", "mailtest.org", "shopper.net", "inbox.io"]

    day_num = datetime.strptime(logical_date, "%Y-%m-%d").toordinal()
    rng = random.Random(seed)
    total_count = NUM_CUSTOMERS + (50 if include_late_customers else 0)

    headers = ["customer_id", "name", "email", "phone", "address", "region", "segment", "marketing_consent", "updated_at"]
    if schema_mode == "additive":
        headers.append("loyalty_tier")

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(headers)

    ts_str = f"{logical_date} 01:00:00"
    for cid_num in range(1, total_count + 1):
        cid = f"CUST-{cid_num:06d}"
        fn = first_names[cid_num % 1000]
        ln = last_names[(cid_num * 7) % 1000]
        name = f"{fn} {ln}"
        email = f"{fn.lower()}.{ln.lower()}.{cid_num}@{domains[cid_num % 4]}"
        phone = f"+1-555-{1000000 + (cid_num % 8999999):07d}"
        address = f"{streets[cid_num % 1000]}, {cities[cid_num % 500]}"

        base_region = REGIONS[cid_num % len(REGIONS)]
        base_segment = SEGMENTS[(cid_num // 3) % len(SEGMENTS)]
        base_consent = "Y" if (cid_num % 5 != 0) else "N"

        # ~0.5% of customers drift region or consent each day
        drift_bucket = (cid_num + day_num) % 200
        if drift_bucket == 0:
            region = REGIONS[(cid_num + 1) % len(REGIONS)]
            consent = base_consent
            updated_at = ts_str
        elif drift_bucket == 1:
            region = base_region
            consent = "N" if base_consent == "Y" else "Y"
            updated_at = ts_str
        else:
            region = base_region
            consent = base_consent
            updated_at = "2026-10-01 00:00:00"

        if cid_num > NUM_CUSTOMERS:
            updated_at = ts_str

        row = [cid, name, email, phone, address, region, base_segment, consent, updated_at]
        if schema_mode == "additive":
            row.append(LOYALTY_TIERS[cid_num % len(LOYALTY_TIERS)])
        writer.writerow(row)

    _ = rng
    return buf.getvalue().encode("utf-8"), total_count


def build_products_csv(
    logical_date: str,
    include_late_products: bool,
    seed: int,
) -> Tuple[bytes, int]:
    rng = random.Random(seed)
    day_num = datetime.strptime(logical_date, "%Y-%m-%d").toordinal()
    total_products = NUM_PRODUCTS + (20 if include_late_products else 0)

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["product_id", "product_name", "category", "list_price", "updated_at"])

    # Always include sample P101 from brief
    writer.writerow(["P101", "Desk Lamp", "Home", "500.00", "2026-11-29 00:00:00"])

    ts_str = f"{logical_date} 00:30:00"
    for idx in range(1, total_products + 1):
        pid = f"P{10000 + idx}"
        cat = CATEGORIES[idx % len(CATEGORIES)]
        base_price = round(rng.uniform(10.0, 600.0), 2)
        if (idx + day_num) % 50 == 0:
            cat = CATEGORIES[(idx + 1) % len(CATEGORIES)]
            base_price = round(base_price * 1.05, 2)
            updated_at = ts_str
        else:
            updated_at = "2026-10-01 00:00:00"
        if idx > NUM_PRODUCTS:
            updated_at = ts_str
        writer.writerow([pid, f"{cat} Item {idx}", cat, f"{base_price:.2f}", updated_at])

    return buf.getvalue().encode("utf-8"), total_products + 1


def build_fx_rates_json(logical_date: str, seed: int) -> Tuple[bytes, int]:
    day_num = datetime.strptime(logical_date, "%Y-%m-%d").toordinal()
    rng = random.Random(seed + day_num)
    payload = {
        "rate_date": logical_date,
        "base_currency": "USD",
        "rates_to_usd": {
            "USD": 1.0,
            "EUR": round(1.08 + rng.uniform(-0.01, 0.01), 6),
            "GBP": round(1.27 + rng.uniform(-0.01, 0.01), 6),
            "INR": round(0.012 + rng.uniform(-0.0002, 0.0002), 6),
        },
    }
    return json.dumps(payload, indent=2).encode("utf-8"), 4


def main() -> None:
    parser = argparse.ArgumentParser(description="Synthetic e-commerce file drop generator")
    parser.add_argument("--logical-date", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    parser.add_argument("--datasets", default="order_items,customers,products,fx_rates")
    parser.add_argument("--malformed-rate", type=float, default=DEFAULT_MALFORMED_RATE)
    parser.add_argument("--schema-drift", choices=["none", "additive", "breaking"], default="none")
    parser.add_argument("--correction", action="store_true", help="Emit corrected order_items file")
    parser.add_argument("--delay-seconds", type=int, default=0, help="Simulate late file arrival")
    parser.add_argument("--include-late-customers", action="store_true")
    parser.add_argument("--include-late-products", action="store_true")
    parser.add_argument("--seed", type=int, default=CHAOS_SEED)
    args = parser.parse_args()

    if not RAW_BUCKET:
        raise ValueError("RAW_BUCKET environment variable is required")

    run_id = f"fgen-{args.logical_date}-{uuid.uuid4().hex[:8]}"
    requested = {d.strip() for d in args.datasets.split(",") if d.strip()}

    if args.delay_seconds > 0:
        logger.info("Delaying file generation to simulate late drop", extra={"extra_fields": {"seconds": args.delay_seconds}})
        time.sleep(args.delay_seconds)

    client = storage.Client()

    if "order_items" in requested:
        raw_bytes, rows = build_order_items_csv(
            args.logical_date, args.malformed_rate, args.schema_drift, args.correction, args.seed
        )
        suffix = f"order_items_corr_{int(time.time())}.csv" if args.correction else "order_items.csv"
        upload_atomic_with_success(
            client,
            RAW_BUCKET,
            f"landing/order_items/dt={args.logical_date}/{suffix}",
            raw_bytes,
            "text/csv",
            rows,
            args.logical_date,
            args.schema_drift,
            run_id,
        )

    if "customers" in requested:
        raw_bytes, rows = build_customers_csv(
            args.logical_date, args.schema_drift, args.include_late_customers, args.seed
        )
        upload_atomic_with_success(
            client,
            RAW_BUCKET,
            f"landing/customers/dt={args.logical_date}/customers.csv",
            raw_bytes,
            "text/csv",
            rows,
            args.logical_date,
            args.schema_drift,
            run_id,
        )

    if "products" in requested:
        raw_bytes, rows = build_products_csv(args.logical_date, args.include_late_products, args.seed)
        upload_atomic_with_success(
            client,
            RAW_BUCKET,
            f"landing/products/dt={args.logical_date}/products.csv",
            raw_bytes,
            "text/csv",
            rows,
            args.logical_date,
            args.schema_drift,
            run_id,
        )

    if "fx_rates" in requested:
        raw_bytes, rows = build_fx_rates_json(args.logical_date, args.seed)
        upload_atomic_with_success(
            client,
            RAW_BUCKET,
            f"landing/fx_rates/dt={args.logical_date}/fx_rates.json",
            raw_bytes,
            "application/json",
            rows,
            args.logical_date,
            args.schema_drift,
            run_id,
        )


if __name__ == "__main__":
    main()