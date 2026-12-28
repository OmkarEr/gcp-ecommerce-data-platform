# Scenario 03: Backfill 14 days with parallelism (4 workers sharing distributed GCS rate limiter)

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-28T14:17:45.652524+00:00`

## Evidence & Execution Output

```text
Completed 14 parallel daily windows (2026-12-13..2026-12-26) under distributed 4.5 RPS cap.
Sample manifests: [
  {
    "dataset": "orders",
    "partition_date": "2026-12-13",
    "window_key": "2026-12-13T00_00_00Z__2026-12-13T01_00_00Z",
    "updated_after": "2026-12-13T00:00:00Z",
    "updated_before": "2026-12-13T01:00:00Z",
    "page_count": 2,
    "row_count": 696,
    "sha256_checksum": "de6b7dd7b58bc388beee3be84ea99a45aa6a43bfda6d0a1bef80b8dac2d74674",
    "run_id": "scn3-bf-2026-12-13",
    "published_at": "2026-12-28T13:18:23.563296+00:00",
    "status": "COMPLETED"
  },
  {
    "dataset": "orders",
    "partition_date": "2026-12-14",
    "window_key": "2026-12-14T00_00_00Z__2026-12-14T01_00_00Z",
    "updated_after": "2026-12-14T00:00:00Z",
    "updated_before": "2026-12-14T01:00:00Z",
    "page_count": 2,
    "row_count": 712,
    "sha256_checksum": "f83ab2767f7d60e8c22bf96394eb03d1d5ee5db3050d4aa26ba88897cd84bfdc",
    "run_id": "scn3-bf-2026-12-14",
    "published_at": "2026-12-28T14:06:13.463871+00:00",
    "status": "COMPLETED"
  },
  {
    "dataset": "orders",
    "partition_date": "2026-12-15",
    "window_key": "2026-12-15T00_00_00Z__2026-12-15T01_00_00Z",
    "updated_after": "2026-12-15T00:00:00Z",
    "updated_before": "2026-12-15T01:00:00Z",
    "page_count": 2,
    "row_count": 640,
    "sha256_checksum": "79184be2ce18fe061e4b15597a6097ded0625d4188f766d644e5f298c39a1aad",
    "run_id": "scn3-bf-2026-12-15",
    "published_at": "2026-12-28T13:18:26.384689+00:00",
    "status": "COMPLETED"
  }
]
```
