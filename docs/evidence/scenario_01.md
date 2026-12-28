# Scenario 01: Extractor killed after page 50, then rerun

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-28T14:17:30.510677+00:00`

## Evidence & Execution Output

```text
Crash simulated at page 50: True
_SUCCESS marker visible after partial run: False (atomic isolation verified)
_SUCCESS marker visible after resume: True
Final published manifest: {
  "dataset": "orders",
  "partition_date": "2026-12-20",
  "window_key": "2026-12-20T00_00_00Z__2026-12-20T03_00_00Z",
  "updated_after": "2026-12-20T00:00:00Z",
  "updated_before": "2026-12-20T03:00:00Z",
  "page_count": 82,
  "row_count": 2039,
  "sha256_checksum": "ebbc02ca464d21abc8b4a4541776e6a899a385b33889521258c6ae1735900f7b",
  "run_id": "scn1-resume",
  "published_at": "2026-12-28T14:17:29.573831+00:00"
}
```
