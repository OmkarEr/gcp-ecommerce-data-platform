# Scenario 02: API chaos at 30% 429s and 10% 5xx for one hour window

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-28T14:17:32.621953+00:00`

## Evidence & Execution Output

```text
Chaos settings: rate_429=0.30, rate_5xx=0.10
Extraction completed cleanly in 0.51s with bounded exponential backoff + Retry-After honoring.
Published manifest: {
  "dataset": "orders",
  "partition_date": "2026-12-21",
  "window_key": "2026-12-21T00_00_00Z__2026-12-21T01_00_00Z",
  "updated_after": "2026-12-21T00:00:00Z",
  "updated_before": "2026-12-21T01:00:00Z",
  "page_count": 3,
  "row_count": 664,
  "sha256_checksum": "8b1a7e9856122ab7b56715b0d9a33780cbc22adad544a513f91f60d33e39eb8e",
  "run_id": "scn2-chaos",
  "published_at": "2026-12-28T13:18:09.707178+00:00",
  "status": "COMPLETED"
}
```
