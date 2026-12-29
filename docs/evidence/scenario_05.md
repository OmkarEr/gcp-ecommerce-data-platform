# Scenario 05: Items file 5 hours late (PROVISIONAL -> FINAL) and corrected D-4 file

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-29T10:21:35.092731+00:00`

## Evidence & Execution Output

```text
Status API at 06:00 UTC cut-off:
{
  "dataset": "marts.mart_daily_sales_by_region",
  "partition_date": "2026-12-28",
  "status": "PROVISIONAL",
  "last_refresh_time": "2026-12-29T10:12:47.019041+00:00",
  "row_counts": {
    "fact_orders": 3592,
    "fact_order_items": 0,
    "dim_customer": 200030
  },
  "data_quality_result": "PASSED",
  "pipeline_run_id": "scn5-0600-cutoff",
  "notes": "06:00 UTC cut-off: order_items delayed"
}

Status API after late items + D-4 correction rebuild:
{
  "dataset": "marts.mart_daily_sales_by_region",
  "partition_date": "2026-12-28",
  "status": "FINAL",
  "last_refresh_time": "2026-12-29T10:21:33.632012+00:00",
  "row_counts": {
    "fact_orders": 3592,
    "fact_order_items": 94364,
    "dim_customer": 200030
  },
  "data_quality_result": "PASSED",
  "pipeline_run_id": "scn5-final",
  "notes": "Late order_items arrived and D-4 correction reconciled"
}
```
