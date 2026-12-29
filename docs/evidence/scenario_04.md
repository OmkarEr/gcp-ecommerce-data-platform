# Scenario 04: Order from 20 days ago changes to refunded

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-29T10:12:45.414452+00:00`

## Evidence & Execution Output

```text
Before mutation: {'order_id': 'ORD-0127561', 'order_status': 'completed', 'order_total_usd': 1830.26, 'dt': '2026-12-08'}
After incremental extract + Spark + BQ MERGE + Marts rebuild: {'order_id': 'ORD-0127561', 'order_status': 'refunded', 'order_total_usd': 1830.26, 'run_id': 'scn4-merge'}
```
