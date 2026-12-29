# Scenario 10: Two concurrent runs for the same date -> Mutual exclusion prevents corruption

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-29T10:52:33.818550+00:00`

## Evidence & Execution Output

```text
Airflow DAG setting: max_active_runs=1 + GCS atomic object lease (if_generation_match=0).
Concurrent trigger outcomes:
run-A-2026-12-28: BLOCKED_DUPLICATE_RUN (PreconditionFailed)
run-B-2026-12-28: ACQUIRED_LEASE_AND_WROTE
```
