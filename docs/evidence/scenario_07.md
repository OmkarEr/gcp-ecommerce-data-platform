# Scenario 07: Customer changes region mid-month (SCD2 history & Query 6 PIT vs Current region)

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-29T10:43:12.454592+00:00`

## Evidence & Execution Output

```text
Sample SCD2 customer history rows:
[
  {
    "customer_token": "TOK-0023416ea7650afb559d43bd04cbfa86",
    "region": "NA",
    "is_current": false,
    "eff_from": "1970-01-01 00:00:00+00",
    "eff_to": "2026-10-01 00:00:00+00"
  },
  {
    "customer_token": "TOK-0023416ea7650afb559d43bd04cbfa86",
    "region": "NA",
    "is_current": true,
    "eff_from": "2026-10-01 00:00:00+00",
    "eff_to": "9999-12-31 23:59:59+00"
  },
  {
    "customer_token": "TOK-002fd35baf7acd7fbdb721ddea8b205e",
    "region": "UK",
    "is_current": false,
    "eff_from": "1970-01-01 00:00:00+00",
    "eff_to": "2026-12-28 01:00:00+00"
  },
  {
    "customer_token": "TOK-002fd35baf7acd7fbdb721ddea8b205e",
    "region": "APAC",
    "is_current": true,
    "eff_from": "2026-12-28 01:00:00+00",
    "eff_to": "9999-12-31 23:59:59+00"
  }
]

Mart 6 (Point-in-time vs Current Region Monthly Revenue):
[
  {
    "month": "2026-12-01",
    "region": "UK",
    "point_in_time_revenue_usd": 2483848.2,
    "current_region_revenue_usd": 2447216.41,
    "revenue_shift_usd": -36631.79
  },
  {
    "month": "2026-12-01",
    "region": "EU",
    "point_in_time_revenue_usd": 2980657.62,
    "current_region_revenue_usd": 2980657.62,
    "revenue_shift_usd": 0.0
  },
  {
    "month": "2026-12-01",
    "region": "NA",
    "point_in_time_revenue_usd": 2592157.72,
    "current_region_revenue_usd": 2551872.65,
    "revenue_shift_usd": -40285.07
  },
  {
    "month": "2026-12-01",
    "region": "APAC",
    "point_in_time_revenue_usd": 2524524.89,
    "current_region_revenue_usd": 2601441.75,
    "revenue_shift_usd": 76916.86
  }
]
```
