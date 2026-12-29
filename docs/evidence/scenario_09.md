# Scenario 09: Additive schema evolution (loyalty_tier) vs breaking schema rename (unit_price -> price)

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-29T10:52:32.257607+00:00`

## Evidence & Execution Output

```text
Additive column 'loyalty_tier' on customers passed contract validation.
Breaking rename 'unit_price' -> 'price' on order_items blocked with exit code 1.
Error excerpt:
SCHEMA CONTRACT VIOLATION: missing ['unit_price'], got ['order_id', 'item_id', 'product_id', 'quantity', 'price', 'updated_at']
```
