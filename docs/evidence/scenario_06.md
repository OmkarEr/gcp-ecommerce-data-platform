# Scenario 06: Unknown customer and product create inferred members, then resolve on snapshot arrival

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-29T10:43:09.668073+00:00`

## Evidence & Execution Output

```text
Inferred customers before snapshot: [{'customer_token': 'TOK-3a2bfec25cfbe8eef25a5b927dbc54d5', 'region': 'UNKNOWN', 'is_inferred': True}, {'customer_token': 'TOK-0d09e38efc658aa838269896146de717', 'region': 'UNKNOWN', 'is_inferred': True}, {'customer_token': 'TOK-56e2bab199564620bdf979290a8f0b0e', 'region': 'UNKNOWN', 'is_inferred': True}]
Inferred products before catalog: [{'product_id': 'P15003', 'product_name': 'Unknown Product', 'is_inferred': True}, {'product_id': 'P15001', 'product_name': 'Unknown Product', 'is_inferred': True}, {'product_id': 'P15008', 'product_name': 'Unknown Product', 'is_inferred': True}]
Remaining inferred customers after snapshot resolution: 0
```
