# Scenario 11: Analyst denied on PII vault & pii-lookup; Support succeeds with audit record

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-29T10:52:48.848426+00:00`

## Evidence & Execution Output

```text
Analyst HTTP status calling pii-lookup: 403 Forbidden
Analyst BigQuery pii_vault query outcome: 403 Forbidden: Access Denied: Table ecom-de-l3-2612281039:pii_vault.customer_pii: User does not have permission to query table ecom-de-l3-2612281039:pii_vault.customer_pii, or perhaps it does not exist.; reason: accessDenied, message: Access Denied: Table ecom-de-l3-2612281039:pii_vault.customer_pii: User does not have permission to query table ecom-de-l3-2612281039:pii_vault.customer_pii, or perhaps it does not exist.

Location: US
Job ID: c02be4b2-ffbd-43ec-bef3-0202752308c8

Support HTTP status calling pii-lookup: 200
Support response payload: {"customer_id":"CUST-000010","name":"Jeffery Schmidt","email":"jeffery.schmidt.10@shopper.net","phone":"+1-555-1000010","address":"28728 Alexandria Villages Apt. 006, Jenkinstown","audit_id":"aud-47fd105c0be8"}
BigQuery ops_audit.pii_access_audit record:
[
  {
    "audit_id": "aud-47fd105c0be8",
    "caller_identity": "109521959177691083888",
    "customer_id": "CUST-000010",
    "reason": "scenario-11-verification",
    "outcome": "SUCCESS"
  },
  {
    "audit_id": "aud-33be971e11ec",
    "caller_identity": "109521959177691083888",
    "customer_id": "CUST-000010",
    "reason": "ticket-101",
    "outcome": "NOT_FOUND"
  }
]
```
