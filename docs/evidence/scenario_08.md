# Scenario 08: 0.05% malformed rows quarantined vs 5% malformed rows blocked & alerted

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-29T10:48:28.364849+00:00`

## Evidence & Execution Output

```text
0.05% malformed run: succeeded and quarantined bad rows to gs://ecom-de-l3-2612281039-quarantine/order_items/.
5.00% malformed run exit code: 1 (blocked before publishing).
Spark driver output excerpt:
ededError: QUARANTINE THRESHOLD EXCEEDED for 'order_items': 5075/200115 (2.54%) > max 0.01%
ERROR: (gcloud.dataproc.batches.submit.pyspark) Batch job is FAILED. Detail: Job failed with message [QuarantineThresholdExceededError: QUARANTINE THRESHOLD EXCEEDED for 'order_items': 5075/200115 (2.54%) > max 0.01%]. Additional details can be found at:
https://console.cloud.google.com/dataproc/batches/us-central1/1aa16473f3c64dc98e6ebb5772533b0f?project=ecom-de-l3-2612281039
gcloud dataproc batches wait '1aa16473f3c64dc98e6ebb5772533b0f' --region 'us-central1' --project 'ecom-de-l3-2612281039'
https://console.cloud.google.com/storage/browser/dataproc-staging-us-central1-986439845392-9swopphy/google-cloud-dataproc-metainfo/2c1dfa4f-a66c-4237-a063-7d5019d4974c/jobs/srvls-batch-df92b8e2-aba1-4a51-bd9c-9088b93ee937/
gs://dataproc-staging-us-central1-986439845392-9swopphy/google-cloud-dataproc-metainfo/2c1dfa4f-a66c-4237-a063-7d5019d4974c/jobs/srvls-batch-df92b8e2-aba1-4a51-bd9c-9088b93ee937/driveroutput.*.
Running auto diagnostics on the batch. It may take few minutes before diagnostics output is available. Please check diagnostics output by running 'gcloud dataproc batches describe' command.
```
