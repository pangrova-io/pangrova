---
title: "Live multimodal storage acceptance"
description: "Strict Stage and managed Lance FILE storage acceptance"
---

# Live multimodal storage acceptance

This opt-in deployed storage gate uses an independently deployed Coordinator
and at least two Workers from one committed source revision. It exercises
public REST/SQL, real Native execution and Arrow Flight using an installed
Python SDK wheel. It requires no model, inference provider, training framework,
or GPU. A pass demonstrates only the named storage contracts, not retrieval
quality, model inference, training, or end-to-end ML acceptance.

## Provision an isolated test deployment

An operator provisions:

- A versioned S3-compatible source with an HTTPS endpoint and an authorized
  isolated external Stage. The Stage `files/presign` write URL must preserve
  the PUT content type and the backend must return immutable object versions.
  The client never needs backend access keys.
- An empty, managed Lance test table with the exact import schema:

  ```sql
  CREATE TABLE pilot_lance.media.imported (
      import_id VARCHAR,
      source_row_id VARCHAR,
      source_stage_id VARCHAR,
      source_path VARCHAR,
      source_version VARCHAR,
      attachment FILE
  );
  ```

  The public import job resolves the qualified table to its table-control
  identity. An optional table-control UUID must agree with the name; do not
  use a physical dataset UUID or a production table. The driver writes only
  unique fixture-owned Stage paths and new import jobs.
- Governed FILE storage, tenant policy, applicable private Worker transport
  and independent REST/Flight/S3 trust settings. Configure normal
  authenticated SDK credentials with the required isolated test privileges.

Use the same-revision deployment evidence from
[Live Python SDK acceptance](python-acceptance.md), with the Stage and
destination table identities:

```json
{
  "gitRevision": "<exact committed SHA>",
  "imageDigest": "sha256:<exact deployment image digest>",
  "coordinator": "https://coordinator.example.test",
  "workers": [
    {"id": "<worker-1>", "endpoint": "<worker-1 endpoint>"},
    {"id": "<worker-2>", "endpoint": "<worker-2 endpoint>"}
  ],
  "stage": "pilot_lance.media.landing",
  "destinationTable": "pilot_lance.media.imported"
}
```

## Run the storage gate

From a clean committed checkout, set SDK authentication as documented for
the live SDK runner. Set `PANGROVA_STAGE_CA` if the test backend needs a
custom trusted CA. Supply new UUIDs on each isolated run.

```bash
pangrova-client/pangrova-client-python/acceptance/run_multimodal.sh \
  --stage pilot_lance.media.landing \
  --destination pilot_lance.media.imported \
  --run-id "$PILOT_IMPORT_UUID" \
  --overwrite-import-id "$PILOT_OVERWRITE_UUID" \
  --deployment-evidence /approved/deployment-evidence.json \
  --upload-host objectstore.example.test
```

Set an exact `--upload-host` for every approved object-store host. The
driver never follows signed PUT redirects or logs a signed URL.

## What counts as evidence

Seven deterministic fixtures include two valid PNG images, two single-page
PDFs and three UTF-8 text files. The driver requires:

1. Real versioned Stage PUT receipts and complete durable import publication.
2. Exact managed FILE identities, source version, MIME, size, checksum and
   row identity through authenticated SQL/Flight.
3. After source overwrite, replay of the original import UUID keeps the same
   snapshot and FILE identities without duplicates.
4. A new import UUID publishes the new source version; the old historical
   Lance snapshot still returns the exact original FILE metadata.
5. Actual successful and drained queries from qualified deployed Workers.

The local fixture/contract tests check PNG/PDF validity and receipt parsing;
they do not qualify deployed storage. Metadata projection correctness alone
does not measure physical storage bytes. Retrieval, external model
qualification and training-framework evaluation are separate concerns and
are not claimed by this driver.
