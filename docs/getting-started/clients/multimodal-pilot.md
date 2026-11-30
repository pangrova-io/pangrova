---
title: "Live multimodal pilot acceptance"
description: "Strict same-source Stage, Lance, retrieval, and Training Dataset acceptance"
---

# Live multimodal pilot acceptance

This is an **opt-in deployed acceptance gate**, not a unit test, simulated
provider, or a claim that the current complete P2 lifecycle passes. The driver
requires independently deployed Coordinator and at least two Workers from
one committed source revision. It runs through the installed Python SDK
wheel, actual public REST/SQL, actual Native execution and Arrow Flight. It
exits nonzero if any required path or evidence is missing.

The initial Training Dataset cohort is Iceberg-only; it does not qualify this
pilot's same-Lance-snapshot training path. Managed Lance generated-column
admission and sidecar visibility, public Stage import and qualified Native
retrieval also require deployed same-source acceptance. Do not substitute
a different connector, a precomputed vector, a mock provider, an EXPLAIN
plan, or an independently exported copy to mark this combined gate passed.

## Provision an isolated test deployment

An operator provisions and authorizes all of the following before running:

- A real versioned S3-compatible source with an HTTPS endpoint and an
  authorized, isolated external Stage. Enable source object versioning
  and ensure a public Stage `files/presign` write URL preserves the PUT
  MIME type. The client never needs backend access keys. The Stage and
  managed FILE backend must be compatible with the actual governed Stage
  import services, per-Worker mTLS and tenant-scoped signer configuration.
- An **empty managed Lance table** in that test namespace with the exact
  first-pilot import schema:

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

  The public job endpoint resolves the qualified table names to the exact
  catalog table-control UUID; no direct database lookup is required.
  If an operator supplies an optional table-control UUID, the server must
  verify agreement with those names. Never use the physical Lance dataset/
  format UUID. Do not point the driver at a production table. It uploads and overwrites
  only unique fixture-owned Stage paths; it creates new import jobs and
  derived tables/datasets, and does not delete external objects behind
  the catalog's retention authority.
- The actual local CLIP provider pinned to the official
  `openai/clip-vit-base-patch32` checkpoint manifest
  `35cb9077eb46de00e60ed518c1a6e760e0eefb7d77d1ab048139f9f18fb9377b`
  on every eligible Worker. See
  the optional local provider example under `examples/local-clip/README.md`.
  Model deployment version and full Worker signature must be exact.
  Provision the catalog embedding model under the same SQL-visible name,
  with dimension 512, no prefixes and matching route/limits. A worker
  configuration alone does not register a catalog model.
- An approved trusted operator/provider signer and signed L2
  embedding-space qualification for the actual model incarnation, catalog
  configuration version, Worker deployment version/signature, immutable
  model artifact revision, dimension and document/query compatibility
  proof. Supply the signed public JSON body to the client, never a private
  key. The service's actual trust configuration is administered separately.
  The driver verifies the latest authenticated qualification identity and
  submits the signed qualification through the public API.
- Complete, independently collected Worker logs for every deployed Worker
  identity. Preserve INFO-level `event=ai_blob_read` observations and do
  not rotate/truncate logs during the fixture. Actual query profiles must
  retain matching Worker attempts and data-plane delivery evidence.
- Normal authenticated SDK credentials and independent REST/Flight/S3
  trust settings. The principal needs the corresponding privileges on
  the isolated Stage/table/namespace and model qualification action.

Use the same-revision deployment evidence required by
[Live Python SDK acceptance](python-acceptance.md), with these additional
operator-verified fields:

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

## Run the strict acceptance

From a clean committed same-source checkout, set the SDK authentication
environment documented for the existing live acceptance runner. Configure
`PANGROVA_STAGE_CA` to a trusted test object-store CA when required.
Use new UUIDs for the two test import identities. The Stage path prefix is
derived from the first UUID; choose a new isolated table for a new run.

```bash
pangrova-client/pangrova-client-python/acceptance/run_multimodal.sh \
  --stage pilot_lance.media.landing \
  --destination pilot_lance.media.imported \
  --run-id "$PILOT_IMPORT_UUID" \
  --overwrite-import-id "$PILOT_OVERWRITE_UUID" \
  --model clip \
  --qualification /approved/pilot-qualification.json \
  --deployment-evidence /approved/deployment-evidence.json \
  --upload-host objectstore.example.test \
  --worker-log "$WORKER_1_ID=/collected/worker-1.log" \
  --worker-log "$WORKER_2_ID=/collected/worker-2.log"
```

Add a `--worker-log` for every Worker and an exact `--upload-host` for
every approved object-store host. An optional `--destination-id` requires
the same `destinationControlId` in deployment evidence. The driver never follows signed PUT
redirects or logs a signed URL. Versioned PUT receipts must contain a
non-null immutable S3 version identifier.

## What counts as evidence

1. **Corpus and Stage publication.** Seven deterministic fixture objects
   include two real PNG images (red square, blue circle), two valid
   single-page PDFs, and three UTF-8 text/label files. The driver obtains
   exact authorized public Stage PUT capabilities, checks version receipts,
   submits a durable import job, waits for complete publication, and checks
   every Lance FILE identity, version, MIME, size, checksum and row ID.
   Overwrite the source image and replay the same import UUID: the old
   immutable result must not change or duplicate. A new import UUID must
   bind the new object version and publish a new snapshot; original
   historical Lance rows must remain readable with exactly the old FILE
   identities.
2. **Metadata-only payload metric.** Read the pinned original snapshot's
   paths and FILE checksum fields. A positive query then performs actual
   governed FILE embedding on an image and observes the corresponding
   query-ID-scoped `ai_blob_read` events. Every Worker participating in the
   metadata query must demonstrate positive instrumentation; missing,
   rotated or incomplete logs fail the gate. The metric is **zero governed
   blob-open events and zero declared governed payload bytes** for the
   metadata-only query, not zero Lance metadata/table data I/O or a fabricated
   object-store byte counter.
3. **Qualified retrieval.** Submit the signed L2 space qualification
   under the exact live model identity. Derive a managed Lance image
   table from the original pinned Stage snapshot using the existing FILE
   references and known fixture captions/labels; those captions are fixture
   annotations, not a claim of OCR/PDF extraction. Require actual generated
   ASYNC sidecar vectors and the `GeneratedValuesOverlay` Native operator.
   Build a generated-source DISK_ANN index and INVERTED index, await READY,
   and verify the exact red/blue text-to-image oracle. Require actual query
   profile `FilteredArtifactRetrieval` for scalar-filtered ANN,
   `FilteredBm25Retrieval` for scalar-filtered full-text retrieval, and
   `RetrievalMerge` for hybrid. Model-query paths require the exact single
   completed preflight stage and Native result delivery. Correct results
   without actual serving-operator evidence do not satisfy the indexed gate.
   The native internal traversal runtime counters are not exposed in the
   current public profile and are not claimed here.
4. **Same-snapshot training.** Publish a Training Dataset from the exact
   original Lance import snapshot's scalar path/label projection, then
   write another source version after publication. Require immutable
   manifest identity and consume the fixed `all` split with two ranks
   and two independently spawned DataLoader workers per rank. Interrupt
   after acknowledging a partial batch, serialize/restore the logical
   checkpoint, and verify exactly the seven original labels/paths without
   omissions or duplicates. Retirement must deny fresh read admission;
   physical reclamation and its backend proof are separate gates.

The driver runs independent phases even if another phase fails, where the
actual prerequisite is available, and prints the failed phase(s). It does
not mask a failure as a fixture success. The local corpus/contract tests
validate PNG checksums, PDF cross-reference offsets, metadata and evidence
parsing only; they are not deployed acceptance. A model quality or index
scale qualification needs additional representative datasets.
