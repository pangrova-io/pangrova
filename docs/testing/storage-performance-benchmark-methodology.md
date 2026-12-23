---
title: "Multimodal storage benchmark methodology"
description: "Equivalent storage, bounded streaming and resource-isolation benchmarks for the packaged runtime"
---

# AI-native multimodal storage performance: real comparison protocol

Scope: storage data management, scanning, projection, immutable file references, large binary/range transfer and resource isolation. No model serving, training, or synthetic inference metrics. Do not advertise industry-leading performance until a comparable workload is measured on actual packaged Native processes.

## Fixed competitors and fair comparison

Use two layers, never present raw SDK throughput as an end-to-end SQL engine comparison.

1. Internal regression: frozen main/previous PR head versus candidate, identical actual Native Worker binary settings, query plan, catalog, table snapshot/manifest, object versions, CPUs, driver/storage concurrency, TLS mode, cache state and payload fixture. Report exact commit and build/toolchain.
2. Direct pinned Lance SDK: actual Rust crate Lance 0.20.0, Arrow 53, same physical Lance files and exact version, same projected columns, filters and 8192 scanner row limit, stream batches and consume them to EOF. This is the raw format-reader floor for current connector. Compare Pangrova direct Worker scanner time and full SQL/Flight time separately; identify planner/metadata/FFI/transport overhead.
3. Recent Lance Blob V2: independent environment pinned to a verified actual released SDK and data_storage_version=2.2; confirm the actual released artifact version before running. Compare inline/packed/dedicated/external BlobV2 objects and lazy take_blobs/read(n)/seek for same asset bytes. Industry behavior comparator, not feature already present in current Pangrova 0.20 pin; label differing physical formats.
4. Apache Arrow 20 dataset Parquet baseline: same Parquet input files, columns/filter, scan batches (not to_table), batch size 8192 and single/bounded readahead baseline. Record actual pinned API availability; tuned sweep separately uses batch_readahead=0/2/4, fragment_readahead=0/1/4 with same process memory budget. Report exact package version.
5. DuckDB Parquet baseline: verified release pinned before test; same Parquet files, same SQL projection/predicate and output rows via streaming Arrow reader. Read-file descriptor-only comparison SELECT filename,size FROM read_blob(...) with content omitted; actual payload benchmark should not materialize huge file as that is not equivalent to range API.
6. Raw storage floor: same local file pread or official S3/OSS SDK GET ranged reads against exact immutable object version; same chunk pattern, connection count, credentials/TLS and region/hardware. AWS recommends byte-range fetch and tuning parallelism; sweep 256KiB,1MiB,4MiB,8MiB,16MiB under equal in-flight byte/concurrency grants. No cloud deployment/purchase or new credentials without authorization.

Primary contracts:
- Lance performance guide https://lance.org/guide/performance/ (8192 row default; I/O buffer/readahead and 8–32MiB encoded pages; soft I/O limit; smaller decoded batch does not remove initial page read). Latest guide suggests bounded remote baseline LANCE_IO_THREADS=8, fragment_readahead=1, batch_readahead=2, io_buffer_size=64MiB. Test actual option availability on pinned version; never claim implementation if absent.
- Lance SDK iterative reads and filter projection https://lance.org/guide/read_and_write/
- Lance file layout https://lance.org/format/file/
- Lance Blob V2 https://www.lancedb.com/blog/lance-file-format-2-2-taming-complex-data and https://www.lancedb.com/blog/lance-blob-v2
- Arrow Dataset Scanner https://arrow.apache.org/docs/python/generated/pyarrow.dataset.Scanner.html (project/filter, row count, read-ahead controls, memory pool)
- DuckDB Parquet https://duckdb.org/docs/data/parquet, file descriptor projection https://duckdb.org/docs/current/guides/file_formats/read_file
- AWS S3 range guidelines https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html and https://docs.aws.amazon.com/pdfs/whitepapers/latest/s3-optimizing-performance-best-practices/s3-optimizing-performance-best-practices.pdf
- Iceberg Puffin https://iceberg.apache.org/puffin-spec/ and Parquet pages https://parquet.apache.org/docs/concepts/

## Data cohorts

Reproducibility/control cohort: generated deterministic variable-width files with stable per-row IDs, explicit SHA-256 asset bytes, fixed metadata, 1M descriptor rows (or 100K resource-small local run), 32/128 scalar/nested columns, mixed binary sizes 4KiB,64KiB,256KiB,4MiB and larger external objects 64MiB,1GiB,>4GiB. Record seed and exact corpus manifest. Synthetic tests establish boundaries/correctness, not real-world performance marketing.

Real workload cohort: use user's actual authorized document/image/video Stage corpus (record file counts, size histogram P50/P95/P99/max and immutable version/checksum without exposing filenames in public report), or explicitly approved open-license media corpus. Freeze exact object identities and matching scalar metadata across engines. No training/model calls; test file registration, metadata scans, lazy selective payload reads, object lifecycle only. Large object bytes must actually be transferred, not sparse allocation, when reporting throughput/correctness.

Format cohorts: (a) descriptor-only Parquet/Lance equivalent logical schema and same compression policies; (b) wide inline scalar binary Parquet/Lance with same compatible physical type; (c) external objects referenced by descriptor; (d) latest BlobV2 separate physical layout. Report file size, row groups/page settings, compression and build cost; compare same workload, not storage size across incompatible representations without caveat.

## Cases and exact evidence

A. Descriptor-only scan / nested projection.
   SQL reads only asset_id,mime_type,size,checksum or nested FILE field, no payload bytes; filters select 100%,10%,1%,0.1%; separate ordered/unordered physical clustering. Avoid COUNT(*) alone because metadata-only optimization can skip actual scan. Consume all result rows to committed EOF and verify row-count + stable per-ID commutative digest against independent manifest. Measure actual backend GET/pread counts and bytes, projected physical columns, row groups/pages skipped, native decoded rows, batch count, first-batch latency and total elapsed. Acceptance: zero payload GETs when descriptor-only; no hidden blob materialization; returned rows exact.

B. Same-format sequential read and random sparse selection.
   Direct Lance 0.20.0 scanner vs Pangrova SELECT id,scalar,vector_column FROM qualified_table WHERE ... over exact same retained snapshot; scan sequential, 10K random IDs with stable selection, mixed-width first and late batches, one column versus all. For random access check actual plan/row identity path, not full scan called random access. Record encoded pages fetched, scanned/returned row ratio, decoded bytes, IO threads, readahead, external Rust buffers. Cold/warm cache separate; don't drop production OS cache.

C. Large binary range streaming.
   User-level Coordinator POST /v1/{kind}/{catalog}/{schema}/{name}/files/access with path/operation=read, then normal Worker GET /v1/file-space/object with application-issued signed descriptor and Range / If-Match; use actual authorization, never fabricated descriptors. Benchmark direct object SDK on same version/chunks, measure provider bytes/calls. For 64MiB/1GiB/5GiB, stream full object and exact random ranges; hash as read, never entire response in memory. Include 512B range crossing 4GiB, EOF range, concurrent 1/4/16 reads, short range, early cancel, retry, stale version. Validate exact Content-Length/Content-Range/checksum, provider-version identity. Existing actual test: pangrova-worker/src/test/java/org/pangrova/worker/file/FileSpaceLargeObjectIntegrationTest.java, streamsFiveGibibytesAndReadsAcrossFourGibibyteBoundary. Requires actual 5GiB disk; run isolated adequately provisioned host; already uses 1MiB pattern verification and stale If-Match. Not executed in constrained restored environment.

D. Read amplification after metadata packing.
   Puffin multi-blob actual SDK fixture and real packed metadata objects with unrelated large payload, select one DV. Compare main whole-object request vs range implementation exact header/footer/selected blob and same Roaring/cardinality. Actual helper benchmark already showed 5,368,709,716-byte sparse object, 4 reads/532 requested bytes/1.5MiB process peak; no full naive baseline executed, no physical throughput claim. Production: real non-sparse object and actual Native task with same admitted budget, measure bytes and exact bitmap.

E. Slow consumer and actual process memory.
   Actual SQL/Flight stream >worker physical memory total, client consumes at 1/10/100MiB/s or stalls; 1/4/16 drivers and concurrent queries, fixed logical wire cap and actual resident grant. Measure task allocation high-water, unique source backing buffers, pending preparing/waiting/admitted/transport credit, SDK external allocations, client Arrow retained bytes, worker/client RSS, cgroup current/peak, spill/cache bytes. Test cancellation queued/in-flight and after data-before-EOF. Require committed EOF and exact owner drain or typed failure, never successful truncation.

F. Metadata/version lifecycle and updates.
   Publish new manifest while old reader holds exact snapshot, verify both versions, then release and clean only exact eligible references. Compare metadata-only update vs payload rewrite bytes. Do not claim published Lance schema/row mutation until Native producer proof exists. Benchmark version0 metadata CAS separately.

## Measurement procedure and reporting

- Equal resources: record CPU cores/cpuset,RAM/cgroup,disk,network,worker count,cloud region,runtime versions,exact commit/SDK pin; same data/row count/auth/integrity/output consumption. Record provider TLS/cache/connection configuration; one engine at a time before concurrency.
- At least 3 warmups,10 measured repetitions each case (or >=100 for p95 and >=1000 for p99 claims), randomize comparator order, separate cold/warm; median, p95, p99 when supported by the sample size, variation, not max-only. Long transfer: TTFB/sustained throughput; distinguish server, client, end-to-end. Independent RSS and cgroup peak, not Arrow allocator alone.
- Correctness gates first: same rows/digests/object bytes/version, zero payload fetch descriptor-only, zero duplicates/missing, exact cancellation/drain. Failed correctness invalidates performance sample.
- Metrics: rows/s, useful payload MiB/s, p50/p95 latency/TTFB, requested/returned/provider amplification (denominator useful logical bytes; if zero expected payload report absolute bytes), CPU-sec/GiB, peak RSS/memory high-water, GET/pread count, cache hit/miss, blocked credit time, spill. Separate raw SDK floor, scan, end-to-end SQL, transport numbers.
- Define industry-leading as measured Pareto position under equal resources: no unbounded memory or correctness tradeoff for throughput. Compare median,p95 with uncertainty and cost; establish numeric target after initial actual baseline. Never market raw format benchmark as complete-system advantage or sparse synthetic result as real throughput.
- Artifacts: JSON/CSV per invocation, immutable workload manifest/hashes, exact plans/query IDs, structured profile GET /v1/query/profile/{queryId}/json, Native counters, OS/process metrics, error/cancel log, commit/build identities. No credentials/signed grants logged. Retain actual files/versions only as authorized.

## Reproduce the observed LOCAL range baseline

Run from the repository root on Linux with JDK 17 and Maven. The harness creates and removes its own uniquely named scratch directory, writes exactly 64 MiB of actual non-sparse data using a 1 MiB seeded block, warms both paths, and verifies the exact 512-byte response for all three samples. It requires no service, cloud account, or credentials.

```bash
mvn -pl pangrova-filesystem/pangrova-filesystem-local -am -DskipTests compile
benchmark_dir=pangrova-testing/pangrova-testing-benchmark
classes="$benchmark_dir/target/local-range-benchmark"
mkdir -p "$classes"
cp="pangrova-common/target/classes:pangrova-filesystem/pangrova-filesystem-api/target/classes:pangrova-filesystem/pangrova-filesystem-local/target/classes"
javac -cp "$cp" -d "$classes" "$benchmark_dir/scripts/java/LocalRangeAmplificationBenchmark.java"
java -cp "$classes:$cp" org.pangrova.testing.benchmark.filesystem.LocalRangeAmplificationBenchmark "$classes" > "$classes/results.csv"
cat "$classes/results.csv"
```

The CSV separates the actual provider HEAD (no useful payload), conditional range and raw positional range. Raw FileChannel is a read floor, **not** a substitute for strong provider version checks. Linux process `rchar` measures requested reads, including sampling and other small JVM overhead, not physical disk reads. Divide HEAD plus conditional range `rchar` by 512 to report useful-byte amplification. This is a small warm-cache diagnostic, not a throughput or p95 benchmark.

Actual local JDK 17 measurements:

| Sample | HEAD rchar | Conditional range rchar | HEAD ms | Range ms | Raw range rchar | Raw range ms |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 67,108,983 | 67,109,495 | 204.492 | 184.831 | 632 | 0.078 |
| 2 | 67,108,984 | 67,110,534 | 168.928 | 148.538 | 632 | 0.101 |
| 3 | 67,108,984 | 67,109,496 | 130.796 | 193.600 | 632 | 0.070 |

All ranges returned the expected bytes. Both HEAD and conditional openRange currently hash the entire object. Combined process-requested amplification is approximately 262,145x. The raw baseline is not authorized or version-validated storage and does not provide the same semantics. These three samples do not establish competitive performance.

## Choose a Python FILE seekable window

Use one bounded `FileClient.open_range` when the consumer does not seek.
For `open_seekable`, start with the 1 MiB default for small random reads or
repeated reads in one hot region. Try 4 MiB for mostly sequential reads and
compare 8 MiB only when fewer round trips are worth the extra memory and
payload. A seekable reader holds one window; each miss still uses the normal
read grant and exact-version check. This does not change the SDK defaults.

Run this opt-in benchmark on Linux or macOS with the source SDK's Python
dependencies and `openssl` available. It generates deterministic, non-sparse
32 MiB PCM WAV data in a private temporary directory and exercises real
Python SDK requests against the repository's loopback fixtures. The Worker
connection uses verified HTTPS; the loopback Coordinator fixture uses HTTP.
It needs no service credentials and runs no cloud requests.

```bash
sdk=pangrova-client/pangrova-client-python
git rev-parse HEAD
PYTHONPATH="$sdk/src:$sdk/tests" python -B "$sdk/acceptance/seekable_window_benchmark.py" \
  > seekable-window-results.jsonl
```

Use `--smoke` for one exact-byte contract case, not a performance comparison.
The full run measures four traces, four window sizes, and four balanced
repeats per combination in fresh Python processes. Each result includes raw
per-read latency, logical bytes, granted Worker ranges, response payload
bytes, and CPU/RSS observations. CPU and RSS include both loopback fixtures;
they are not separate Worker or SDK measurements. TLS framing, object-store
traffic and billing bytes are not included in response payload bytes.

| Trace | Logical bytes | Worker ranges at 1 / 2 / 4 / 8 MiB | Worker response MiB at 1 / 2 / 4 / 8 MiB |
| --- | ---: | ---: | ---: |
| Sequential | 24 MiB | 24 / 12 / 6 / 3 | 24 / 24 / 24 / 24 |
| Small random reads | 576 KiB | 36 / 36 / 29 / 26 | 36 / 72 / 116 / 208 |
| Hot-region repeats | 576 KiB | 9 / 9 / 9 / 9 | 9 / 18 / 36 / 72 |
| Seeks across WAV boundaries | 3 MiB | 26 / 16 / 8 / 4 | 26 / 32 / 32 / 32 |

These loopback counts illustrate a tradeoff, not a deployment target: the
8 MiB random window fetches 208 MiB for 576 KiB of useful bytes. Cache hits
and misses both contribute to application-read latency; don't report pooled
tails as independent deployed request percentiles.

### Deployment qualification for FILE transfer

| Evidence | What to collect before qualifying a deployment |
| --- | --- |
| 1. Transfer sizes | Freeze exact payload and version manifests; include 64 KiB, 256 KiB, 1 MiB, 16 MiB, 64 MiB and qualifying multi-GiB objects. Separate single PUT, multipart, sequential ranges and sparse reads. |
| 2. Latency and throughput | Record time to first usable byte and to verified completion (P50/P95/P99 with sample counts), plus useful MiB/s. Keep success, timeout and rejection counts separate. |
| 3. CPU, memory and copies | Record client, Worker and provider-side metrics separately where available: CPU-sec/GiB, process/cgroup peak, pinned or queued bytes, allocation, copy and I/O counters. Do not infer copies from RSS or advertise loopback process RSS as deployed Worker RSS. |
| 4. Concurrency and backpressure | Compare 1/4/16 concurrent streams inside configured budgets on at least two independent Workers. Include one slow consumer and independently authorized tenants; record fairness, queue time and returned credits. |
| 5. Failure and recovery | Use existing integration and live acceptance routes; observe interruption, retry/resume, stale grants, owner failover and multipart abort. Confirm resources drain and incomplete writes never become published objects. Do not count failed samples as throughput. |
| 6. Read/write integrity | Verify completed upload against an independent manifest and reopen the exact version with a fresh client. Verify exact offsets, bytes and EOF for every read. Keep CRC, TLS and per-part receipts enabled. |
| 7. Security and ownership | Use a dedicated test namespace and authorized principals. Preserve grant expiry, Worker origin, exact-version, tenant and owner checks. Never log credentials, signed grants or reusable URLs. |
| 8. Reproducibility | Record commit, image/SDK versions, OS/CPU/cgroup, Worker count, region, network, TLS, part/window sizes, cache observations and raw per-run data. Keep baseline/candidate balanced; repeat cold and warm separately without flushing production caches. |

The local tool covers the read-window question only. Use the existing
[live Python SDK acceptance procedure](../getting-started/clients/python-acceptance.md)
for the deployed path; run upload, failure recovery and long-duration
qualification independently. Multi-host read and write results, cloud
object-store RTT, and sustained P99 are not established by this benchmark.

## Managed LOCAL generation design and acceptance

**Design only; default strong external LOCAL reads remain unchanged.** Existing FileAccessDescriptor and ObjectLocation do not distinguish provider-managed immutable generations from externally mutable local files. Do not cache strong versions by inode, size or timestamps, or remove opened-channel hashing. A genuinely immutable managed namespace is needed to make a version-checked range O(metadata + range).

- Make managed immutable LOCAL an explicit storage authority, not a path convention or a configuration flag alone. Enforce exclusive generation ownership (private OS principal/mount/ACL without writable external aliases, or verified fs-verity where feasible). External imports stream-copy bytes into that namespace; never relabel a mutable external file.
- Reuse streaming LocalObjectDraft digest/fsync and LocalMutationLocks. Publish a new immutable generation, then atomically publish and durably fsync its pointer/receipt (opaque generation ID, physical identity, size, SHA-256, epoch). Missing or corrupt receipts fail closed. Strong ETag remains content identity; providerVersion is the unique exact generation, even for equal-content replacement.
- Under the mutation lock, verify the current logical pointer and acquire a read lease on the exact immutable generation before releasing the lock. A stale current-path precondition fails; historical reads require a separate explicitly authorized reference. Pointer replacement cannot change bytes beneath an opened immutable generation.
- Extend ArtifactStorageAuthorityContract's exact catalog/revision/root authority and ImmutableArtifactWriter's checksum-addressed receipt instead of introducing a parallel namespace. Existing create-if-absent naming is a convention, not proof of LOCAL immutability. ImmutableArtifactCache provides quota-isolated, verified process-local leases; its full-object materialization is not appropriate for large FILE range reads.
- Reuse existing durable snapshot/task read-root and COPY source admission patterns, but not their table/task-specific identities as arbitrary HTTP stream roots. Add an exact FILE read admission before exposing the provider stream in FileSpaceFileResource, bound to principal/tenant, storage generation and Worker incarnation. FileReadWatchdog cancellation and actual provider close/join produce a durable drain receipt; expiry alone does not prove drain. Hold ambiguous generations.
- Cleanup must check all independent owners (source snapshots, FILE references, publication/write intents, admitted reads) against the exact physical receipt. Logical pointer removal or cache eviction cannot authorize physical deletion.

Acceptance requires actual 64 MiB and 5 GiB objects, 512-byte ranges around the 4 GiB boundary and EOF, exact provider bytes and RSS/cgroup measurement. Test concurrent replacement, equal-content replacement, same-size external mutation with restored timestamps, crash boundaries before/after durable pointer publication, missing/corrupt receipts, cancellation, handoff and historical retention. Managed reads must preserve exact-version authority and reduce amplification; external reads keep conservative strong hashing. No production claim until these actual tests pass.

## Native result credit and Iceberg deletion-vector I/O

On Linux, with JDK 17, a C++20 compiler with UBSan, a Python environment with
`pyarrow==20.0.0` (Flight enabled), and the project's Maven artifacts installed,
run from the checkout root:

```bash
cpfile=$(mktemp)
mvn -q -pl pangrova-connector/pangrova-connector-iceberg dependency:build-classpath \
  -DincludeScope=runtime -Dmdep.outputFile="$cpfile"
python pangrova-testing/pangrova-testing-benchmark/scripts/native_result_io/run.py \
  --iceberg-classpath-file "$cpfile"
```

The first case links the production result queue, lazy batch cursor, schema
encoder and ownership tracker to Arrow C++. It verifies that an unadmitted
source is not encoded, a cancelled active preparation remains an owner until
its actual exit, more than one frame can coexist in a larger window, and an
oversized late row produces an error rather than EOF. It then exercises 16
concurrent Arrow sources under a two-frame serialized window and a slow Arrow
Flight client reading 192 ordered 256 KiB values (48 MiB) from 16-row source
batches over loopback gRPC with one-frame credit. It checks payload contents,
EOF, reservations and actual source/transport drain.

The slow-client producer's Arrow proxy pool reported an 8,389,184-byte
high-water mark in one run, including the two overlapping 4 MiB source batches;
this is not the process RSS or the serialized-credit limit. The packaged Worker
must separately verify its Velox task memory arbitration while the Driver
yields and serialization runs on the existing executor.

The second case writes **one real, non-sparse 66-blob Puffin object** with the
project's Iceberg SDK, then reads the same selected 42-byte DV by two strategies.
For a 67,116,619-byte file, the whole-object comparison requested 67,116,619 bytes
in one call; the production range helper requested 7,691 bytes in four calls.
Both matched bytes independently returned by the SDK. This isolates data-read
amplification; the SDK supplies the selected offset, and the full Worker must
also verify footer identity and bitmap CRC/cardinality. The task-level
`CompleteTaskReaderNeverRequestsTheWholeSdkContainer` test covers that route
under a grant smaller than its SDK fixture. It requires a full Native build.

Neither case measures cross-host throughput, object-store RTT, the packaged
Velox scan path, concurrent query RSS, or long-run stability. Use the full
comparison protocol above with S3 and OSS before making performance claims.
