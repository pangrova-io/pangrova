---
title: "Multimodal storage with Python"
description: "Governed Stage and Lance FILE management without model or training dependencies"
---

# Multimodal storage with Python

Pangrova manages images, documents, audio and text as governed FILE references
with normal SQL metadata. Media payloads are transferred through authorized
storage endpoints, not collected in the Coordinator response. External
processors and training frameworks can use this data without being part of
the storage engine.

## Stream a large FILE

The public FILE plane supports short-lived signed Worker grants and conditional
ranges. A caller needs the Coordinator credentials and the deployment's exact
reachable Worker FILE origins; no object-store access key or internal Worker
secret is required.

```python
import hashlib
import os
from pangrova import Client
from pangrova.files import FileClient, FileLocation, FileRangeCheckpoint

with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    files = FileClient(client, worker_origins=["https://worker.example.test:8081"],
                       ca_file=os.environ.get("PANGROVA_FILE_CA"),
                       chunk_bytes=1024 * 1024)
    location = FileLocation("stages", "lake", "media", "landing", "videos/inspection.mp4")
    version = files.stat(location)
    checkpoint = FileRangeCheckpoint.begin(version)
    digest = hashlib.sha256()
    while not checkpoint.complete:
        start, stop = checkpoint.next_window()
        position = start
        with files.open_checkpoint(checkpoint) as chunks:
            for chunk in chunks:
                digest.update(chunk)
                position += len(chunk)
        assert position == stop
        # A durable consumer commits its own processed bytes before advancing.
        checkpoint = checkpoint.advance(start, stop)
    assert checkpoint.complete
    print(digest.hexdigest())
```

`FileVersion` records the current provider version, object size and observed
entity tag. A fresh read checks that version before opening; an overwrite
rejects the old version rather than substituting newer bytes. This is not an
arbitrary historical-version retrieval API. Each checkpoint window obtains a
fresh grant for the original version. To resume after an interruption, the
application persists `checkpoint.to_dict()` after committing its own consumed
bytes, restores it using `FileRangeCheckpoint.from_dict(saved)` and opens the
remaining windows without a new stat. The example's in-memory whole-file SHA
state is not a durable checkpoint. Range responses must match the requested
offset, length and strong entity tag when available. Premature EOF, failed
preconditions, expired grants and redirects fail explicitly. No partial
transfer is retried automatically.

Windows are limited to 64 MiB; chunks are limited to 8 MiB (default 1 MiB).
The SDK does not concatenate them. Keep downstream processing bounded too. Metadata projection through SQL
does not itself read media bytes. The
bounded multipart writer described next uses the same governed FILE plane;
the small live fixture below does not qualify arbitrary large uploads.

## Governed object metadata and operations

`FileClient` also exposes bounded directory pages and object metadata,
single-request binary uploads (including empty objects, maximum 5 GiB),
explicit conditional version deletion, short-lived provider URLs and stable
role-authorized Stage links:

```python
import os
from pangrova import Client
from pangrova.files import FileClient, FileSpace

with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    files = FileClient(client, worker_origins=["https://worker.example.test:8081"],
                       ca_file=os.environ.get("PANGROVA_FILE_CA"))
    space = FileSpace("stages", "lake", "media", "landing")
    page = files.list_page(space, prefix="images", page_size=100)
    for entry in page.files:
        print(entry.location.path, entry.size, entry.provider_version)
    # Use page.next_page_token for the next explicit authorized page.
```

A listing is not a snapshot; its provider identity may be absent or only an
ETag rather than an actual current-object version. Even a nonempty listing
identity is not HEAD proof, and `entry.require_version()` rejects it. Use `metadata`
for actual object observations and `stat` before a version-conditional
operation. `delete(version)` is an explicit mutation with that expected
current version; it does not delete arbitrary historical versions. Single
`put_file(location, source, size=...)` streams generic binary octet data;
multipart supports explicit media content types. A failed or uncertain write
must be reconciled before another write.

`presign(location, read=True)` returns a redacted-repr HTTPS bearer URL
and provider expiry; anyone holding the URL can use it until expiry. The SDK
does not follow it automatically or pass Coordinator credentials to the
provider. `stage_url(location)` returns a stable link scoped to the configured
Coordinator origin and current object path; access requires authorization
again. Neither URL is an immutable historical-version receipt.

## Seekable loading of large media containers

For a consumer that uses random access (for example a ZIP64 reader), use the
same authorized FILE plane without downloading the entire object:

```python
import hashlib
import zipfile

version = files.stat(location)  # current-object version, not historical access
with files.open_seekable(version, window_bytes=256 * 1024,
                         max_read_bytes=1024 * 1024) as source:
    with zipfile.ZipFile(source) as corpus:
        for entry in corpus.infolist():
            digest = hashlib.sha256()
            with corpus.open(entry) as media:
                while chunk := media.read(64 * 1024):
                    digest.update(chunk)
            print(entry.filename, digest.hexdigest())
```

The read-only binary adapter implements seek, tell, bounded read and readinto.
It holds one aligned local window (1 MiB default, configurable up to 8 MiB).
A cache miss obtains a fresh signed grant and checks the original observed
object version with the same conditional range operation. Cache hits only
reuse previously delivered exact bytes. It never switches to a new current
version or attempts historical access. A failed cross-window read leaves its
cursor unchanged; discard an output buffer from a failed readinto. A read
that could return more than the configured per-call bound (8 MiB default),
including unbounded read/readall of a large remainder, is rejected before
allocation or network access. As with Python binary streams, `read(None)` and
`readline(None)` behave like `read()` and `readline()` under the same byte bounds.
readinto returns at most that bound, and
collecting all lines is unsupported. Consumers must also bound their own
decoded-media buffers; the adapter cannot limit allocations made by other
libraries or unbounded wrappers.

If your published manifest identifies an uncompressed member by an exact FILE
version, byte offset and length, let the decoder see only that member:

```python
import wave

with files.open_seekable(version, start=offset, stop=offset + length) as member:
    with wave.open(member, "rb") as audio:
        audio.setpos(first_frame)
        samples = audio.readframes(frame_count)  # keep decoded batches bounded
```

Here `tell() == 0` initially and `seek(0, 2) == length`. A cache miss never
requests bytes from neighboring members. The enclosing object's version and
original read authorization are still checked on every new window. Offsets
must refer to physical bytes (not offsets inside a compressed stream). A
valid byte interval alone does not prove a manifest's format or content digest.

For sequential full-object transfer, use the bounded checkpoint loop above
with one fresh grant per window. A decoder that requires a local OS file
descriptor or a whole large object in memory is not compatible with this
adapter.

The SDK's file-backed loopback test constructs a real sparse ZIP64 object
larger than 100 GiB with valid PNG, PCM WAV and UTF-8 document entries beyond
the 32-bit offset boundary. It verifies the normal Python ZIP/WAV readers,
exact returned media content and bounded network windows. This proves
random-access loading of a large logical object, not a full 100 GiB transfer,
real S3/OSS deployment, or remote decoding performance. For an independently
provisioned complete-object read, run the
[100 GiB client acceptance](python-acceptance.md#full-client-read-without-a-large-local-copy)
against an authorized exact version and independently known checksum. A
successful full-scale provider run has not yet been established.

## Upload a large file without collecting it in memory

The executable example `examples/python/stream_file.py` supports an explicit
multipart upload of a local nonempty file, an explicit content-bound resume,
and a conditional streamed download with an optional durable local checkpoint.
Its upload adapter uses the real Worker begin/part/complete/abort endpoints.
It does not issue storage credentials, invent an upload status operation, or
implicitly retry writes.

```bash
python examples/python/stream_file.py \
  --kind stages --catalog lake --schema media --space landing \
  --path videos/inspection.mp4 --worker-origin https://worker.example.test:8081 \
  upload --source /approved/inspection.mp4 --content-type video/mp4 \
  --receipt /private/new-upload-receipt.json
```

The source length is known before opening the session. The Worker offers
64 MiB parts in the current cohort; the SDK streams one part at a time using
bounded reads (1 MiB default, at most 8 MiB), and requests a fresh signed
write grant before each operation. Part count is bounded to 10,000.

Before sending any part, the example calls
`files.bind_upload_source(receipt, source, save)`. This performs one bounded
local scan, rewinds the source and persists its SHA-256 and one digest per
part alongside the original upload token. Each subsequent PUT checks the
digest of the actual bytes it streams before acknowledging that part.
The manifest is a client-side source commitment, not an independently
verified provider content digest. The new session is unbound only before the
local source scan; a source commitment is mandatory before any part request.
Preserve the exact bound receipt and each acknowledged part digest unchanged.
One application owns the session and serializes its mutations; the local receipt
is not a cross-process concurrency lock or a server status endpoint.

An explicitly interrupted upload may resume from its last acknowledged part
if the original server session is still available and no part or completion
has an uncertain outcome:

```bash
python examples/python/stream_file.py \
  --kind stages --catalog lake --schema media --space landing \
  --path videos/inspection.mp4 --worker-origin https://worker.example.test:8081 \
  resume-upload --source /approved/inspection.mp4 --receipt /private/new-upload-receipt.json
```

The example restores the original manifest and seeks to the acknowledged
offset. It never replaces the source commitment or retransmits acknowledged
parts. It verifies each remaining part against the original digest, so a
same-length replacement or mutation cannot be acknowledged as original
content. This does not re-read already verified, acknowledged parts.

The receipt captures acknowledged parts and records intent before every part
and completion request. The caller saves it atomically through the provided
callback. If a part's response is ambiguous or streamed bytes differ from
the bound digest, the receipt remains marked uncertain and the adapter
blocks accidental repeat/complete. The caller may
explicitly abort a pre-completion session. If completion was attempted but
the response is uncertain, both repeat completion and abort are blocked:
reconcile operator/provider evidence instead. The existing Worker protocol
does not expose a durable upload status/list-parts operation; a local receipt
does not establish provider- or Worker-restart recovery. A successful response is an exact
provider version receipt, which the caller may verify using conditional read.

## Resume a bounded file download

External consumers that need a local complete object can use the same
`stream_file.py` example with a dedicated, private POSIX directory. The
directory must not exist for a fresh download. The parent directory must
already exist and have enough capacity for the object.

```bash
python examples/python/stream_file.py \
  --kind stages --catalog lake --schema media --space landing \
  --path videos/inspection.mp4 --worker-origin https://worker.example.test:8081 \
  download-checkpointed --directory /private/inspection-download \
  --window-bytes 67108864
```

The example observes the current provider version once, then uses fresh
grants for bounded, version-conditional reads. Its SDK transfer chunks are
1 MiB by default, with no full-object in-memory accumulation. The local
`payload.part` file is flushed and fsynced before the corresponding
`checkpoint.json` cursor is atomically replaced. The published `payload`
file appears by atomic rename only after the exact object has been received.
No provider credentials, URLs, or access tokens are saved in the checkpoint.

After interruption, use the same deployment, location, and directory:

```bash
python examples/python/stream_file.py \
  --kind stages --catalog lake --schema media --space landing \
  --path videos/inspection.mp4 --worker-origin https://worker.example.test:8081 \
  resume-download --directory /private/inspection-download \
  --window-bytes 67108864
```

Only the dedicated unfinished payload's unacknowledged tail is discarded;
confirmed windows are not fetched again. A local prefix shorter than its
checkpoint needs operator reconciliation. The example does not observe a
new version silently on restart, claim historical object retention, or turn
an ETag into a content hash. An already completed, published local payload
needs no new network read. Use only one active writer with protected local
state; arbitrary modifications or local disk corruption are outside this
example's recovery contract. For a downstream application transaction, the
consumer must bind its resulting state and the cursor under its own durable
protocol.

The same `consume_file` loop can deliver chunks directly to an external
decoder or streaming sink instead of the local download path. Its optional
commit callback sees a candidate checkpoint only after a full conditional
window has been consumed. Media decode, tensor transforms and training
remain outside the SDK and the engine.

## Run a complete FILE-plane corpus example

Install the base Python SDK; no Arrow, model, training or image-processing
dependency is needed for this example. Place your approved nonempty local
files in a source directory. Select exactly the files and MIME types to upload
in a local JSON manifest (at most 4096 entries and 1 MiB of manifest metadata):

```json
[
  {"path": "images/inspection.png", "mimeType": "image/png"},
  {"path": "documents/report.pdf", "mimeType": "application/pdf"},
  {"path": "audio/sample.wav", "mimeType": "audio/wav"},
  {"path": "text/description.txt", "mimeType": "text/plain"}
]
```

The Stage must already exist, with authorized write/read/list access and
reachable signed Worker FILE origins. Use a **new isolated prefix**, private
receipt directory and new report path:

```bash
python examples/python/multimodal_corpus.py \
  --catalog lake --schema media --stage landing \
  --prefix corpus-new-unique-id --source-dir /approved/media \
  --manifest /approved/corpus.json --receipt-dir /private/corpus-receipts \
  --report /private/corpus-report.json \
  --worker-origin https://worker.example.test:8081
```

This is a bounded application-side storage workflow, not a batch upload service.
For each file it uses the same content-bound multipart upload and caller-owned
receipt as `stream_file.py`, verifies the acknowledged provider version and MIME
through HEAD, streams the exact current object to recompute SHA-256, and saves
only metadata in the report. It uses bounded standard-library PCM WAV decoding
and incremental UTF-8 reading; PNG dimensions and PDF header/trailer are
inspected with the seekable reader (not full image/PDF decoding). Other explicit
MIME types receive checksum-only verification. A bounded paginated listing
checks the isolated corpus paths and sizes; listings do not grant version access.

The report records the Stage as separate catalog, schema and space names,
the prefix, object path, observed provider version, explicit nullable immutable
version ID from that same HEAD, size, ETag, MIME and client-verified checksum,
with no signed grant or upload token. A conditional current provider version
is not necessarily an immutable version ID. Keep the report and separate upload
receipts private. On failure, do not
automatically retry or replace a prior upload; use the exact receipt and
`stream_file.py resume-upload` only for known acknowledged progress. The
prefix pre-check is not atomic create-if-absent. These are individually
observed current objects, not a transaction or globally immutable corpus.

Reopen the same report from a new process into a new directory under a
private single-writer parent, for example before decoding a corpus into a
training format:

```bash
python examples/python/multimodal_corpus.py \
  --catalog lake --schema media --stage landing \
  --prefix corpus-new-unique-id --report /private/corpus-report.json \
  --worker-origin https://worker.example.test:8081 \
  --restore-to /private/corpus-replayed
```

The restore validates the full member list before any Worker request. Each
object uses the saved version and ETag with fresh authorization. The target
directory appears only after every member passes its byte count and checksum;
an overwritten object fails without re-resolving the latest version. Treat
the restored files as an input to independent format-specific tooling; this
command does not create a Dataset or imply historical media retention.

The repository test executes this exact example against a local TLS,
file-backed FILE protocol fixture with real PNG, PDF, WAV and UTF-8 media,
multipart receipts, conditional range reads, paginated listing and replay
from fresh client processes after upload. That test
does not qualify a deployed S3/OSS backend or a managed import. The following
managed Stage import and SQL steps require the independently deployed cluster
and Arrow extra, and the existing strict live acceptance gate remains separate.

## Replay training corpus cases

The case CLI builds a tiny authorized synthetic input and checks domain semantics
independently of the stored checksum. Run each case under a fresh Stage prefix
and a separate local directory. Use Python's standard library for text and
audio, and install Pillow in the external application for image/text. For OCR use
Pillow 10.1 or newer, Poppler and Tesseract with English language data.
For video, install FFmpeg with its built-in MPEG-4 encoder. Install tifffile
and NumPy for satellite, and pydicom 3 and NumPy for DICOM. The synthetic
fixtures do not require or qualify MVTec AD, EuroSAT or clinical data. All
12 existing synthetic recipes remain compatibility regressions; the real-source
industry acceptance scope is 11 cases, as defined below.
For `ros2-mcap`, use the external `mcap-ros2-support` package. The driving
cases use Pillow and, for KITTI matrix projection, NumPy. They are generated
locally and do not assert real-dataset licensing or data coverage. The LeRobot
example uses `lerobot[dataset]==0.7.1`, compatible PyArrow, CPU Torch, NumPy and
PyAV. It is a passive data example, does not command robots and can run with
`HF_HUB_OFFLINE=1`. Keep both its metadata and data shards together.

| Case | Fixture | Independent replay check |
| --- | --- | --- |
| `text` | Two source manuals and one grounded instruction/answer dialogue | Source ID, role order and answer provenance |
| `image-text` | JPEG, product-caption table and visual dialogue | Caption/image join, decoded RGB shape and color, visual prompt and response |
| `audio` | One-second 16 kHz mono PCM signal and an interval manifest | PCM format, exact sample count, known signal sample, half-open duration |
| `ocr` | Raster PDF, OCR text and page mapping | Exact first-page citation, decoded raster digest and known text |
| `video` | Four-second 10 fps synthetic MP4 and a 1–3 s window | 40 source frames; the 20 selected frames equal an independently indexed frame-hash slice |
| `defect` | Synthetic defect PNG and a binary mask | Matched image/mask geometry and all 15 marked pixels |
| `satellite` | Four-band uint16 GeoTIFF fixture | Band order, pixel values, scale/tie point and WGS 84 CRS |
| `dicom` | Synthetic DICOM secondary capture | Explicit VR Little Endian, untouched pixel digest, decoded 16-bit values and no patient identifiers |
| `ros2-mcap` | ROS 2 MCAP with RGB/depth images and joint state CDR | Nine decoded records, all required topic/tick pairs, distinct native event/publish/log clocks |
| `kitti` | Three synthetic KITTI-raw-shaped frames with original calibration and binary XYZI | Left-camera projection matches three known pixel locations; rejects all three behind-camera points |
| `nuscenes` | One synthetic nuScenes-shaped camera/LiDAR keyframe | Linked sample-data, pose and label tokens, exact 2.5 ms offset and known global annotation |
| `lerobot` | Full external LeRobot v3 dataset exported from explicit Arrow RGB-D observations | Official LeRobot reader reopens two episodes, six ticks and 12 independent lossless camera/depth views, starting at the episode boundary |

The audio case is a synthetic tone, not a speech-recognition accuracy test.
The OCR citation test does not claim RAG retrieval accuracy. Reuse the same
Poppler version when comparing raster digests. The video test selects a
known constant-frame-rate fixture, not arbitrary media timestamp layouts.
No training, model inference or rendering is executed on the storage cluster.

```bash
CASE=text  # or image-text, audio, ocr, video, defect, satellite, dicom, ros2-mcap, kitti, nuscenes, lerobot
PREFIX="${CASE}-$(python -c 'import uuid; print(uuid.uuid4().hex)')"
python examples/python/multimodal_training_cases.py prepare "$CASE" \
  --directory "$CASE-input" --manifest "$CASE-manifest.json"
python examples/python/multimodal_corpus.py \
  --catalog lake --schema media --stage landing --prefix "$PREFIX" \
  --source-dir "$CASE-input" --manifest "$CASE-manifest.json" \
  --receipt-dir "$CASE-receipts" --report "$CASE-report.json" --worker-origin "$WORKER"
python examples/python/multimodal_corpus.py \
  --catalog lake --schema media --stage landing --prefix "$PREFIX" \
  --report "$CASE-report.json" --restore-to "$CASE-restored" --worker-origin "$WORKER"
python examples/python/multimodal_training_cases.py verify "$CASE" --directory "$CASE-restored"
```

Set `WORKER` to an authorized Worker FILE origin and use the same
deployment environment and exact Stage identity for both commands. To
verify replay from a fresh client, choose a second new restore directory and
run the restore and case verifier again. To publish an index or materialized
Dataset, use the deployed SQL and Flight procedure below; the loopback case
tests prove FILE transport and local semantics, not that production step.

### Opt-in: reopen real support manuals and a cited training dialogue

The [Apache Iceberg maintenance and reliability manuals at revision
`30b38843`](https://github.com/apache/iceberg/tree/30b38843d4daa4f4dbf5bb76c4a645c53bd8f22d/docs/docs)
are Apache-2.0 documentation. Obtain the two original Markdown files separately;
the SDK and CI do not fetch or bundle them.

```bash
mkdir iceberg-originals
BASE=https://raw.githubusercontent.com/apache/iceberg/30b38843d4daa4f4dbf5bb76c4a645c53bd8f22d/docs/docs
for file in maintenance.md reliability.md; do
  curl --fail --location --max-filesize 20000 --output "iceberg-originals/$file" "$BASE/$file"
done
python examples/python/multimodal_iceberg_manuals.py prepare --source iceberg-originals \
  --directory manuals-input --manifest manuals-files.json
```

Use the same two `multimodal_corpus.py` commands above with a fresh prefix,
`--source-dir manuals-input --manifest manuals-files.json` for upload, and
`--restore-to manuals-restored` from a new process. Then run:

```bash
python examples/python/multimodal_iceberg_manuals.py verify --directory manuals-restored
```

Verification checks both raw Markdown hashes and regenerates the reference
dialogue and citations from exact half-open UTF-8 byte ranges. Both documents
and their dialogue share one training split group. The example does not use
the documents as a held-out evaluation set or claim retrieval/model quality.

### Opt-in: restore a real LibriSpeech utterance for NeMo

This example uses one recording from [LibriSpeech dev-clean](https://www.openslr.org/12)
by Vassil Panayotov et al., recorded by LibriVox volunteers and distributed under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The
[Qwen-Audio tutorial copy, pinned by commit](https://github.com/QwenLM/Qwen-Audio/blob/e81cc2655f744db96f1df46fde39467c5913fb9f/assets/audio/1272-128104-0000.flac)
is 120,041 bytes. Download separately, install FFmpeg, and set `WORKER` to the
authorized FILE origin as above. The SDK and CI do not fetch or bundle the recording.

```bash
curl --fail --location --max-filesize 1048576 --output 1272-128104-0000.flac \
  https://raw.githubusercontent.com/QwenLM/Qwen-Audio/e81cc2655f744db96f1df46fde39467c5913fb9f/assets/audio/1272-128104-0000.flac
PREFIX="librispeech-$(python -c 'import uuid; print(uuid.uuid4().hex)')"
python examples/python/multimodal_librispeech.py prepare --source 1272-128104-0000.flac \
  --directory speech-input --manifest speech-files.json
python examples/python/multimodal_corpus.py \
  --catalog lake --schema media --stage landing --prefix "$PREFIX" --worker-origin "$WORKER" \
  --source-dir speech-input --manifest speech-files.json --receipt-dir speech-receipts --report speech-report.json
python examples/python/multimodal_corpus.py \
  --catalog lake --schema media --stage landing --prefix "$PREFIX" --worker-origin "$WORKER" \
  --report speech-report.json --restore-to speech-restored
python examples/python/multimodal_librispeech.py verify --directory speech-restored --nemo-manifest nemo-dev.jsonl
```

The restored FLAC is checked against the frozen source digest and decoded again;
WAV must contain all 93,680 original mono 16 kHz frames, without resampling.
The source transcript, dev split, speaker/chapter grouping and derivation stay in
the relative-path corpus metadata. The
[NeMo manifest](https://docs.nvidia.com/nemo-framework/user-guide/latest/nemotoolkit/asr/datasets.html)
is generated locally only after verifying those facts; it contains the new
absolute local WAV path and duration from the sample count. This is a development
utterance, not a training split. It does not run ASR or measure model accuracy.

### Reopen a published image-caption and visual dialogue pair

Use the [pinned scikit-image XDF JPEG](https://github.com/scikit-image/scikit-image/blob/ee0a7a3ebd9ac8c2602f40e55bc015a3c8a81ae8/src/skimage/data/hubble_deep_field.jpg).
The [original NASA/ESA image record](https://science.nasa.gov/asset/hubble/hubble-extreme-deep-field-xdf/)
identifies the field and supplies the source credit. This example preserves the
527,940-byte scikit-image distribution, not raw telescope observations or an
assumed byte-identical copy of every NASA download. The source's public-domain
attribution is in [scikit-image data notes](https://github.com/scikit-image/scikit-image/blob/ee0a7a3ebd9ac8c2602f40e55bc015a3c8a81ae8/src/skimage/data/_fetchers.py).

```bash
curl --fail --location --max-filesize 527940 --output hubble_deep_field.jpg \
  https://raw.githubusercontent.com/scikit-image/scikit-image/ee0a7a3ebd9ac8c2602f40e55bc015a3c8a81ae8/src/skimage/data/hubble_deep_field.jpg
python examples/python/multimodal_hubble_pair.py prepare --source hubble_deep_field.jpg \
  --directory xdf-input --manifest xdf-files.json
```

Use the [versioned FILE corpus workflow](#run-a-complete-file-plane-corpus-example)
with a fresh prefix, then restore into an empty `xdf-restored` directory. With the
same Pillow build, verify the JPEG, decoded RGB pixels, relative path, caption, and dialogue:

```bash
python examples/python/multimodal_hubble_pair.py verify --directory xdf-restored
```

The caption and human-authored example dialogue are paraphrases of publisher
metadata, not generated predictions or model accuracy measurements. CI does not
download or republish the image.

### Verify an actual published OCR scan

The [OCRmyPDF scan fixture](https://github.com/ocrmypdf/OCRmyPDF/blob/aa861978b181dcb65ad4224efe024f132c6dacec/tests/resources/c03-29.pdf)
wraps a real digitized page of [Adventures of Huckleberry Finn](https://www.gutenberg.org/ebooks/76).
The upstream [asset-specific license](https://github.com/ocrmypdf/OCRmyPDF/blob/aa861978b181dcb65ad4224efe024f132c6dacec/REUSE.toml)
marks this fixture public domain. The exact 167,938-byte PDF has one raster page and no
selectable original text. Preserve the upstream PDF unchanged; do not replace it with a
retyped PDF or generate a new scan from HTML.

```bash
curl --fail --location --max-filesize 167938 --output c03-29.pdf \
  https://raw.githubusercontent.com/ocrmypdf/OCRmyPDF/aa861978b181dcb65ad4224efe024f132c6dacec/tests/resources/c03-29.pdf
python examples/python/multimodal_published_scan.py prepare --source c03-29.pdf \
  --directory scan-input --manifest scan-files.json
```

Use the [versioned FILE corpus workflow](#run-a-complete-file-plane-corpus-example) with `scan-input` as the source,
`scan-files.json` as the manifest, and a fresh prefix. Restore the output into a new
`scan-restored` directory, then verify the unchanged PDF and its citation:

```bash
python examples/python/multimodal_published_scan.py verify --directory scan-restored
```

Run both commands with the same Poppler, Tesseract, and English language data versions.
The example rerenders page 1 at 144 DPI, checks a source-anchored two-word citation and
its in-page pixel rectangles, and compares the restored canonical citation with the
recomputed evidence. It does not claim whole-document OCR accuracy or support for
all scanning workflows. CI does not download the upstream PDF.

### Opt-in: reopen a real 60-frame MP4 window

The original [MDN flower clip](https://github.com/mdn/shared-assets/blob/bce59dcddb61940e27bb690b1298b1b311a4a7cf/videos/flower.mp4)
matches the identical blob in the [original MDN CC0 video collection](https://github.com/mdn/interactive-examples/tree/d219a246408cff9a4b15a766acb3d8746cde341d/live-examples/media/cc0-videos).
Obtain the source separately and install FFmpeg and FFprobe. There is no media download in the SDK or CI.

```bash
curl --fail --location --max-filesize 1200000 --output flower.mp4 \
  https://raw.githubusercontent.com/mdn/shared-assets/bce59dcddb61940e27bb690b1298b1b311a4a7cf/videos/flower.mp4
python examples/python/multimodal_mdn_video.py prepare --source flower.mp4 \
  --directory video-input --manifest video-files.json
```

Use the same two `multimodal_corpus.py` commands above with a new Stage prefix,
`--source-dir video-input --manifest video-files.json`, then
`--restore-to video-restored` in a fresh process. Run:

```bash
python examples/python/multimodal_mdn_video.py verify --directory video-restored
```

The verifier checks the unchanged MP4 container and its H.264 stream with 150 ordered
presentation timestamps. It selects `[30030, 90090)` at time base `1/30000`
and compares the 60 independently decoded window frames by hash against the
full original decode. The case publishes a clip reference, not a re-encoded
video, a general variable-frame-rate claim, or an action model evaluation.

### Opt-in: qualify an exact bounded real ROS 2 source window

The [Team SOBITS publisher](https://huggingface.co/datasets/team-sobits/sobit_home_real-pnp_tea_trash-104ep_raw)
releases native robot captures under Apache-2.0. The qualifier fixes one source
revision, object size, and publisher-declared LFS digest. It does not download
the entire 4.34 GB source. Access requires an approved network; no upstream
data are downloaded by CI.

```bash
python examples/python/qualify_ros2_mcap.py --inspect-summary
# Set START_NS and END_NS explicitly inside the observed summary time extent.
python examples/python/qualify_ros2_mcap.py --start-ns "$START_NS" --end-ns "$END_NS" \
  --output-directory /private/ros2-source
```

The summary-only result chooses no sample. Selection allows at most a 500 ms
source log-time window; the utility requires exact HTTP 206 responses, matching
content ranges, bounded bytes, a valid summary and individual chunk CRCs,
original RGB and metric-depth CDR with joint telemetry, and alignment on the
original ROS header clock. Its two outputs are a derived bounded MCAP
selection and the acquisition observations, not the original complete bag.
Source range hashes, declared upstream LFS digest (not recomputed), derived
file digest, CDR, schemas and original timestamps are distinct evidence.

Prepare a separate manifest containing only
`[{"path":"capture.mcap","mimeType":"application/x-mcap"},{"path":"capture.json","mimeType":"application/json"}]`.
Use the same governed `multimodal_corpus.py` upload command above with the new
source directory and isolated Stage prefix. Preserve the pre-upload
`capture.json` in that private source directory. Reopen twice from the same
acknowledged report in separate fresh installed SDK/TLS processes using
`--restore-to /private/restore-A` and `--restore-to /private/restore-B`.
Verify each restored object and its original observation contract:

```bash
python examples/python/qualify_ros2_mcap.py --verify-directory /private/restore-A \
  --expected-report /private/ros2-source/capture.json
python examples/python/qualify_ros2_mcap.py --verify-directory /private/restore-B \
  --expected-report /private/ros2-source/capture.json
```

Keep publisher attribution and license notice. The real source is still
unqualified until access, exact decoded observations and both independent
governed restores pass. The synthetic loopback and TLS tests exercise the
same bounded validation and restore shape, not the upstream source, whole
episode integrity, camera geometric calibration, physical clock
synchronization, full-packet replay or model quality.

### Real DICOM and restricted corpus prerequisites

For an actual nonhuman CT phantom, the
[CC-RADIOMICS-PHANTOM-3 collection](https://www.cancerimagingarchive.net/collection/cc-radiomics-phantom-3/)
is a candidate, not an accepted sample. Use the official
[IDC query interface](https://github.com/ImagingDataCommons/IDC-Docs/blob/prod/api/querying-with-sql.md)
to inspect `GET /v3/version`, `GET /v3/tables/index` and the exact collection
metadata before making a bounded read-only `POST /v3/sql` query. Select only
technical fields: collection, modality, series storage URL, series technical
UID, source DOI, license and size. Cross-check the
[series-level license](https://github.com/ImagingDataCommons/IDC-Docs/blob/prod/data/licensing.md)
and original publisher. The storage bucket is not a license declaration.
Never request clinical or identity fields. A bounded anonymous listing of the
verified series prefix (maximum four objects) can identify a small object;
no object download is permitted until the publisher evidence and existing
strict nonhuman/no-identity admission gate are satisfied. Keep nonempty,
nested, private, and burned-in identifying data out; do not allow dummy
identifiers as an exception. Do not weaken the existing gate.

Another candidate is the physical CEORA/SATI phantom collection published
by the [University of Groningen](https://research.rug.nl/en/datasets/phantom-dicoms/)
at DOI 10.6084/m9.figshare.7435532.v1 under CC BY 4.0. Collection metadata
and an openly granted license are not proof that any particular original
object satisfies the independent nonhuman/privacy admission checks.

The real-phantom qualifier admits only original classic single-instance,
uncompressed Explicit VR Little Endian CT objects with strictly **zero-length**
standard Type 2 identity fields under
[DICOM PS3.3](https://dicom.nema.org/medical/dicom/current/output/chtml/part03/sect_C.7.html)
and [PS3.5](https://dicom.nema.org/medical/dicom/2023c/output/chtml/part05/sect_7.4.3.html).
Study Date/Time, Referring Physician, Study ID and Accession Number are
also Type 2 under [C.7.2](https://dicom.nema.org/medical/dicom/current/output/chtml/part03/sect_C.7.2.html).
A nonempty dummy, padded identifier, nested sequence, private tag, overlay,
unknown/nontechnical element, nonzero preamble or embedded unused pixel bit
plane is rejected. This narrowly supports valid original zero-length fields
without changing the older synthetic case or relaxing privacy admission.
Do not delete tags, rewrite original pixels or substitute generated or
de-identified patient data to pass this gate.

The source publisher must establish that the particular original object is
a lawful nonhuman physical phantom, its original release/citation and data
license, and a separate de-identification statement. Independently review
the full original decoded pixels for burned-in identity content. The original
object must also explicitly declare PatientIdentityRemoved=YES and
BurnedInAnnotation=NO. The qualifier checks structure before decoding
values; a narrow technical allowlist and explicit VR/length checks reject
unknown fields and technical text outside the allowed values. These checks
are deliberately conservative, not a complete DICOM IOD validator or an
automatic patient anonymization tool.

Prepare the capture JSON with exact technical keys `publisher_url`,
`object_url` (original source object without temporary credentials),
`source_version` (immutable DOI/revision), `license_url`,
`nonhuman_evidence_url`, `deidentification_evidence_url`,
`original_sha256` of the unchanged DICOM bytes, and `review_sha256` of an
independently acquired private review JSON. That separate review JSON uses
`source_sha256`, `pixels_sha256` of the unmodified original raw pixel data,
`nonhuman_only` true, `method` `independent-visual-review`, and
`outcome` `no-personal-data-confirmed`. These are records of independently
completed source and privacy review, not records generated by the qualifier
itself. They must not contain patient data, reviewer personal information or
credentials. A local digest check does not authenticate the publisher's
permission or prove the independence of a review.

```bash
python examples/python/qualify_dicom_phantom.py prepare \
  --source /path/to/authorized-original.dcm --capture-manifest /path/to/observed-capture.json \
  --independent-review /path/to/approved-review.json --directory dicom-input \
  --report dicom-expected.json --manifest dicom-files.json
```

Upload `dicom-input` with the original FILE corpus workflow, explicitly
supplying `dicom-files.json`, then restore into two fresh directories.
Independently reopen each using the saved pre-upload CT evidence:

```bash
python examples/python/qualify_dicom_phantom.py verify --directory dicom-first \
  --expected-report dicom-expected.json
python examples/python/qualify_dicom_phantom.py verify --directory dicom-second \
  --expected-report dicom-expected.json
```

Verify exact raw bytes, signed/unsigned 16-bit independent pixel decoding
and raw pixel SHA-256, orientation, spacing, position, thickness,
rescale parameters and hashed technical series/instance identity. Reject
unknown or unsafe objects rather than editing them. The generated CT-format
fixture establishes this local semantic and FILE compatibility only.
Actual source acquisition, independent privacy review and production
acceptance remain separate evidence requirements.

### Required industry cases and source eligibility

The initial scope required 11 real-source cases. Seven had qualified at the
scope revision (text/SFT, image/text, OCR, audio, video, LeRobot and EuroSAT);
the subsequent independently acquired and twice restored VisA PCB3 brought
historical local evidence to 8/11, with formal production acceptance 0/11.
Three cases (C07 ROS 2/MCAP, C08 full multi-sensor driving and C12 physical
CT DICOM) were explicitly excluded from the current mandatory real-source
set after bounded source and eligibility attempts; they did not pass.
The current mandatory original-source set is C01–C06, C10 and C11 (eight
cases): local actual-source evidence 8/8, formal production acceptance 0/8.
All 12 synthetic compatibility recipes and their original strict contracts
remain unchanged, including separate KITTI and nuScenes tests.

#### Reproduce an original-source case with the existing SDK

The opt-in runner only accepts the eight current IDs and separately acquired
original source paths. It never fetches originals, relaxes a qualifier or
republishes an existing Stage prefix. Cases C01–C05, C10 and C11 execute their
source-specific prepare/verify commands, upload through the original public FILE
SDK into a fresh isolated prefix, and restore twice in separate processes.
Both restored rosters must match the independently hashed prepared members,
the original FILE receipt and the original semantic verification result.
Only then is a private `real-case-evidence.json` written. Keep the work
directory private, including its receipt files; no original artifacts belong
in the Apache-licensed repository. The FILE result does not authenticate a
source-acquisition claim, prove a native retained read or certify production.

| ID | Already acquired original input | Original qualifier |
| --- | --- | --- |
| C01 | Directory `iceberg-originals` | `multimodal_iceberg_manuals.py` |
| C02 | `hubble_deep_field.jpg` | `multimodal_hubble_pair.py` |
| C03 | `c03-29.pdf` | `multimodal_published_scan.py` |
| C04 | `1272-128104-0000.flac` | `multimodal_librispeech.py` |
| C05 | `flower.mp4` | `multimodal_mdn_video.py` |
| C06 | Seven pinned SO-101 original files | `lerobot_real_so101.py` (independent local TLS, not Stage) |
| C10 | Original PCB3 member root, pinned split and acquisition capture | `qualify_visa.py` |
| C11 | Directory `eurosat-source` containing the two pinned TIFFs | `multimodal_eurosat.py` |

For C01–C05 and C11, use the exact source paths and dependency instructions
in the individual sections. For example:

```bash
CASE=C01
SOURCE=/path/to/iceberg-originals
python examples/python/multimodal_real_case_replay.py --case "$CASE" \
  --source "$SOURCE" --work-dir "$CASE-evidence" \
  --catalog lake --schema media --stage landing --worker-origin "$WORKER"
```

For C10 use the exact PCB3 input and original capture/split:

```bash
python examples/python/multimodal_real_case_replay.py --case C10 \
  --source /path/to/authorized-originals --official-split /path/to/1cls.csv \
  --capture-manifest /path/to/observed-capture.json --work-dir C10-evidence \
  --catalog lake --schema media --stage landing --worker-origin "$WORKER"
```

The original SO-101 path needs the installed SDK, LeRobot 0.7.1 and its seven
pinned source files. It separately runs the existing independent local TLS
qualification (six telemetry rows, 12 decoded RGB hashes and four packet
windows), not a Stage upload or deployed-server claim:

```bash
python examples/python/multimodal_real_case_replay.py --case C06 \
  --source /path/to/so101-files --work-dir C06-evidence
```

Use a new private work directory on each invocation. An interrupted operation
does not write a success report and is not automatically retried or cleaned
up remotely. Review the original upload receipts before restarting under a
new prefix. Formal Native/Flight, retention, HA and production qualification
remain independent. Running one case never qualifies the other seven.

Reasons for excluding the three original-source targets, not for relaxing
the underlying capability or format requirements:

- C07: The original NVIDIA R2B v1 source contains all four required
  channels, but both relevant original chunks for the bounded 100 ms
  common window have a zero header CRC. The exact-chunk checksum
  requirement rejects them; no ROS 2 qualification was claimed.
- C08: The full FZI-AURA source requires eligible access and terms.
  A lawful real Boreas same-recording single-camera/LiDAR calibration
  control was independently restored twice through FILE/TLS (five exact
  objects in each restore): 97,669 positive-depth projected points,
  41,833 in frame and 9.377 ms association skew. It lacks the full
  independently qualified multiple-camera, ego-pose, label and source
  split contract, so is partial evidence only, not C08 qualification.
- C12: The actual physical CC-Radiomics-Phantom TCIA ZIP (22.68 MiB,
  123 members) was refused by the original strict technical-text check
  before pixel decode; the repeat archive differed. A prior Philips
  source also failed the privacy admission. Do not relax the original
  technical-metadata or privacy contract, or admit human data.

Restore an excluded real-source target only after a lawful equivalent
source completes its original strict semantic and independent readback
requirements. Track the real-source evidence independently from the format,
engine, and formal production gates.

- Driving combines the former KITTI and nuScenes real-source requirements:
  verify at least two calibrated cameras, LiDAR, source timestamps,
  ego pose/calibration and labelled sample membership from one lawful real
  recording; check projection/coordinate transforms and exclusions for
  incompatible/behind-camera points, retain original drive-level split and
  independently reopen bytes. An eligible candidate is the
  [A2D2 publisher](https://a2d2-dataset.github.io/) and its
  [registered per-file archive](https://registry.opendata.aws/aev-a2d2/):
  six cameras and five LiDAR units, synchronized/registered, publisher-described
  face/plate blurring, CC BY-ND 4.0. Use only exact original individual files,
  reference the publisher CHECKSUMS.txt, keep derived validation private and
  do not distribute adaptations under the repository's Apache license.
  A2D2's three published continuous sequences are unlabelled; do not join
  labels from other recordings or synthesize ego poses. It is a partial
  sensor-projection control unless a lawful same-source full evidence set is
  independently established.
  [FZI-AURA v1.0.2](https://huggingface.co/datasets/fzi-forschungszentrum-informatik/FZI-AURA/tree/c6a70da075f525f542c3f07a13981addb7410b39)
  is the preferred full-case candidate: the publisher permits commercial use
  under CC BY-SA 4.0, describes privacy preprocessing in its
  [official release announcement](https://www.fzi.de/en/2026/09/14/simply-better-data/),
  and supplies eight calibrated cameras, LiDAR, same-scene time-indexed ego
  poses and 3D/semantic annotations. Keep original and derived media out of
  the Apache-licensed repository; attribution and any shared adaptations
  remain subject to the publisher's terms.
  [PandaSet](https://github.com/scaleapi/pandaset-devkit) is another candidate
  only after object provenance, data terms and privacy are confirmed.
  [ZOD](https://zod.zenseact.com/) has a commercial-use BY-SA license and
  publisher-described anonymization, but its access terms and the selected
  recording must support every required sensor before it can qualify.
- Visual inspection requires a real normal training image, a real defect test
  image, and its original matched pixel mask. Preserve the original
  [VisA publisher's](https://github.com/amazon-science/spot-diff) split and
  unique object/sample paths. The source dataset is explicitly CC BY 4.0
  in the [AWS registry](https://registry.opendata.aws/visa/). Verify source
  archive identity, the image/mask association and shape, independent decoded
  pixels, a nonempty anomaly mask and train/test separation; a missing test
  mask or training exposure of the test pair is a failure. Select original
  source members, do not infer mask annotations from pixels and do not
  publish media or mask adaptations into the Apache-licensed repository.

For a lawfully acquired FZI-AURA scene, use the publisher's exact
[SDK 1.0.2](https://pypi.org/project/fzi-aura/1.0.2/), the original published
`dataset.json`, split membership files and the selected scene's original
metadata, sample index, calibration, ego pose Parquet, 3D annotations,
semantic class metadata, one motion-compensated binary PCD and its
point-indexed semantic label file, and two distinct synchronized camera
JPEGs. Use one actual positive annotation keyframe and the exact timestamp
and camera/LiDAR IDs listed in that scene. The source
[coordinate contract](https://github.com/fzi-forschungszentrum-informatik/fzi-aura-sdk/blob/3cf8e15345eddf47abd99da9909fd68946ccee42/docs/coordinate-systems.md)
defines sensor-to-base and base-to-odom transforms. Preserve original
integer timestamps; the local pilot imposes a maximum 100 ms association
skew and requires projected in-frame points in both cameras. Do not
manufacture an ego pose, use a dummy calibration, or import labels from
another recording.

The official downloader requires acceptance of dataset terms and a
publisher-authenticated download. It distributes data in large scene blocks;
the compressed LiDAR tar.xz archives do not permit arbitrary direct
per-member HTTP range reads. Use a separately approved existing partial
dataset root or authorized source-acquisition environment with sufficient
space. Do not fetch the full release for this sample. The local qualifier
does not fetch data or accept terms.

Capture independent original source provenance before qualification. The
capture JSON has fields `publisher` (the dataset URL without tree suffix),
`revision` (the fixed full commit above), `license`
(`https://creativecommons.org/licenses/by-sa/4.0/`), `members` (map of
exact root-relative original source paths to original SHA-256),
`archive_receipts` (map of exact original published release object paths to
`{"sha256": "<independently verified object SHA-256>", "bytes": <size>}`),
and `member_sources` (map of each selected member path to its originating
release object path). The receipt records a separate approved acquisition;
it is not a self-authenticating source grant. The verifier rejects wrong
split or sensor-layer association, changed source digests, incompatible
timestamp, pose/metadata/Parquet mismatch, label count/class mismatch,
invalid calibration, absent projected overlap and missing 3D annotation.

```bash
python -m pip install 'fzi-aura==1.0.2'
python examples/python/qualify_fzi_aura.py prepare \
  --source-root /path/to/authorized-originals --capture-manifest /path/to/observed-capture.json \
  --scene ORIGINAL_SCENE_ID --timestamp-ns ORIGINAL_TIMESTAMP_NS \
  --camera ORIGINAL_CAMERA_A --camera ORIGINAL_CAMERA_B --lidar ORIGINAL_LIDAR \
  --directory fzi-input --report fzi-expected.json --manifest fzi-files.json
```

Upload `fzi-input` using the existing FILE corpus CLI and
`--manifest fzi-files.json`; restore twice to fresh `fzi-first` and
`fzi-second` using the saved FILE report. Validate each independently:

```bash
python examples/python/qualify_fzi_aura.py verify --directory fzi-first \
  --expected-report fzi-expected.json
python examples/python/qualify_fzi_aura.py verify --directory fzi-second \
  --expected-report fzi-expected.json
```

The exact original files, independent local geometry and publisher-installed
SDK must agree on source RGB pixels, point/semantic arrays, pose, 3D-box
count and camera reprojections. Local fixture regression uses synthetic
original-format bytes and the real SDK, not actual driving data; no new
real case or deployment is qualified by the existence of these tools.

For an independently admitted VisA source, the local qualification script uses
the publisher's exact release and the original
[one-class split at its pinned revision](https://github.com/amazon-science/spot-diff/blob/2a692ab575001cbde74d402d897a7286086c6199/split_csv/1cls.csv).
The qualified selection is `pcb3/Data/Images/Normal/0854.JPG` (train),
`pcb3/Data/Images/Anomaly/004.JPG` (test) and its exact original
`pcb3/Data/Masks/Anomaly/004.png`. The script's separate candle defaults
are not the recorded PCB3 qualification. The original 10,821-member split is
checked for distinct paths and proper mask ownership. Preserve all original
bytes; do not apply the optional MVTec-shape data preparation or mask
binarization before custody verification.

Before using this script, a separate source-acquisition process must acquire
only authorized source bytes and capture the publisher archive URL, generation
ETag and optional VersionId, archive length and digest of each original
selected member. For bounded TAR acquisition, retain the exact observed
Content-Range and conditional ETag evidence when reading original member
headers and content. Do not fabricate source evidence. Supply a JSON capture
manifest with these exact fields: `archive_url`, `archive_release`
(`VisA_20220922`), `archive_etag` (quoted ETag), `archive_size`,
`archive_version_id` (string or null), `license`
(`https://creativecommons.org/licenses/by/4.0/`) and `member_sha256`
(a map from each of the three exact original paths to its lowercase SHA-256).
This manifest is a local input, **not** a self-authenticating publisher grant.

```bash
python examples/python/qualify_visa.py prepare \
  --source-root /path/to/authorized-originals --official-split /path/to/1cls.csv \
  --capture-manifest /path/to/observed-capture.json --directory visa-input \
  --normal pcb3/Data/Images/Normal/0854.JPG --defect pcb3/Data/Images/Anomaly/004.JPG \
  --report visa-expected.json --manifest visa-files.json
```

Upload `visa-input` using the original FILE corpus CLI with
`--manifest visa-files.json`, then restore twice to fresh directories
`visa-first` and `visa-second` with the saved FILE report. Independently
reopen the exact same original samples and mask after either restore:

```bash
python examples/python/qualify_visa.py verify --directory visa-first \
  --expected-report visa-expected.json
python examples/python/qualify_visa.py verify --directory visa-second \
  --expected-report visa-expected.json
```

Both restores must preserve the original bytes, publisher split and capture
manifest, exact decoded image and mask SHA-256, mask dimensions and positive
pixel count. Byte-identical or decoded-identical normal and defect inputs,
mispaired masks, empty masks, geometry changes, source digest mismatch and
train/test membership conflicts fail closed. A local synthetic boundary test
exercises this same semantic code and two FILE/TLS restore processes; it does
not qualify the original archive or production. The command's result is
explicitly local-semantic qualification, not source-acquisition attestation
or formal deployment acceptance. This small selected-pair test is not proof
of global image-content uniqueness throughout the entire corpus.

The VisA PCB3 qualification acquired the original normal training image
`0854.JPG`, anomaly test image `004.JPG`, and matching mask `004.png` in
three exact conditional 206 ranges from the CC BY 4.0 publisher TAR (ETag
`05c830591a1172938cb714895c9e0cfb-113`). The pinned original split blob
is `b92269792db47fe3f7de6a67e29c7bb04acee0f2` (SHA-256
`a48557e6033318cb90556f706196bc9d247a776a23ea51aecee5a80dd0332995`).
For an independent bounded acquisition of the same public archive, its
observed length was 1,929,840,640 bytes. Require HTTP 206, exact Content-Range
and conditional If-Match for the ETag above; obtain each original 512-byte
TAR header and payload, check the header checksum, member name and exact
size, then compare the payload SHA-256. Do not accept a full 200 response.

| Exact member | Header offset | Payload bytes | Original SHA-256 |
| --- | ---: | ---: | --- |
| `pcb3/Data/Images/Normal/0854.JPG` | 1500027904 | 141531 | `a1a857e2f380ac7da04086cef2d769f29ce1be9e65f457ffbb23bf56d7efafa8` |
| `pcb3/Data/Images/Anomaly/004.JPG` | 1490440704 | 139784 | `592e4588daadf77158dad0561872ee43a5042ff825173d929e054b063f5fc142` |
| `pcb3/Data/Masks/Anomaly/004.png` | 1635068416 | 2630 | `8ea41a51796297a5b5abaf2ebda17010e2e3f5e48b2bba8aac9d83df87dad5b9` |

The decoded dimensions are 1562 × 960 and the mask contains 22,765 positive
pixels. The original
qualifier and two independent local SDK FILE/TLS restores preserved all five
exact objects. The preserved positive report SHA-256 is
`b204cabcf37e96248f7c44bc91b2c08ea6b1262ba3b43674ed84b95dae274782`.
This is original-source and local governed transport evidence, not full
deployment, Native, or cloud acceptance. No original media is committed.

Other candidate sources are not acceptance evidence. For a new case use
the versioned FILE corpus example with an explicit source path/format manifest,
one fresh isolated Stage prefix, upload once and restore in two independent
processes to two previously nonexistent directories. Check the original
source digest separately from the saved FILE report, then rerun the independent
semantic validation on both restored copies. Keep licensing/attribution with
the source and derived evidence. Source access and any privacy or license
uncertainty block admission. Do not place source media, restricted material
or personal identifiers in this repository or in logs.

KITTI, nuScenes and MVTec AD remain optional format-compatibility datasets
when individually authorized; their original corpora require verifiable
commercial-use permission or a lawfully supplied authorized original
sample. Synthetic case results cannot certify these corpora or the revised
real-industry case. The logical production gate remains independent.

### Opt-in: reopen real SO-101 episode boundaries offline

The synthetic `lerobot` case above does not need third-party downloads. For an
additional real-data control, the dataset publisher lists
[SO-101 Auto Pick-and-Place v1 at the pinned revision](https://huggingface.co/datasets/legalaspro/so101_pickplace_auto_v1/tree/5f6a8322afe3a65ac82388bbdae08f3924e68339)
as Apache-2.0. It includes two RGB cameras and joint/action telemetry, not
depth images or raw ROS bags. Use only the seven paths in the verification
script: metadata, one Parquet shard and two video shards (about 422 MB combined).
Keep the source files outside the repository. The script verifies each SHA-256,
does not download data itself, and does not run in default CI.

Use LeRobot `0.7.1` with its dataset dependencies and install a Pangrova wheel
built from the checkout under test, not an editable or source-path install:

```bash
python pangrova-client/pangrova-client-python/acceptance/lerobot_real_so101.py /path/to/so101-files
```

The opt-in result compares six out-of-order rows across episodes 0 and 1
(621 and 617 frames) with original Parquet telemetry and verifies twelve decoded
RGB frames against independent PyAV decoding. It also checks four real encoded
camera packet windows across a fresh SDK client, using the same frozen fixture
root, and rejects a substituted root. That transport uses a loopback TLS
fixture: it does not qualify deployed Coordinator/Worker, native readers,
production storage, or full-dataset throughput.

### Opt-in: reopen original EuroSAT Forest and River tiles

Use the pinned [Forest](https://github.com/SohailaMMostafa/Land-Type-Classification-using-Sentinel-2-Satellite-Images/blob/8433094f363e594a0b687c7ed3a3ebaced73e346/EuroSATallBands/Forest/Forest_1.tif)
and [River](https://github.com/SohailaMMostafa/Land-Type-Classification-using-Sentinel-2-Satellite-Images/blob/8433094f363e594a0b687c7ed3a3ebaced73e346/EuroSATallBands/River/River_1.tif)
raw multispectral tiles from the [EuroSAT dataset](https://github.com/phelber/EuroSAT/blob/353fc2ff01447cbcf84c4496dd98e82f197515bd/README.md#license)
by Patrick Helber, Benjamin Bischke, Andreas Dengel, and Damian Borth. The dataset
uses the [MIT license](https://github.com/phelber/EuroSAT/blob/353fc2ff01447cbcf84c4496dd98e82f197515bd/LICENSE);
the imagery contains modified Copernicus Sentinel data subject to the
[Copernicus Sentinel data terms](https://ewds.climate.copernicus.eu/licences/ec-sentinel).
The example verifies the pinned mirror files separately from the archived dataset.
Install NumPy and tifffile.

```bash
mkdir eurosat-source
eurosat=https://raw.githubusercontent.com/SohailaMMostafa/Land-Type-Classification-using-Sentinel-2-Satellite-Images/8433094f363e594a0b687c7ed3a3ebaced73e346/EuroSATallBands
curl --fail --location --max-filesize 107244 --output eurosat-source/Forest_1.tif "$eurosat/Forest/Forest_1.tif"
curl --fail --location --max-filesize 107244 --output eurosat-source/River_1.tif "$eurosat/River/River_1.tif"
python examples/python/multimodal_eurosat.py prepare --source eurosat-source \
  --directory eurosat-input --manifest eurosat-files.json
```

Use the same two `multimodal_corpus.py` commands above with a new Stage prefix,
`--source-dir eurosat-input --manifest eurosat-files.json`, then
`--restore-to eurosat-restored` in a fresh process.

```bash
python examples/python/multimodal_eurosat.py verify --directory eurosat-restored
```

For each class, the verifier checks the original TIFF bytes, decoded
`64 × 64 × 13` UInt16 array, and an independently pinned `13 × 16 × 16`
spectral window. It checks EPSG:32632, individual tile tiepoints and pixel
sizes, no source-declared NoData value, and the
[original multispectral band order](https://github.com/torchgeo/torchgeo/blob/63a553bf5e7de0babd169a8fc29606fe8c9677c1/torchgeo/datasets/eurosat.py).
The window is evaluated after restoring the intact TIFF. This does not claim
spatial pushdown, cross-CRS joins, deployed storage, or model validation.
Default CI neither downloads nor packages the original tiles.

## Consume retained media manifests a page at a time

The original Snapshot media root supports up to 256 members in 32 immutable
pages of eight. Use `iter_external_media_pages(client, snapshot)` to consume
one checked page at a time without retaining the whole member roster. Each
call uses the original authenticated root and requires contiguous page numbers
and strictly ordered unique member IDs. Treat the output as provisional until
the iterator exhausts normally: later revocation, an invalid page or a changed
root stops delivery. Use `discover_external_media` when an operation needs an
all-or-nothing complete roster. To resume a previously consumed nonterminal
page, persist an `ExternalMediaPageCheckpoint` only after processing that page:
its snapshot SHA-256, media root SHA-256, next ordinal, and final member ID.
Pass it as `resume_after` on a new client. The SDK reopens the preceding page
under current authorization before emitting the next one. A checkpoint is
not permission to bypass a revoked read or use another root.

This does not increase the original provider proof byte budget, per-window
byte limit, or independently reviewed quality/lineage roster limits.

## Read variable-shaped tensors from a frozen snapshot

Project the raw binary field and its per-row integer-list shape together into
the published snapshot. For example, `pixels` and `shape` can represent an image
of varying height and width without converting it to a padded training array:

In the original SNAPSHOT definition declare pixels as VARBINARY and shape
as ARRAY(INTEGER); include this immutable layout:

```json
{"variable_tensor_columns":{"pixels":{"shape_column":"shape","dtype":"uint8",
  "axes":["height","width","channel"],"byte_order":"little","unit":"1"}}}
```

```python
from pangrova.dataset_client import iter_dataset_variable_tensor_batches

with iter_dataset_variable_tensor_batches(client_factory, snapshot) as batches:
    for batch in batches:
        consume(batch["pixels"])
```

The SDK checks the original manifest, Arrow binary/list types, rank, dimension
values, byte order and exact payload length for each row. Both fields must be
null for a missing tensor; a shape with a zero dimension is an empty tensor,
not a null. NumPy views are read-only and borrow Arrow buffers; consume or
copy when advancing and let the application own any padding or collation.
The published definition supplies the immutable layout over the existing
authenticated Snapshot/Flight route. It is not a new server tensor type or a
stable row cursor.

## Preflight a frozen selection before submitting a release

Have the application produce a bounded JSON member list with exactly
`sample_id`, `group_id`, `split` (train/validation/test), `source_id`,
`source_version`, `source_clock`, `start_ns`, `stop_ns`, `sha256`,
`calibration_version`, `label_version` and Boolean `media_verified`.
Use the external decoder's actual validation result and record the aligned
clock. The operator supplies a JSON policy with `version` and `allowed_sources`.

```bash
python examples/python/multimodal_release_preflight.py \
  --members candidates.json --policy approved-sources.json --report private-release-check.json
```

The report binds the sorted candidate and approved source policy separately.
Duplicate IDs, missing identities or malformed bounds reject the input.
Unverified media, unapproved sources, a group split across sets, duplicate
content across sets, intersecting windows on one source version, or incompatible
clocks that prevent comparison block the candidate. Adjacent half-open windows
do not overlap. Re-run after any sample, calibration, label or policy change.
This is the external operator's small exact preflight. It is not server-side
approval, an authenticated quality decision or approximate duplicate detection.

### Bind an externally reviewed similarity report to publication

Include optional `similarityEvidence` inside the existing `external_media_quality`
policy: `modelSha256`, `reportSha256`, `indexGeneration`, `metric`, integer
`threshold`, `modalities` and `sourceBindingSha256`. New quality policies and
publications require all digests in canonical 64-character lowercase
hexadecimal form, including the external report's bound selected-content
roster. The Coordinator independently recomputes the source binding from
the retained Worker-verified selected bytes, in unsigned UTF-8 member
identity order, binding the model/report identities, generation, metric,
threshold and modalities. The original proof root separately commits the
source versions and ranges; the same exact reviewed bytes may be retained in
a different qualified object version. Historical stored identities without
the binding remain readable but cannot qualify a new publication. The
reference near-duplicate example emits this field in its
`similarityEvidence` output; `reportSha256` covers the report body without
the two envelope fields `reportSha256` and `similarityEvidence`. For example, an audio/text model can use
`COSINE_DISTANCE_PPM` with threshold 250000 (cosine distance 0.25).
`HAMMING_64` has a 0–64 threshold and is restricted to images.
Publish a new version when the model, review report or index generation changes.

The passing decision and authorized metadata-only quality response preserve the
same evidence. For newly quality-qualified publications, `slice_digests_sha256`
is the digest of the original retained media root and ordered verified member
slice-digest roster; historical responses omit this field. Partial member
verification has a distinct 64 MiB total work bound and fails closed before
opening its range requests when exceeded. It does not cap ordinary file reads.
Pangrova checks the evidence identity; it does not run the
external model, verify its labels, or promote candidate pairs. Include only
independently reviewed positives in explicit reviewed cohorts. The existing
cross-split block still applies, whether or not similarity evidence is present.

### Bind a producer-attested external validator report

For quality policies that require decoder or industry checks, include the
optional `validatorEvidence` object in `external_media_quality`. The original
Dataset owner attests the report using its current authenticated tenant and
principal; the `producerIdentitySha256` field is their separately framed SHA-256
identity (see `producer_identity` in the reference generator). Supply the
actual validator artifact digest as `validatorArtifactSha256`.

Each original member declares its exact selected `sliceSha256` and externally
observed `mediaValid`, `sourceAllowed`, `labelConsistent`, `requiredFields`,
`presentFields`, `expectedSensors`, `missingSensors`, `clockDeviationNanos`,
and opaque `category`, `source`, `region`, `scene` identifiers. Use
`NOT_APPLICABLE` where coverage is not meaningful; it contributes no coverage.
No decoded media, labels, source URLs, or business payloads belong in this
report. Missing or conflicting members are rejected, not silently omitted.

Explicit policy `thresholds` specify minimum required-field completeness and
maximum sensor-missing ratios in integer ppm, both per-member and aggregate
(`minimumMemberRequiredPpm`, `minimumRequiredPpm`, `maximumMemberMissingSensorPpm`,
`maximumMissingSensorPpm`), `maximumClockDeviationNanos` and the minimum distinct
`minimumCategories`, `minimumSources`, `minimumRegions`, `minimumScenes`.
Zero sensors require zero missing sensors. Aggregate ratios use integer weighted
counts; the server never rounds a value into passing. Any invalid media,
disallowed source or conflicting label blocks the frozen candidate.

Generate the canonical `reportSha256` with the reference formatter:

```bash
python examples/python/multimodal_validator_report.py   --observations producer-observations.json --report validator-evidence.json
```

Insert the generated object unchanged. The canonical report digest is
length-framed UTF-8 over producer identity, validator artifact, all explicit
threshold fields and members in unsigned UTF-8 identity order (the reference
formatter defines the field order). It is checked independently by Governance.
The original authorized Worker slice digest roster must match every reported
member. The existing passing decision binds the complete immutable policy
including this report to the original proof root and verified slice roster.
A forbidden or over-threshold attested observation blocks publication before
additional slice verification; a changed byte digest blocks it after verification.
The formatter does not validate media, assign labels, or verify licenses; those
results are attested by the authenticated producer, not independently measured by
Pangrova. Independent validator reputation/signature verification and
industry-specific correctness still require external qualification.
An exact-quality policy without this report remains an exact-byte/cohort check,
not an industry-validation decision.

## Plan exact incremental derivations

The application can plan reuse before recomputing slices, labels or feature
artifacts. Prepare three private JSON maps, each keyed by a stable source or
derivation ID:

- Sources record exact `snapshot`, `calibration`, `label`, `grant_policy` and
  `bytes_sha256`. Resolve and check current use permissions outside this planner.
- Jobs record `producer_version`, `recipe_sha256`, `output_schema_sha256`, and
  `inputs` as a map of named roles to source or upstream job IDs.
- Previous receipts record `transcript_sha256`, `output_sha256` and Boolean
  `verified`. Start with an empty map for a new candidate.

```bash
python examples/python/multimodal_derivation_plan.py \
  --sources sources.json --jobs jobs.json --verified-outputs original-receipts.json
```

The deterministic result puts recomputation after its upstream inputs. When
a calibration, label, policy or recipe changes, matching downstream outputs
are not reused until those dependency versions have been verified. An
unrelated unchanged artifact keeps its previous verified identity. Jobs
reported as removed are references to inspect, not delete orders. This
planner does not authenticate reviews, grant access, run derivations or
publish a release.

## Qualify producer-declared RGB-D normalization before media consumption

The existing RGB-D observation projection retains its pre-aligned timestamp
contract. For an explicit normalization qualification, publish the same
observation columns plus the scalar `PROVENANCE_COLUMNS` from
`examples/python/rgbd_normalization.py`. Choose `NORMALIZED_OBSERVATION_COLUMNS`
from `rgbd_observations.py`; do not drop these fields when qualifying a row.
The additional columns are strings except signed 64-bit `raw_time_ns` and
`clock_offset_ns`. The existing `timestamp_ns` is the aligned event time.
`normalization_sha256` identifies the independently pinned producer manifest.

The manifest is a bounded JSON object with exactly `contract` (value
`rgbd-producer-normalization-v1`), `clocks` and `calibrations`:

- Every clock mapping declares `episode_id`, `camera_id`, `capture_version`,
  `raw_clock`, `clock_segment`, `clock_correction_version`, `aligned_clock`,
  `raw_start_ns`, `raw_stop_ns` and `clock_offset_ns`. Each declared reset
  segment has a separate identity, even when raw timestamps repeat.
  `timestamp_ns = raw_time_ns + clock_offset_ns` must hold exactly in signed
  64-bit arithmetic, with a nonnegative aligned result and the raw timestamp
  inside the half-open mapping interval.
- Every calibration mapping declares the same episode/camera/capture scope and
  aligned clock, `calibration_version`, `sensor_frame`, `sensor_unit`,
  `sensor_axes`, `coordinate_frame`, `coordinate_unit`, `axes`,
  `pose_version`, `transform_version`, `calibration_start_ns`,
  `calibration_stop_ns`, `transform_start_ns`, `transform_stop_ns`,
  `width`, `height` and four integer `intrinsics_mpx` values in
  `fx, fy, cx, cy` order. Both validity intervals are half-open in aligned
  nanoseconds. Source and target axes are explicit comma-separated directions
  (for example `right,down,forward` and `right,forward,up`); their units
  are declared (`m`, `cm`, `mm` or `deg`). Neither is inferred or converted.

Store the manifest immutably alongside its independent digest and original
capture revision. A correction, calibration or pose change is represented by a
new mapping version and a new pinned manifest; old timestamps are not silently
rewritten. Read the declared projection through the existing SDK:

```python
from pathlib import Path
from pangrova.dataset import DatasetRangeRequest
from rgbd_normalization import NormalizationManifest
from rgbd_observations import NORMALIZED_OBSERVATION_COLUMNS, observations

# trusted_sha256 is supplied independently by the producer's retained evidence.
normalization = NormalizationManifest.from_path(Path("clock-frame.json"), trusted_sha256)
request = DatasetRangeRequest(manifest, 0, manifest.row_count, NORMALIZED_OBSERVATION_COLUMNS)
with observations(client_factory, files, space, request, normalization=normalization) as rows:
    for ordinal, sample in rows:
        print(ordinal, sample.normalization.raw_time_ns, sample.frame.timestamp_ns)
```

A wrong recording, clock segment, offset, expired calibration, wrong frame,
missing field or incompatible mapping fails before that row's media request.
The returned observation retains the fixed raw timestamp, mapping and
calibration evidence. This opt-in check validates the producer's declared
mathematical and identity contract; it does not independently measure a
physical clock, solve calibration, apply a coordinate transform, authenticate a
producer, or grant access. Legacy readers of explicitly pre-aligned projections
do not qualify this extra evidence and must not be counted as doing so.

## Compare temporal alignment with an independent oracle

For an opt-in qualification, export the immutable reference and observation
collections independently as JSON event lists. Every event must carry its
sample, episode and group IDs, an explicitly aligned clock, calibration revision,
nonnegative signed 64-bit nanosecond event time, and stable sequence number.
Do not substitute a recorder log timestamp or mix calibration intervals.

```bash
python pangrova-client/pangrova-client-python/acceptance/multimodal_temporal_oracle.py \
  --reference reference.json --candidate observations.json --mode past \
  --tolerance-ns 10000000 --observed engine-output.json
```

Use `nearest` only when future observations are explicitly allowed. An inclusive
tolerance applies; equal distance prefers the earlier event, then its smallest
stable sequence and ID. A missing match remains missing rather than a numeric
zero. The oracle emits expected rows if `--observed` is omitted. Compare actual
engine output across input ordering, partitioning, spill and restart once the
Native operator is available. The oracle is **not** a production SQL ASOF path.

### Verify a real source through actual ASOF SQL and Flight

For the original validated event lists above, the live driver prepares two
isolated Iceberg tables using their exact source roster. The current Native
ASOF contract requires BIGINT equality and stable tie fields. It uses a
reversible dense rank of the UTF-8 sorted source identifiers, not a hash:
the same episode, group, aligned clock and calibration revision map to the
same respective value, different identifiers never alias, and the
observation ID tie order remains unchanged. Both the mappings and the
complete original encoded rows are bound to the reported digest. The driver
does not estimate a clock or replace producer calibration.

With the installed SDK and the existing authenticated live deployment
evidence, choose a new isolated reference/observation table pair:

```bash
# Use the installed same-source SDK from a clean checkout and qualified deployment.
export PANGROVA_ACCEPTANCE_REVISION="$(git rev-parse HEAD)"
python pangrova-client/pangrova-client-python/acceptance/multimodal_temporal_live.py prepare \
  --reference reference.json --observations observations.json \
  --reference-table lake.training.temporal_reference \
  --observation-table lake.training.temporal_observations \
  --deployment-evidence deployment.json
```

Save the emitted source-mapping digest and inspect the actual committed
snapshot IDs from this run. Then use the same exact source files and table
names:

```bash
python pangrova-client/pangrova-client-python/acceptance/multimodal_temporal_live.py verify \
  --reference reference.json --observations observations.json \
  --reference-table lake.training.temporal_reference \
  --observation-table lake.training.temporal_observations \
  --reference-snapshot "$REFERENCE_SNAPSHOT" \
  --observation-snapshot "$OBSERVATION_SNAPSHOT" \
  --expected-mapping-sha256 "$SOURCE_MAPPING_SHA256" \
  --deployment-evidence deployment.json --tolerance-ns 10000000 \
  --bucket-ns 100000000 --report private-temporal-evidence.json
```

The original snapshot rosters are verified before any join. The actual SQL
uses all four equality keys, inclusive tolerance, the exact source time
comparison and stable observation sequence/ID. Both past and explicitly
nearest queries are compared to the independent oracle; if a time bucket is
specified, both variants are also run with the original V2 halo plan.
The bucket must exceed the tolerance and meet that original size contract.
The driver needs the original explicit resource/spill admission and requires
successful Flight EOF, physical drain and actual qualified Worker query
profiles. It records the distinct observed Worker identities rather than
assuming that two deployed Workers both participated. Pass
`--require-cross-worker-halo` with the original time bucket to require physical
FINISHED TemporalMatch output on at least two distinct Workers in the selected
attempts of each halo query. A scan, losing retry or registered Worker alone
is not evidence; a smaller input may correctly fail this stronger admission.
Use the same original
data and compare the mapping digest for an independent process replay.
Inspect the original tables before recovery; preparation never replaces a
table and verification never writes new tables.

The local fixture tests check the exact SQL, source roster, reversible mapping,
terminal/drain boundary and oracle comparison. Their passing results do not
qualify a real deployed Native operator, multi-Worker halo execution,
physical clock accuracy or source license.

## Qualify an Iceberg index and its materialized Dataset

After one of the cases passes FILE replay, a separately provisioned cluster
can verify the SQL and ordered Flight portion. Install the Python SDK with the
Arrow extra and use a fresh isolated Iceberg table owned by the runner. The
example writes one metadata row per object, not media bodies or training rows.
It rejects unexpected members before asking the cluster to publish.

```bash
python examples/python/multimodal_publish_index.py index \
  --table lake.media.case_index --stage lake.media.landing \
  --prefix "$PREFIX" --report "$CASE-report.json"
```

Inspect the output and choose the actual committed snapshot of this run's
isolated table. Provide it explicitly with the new Dataset name and version:

```bash
python examples/python/multimodal_publish_index.py publish \
  --table lake.media.case_index --stage lake.media.landing \
  --prefix "$PREFIX" --report "$CASE-report.json" \
  --dataset lake.media.case_dataset --snapshot "$ICEBERG_SNAPSHOT" \
  --version 1 --publication "$CASE-published.json"
```

For the image/text case, save an explicit caption map such as
`{"mug.jpg": "Blue product sample"}`. Pass the same `--captions captions.json`
to `index`, `publish`, `replay` and `recover`. Pass `--sample mug.jpg` to `publish`,
`replay` and `recover` to select just that captioned member from the already verified
snapshot. The index and the [existing deterministic TAR shard
exporter](python-training.md#external-document-and-image-shard-supply)
share one descriptor column contract. Export the published version, then
check the TAR receipt, the image bytes and caption against the original
fixture. Commit the printed cursor only after publishing its verified shard.

For an independent read, use `replay` instead of `publish` with the same arguments.
A replay checks the saved manifest, exact Iceberg source, two logical ranges,
and every descriptor. In a separate operation use `multimodal_corpus.py
--restore-to` to reverify the original Stage media. Publishing a descriptor
Dataset does not keep those ordinary Stage objects after overwrite; use the
appropriate retained Blob path or keep explicit storage retention outside this
example. If publication times out, inspect the original version rather than
silently creating a new Dataset to hide the unresolved action.
If the original version is already PUBLISHED but the local publication receipt
was lost, replace `publish` with `recover` using the same exact arguments.
Recovery reads the frozen source, definition, manifest and rows only; it never
progresses a pending version or retries an uncertain write.
The local driver tests verify SDK calls and negative cases, not a deployed
Iceberg/Native/Flight installation.

## Qualify the same real case through retained Dataset media

The preceding index example deliberately creates a descriptor-only ordered
MATERIALIZED Dataset. When the original industry-case objects must remain
replayable under the Dataset's protection, use the independently qualified
retained **SNAPSHOT** path rather than reopening their current FILE locations.

This opt-in command requires a separately deployed qualified Coordinator and
Workers, an exact committed Iceberg descriptor snapshot from the existing
`multimodal_publish_index.py index` command, the original case FILE receipt, and
an independently supplied authorized Stage/profile declaration. The declaration
is a JSON list of the original external-media member objects documented in the
[Dataset retention contract](../../architecture/training-dataset-read-adr.md#large-original-external-media-declarations).
Use each existing report-relative sample ID as its `memberId` (at most 128 UTF-8
bytes); the original Stage path, immutable S3 version, whole-object digest,
length, Stage/profile revisions and scope must match. This tool never infers
internal revisions or provider scope from a public FILE receipt. Use the same
optional caption map as the earlier index. Do not use an unversioned or
unretained provider object to fabricate a declaration.

```bash
python examples/python/multimodal_retained_case.py publish \
  --table lake.media.case_index --stage lake.media.landing \
  --prefix "$PREFIX" --report "$CASE-report.json" \
  --declarations "$CASE-original-members.json" \
  --dataset lake.media.retained_case --snapshot "$ICEBERG_SNAPSHOT" \
  --version 1 --retention-until-epoch-ms "$RETAIN_UNTIL" \
  --publication "$CASE-retained.json"
```

The original owner verifies each bounded declaration page, seals the complete
root and protects the exact source snapshot. The driver then verifies unordered
Flight descriptors against the independent FILE report (no omitted or repeated
rows) and streams every original media member through its own protected
Dataset window API, with at most 64 KiB per read and an independent whole-object
SHA-256 comparison. It does not return source locators, fabricate a proof or
request unversioned current-object bytes. The default total verification budget
is 64 MiB; explicitly set `--max-media-bytes` if needed, up to 512 MiB.

In a separate process, run the exact same command with `replay` instead of
`publish`. It must match the saved immutable declaration, snapshot manifest,
media root, row count and byte count. If the publication or response was
interrupted before recording a successful receipt, inspect the original Dataset
version, then use the same arguments with `resume` and the original version
number. Only an original DEFINED version may replay exact declaration pages;
PUBLISHING or PUBLISHED versions use the same original SDK publication
progress. A failed, retired or different version is explicitly rejected. No
replacement Dataset or automatic fallback is created.

This is a common retained-source qualification path for the eight current
mandatory original-source cases; the C06 offline source qualification does
not itself establish a deployed retained read. Separately run each source-specific independent decoder and
verify the original publisher license before publication; the driver does not
certify those facts. Record the deployed exact revision, source/decoder result
and both independent receipts. Local contract tests verify paged requests,
snapshot Flight result shape and media-window integrity; they do not demonstrate
a cloud deployment, cancellation/withdrawal, production-scale capacity or all
eight current real source acquisitions (historically 8/11). Retire the Dataset using the existing lifecycle
only after its retention and independent consumers permit it; the tool does
not delete the caller's objects.

## Measure verified FILE range delivery

Use a privately prepared JSON list of approved intervals. Each item contains
`id`, `file` (a saved SDK `FileVersion.to_dict()`), `start`, `stop` and
`sha256` (computed independently from the original exact slice). The runner
maintains bounded checkpoint windows and does not count failed digests or
changed-version reads as useful data. A versioned envelope
(`contract: verified-file-benchmark-manifest-v1`) may wrap `requests` with an
optional `source_unchanged_sha256` declaration (the canonical digest of the
exact source-version roster) and explicit `cache_identity` context for the
local verified cache provider; plain interval lists remain accepted.

```bash
python pangrova-client/pangrova-client-python/acceptance/multimodal_file_read_benchmark.py \
  --manifest approved-ranges.json --worker-origin "$WORKER" --build-reference "$BUILD_SHA" \
  --provider NONE --placement worker-direct --parallelism 8 --window-bytes 67108864 \
  --cache-observation initial --report private-initial.json
```

Repeat with the same approved intervals, topology and build reference and
`--cache-observation repeated`. These labels record what you did; they do not
force the cluster into a cold or warm state. Match the request-set digest,
client platform, concurrency and window size before comparing valid samples/s,
MiB/s, first-byte and completion percentiles. Each receipt also records the
observed provider/placement labels, a source-version digest re-observed through
fresh authorized HEAD observations before and after the run, and per-sample
plus total cold-fill timing. The digest covers source version identity, not a
whole-object re-read; exact slice digests verify delivered bytes.

`--provider LOCAL --cache-root /private/cache` activates the SDK's local
verified media cache on exact authorized ranges. Cold misses report the fill
time including authorization, verified reads and publication; repeated hits
still reauthorize source identity but perform no Worker object GET. This is the
local reference provider only: `JUICEFS` and `ALLUXIO` labels fail closed in
this harness until a qualified backend adapter exists, and are not evidence of
real JuiceFS or Alluxio behavior. The benchmark reports logical Worker window
requests, not backend provider I/O or server cache activity. A deployment
qualification must measure those independently, along with bounded memory,
restart, revocation and production-scale storage behavior. The local TLS
fixture verifies an actual range crossing 4 GiB, rejects bad integrity and
exercises the local verified cache; it is not a 100 GiB transfer or a
production performance report.

Compare a matched unaccelerated baseline against one configured provider, and
reject provider/placement/source/roster/fill mismatches without writing a
report:

```bash
python3 pangrova-client/pangrova-client-python/acceptance/compare_multimodal_file_benchmarks.py \
  --manifest approved-ranges.json --baseline private-initial.json \
  --provider private-local-initial.json --baseline-p99-ns 1000000000 \
  --provider-p99-ns 500000000 --report private/new-baseline-provider.json
```

The baseline receipt must report provider `NONE`, the provider receipt must
report one configured non-baseline label, and both must share the exact
request set, placement, build, platform, window/parallelism, cache observation
and source-unchanged digest. The existing `--initial`/`--repeated` matched
cold/warm comparator remains available and now also requires matching provider,
placement and source-unchanged digests.

### Observe a multi-shard FILE campaign

The same benchmark report includes a process observation; it does not attest
a physical host. Retain each unmodified bounded manifest and report in a private
directory and create an ordered JSONL index there, one row per shard such as
`{"manifest":"shard-001.json","report":"shard-001-initial.json"}`.
Use distinct sample IDs, one build revision and the same observation label.

```bash
python pangrova-client/pangrova-client-python/acceptance/multimodal_file_campaign.py \
  --index /private/campaign-initial.jsonl --build-reference "$BUILD_SHA" \
  --cache-observation initial --tier initial --report /private/new-campaign.json
```

The available tier labels are `initial`, `expansion`, `target` and
`petabyte`. They describe the plan, not measured capacity. Repeated ranges
count once for covered logical bytes; partial coverage does not count a whole
version. The aggregator rejects conflicting version metadata, exact-range
digests, replayed process observations and duplicate sample IDs. Its SQLite
ledger uses bounded shard inputs; disk space grows with the number of
distinct samples and intervals. Provision and observe it independently.

The separate-process fault fixture interrupts a live local TLS read, verifies
no partial success receipt, restarts an independent fixture and requires the
original exact version to reopen. This is local recovery evidence, not
production failover. Neither it nor the campaign replaces the independent
backend, SQL/Flight, memory/CPU, physical scale, soak, shadow and rollback
qualification in production acceptance.

## Submit a managed Stage import

An operator provisions an external, versioned S3 Stage and isolated managed
Lance table whose first-cohort target is exactly one FILE MANAGED column:

```sql
CREATE EXTERNAL STAGE lake.media.landing
  URL = 's3://approved-bucket/landing'
  STORAGE_PROFILE = 'media_profile';

CREATE TABLE lance.media.imported (attachment FILE MANAGED);
```

Provision the exact Stage incarnation UUID and destination table-control UUID
using the actual administrative catalog identity; names are not UUIDs and the
Lance physical dataset UUID is not a table-control identity. Bind the Stage
import service to the actual authorized managed FILE backend in Coordinator
configuration. The first cohort supports versioned S3 and managed Lance, not
all object stores. For local acceptance, use the versioned local S3-compatible
service and its explicitly configured storage profile, not a real cloud bucket.

```python
import os
from uuid import uuid4
from pangrova import Client
from pangrova.stage import StageClient, StageImportRequest, StageSource

with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    jobs = StageClient(client)
    # Persist this UUID and exact request before submitting; use the same
    # request for explicit reconciliation of an uncertain acceptance.
    request = StageImportRequest.discover_current(
        str(uuid4()), os.environ["PANGROVA_STAGE_ID"],
        os.environ["PANGROVA_DESTINATION_TABLE_ID"],
        ("images/inspection.png", "documents/report.pdf"),
    )
    status = jobs.submit_import(request)
    if not status.terminal:
        status = jobs.wait(request.import_id)

    assert status.state == "PUBLISHED"
    print(status.manifest_sha256)
    with client.submit(
        "SELECT attachment.mime_type, attachment.size, attachment.checksum "
        "FROM lance.media.imported"
    ).batches() as batches:
        for batch in batches:
            print(batch)
        assert batches.terminal_status.state == "FINISHED"
```

The same request contract has two deliberate selection modes. Use
`discover_current` when you only have the logical paths: the async importer
selects a current immutable source by authorized HEAD. When continuing from the
verified corpus report, prepare `EXPECTED_EXACT` from the original observed
immutable versions and byte sizes without another HEAD. Choose a new request
path and caller-owned import UUID:

```bash
python examples/python/prepare_stage_import.py \
  --report /private/corpus-report.json \
  --catalog lake --schema media --stage landing \
  --stage-id "$PANGROVA_STAGE_ID" \
  --destination-table-id "$PANGROVA_DESTINATION_TABLE_ID" \
  --import-id "$PANGROVA_IMPORT_ID" --request /private/stage-request.json
```

This command is offline and **does not submit an import**. The report is
bounded to 64 MiB of metadata and must contain at most 4096 explicit files;
split larger reports into smaller separately verified corpora. It refuses
reports without the original explicit immutable version ID for every object;
it never substitutes the generic provider version or performs another HEAD.
The supplied administrative UUIDs must correspond to the named Stage
incarnation and intended destination table. The report is caller-owned
metadata, not authorization or a server attestation of publication.

When ready to submit, restore the same canonical request and use the existing
authenticated Stage client:

```python
import json
from pathlib import Path
from pangrova.stage import StageClient, StageImportRequest

request = StageImportRequest.from_wire(json.loads(
    Path("/private/stage-request.json").read_text(encoding="utf-8")))
jobs = StageClient(client)  # existing authorized Client
status = jobs.submit_import(request)
if not status.terminal:
    status = jobs.wait(request.import_id)
assert status.state == "PUBLISHED"
```

Applications not using the corpus example can construct `StageSource` from
an actual authorized immutable `FileEntry` using `StageSource.from_entry` at
the original HEAD observation and persist `request.to_wire()` before submit.

`EXPECTED_EXACT` requires the current authorized immutable version and size to
match every supplied source before any copy preparation or child write.
A positively observed mismatch produces durable `FAILED` with
`STAGE_SOURCE_VERSION_CHANGED` or `STAGE_SOURCE_SIZE_MISMATCH`. A successful
HEAD with no immutable version instead fails with
`STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE`; transport, permission and
unavailable-object errors are not mismatches. This is a
precondition, not arbitrary historical object access. Each successful
discovery thereafter pins its actual immutable version for the existing copy.
For later submission or reconciliation, restore the original UUID and
selection with `StageImportRequest.from_wire`, not a new HEAD. Compare published SQL
metadata (MIME, size and checksum) to the report in an isolated empty
destination. No claim of managed bytes follows from the caller's expectation
alone.

The job stores immutable source discovery and exact publication evidence. This
cohort does not synthesize source-lineage columns in the managed table or
expose a publication snapshot ID in the public job status. Cancellation
requests are intent acknowledgments rather than physical drain evidence. A
known child failure is terminal `FAILED` with its bounded failure code; it is
not a successful partial publication.

## Read governed FILE metadata from Arrow

A managed FILE remains an opaque metadata struct in ordinary SQL results.
The SDK decoder accepts a complete FILE Arrow column. It validates the canonical
URI, checksum, MIME type and size one row at a time, preserving SQL `NULL` and
leaving `created_at` in the original Arrow column. It does not collect rows or
media payloads:

```python
from pangrova.files import iter_managed_file_references

with client.submit("SELECT attachment FROM lance.media.imported").batches() as batches:
    for batch in batches:
        for reference in iter_managed_file_references(batch.column("attachment")):
            if reference is not None:
                print(reference.mime_type, reference.size, reference.checksum)
    assert batches.terminal_status.state == "FINISHED"
```

The current Dataset definition admits scalar output columns, not a full FILE
struct. For a qualified Dataset whose declared schema contains the four scalar
metadata fields, explicitly select them as `uri`, `mime_type`, `size` and
`checksum` (VARCHAR, VARCHAR, BIGINT, VARCHAR). Use the same decoder on the
projected record batch:

```python
with iter_dataset_range(connect, request) as batches:
    for start, stop, batch in batches:
        projection = batch.select(["uri", "mime_type", "size", "checksum"])
        for reference in iter_managed_file_references(projection):
            if reference is not None:
                print(reference.mime_type, reference.size, reference.checksum)
```

Here `connect` and `request` come from the [Dataset reader](python-training.md);
choose the exact immutable version and qualified source. An all-null scalar
projection stays `None`; a partial reference fails validation. This describes
metadata consumption, not qualification of a retained Lance source or a new
managed FILE Dataset publication path.

A `ManagedFileReference` is not a `FileLocation` or a provider version receipt.
Do not reinterpret its opaque URI as a Stage path or signed Worker access grant.
Structural validation cannot authenticate the embedded capability or prove
physical availability. The public Stage byte API serves conditional current
objects; it does not expose arbitrary historical managed FILE payloads. An
immutable Dataset containing FILE metadata does not confer a new byte-read
route. External consumers must use a separately authorized and qualified byte
plane; do not substitute current Stage bytes for a retained managed reference.

## Local acceptance matrix

No real cloud resources are required for the local acceptance campaign. Run
these layers separately; a local provider protocol fixture is not a packaged
Native service test, and an upstream format fixture is not a managed
publication. Use only new test data and local endpoints.

### Python FILE and corpus contracts

From the repository root, run the existing source tests with base Python
(no Arrow or training extra required):

```bash
sdk=pangrova-client/pangrova-client-python
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$sdk/src:$sdk/tests" \
  python3 -m unittest -v test_stage test_files test_file_checkpoint \
  test_seekable_file test_multimodal_corpus_example
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$sdk/src:$sdk/acceptance" \
  python3 -m unittest -v test_multimodal_contract test_file_consumer_contract
```

The focused qualification passed 48 source tests and eight acceptance
contract tests. These execute real PNG, PDF, PCM WAV and UTF-8 corpus upload,
conditional byte reads, bounded pagination and the offline exact-import
request handoff against the file-backed local TLS fixture. The sparse ZIP64
test selects 524,276 bytes in four ranges from a logical object larger than
100 GiB; it does not transfer 100 GiB. The acceptance consumer also verifies
complete SHA-256 and window limits on a small local object. This is client
behavior, not the deployed Stage importer.

### Actual storage SDK and metadata authority fixtures

With the repository's pinned JDK, dependencies and local PostgreSQL
Testcontainers available, select the existing provider and publication
regressions. They use local TLS endpoints and isolated synthetic objects:

```bash
tests=ExactObjectRangeTransferTest,StageExactPublicationAuthorityTest
tests="$tests,SparseExactRangeSdkIntegrationTest,StageS3ExactMultipartIntegrationTest"
tests="$tests,StageExactJoinedTaskIntegrationTest,StageExactPublicationTransportIntegrationTest"
tests="$tests,StagePrivateOrchestrationIntegrationTest,LanceExactAppendMembershipIntegrationTest"
mvn -B -pl pangrova-testing/pangrova-testing-integration-tests -am \
  -Dtest="$tests" -Dsurefire.failIfNoSpecifiedTests=false test
```

These selectors cover the components already qualified in focused local SDK
and PostgreSQL runs: original version receipts, bounded range transfer,
private Stage single/multipart publication and drain, retained historical
bytes, and actual selected Lance Java SDK fragment membership. The sparse
provider test verifies 19 bytes in six exact ranges on each provider at
large offsets and EOF. The Lance Java fixture uses the current pinned Java
SDK, not modern semantic Blob v2. Run the complete selected reactor against
the current revision; earlier focused component passes do not substitute for
that run or the packaged Native gate. The private OSS fixture is not a
public managed OSS Stage import capability; its current product gate is
unchanged.

### Official modern Lance format fixture

In an isolated environment with the exact upstream packages (or a verified
local wheelhouse), run the existing standalone oracle and physical fixture:

```bash
python3 -m venv .lance-oracle
. .lance-oracle/bin/activate
python -m pip install -r pangrova-lance/sdk-tests/requirements-blob-v2-oracle.txt
python pangrova-lance/sdk-tests/blob_v2_format_oracle.py
fixture_root="$(mktemp -d)"
python pangrova-lance/sdk-tests/modern-catalog/physical_fixtures.py \
  modern "$fixture_root"
```

Use a sparse-file-capable local filesystem for the large logical fixture.
The requirements pin PyLance 14.0.3 and PyArrow 20.0.0 for upstream evidence.
The [Lance compatibility evidence](../connectors/lance-compatibility.md)
describes the modern descriptor, row identity, schema and separate shared
provider byte-transport qualification. These independent checks do not enable
the future managed Native SDK replacement or public historical Blob reads.

### Same-revision packaged local service tests

Follow the [Native E2E prerequisites](../../contributing/developer-guide.md#appendix-native-e2e-prerequisites)
with the genuine source-matched Native artifact, launcher jars and runtime
manifest. Use the existing production regression selectors:

- `IndependentStageStoragePilotE2ETest#installedPythonMulticorpusPilotPreservesExactVersionedBytesAndManagedRows`
  with `-Dpangrova.e2e.file.backend=s3` starts independent production roles
  and a local versioned MinIO service, then runs the installed-wheel pilot.
- `LocalGovernedFileSqlE2ETest` with `-Dpangrova.e2e.file.backend=local`
  exercises the local managed FILE backend and actual Native SQL.

Select the methods using the documented Maven command and exact same-source
runtime prerequisites, including the source revision, with
`-Dpangrova.e2e.excludedGroups=none`. Missing Native artifacts, unavailable
local infrastructure or failed assertions are not passes; do not substitute
an in-process test double for the independent service. Local packaged
acceptance remains a distinct gate. External multi-host, real-cloud and
large-scale performance campaigns are optional later qualifications, not
requirements for this local-only campaign.

## Run the independent live storage gate

The opt-in gate requires real Coordinator and at least two independent Workers
from one committed source revision, reachable TLS data-plane origins, and
the above isolated, empty destination. It uses a fresh installed SDK wheel
and actual public REST, SQL, Native execution, Arrow Flight and versioned
Stage PUT/range requests. It does not qualify inference, model training, or
vector relevance. For the local-only campaign, these may all be independent
processes and simulated storage services on one host; the packaged local
regression above provisions its own isolated versioned MinIO service. Do not
configure real cloud endpoints or use production credentials for this run.

Provide a deployment evidence file as documented in
[Live Python SDK acceptance](python-acceptance.md), including exact
`stage`, `stageId`, `destinationTable` and `destinationControlId` fields.
Use approved upload hosts and exact Worker FILE origins; configure
`PANGROVA_STAGE_CA` and `PANGROVA_FILE_CA` where custom trust is needed.

```bash
pangrova-client/pangrova-client-python/acceptance/run_multimodal.sh \
  --stage lake.media.landing --stage-id "$PANGROVA_STAGE_ID" \
  --destination lance.media.imported --destination-id "$PANGROVA_DESTINATION_TABLE_ID" \
  --run-id "$PILOT_IMPORT_UUID" --overwrite-import-id "$PILOT_OVERWRITE_UUID" \
  --deployment-evidence /approved/deployment-evidence.json \
  --upload-host objectstore.example.test \
  --worker-origin https://worker-one.example.test:8081 \
  --worker-origin https://worker-two.example.test:8081
```

The driver uploads seven deterministic, valid PNG/PDF/text fixtures to new
isolated Stage paths, requires actual version receipts and conditional byte
stream SHA matches, imports all files into managed storage, and verifies
exact MIME, size, SHA and governed URI metadata via SQL. It then overwrites
one source path, replays the original exact job UUID without changing the
manifest or duplicating rows, and imports the new source version using a new
UUID while preserving earlier managed FILE identities. Real queries must
finish and physically drain, with actual Worker attempt evidence.

The local contract fixtures do not qualify the deployed server. Historical
Lance version retention, representative large-object write/GC, and data
plane throughput are independent gates. The driver does not claim historical
snapshot identity from an API that does not expose it.

### Observed performance diagnostics

Add `--metrics /approved/new-metrics.json` to retain same-revision diagnostic
evidence from a successful run. The report contains actual elapsed times for
Stage PUT/import/replay and metadata SQL, observed FILE stream bytes, chunk
counts and maximum chunk size, sample latency percentiles, Python process
peak RSS, software/platform versions and actual deployment image digest.
`--projection-repeats` (default 3, maximum 10) executes the full FILE metadata
struct and selected MIME/size/checksum with server-side image filter on the
same deployment resources; results must exactly match the filtered baseline.
Both elapsed-time sample series are recorded, not a claimed speedup.

These are small-corpus diagnostics, not representative performance results.
The report does not assert Worker memory, physical scan bytes, cache hit
rate or model/retrieval quality. Representative scale, concurrency, cold/warm
storage and controlled same-resource benchmark qualification remain separate.


### Read exact generated or ordinary VECTOR projections in a retained Dataset

For a singleton SNAPSHOT Dataset, use the original projected storage type,
for example `"embedding": "VECTOR(384)"` or `"embedding": "VECTOR(384,DOUBLE)"`.
The Coordinator checks the original planner's named result, declared dimension,
storage precision, and complete Native physical list/nullability contract;
an arbitrary `ARRAY(FLOAT)` cannot substitute for the vector declaration.
The original independent stage carries the logical vector descriptor into
Native Flight, which checks each row's dimension and child nullability and
exports the declared Arrow list or fixed-size list with `pangrova.vector`
extension metadata.
This is a storage/result contract, not evidence that a new model was run.
Generated embeddings still require their original published generated-value
artifact, retained source generation, exact declared model identity and
physical row locator. A native-derived receipt additionally requires an
independently signed, fenced input-roster read and Stage-byte reconciliation.
The declared model digest is not proof of the provider's actual weight bytes;
that production qualification requires an independent immutable model artifact
and serving identity.

For generated ANN deployment, the existing Coordinator option
`--generated-ann-measurement-release` accepts an independently signed regular
manifest file for one measurement scope, or an operator-owned evidence directory
for concurrent scopes. Configure the trust key and authoritative current epoch
through the existing `--generated-ann-measurement-trust-key` and
`--generated-ann-measurement-current-epoch` options. Each directory entry is one
original signed release manifest; the same verifier checks the original loaded
artifact digest, actual registered Worker inventory, scope, signature, epoch,
and freshness on every admission. There is no fallback or implicit enumeration.

For a directory entry, `GeneratedAnnModelMeasurement.Scope.evidenceFileName()`
returns a lowercase SHA-256 filename with `.json` suffix. Its input is the
following ordered UTF-8 frames, each prefixed with its four-byte big-endian
byte length: `pangrova.generated-ann.measurement-scope.v1`, tenant, catalog,
catalog deployment SHA-256, source, snapshot, target, generated artifact,
generation, manifest SHA-256, logical model, model incarnation, decimal
configuration version, model deployment, model signature SHA-256. All are
exact values from the independently measured scope, not values inferred from
a SQL model alias. Publish each authenticated regular manifest atomically in
the pre-existing directory; each report must still be within its original
short lifetime and match the current independent epoch. A different root or
same name with changed source, model or generation cannot borrow old evidence.

Use a canonical absolute directory on a filesystem supporting secure
relative directory reads and stable identities. Directory replacement and
symbolic-link aliases do not qualify; migrate any previous symbolic-link
release-file path to its regular-file target or an authenticated atomic file
replacement. Existing regular single-scope manifests require no format change.
This is measurement lookup and admission, not evidence that a real embedding
provider, distributed Native execution or production retrieval was qualified.
