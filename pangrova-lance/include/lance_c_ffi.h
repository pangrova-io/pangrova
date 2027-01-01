/*
 * lance_c_ffi.h — C-compatible API for Lance file format read/write/scan.
 *
 * This header declares the public C ABI exported by liblance_c_ffi.a (Rust).
 * C++ consumers (LanceBatchReader/Writer in pangrova-velox) include this
 * header and link against the static library.
 *
 * Data exchange uses the Arrow C Data Interface (ArrowArray + ArrowSchema).
 * See: https://arrow.apache.org/docs/format/CDataInterface.html
 */
#ifndef LANCE_C_FFI_H
#define LANCE_C_FFI_H

#include <stddef.h>
#include <stdint.h>
#include "pangrova_fs_ffi.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Forward declarations for Arrow C Data Interface structs.
 * These are defined in arrow/c/abi.h (Arrow C++ SDK). If that header is not
 * available, the caller must provide compatible struct definitions. */
struct ArrowArray;
struct ArrowSchema;

/* ==========================================================================
 * Opaque handle types
 * ========================================================================== */

/** Opaque handle to a Lance dataset reader. */
typedef struct LanceCReader LanceCReader;

/** Opaque handle to a Lance dataset writer. */
typedef struct LanceCWriter LanceCWriter;
typedef struct LanceCStorage LanceCStorage;
typedef PangrovaFsVersionReader LanceCVersionReader;
typedef struct LanceCPhysicalWriter LanceCPhysicalWriter;
/** Private ordinary initial V2.0 stage, no provider write or publication.
 * All operations are serialized by its original task owner. */
typedef struct LanceCOrdinaryFileStage LanceCOrdinaryFileStage;
typedef struct LanceCOrdinaryFileOptions {
  const uint8_t* binding;
  size_t binding_len;
  const uint8_t* task_attempt;
  size_t task_attempt_len;
  const char* spill_directory;
  uint64_t spill_bytes;
  uint64_t native_memory_bytes;
  uint64_t object_read_bytes;
  uint64_t object_write_bytes;
  uint64_t deadline_epoch_ms;
  const uint8_t* base_manifest;
  size_t base_manifest_len;
} LanceCOrdinaryFileOptions;
typedef struct LanceCOrdinaryFileFacts {
  uint64_t rows;
  uint64_t bytes;
  uint8_t sha256[32];
  uint64_t columnar_conversion_copied_bytes;
} LanceCOrdinaryFileFacts;
typedef struct LanceCOrdinaryStageFacts {
  uint64_t rows;
  uint64_t bytes;
  uint32_t file_count;
  uint64_t columnar_conversion_copied_bytes;
} LanceCOrdinaryStageFacts;
typedef struct LanceCOrdinaryVerifiedData {
  const uint8_t* exact_revision;
  size_t revision_len;
  const uint8_t* observed_sha256; /* exactly 32 bytes */
} LanceCOrdinaryVerifiedData;
#define PANGROVA_LANCE_ORDINARY_FILE_CHUNK_BYTES 65536u
LanceCOrdinaryFileStage* lance_ffi_ordinary_file_open(
    const LanceCOrdinaryFileOptions* options, const struct ArrowSchema* schema);
/** Consumes the Arrow array, borrows schema. */
int32_t lance_ffi_ordinary_file_write(LanceCOrdinaryFileStage* stage,
    struct ArrowArray* array, const struct ArrowSchema* schema);
int32_t lance_ffi_ordinary_file_finish(LanceCOrdinaryFileStage* stage, LanceCOrdinaryStageFacts* facts);
int32_t lance_ffi_ordinary_file_facts(LanceCOrdinaryFileStage* stage, uint32_t ordinal,
    LanceCOrdinaryFileFacts* facts);
/** Same opened completed local file; at most one bounded synchronous window. */
int32_t lance_ffi_ordinary_file_read(LanceCOrdinaryFileStage* stage, uint32_t ordinal,
    uint64_t offset, uint8_t* output, size_t count);
/** Successful local retirement consumes this pointer; failure retains it. */
int32_t lance_ffi_ordinary_file_close(LanceCOrdinaryFileStage* stage);


/* Private local stage of an already issued managed Blob CREATE. No storage
 * write or publish is performed by these operations. All operations on a
 * handle are serialized by the caller; close consumes it exactly once. */
struct ArrowArrayStream;
typedef struct LanceCBlobStage LanceCBlobStage;
typedef struct LanceCBlobStageOptions {
  const char* spill_directory;
  uint8_t intent_sha256[32];
  uint8_t transaction_uuid[16];
  uint64_t timestamp_nanos;
  uint64_t input_bytes;
  uint64_t stage_bytes;
  uint64_t metadata_bytes;
} LanceCBlobStageOptions;
typedef struct LanceCBlobStageInfo {
  uint8_t inventory_sha256[32];
  uint8_t physical_schema_sha256[32];
  uint8_t semantic_schema_sha256[32];
  uint32_t blob_field_count; /* stable SDK IDs via ordinal below */
  uint32_t member_count;
  uint64_t total_bytes;
  uint64_t version;
  uint64_t row_count;
} LanceCBlobStageInfo;
typedef struct LanceCBlobStageMember {
  const uint8_t* path; /* borrowed until close, UTF-8, not NUL-terminated */
  size_t path_len;
  uint32_t role; /* 1 manifest, 2 transaction, 3 data, 4 media, 5 segment, 6 extent pack */
  uint64_t size;
  uint8_t sha256[32];
} LanceCBlobStageMember;
/* Consumes a valid non-null Arrow C stream on every outcome. Caller owns its
 * slot, not its release callback after return. Returns NULL on failure. */
LanceCBlobStage* lance_ffi_blob_stage_create(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, LanceCBlobStageInfo* info);
LanceCBlobStage* lance_ffi_blob_stage_create_extent(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const uint8_t* request, size_t request_len,
    const uint8_t* catalog, size_t catalog_len, const char* dataset_uri, LanceCBlobStageInfo* info);
LanceCBlobStage* lance_ffi_blob_stage_append(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const LanceCStorage* storage,
    const uint8_t* base, size_t base_len, uint64_t deadline, LanceCBlobStageInfo* info);
/* Original retained-media APPEND: same exact parent and a bounded held
 * cell selection already frozen in the original task allocation. */
LanceCBlobStage* lance_ffi_blob_stage_append_retained(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const LanceCStorage* storage,
    const uint8_t* base, size_t base_len, const uint8_t* media, size_t media_len,
    uint64_t deadline, LanceCBlobStageInfo* info);
/* Explicit bounded first legacy conversion; same exact original parent. */
LanceCBlobStage* lance_ffi_blob_stage_append_extent_migration(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const LanceCStorage* storage,
    const uint8_t* base, size_t base_len, uint64_t deadline, LanceCBlobStageInfo* info);
/* Explicit typed successor: original accepted metadata, sparse tail and ancestor witness. */
LanceCBlobStage* lance_ffi_blob_stage_append_extent_successor(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const LanceCStorage* storage,
    const uint8_t* base, size_t base_len, const uint8_t* witness, size_t witness_len,
    uint64_t deadline, LanceCBlobStageInfo* info);
/* Same original typed successor, with explicit held detached MEDIA copy. */
LanceCBlobStage* lance_ffi_blob_stage_append_extent_successor_retained(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const LanceCStorage* storage,
    const uint8_t* base, size_t base_len, const uint8_t* witness, size_t witness_len,
    const uint8_t* media, size_t media_len, uint64_t deadline, LanceCBlobStageInfo* info);
/* Read one stable SDK field ID from sealed schema order. No borrowed
 * array or caller-supplied field name crosses the ABI. */
int32_t lance_ffi_blob_stage_field_id(const LanceCBlobStage* stage, uint32_t ordinal, int32_t* field_id);
/* Original stable field's sealed segment count and exactly 32 root bytes. */
int32_t lance_ffi_blob_stage_field_segment_seal(const LanceCBlobStage* stage, uint32_t ordinal,
    uint32_t* segment_count, uint8_t* root_sha256);
/* Additional original V3 root corroboration, never a larger row/profile grant. */
int32_t lance_ffi_blob_stage_field_tree_seal(const LanceCBlobStage* stage, uint32_t ordinal,
    uint32_t* peak_count, uint8_t* root_sha256);
int32_t lance_ffi_blob_stage_member(const LanceCBlobStage* stage, uint32_t ordinal,
    LanceCBlobStageMember* member);
/* Reads exactly 1..65536 bytes. No caller-supplied path is opened. */
int32_t lance_ffi_blob_stage_read(const LanceCBlobStage* stage, uint32_t ordinal,
    uint64_t offset, uint8_t* destination, size_t size);
/* Stop local reads and confirm that the private spill was removed. Failure
 * retains the handle for retry. This does not prove or authorize provider GC.
 * Close always consumes the handle; closing without retire is best effort. */
int32_t lance_ffi_blob_stage_retire(LanceCBlobStage* stage);
void lance_ffi_blob_stage_close(LanceCBlobStage* stage);

/** ABI implemented by the pinned Rust crate and required by Native. */
#define PANGROVA_LANCE_C_FFI_ABI_VERSION 49u
#define PANGROVA_LANCE_C_FFI_MAX_BLOB_FACTS 4096u
#define PANGROVA_LANCE_C_FFI_MAX_BATCH_ROWS 1048576u

typedef enum LanceWriteOperation {
  LANCE_WRITE_OPERATION_UNSPECIFIED = 0,
  LANCE_WRITE_OPERATION_CREATE = 1,
  LANCE_WRITE_OPERATION_APPEND = 2,
  LANCE_WRITE_OPERATION_OVERWRITE = 3
} LanceWriteOperation;

/** Owned bytes returned by the FFI. Release exactly once with buffer_free. */
typedef PangrovaFsBuffer LanceCBuffer;
/* Original local P2 stage initial/terminal canonical inventory. Finalization
 * only consumes the durable verified receipt cohort, never a provider write. */
int32_t lance_ffi_blob_stage_extent_inventory(const LanceCBlobStage* stage, LanceCBuffer* out);
int32_t lance_ffi_blob_stage_finalize_extent(LanceCBlobStage* stage,
    const uint8_t* request, size_t request_len, LanceCBuffer* out);
int32_t lance_ffi_blob_stage_observe_extent(const LanceCBlobStage* stage,
    const uint8_t* request, size_t request_len, LanceCBuffer* out);


/* Private original event-table authority. The accepted catalog manifest
 * is frozen. All input rows come from one already journaled stage receipt;
 * only the original current-owner Worker may enter this bridge. */
typedef struct LanceCRealtimeEventBase {
  const uint8_t* accepted_base;
  size_t accepted_base_len;
  /* v2 carries no merged bytes or owners. v3 requires canonical LanceRealtimeMergedBase
   * and two distinct original joined owners, in manifest, DATA order. */
  const uint8_t* merged;
  size_t merged_len;
  struct LanceCJoinedReadOwner* owners;
  size_t owner_count;
  uint64_t read_bytes;
} LanceCRealtimeEventBase;
typedef struct LanceCRealtimeEventOptions {
  const LanceCRealtimeEventBase* base;
  const char* event_store_incarnation;
  uint8_t shard[16];
  uint8_t fragment_sha256[32];
  uint64_t native_memory_bytes;
  uint64_t expected_rows;
  int64_t first_offset;
  int64_t last_offset_exclusive;
  uint64_t retained_shard_version;
  uint64_t retained_writer_epoch;
  uint64_t deadline_epoch_ms;
} LanceCRealtimeEventOptions;
typedef struct LanceCRealtimeEventReceipt {
  uint64_t base_version;
  uint64_t shard_version;
  uint64_t writer_epoch;
  uint64_t matched_rows;
  uint64_t inserted_rows;
  uint8_t fragment_sha256[32];
} LanceCRealtimeEventReceipt;
/* Borrows a standard ordered Arrow schema and transfers the official exact event schema. */
int32_t lance_ffi_realtime_event_table_schema(const struct ArrowSchema* input,
    struct ArrowSchema* output, uint8_t* output_sha256, size_t output_len);
/* Freeze the empty v1 event table in memory. Borrows the normalized schema,
 * two 32-byte digests and 16 network-order UUID bytes until return. The
 * positive millisecond timestamp must fit in signed epoch nanoseconds.
 * metadata_budget covers BOTH objects (1 byte to 8 MiB). Pass distinct
 * empty outputs. On 0, release each exactly once with lance_ffi_buffer_free;
 * on -1 no output is transferred. No provider I/O or catalog publication. */
int32_t lance_ffi_realtime_event_initial_prepare(const struct ArrowSchema* schema,
    const uint8_t* schema_sha256, const uint8_t* intent_sha256,
    uint64_t timestamp_millis, const uint8_t* transaction_uuid, uint64_t metadata_budget,
    LanceCBuffer* out_transaction, LanceCBuffer* out_manifest);
/* Output contains the actual observed official MemWAL directory identity. */
int32_t lance_ffi_realtime_event_store_observe(const LanceCStorage* storage,
    const LanceCRealtimeEventBase* base, LanceCBuffer* output);
/* Receives exactly one original bounded IPC batch. Retained version and epoch are both
 * zero only for publication; otherwise the exact historical read cannot acquire a writer. */
int32_t lance_ffi_realtime_events_publish(const LanceCStorage* storage,
    const LanceCRealtimeEventOptions* options, const uint8_t* ipc, size_t ipc_len,
    LanceCRealtimeEventReceipt* output);

/** One official transaction from the original contiguous verified DATA receipts.
 * Empty completed stages pass NULL and zero count; no DATA receipt exists.
 * Does not write the sidecar or publish a Dataset. Caller owns the buffer. */
int32_t lance_ffi_ordinary_file_prepare_transaction(LanceCOrdinaryFileStage* stage,
    const LanceCOrdinaryVerifiedData* receipts, size_t receipt_count, LanceCBuffer* out);


/** Exact Native pool allocation from the shared filesystem ABI. */
typedef PangrovaFsNativePayload LanceCNativePayload;

/** Private original scalar INDEX stage. No candidate or permission is
 * published by prepare. The same original owner serializes every call. */
typedef struct LanceCScalarIndexStage LanceCScalarIndexStage;
typedef struct LanceCScalarIndexStageOptions {
  const char* spill_directory;
  uint64_t source_read_bytes;
  uint64_t spill_bytes;
  uint64_t decoded_bytes;
} LanceCScalarIndexStageOptions;
LanceCScalarIndexStage* lance_ffi_scalar_index_stage_prepare(
    const LanceCStorage* storage, const uint8_t* request, size_t request_len,
    const LanceCScalarIndexStageOptions* options, LanceCBuffer* result);
/** Actual original V192 START or a separately confirmed durable ACK reopen.
 * First START consumes the original Native allocation on entry. ACK reopen
 * accepts only an empty payload and never performs another physical PUT. */
int32_t lance_ffi_scalar_index_stage_member_put(
    LanceCScalarIndexStage* stage, const LanceCStorage* storage,
    const uint8_t* request, size_t request_len, LanceCNativePayload payload, LanceCBuffer* result);
/** Independent joined exact retained candidate observation on the actual
 * local read and decoded-byte grants. No stage pointer is used. */
int32_t lance_ffi_scalar_index_observe(const LanceCStorage* storage,
    const uint8_t* request, size_t request_len, uint64_t local_read_bytes,
    uint64_t local_decoded_bytes, LanceCBuffer* result);
/** Verify typed, already durable original observation against real stage
 * version receipts. Does not itself clean spill or report retirement. */
int32_t lance_ffi_scalar_index_stage_validate_retire(
    const LanceCScalarIndexStage* stage, const uint8_t* request, size_t request_len);
/** True local cleanup joins actual body owners before destroying the handle.
 * Failure retains the original handle. No durable provider object is deleted. */
int32_t lance_ffi_scalar_index_stage_close(LanceCScalarIndexStage* stage);

/** Distinct original typed official IVF_FLAT/BM25 stage. The existing
 * low-level stage options describe only the actual local resource grants. */
typedef struct LanceCOfficialIndexStage LanceCOfficialIndexStage;
LanceCOfficialIndexStage* lance_ffi_official_index_stage_prepare(
    const LanceCStorage* storage, const uint8_t* request, size_t request_len,
    const LanceCScalarIndexStageOptions* options, LanceCBuffer* result);
int32_t lance_ffi_official_index_stage_member_put(
    LanceCOfficialIndexStage* stage, const LanceCStorage* storage,
    const uint8_t* request, size_t request_len, LanceCNativePayload payload, LanceCBuffer* result);
int32_t lance_ffi_official_index_observe(const LanceCStorage* storage,
    const uint8_t* request, size_t request_len, uint64_t local_read_bytes,
    uint64_t local_decoded_bytes, LanceCBuffer* result);
int32_t lance_ffi_official_index_stage_validate_retire(
    const LanceCOfficialIndexStage* stage, const uint8_t* request, size_t request_len);
int32_t lance_ffi_official_index_stage_close(LanceCOfficialIndexStage* stage);


/** Canonical allocation/attempt are metadata only. Disk and object bytes come
 * from actual task grants; encoder TOTAL buffer hint is frozen in the binding. */
typedef struct LanceCPhysicalWriterOptions {
  const uint8_t* binding;
  size_t binding_len;
  const uint8_t* task_attempt;
  size_t task_attempt_len;
  const char* tenant_id;
  const char* spill_directory;
  uint64_t spill_bytes;
  uint64_t object_write_bytes;
} LanceCPhysicalWriterOptions;

LanceCPhysicalWriter* lance_ffi_physical_writer_open(
    const LanceCStorage* storage, const LanceCPhysicalWriterOptions* options);
/** Consumes ArrowArray even on error; resets caller's array slot to empty.
 * Schema is borrowed. Failed/invalid appends poison this handle permanently. */
int32_t lance_ffi_physical_writer_write_batch(LanceCPhysicalWriter* writer,
    struct ArrowArray* array, const struct ArrowSchema* schema);
/** Closes actual FileWriter. Zero bytes is valid only for genuine zero input rows. */
int32_t lance_ffi_physical_writer_finish_stage(LanceCPhysicalWriter* writer, uint64_t* bytes);
int32_t lance_ffi_physical_writer_finish_empty(LanceCPhysicalWriter* writer, LanceCBuffer* receipt);
/** Performs storage PutMode::Create, never Overwrite or HEAD-based emulation. */
int32_t lance_ffi_physical_writer_publish(LanceCPhysicalWriter* writer,
    LanceCNativePayload payload, LanceCBuffer* receipt);
/** Sole canonical ResourceUsage bytes, cumulative actual observations. Valid
 * before close even after failed append/publish; never represents success.
 * The handle's exclusive owner must serialize this call with all writer calls. */
int32_t lance_ffi_physical_writer_resource_usage(const LanceCPhysicalWriter* writer,
    LanceCBuffer* usage);
/** Local SDK / private-stage evidence only, never final-object publication or
 * catalog commit authority. staging_publication: 0 unobserved, 1 not published,
 * 2 published, 3 unknown. UNKNOWN never authorizes final-object deletion. */
typedef struct LanceCWriteDrainEvidence {
  uint32_t encoders_and_uploads_joined;
  uint32_t private_stage_cleaned;
  uint32_t staging_publication;
} LanceCWriteDrainEvidence;
/** Stops new SDK I/O, joins actual encoders/uploads, then cleans private stage.
 * Always retains the handle/runtime. Nonzero preserves a real cleanup error;
 * output distinguishes that error from owners still running / stage still live. */
int32_t lance_ffi_physical_writer_drain(LanceCPhysicalWriter* writer,
    LanceCWriteDrainEvidence* evidence);
/** Releases only when joined AND private-stage-cleaned are actually verified.
 * Failure retains the handle for retry; this does not erase a prior drain error. */
int32_t lance_ffi_physical_writer_destroy(LanceCPhysicalWriter* writer);

/** Borrowed bytes supplied to the connector-owned aggregate commit call. */


/** Return the exact C ABI version implemented by the linked library. */
uint32_t lance_ffi_abi_version(void);
/* Pure bounded official SDK decoding of already observed external metadata.
 * Returns only the original manifest facts, never a storage or publication handle. */
int32_t lance_ffi_external_manifest_observe(
    const uint8_t* request, size_t request_len, LanceCBuffer* result);

/** Decode the canonical ObjectStoreExecutionBinding; never reads ambient AWS credentials. */
LanceCStorage* lance_ffi_storage_open(const uint8_t* canonical_binding, size_t binding_len);
void lance_ffi_storage_close(LanceCStorage* storage);

/* ==========================================================================
 * Runtime lifecycle
 * ========================================================================== */

/**
 * Initialize the Lance FFI runtime (Tokio async runtime on the Rust side).
 * Calling this explicitly before reader/writer operations amortizes the
 * ~2-5ms one-time runtime spin-up cost. The runtime is process-wide and shared
 * by all handles; repeated calls are idempotent.
 *
 * @return 0 on success, -1 on error.
 */
int32_t lance_ffi_runtime_init(void);

/**
 * Release the shared runtime reference after native handles are closed. Live
 * readers/writers retain their own reference until close, so they cannot
 * observe a use-after-shutdown. A later init starts a new runtime.
 */
void lance_ffi_runtime_shutdown(void);

/* ==========================================================================
 * Error handling
 * ========================================================================== */

/**
 * Retrieve the last error message from the current thread.
 *
 * @return Null-terminated error string, or NULL if no error occurred.
 *         The pointer is valid until the next lance_ffi_* call on the same thread.
 */
const char* lance_ffi_last_error(void);

/* ==========================================================================
 * Reader API
 * ========================================================================== */

/**
 * Open a Lance dataset for reading.
 *
 * @param uri  Null-terminated path to the Lance dataset (local path or object
 *             store URI, e.g., "s3://bucket/path/dataset.lance").
 * @param version Exact non-zero table snapshot; only Dataset read units interpret it as a Lance manifest version.
 * @param file_detail Canonical FileSplitDetail with exactly one explicit read unit.
 * @param physical_file_size Exact SDK manifest file bytes for a physical file; zero for a Dataset partition.
 * @return Opaque reader handle on success, NULL on failure.
 *         On failure, call lance_ffi_last_error() for details.
 */
LanceCReader* lance_ffi_reader_open(const LanceCStorage* storage, const char* uri, uint64_t version,
                                 const uint8_t* file_detail, size_t file_detail_len,
                                 uint64_t physical_file_size);

/** Original physical file position of the last emitted batch; rejects Dataset scans. */
int32_t lance_ffi_reader_last_batch_row_start(const LanceCReader* reader, uint64_t* out_position);

/** Bounded object range read under an exact Worker-local catalog storage authority. */
// Exact scoped immutable artifact create/read. Create consumes the Native
// payload owner on entry and returns the actual S3 write-completion version.
int32_t lance_ffi_artifact_put_versioned(const LanceCStorage* storage,
    const char* uri, const uint8_t* sha256, LanceCNativePayload payload, LanceCBuffer* out_version);
int32_t lance_ffi_artifact_read_version_range(const LanceCStorage* storage,
    const char* uri, const char* version, uint64_t object_size, uint64_t offset,
    uint64_t length, LanceCBuffer* out_buffer);

// Exact original managed Lance member, under the same Worker-local
// original retained-source authority. The caller already owns the approved
// selected receipt cohort and original StorageReadLease; this operation
// grants no source membership, and performs no HEAD/range on open.
LanceCVersionReader* lance_ffi_managed_source_version_reader_open(const LanceCStorage* storage,
    const uint8_t* canonical_accepted_snapshot, size_t accepted_len,
    const uint8_t* canonical_original_receipt, size_t receipt_len);
int32_t lance_ffi_version_reader_read(const LanceCVersionReader* reader,
    uint64_t offset, uint8_t* destination, size_t count);
// Joined GET under a remaining task deadline. Failure invalidates all output bytes.
typedef enum LanceCReadStatus {
  LANCE_C_READ_OK = 0,
  LANCE_C_READ_FAILED = -1,
  LANCE_C_READ_DEADLINE = -2
} LanceCReadStatus;
int32_t lance_ffi_version_reader_read_with_timeout(const LanceCVersionReader* reader,
    uint64_t offset, uint8_t* destination, size_t count, uint64_t timeout_ms);
// Actual positive version-bound HEAD, never inferred from an issued size.
// Synchronous, no payload bytes or retained output allocation. On success
// version_len > 0; etag_len == 0 means the provider supplied no ETag.
#define PANGROVA_LANCE_STAT_MAX_VERSION_BYTES PANGROVA_FS_STAT_MAX_VERSION_BYTES
#define PANGROVA_LANCE_STAT_MAX_ETAG_BYTES PANGROVA_FS_STAT_MAX_ETAG_BYTES
typedef PangrovaFsObjectStat LanceCObjectStat;

/** Joined-read owner for the single official modern SDK Native cohort.
 * The existing ordinary product reader does not accept this table. Each accepted
 * object transfers one already-admitted host context exactly once:
 *
 * - stat/read are synchronous, bounded and joined; output pointers are borrowed
 *   only inside the call. No URI or provider selection is performed by Rust.
 * - cancel requests retirement of the governing task and may race an entered
 *   callback. It is not the operation for releasing one read cursor.
 * - close releases only this object's context after all its entered callbacks
 *   have joined. It must not revoke unrelated cursors or task leases.
 *
 * The host functions must be thread-safe and never throw across the C ABI.
 * The Worker owns the actual task retirement and physical read lease. */
typedef struct LanceCJoinedReadOwner {
  void* owner;
  int32_t (*stat)(void*, LanceCObjectStat*);
  int32_t (*read)(void*, uint64_t, uint8_t*, size_t);
  void (*cancel)(void*);
  void (*close)(void*);
} LanceCJoinedReadOwner;

/** One reserved OSS BTree. Readers are the original manifest, complete DATA,
 * then (observation only) INDEX members, candidate manifest and transaction.
 * The synchronous single-use writer borrows the checked Native allocation,
 * returns the byte length of the actual version, or zero on unconfirmed PUT.
 * As with S3, START consumes payload on entry and ACK reopen requires an
 * empty payload and no writer. Validation and retirement share the stage. */
typedef size_t (*LanceCOssScalarPut)(void* owner, const uint8_t* data, size_t len,
    uint8_t* out_version, size_t capacity);
LanceCScalarIndexStage* lance_ffi_oss_scalar_index_prepare_from_joined(
    const uint8_t* request, size_t len, LanceCJoinedReadOwner* owners, size_t count,
    const LanceCScalarIndexStageOptions* options, LanceCBuffer* output);
int32_t lance_ffi_oss_scalar_index_member_put(LanceCScalarIndexStage* stage,
    const uint8_t* request, size_t len, LanceCNativePayload payload,
    void* owner, LanceCOssScalarPut put, LanceCBuffer* output);
int32_t lance_ffi_oss_scalar_index_observe_from_joined(
    const uint8_t* request, size_t len, LanceCJoinedReadOwner* owners, size_t count,
    uint64_t read_bytes, uint64_t decoded_bytes, LanceCBuffer* output);

/* Prepares the bounded official v1 -> v2 metadata candidate from two
 * original exact joined read owners (manifest, transaction).
 * Independently observes the original base and two acknowledged outputs.
 * Neither command has credentials or provider mutation rights. */
int32_t lance_ffi_prepare_realtime_event_initialization(const uint8_t* request, size_t length,
    const char* spill_directory, LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* output);
int32_t lance_ffi_observe_realtime_event_initialization(const uint8_t* request, size_t length,
    LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* output);

// Original ordinary candidate: ordered DATA slots then the one TRANSACTION.
// Empty inputs have data=NULL/data_count=0, rows=0 and only EMPTY_TRANSACTION.
// No provider write is performed here.
typedef struct LanceCOrdinaryReceipt {
  const uint8_t* bytes;
  size_t len;
} LanceCOrdinaryReceipt;
typedef struct LanceCOrdinaryInitialInput {
  const LanceCOrdinaryReceipt* data;
  size_t data_count;
  const uint8_t* transaction;
  size_t transaction_len;
  uint8_t attempt_sha256[32];
  uint64_t rows;
} LanceCOrdinaryInitialInput;

int32_t lance_ffi_ordinary_initial_prepare(const char* dataset_uri,
    const uint8_t* scope, const uint8_t* schema_fence, const char* fingerprint,
    uint64_t timestamp_ms, uint64_t deadline, uint64_t metadata_budget, uint32_t schema_profile, uint32_t operation,
    const LanceCOrdinaryInitialInput* inputs, size_t count,
    const uint8_t* base_reference, size_t base_reference_len,
    const uint8_t* base_manifest, size_t base_manifest_len,
    LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* out_transaction,
    LanceCBuffer* out_manifest, uint64_t* out_rows);

// One stable-ID prefix per winner, in exact physical DATA row order.
// UPDATE covers all rows. MERGE may append new rows after the prefix.
// out_removed_paths contains ordered NUL-terminated UTF-8 DATA paths.
typedef struct LanceCOrdinaryMutationRows {
  const uint64_t* ids;
  size_t count;
} LanceCOrdinaryMutationRows;

int32_t lance_ffi_ordinary_mutation_prepare(const char* dataset_uri,
    const uint8_t* scope, const uint8_t* schema_fence, const char* fingerprint,
    uint64_t timestamp_ms, uint64_t deadline, uint64_t metadata_budget, uint32_t schema_profile, uint32_t operation,
    const LanceCOrdinaryInitialInput* inputs, size_t count,
    const uint8_t* base_reference, size_t base_reference_len,
    const uint8_t* base_manifest, size_t base_manifest_len,
    LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* out_transaction,
    LanceCBuffer* out_manifest, uint64_t* out_rows,
    const LanceCOrdinaryMutationRows* updates, LanceCBuffer* out_removed_paths);

// Optional frozen Stage variant: the physical readback witness must match before SDK candidate bytes return.
int32_t lance_ffi_stage_ordinary_initial_prepare(const char* dataset_uri,
    const uint8_t* scope, const uint8_t* schema_fence, const char* fingerprint,
    uint64_t timestamp_ms, uint64_t deadline, uint64_t metadata_budget, uint32_t schema_profile, uint32_t operation,
    const LanceCOrdinaryInitialInput* inputs, size_t count,
    const uint8_t* base_reference, size_t base_reference_len,
    const uint8_t* base_manifest, size_t base_manifest_len,
    LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* out_transaction,
    LanceCBuffer* out_manifest, uint64_t* out_rows,
    const char* frozen_column, const uint8_t* frozen_projection_sha256, uint64_t frozen_rows,
    uint8_t* out_observed_projection_sha256);


// Distinct selected cursor on the same pinned official SDK and ABI. It
// consumes the original frozen ScanPartitionDetail and its host-owned
// exact object contexts, not an ordinary reader or a new task admission.
typedef struct LanceCSelectedReadTask LanceCSelectedReadTask;
typedef struct LanceCSelectedPartition LanceCSelectedPartition;

// Host supplies its existing deadline and admitted row/metadata/decode
// bounds, retaining all provider byte/call grants, credential lease,
// cancellation and transport retirement.
LanceCSelectedReadTask* lance_ffi_selected_read_task_open(uint64_t deadline_epoch_ms,
    uint64_t row_bound, uint64_t metadata_bytes, uint64_t decoded_bytes);
// Caller serializes task close against cursor calls; consumes the SDK
// handle and joins its latch only, not the actual host task retirement.
int32_t lance_ffi_selected_read_task_close(LanceCSelectedReadTask* task);

// Frozen canonical partition and exact selected physical projection.
// Owners ordered manifest first, then original data receipts in wire
// order. Each transferred mutable slot is cleared, even on failed open;
// caller releases only still-owned slots, under the original host lease.
LanceCSelectedPartition* lance_ffi_selected_partition_open(LanceCSelectedReadTask* task,
    const uint8_t* canonical_partition, size_t partition_len,
    LanceCJoinedReadOwner* owners, size_t owner_count);
LanceCSelectedPartition* lance_ffi_selected_oss_partition_open(LanceCSelectedReadTask* task,
    const uint8_t* canonical_partition, size_t partition_len,
    LanceCJoinedReadOwner* owners, size_t owner_count);
// Same original task and owner-slot contract, but a whole-snapshot typed
// LanceScalarIndexReadSelection selected one official scalar segment. The
// private manifest-only plan returns requirements only after joining its owner.
LanceCSelectedPartition* lance_ffi_selected_scalar_open(LanceCSelectedReadTask* task,
    const uint8_t* canonical_selection, size_t selection_len,
    LanceCJoinedReadOwner* owners, size_t owner_count);
int32_t lance_ffi_plan_scalar_index_read(const uint8_t* canonical_request,
    size_t request_len, LanceCJoinedReadOwner* manifest_owner, LanceCBuffer* out_plan);
// Separate private, exact two- and three-contributor entry points. The Native host verifies Worker-local evidence first.
LanceCSelectedPartition* lance_ffi_selected_exact_two_scalar_open(LanceCSelectedReadTask* task,
    const uint8_t* canonical_selection, size_t selection_len,
    LanceCJoinedReadOwner* owners, size_t owner_count);
int32_t lance_ffi_plan_exact_two_scalar_index_read(const uint8_t* canonical_request,
    size_t request_len, LanceCJoinedReadOwner* manifest_owner, LanceCBuffer* out_plan);
LanceCSelectedPartition* lance_ffi_selected_exact_three_scalar_open(LanceCSelectedReadTask* task,
    const uint8_t* canonical_selection, size_t selection_len,
    LanceCJoinedReadOwner* owners, size_t owner_count);
int32_t lance_ffi_plan_exact_three_scalar_index_read(const uint8_t* canonical_request,
    size_t request_len, LanceCJoinedReadOwner* manifest_owner, LanceCBuffer* out_plan);
// Separate bounded partial-coverage scalar cohort, with exact retained DATA readback.
LanceCSelectedPartition* lance_ffi_selected_exact_residual_scalar_open(LanceCSelectedReadTask* task,
    const uint8_t* canonical_selection, size_t selection_len,
    LanceCJoinedReadOwner* owners, size_t owner_count);
int32_t lance_ffi_plan_exact_residual_scalar_index_read(const uint8_t* canonical_request,
    size_t request_len, LanceCJoinedReadOwner* manifest_owner, LanceCBuffer* out_plan);
// Original independently qualified typed official stable ranked selection.
// The same original joined owner slots and retained byte grants apply.
LanceCSelectedPartition* lance_ffi_selected_official_index_open(LanceCSelectedReadTask* task,
    const uint8_t* canonical_selection, size_t selection_len,
    LanceCJoinedReadOwner* owners, size_t owner_count);
int32_t lance_ffi_plan_official_index_read(const uint8_t* canonical_request,
    size_t request_len, LanceCJoinedReadOwner* manifest_owner, LanceCBuffer* out_plan);

// Private original immutable event stage. Same joined task/owner slots:
// accepted manifest, original staged fragment, then sorted exact physical
// history receipts. The ordinary selected cursor consumes bounded SDK rows.
LanceCSelectedPartition* lance_ffi_selected_realtime_history_open(LanceCSelectedReadTask* task,
    const uint8_t* canonical_selection, size_t selection_len,
    LanceCJoinedReadOwner* owners, size_t owner_count, uint64_t original_read_bytes);
// Return the next fixed official dependencies, or the complete original SDK
// history proof; only the existing read owner can freeze the returned roster.
int32_t lance_ffi_realtime_history_observe(LanceCSelectedReadTask* task,
    const uint8_t* canonical_request, size_t request_len,
    LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* out_result);
// Private first-generation event merge. Prepare borrows the exact original
// read owners and returns metadata valid only until close. No provider write.
typedef struct LanceCRealtimeMergeStage LanceCRealtimeMergeStage;
typedef struct LanceCRealtimeMergeSlice {
  const uint8_t* bytes;
  size_t length;
} LanceCRealtimeMergeSlice;
typedef struct LanceCRealtimeMergeInput {
  LanceCRealtimeMergeSlice selection;
  LanceCRealtimeMergeSlice intent;
  uint8_t committed[32];
  uint64_t read_bytes;
  uint64_t data_bytes;
  uint64_t observation_bytes;
} LanceCRealtimeMergeInput;
typedef struct LanceCRealtimeMergeSummary {
  LanceCRealtimeMergeSlice manifest;
  LanceCRealtimeMergeSlice transaction;
  LanceCRealtimeMergeSlice relative;
  uint64_t data_bytes;
  uint8_t data_sha256[32];
} LanceCRealtimeMergeSummary;
LanceCRealtimeMergeStage* lance_ffi_realtime_merge_prepare(LanceCSelectedReadTask* task,
    const LanceCRealtimeMergeInput* request, LanceCJoinedReadOwner* owners, size_t count,
    const char* spill_parent, LanceCRealtimeMergeSummary* summary);
int32_t lance_ffi_realtime_merge_read(LanceCRealtimeMergeStage* stage, uint64_t offset,
    uint8_t* destination, size_t count);
// Exactly one rewind after the host has inspected all reserved content.
int32_t lance_ffi_realtime_merge_begin_transfer(LanceCRealtimeMergeStage* stage,
    uint64_t size, const uint8_t (*digest)[32]);
// Only success consumes the handle. On failure the original owner must retry local close only.
int32_t lance_ffi_realtime_merge_close(LanceCRealtimeMergeStage* stage);
// Append three fresh joined owners after the original roster. Receipts are
// canonical LanceReadObjectReceipt bytes in manifest, transaction, data order.
int32_t lance_ffi_realtime_merge_observe(LanceCSelectedReadTask* task,
    const LanceCRealtimeMergeInput* request, LanceCJoinedReadOwner* owners, size_t count,
    const LanceCRealtimeMergeSlice (*outputs)[3]);
// Original full accepted base schema. Each next batch contains exactly
// the frozen roots in their original order. Before and after
// each schema/next, host checks its original lease active; cached Arrow
// output alone is not evidence that the host task may still consume it.
int32_t lance_ffi_selected_partition_schema(const LanceCSelectedPartition* reader,
    struct ArrowSchema* out_schema);
// Once before first next, strict ordered subset of direct STRUCT children.
// Each pair is a frozen root ordinal and original child ordinal. Omitted
// roots stay complete. Only ordinary selected partitions may narrow.
int32_t lance_ffi_selected_partition_project_struct_children(LanceCSelectedPartition* reader,
    const uint32_t (*pairs)[2], size_t count);
// 1=batch, 0=exhausted, -1=error. Cursor serialized by caller; successful
// Arrow C Data output owns buffers independently of cursor lifetime.
int32_t lance_ffi_selected_partition_next(LanceCSelectedPartition* reader,
    uint64_t max_rows, struct ArrowArray* out_array, struct ArrowSchema* out_schema);
// Release this cursor only, not the governing task or sibling cursor.
void lance_ffi_selected_partition_close(LanceCSelectedPartition* reader);

// Private ordinary maintenance role of the same official ABI34 candidate.
// Host holds complete original accepted source receipts, canonical plan and
// V249 attempt authority, resource grants and actual retirement. No public
// COMPACT admission, provider mutation, publication or terminal receipt.
typedef struct LanceCOrdinaryRewriteTask LanceCOrdinaryRewriteTask;
typedef struct LanceCRewriteBytes {
  const uint8_t* data;
  size_t len;
} LanceCRewriteBytes;
typedef struct LanceCOrdinaryRewriteProfile {
  uint64_t target_rows, rows_per_group, max_file_bytes, min_file_bytes, batch_rows;
  uint64_t io_buffer_bytes, data_cache_bytes, max_source_fragments, max_source_rows, max_source_bytes;
  uint32_t deletion_threshold_bits;
} LanceCOrdinaryRewriteProfile;
// Read-only actual official plan identity, including a valid zero-group plan.
typedef struct LanceCOrdinaryRewriteSummary {
  uint8_t plan_sha256[32];
  uint64_t groups;
} LanceCOrdinaryRewriteSummary;
typedef struct LanceCOrdinaryRewriteGroup {
  uint8_t plan_sha256[32], sdk_task_sha256[32], input_inventory_sha256[32];
  uint64_t ordinal, input_files, input_bytes, physical_rows;
} LanceCOrdinaryRewriteGroup;
#define PANGROVA_LANCE_ORDINARY_REWRITE_MAX_PATH 2048
#define PANGROVA_LANCE_ORDINARY_REWRITE_CHUNK_BYTES (64 * 1024)
typedef struct LanceCOrdinaryRewriteOutput {
  size_t path_len;
  uint8_t path[PANGROVA_LANCE_ORDINARY_REWRITE_MAX_PATH];
  uint64_t bytes;
  uint8_t sha256[32];
} LanceCOrdinaryRewriteOutput;
// Canonical AcceptedSourceSnapshotRef + separate manifest-first original
// LanceReadObjectReceipt array ordered by relative key; the complete data
// membership digest is supplied by the existing original catalog authority.
// Each transferred owner slot is cleared, even on failed open. Source and
// options remain pinned for this handle. Calls serialized by the host.
LanceCOrdinaryRewriteTask* lance_ffi_ordinary_rewrite_open(
    const LanceCRewriteBytes* accepted, const LanceCRewriteBytes* receipts, size_t count,
    const uint8_t* complete_digest, LanceCJoinedReadOwner* owners,
    const LanceCOrdinaryRewriteProfile* profile, uint64_t deadline_epoch_ms,
    uint64_t row_bound, uint64_t metadata_bytes, uint64_t decoded_bytes);
typedef struct LanceCRecordedBTreeSource {
  uint8_t roster_version;
  uint8_t roster_count;
  uint8_t contributor_uuid[16];
  int32_t field_id;
  uint8_t membership_sha256[32];
} LanceCRecordedBTreeSource;
// Original S3 recorded BTree evidence. Planning-only; ordinary stage and finalization calls reject this handle.
LanceCOrdinaryRewriteTask* lance_ffi_recorded_btree_plan_open(
    const LanceCRewriteBytes* accepted, const LanceCRewriteBytes* receipts, size_t count,
    const uint8_t* complete_digest, LanceCJoinedReadOwner* owners,
    const LanceCOrdinaryRewriteProfile* profile, uint64_t deadline_epoch_ms,
    uint64_t row_bound, uint64_t metadata_bytes, uint64_t decoded_bytes,
    const LanceCRecordedBTreeSource* original);
// Independent OSS ABI; requires original OSS receipts and an already admitted Worker owner.
// It does not authorize provider writes or publication and cannot consume S3 receipts.
LanceCOrdinaryRewriteTask* lance_ffi_ordinary_oss_rewrite_open(
    const LanceCRewriteBytes* accepted, const LanceCRewriteBytes* receipts, size_t count,
    const uint8_t* complete_digest, LanceCJoinedReadOwner* owners,
    const LanceCOrdinaryRewriteProfile* profile, uint64_t deadline_epoch_ms,
    uint64_t row_bound, uint64_t metadata_bytes, uint64_t decoded_bytes);
int32_t lance_ffi_ordinary_rewrite_summary(const LanceCOrdinaryRewriteTask* task,
    LanceCOrdinaryRewriteSummary* output);
int32_t lance_ffi_ordinary_rewrite_group_count(const LanceCOrdinaryRewriteTask* task, size_t* output);
int32_t lance_ffi_ordinary_rewrite_group(const LanceCOrdinaryRewriteTask* task, size_t ordinal,
    LanceCOrdinaryRewriteGroup* output);
// The separately frozen original group and attempt UUID (16 bytes) must be
// from the existing V249 task; spill directory is the original owned scope.
// One stage per handle. No destination receipt is conveyed here.
int32_t lance_ffi_ordinary_rewrite_stage(LanceCOrdinaryRewriteTask* task,
    const LanceCOrdinaryRewriteGroup* original_group, const uint8_t* attempt,
    const char* spill_root, size_t output_files, uint64_t output_bytes);
int32_t lance_ffi_indexed_btree_rewrite_stage(LanceCOrdinaryRewriteTask* task,
    const LanceCOrdinaryRewriteGroup* original_group, const uint8_t* attempt,
    const char* spill_directory, size_t output_files, uint64_t output_bytes);
int32_t lance_ffi_ordinary_rewrite_output_count(const LanceCOrdinaryRewriteTask* task, size_t* output);
// Ordinal zero is portable official SDK metadata; remaining outputs are
// actual generated data. All must be reserved and verified by original V306
// before durable settlement. Path is a source-relative name, never a grant.
int32_t lance_ffi_ordinary_rewrite_output(const LanceCOrdinaryRewriteTask* task, size_t index,
    LanceCOrdinaryRewriteOutput* output);
// Bounded synchronous read of closed stage output; caller discards all
// output bytes on failure. No transfer may outlive the original handle.
int32_t lance_ffi_ordinary_rewrite_read(const LanceCOrdinaryRewriteTask* task, size_t index,
    uint64_t offset, uint8_t* destination, size_t count);
// Separate finalization branch: use only the original settled/drained receipts and joined
// exact-version readers. This never re-runs Worker staging or grants publication.
int32_t lance_ffi_ordinary_rewrite_begin_readback(
    LanceCOrdinaryRewriteTask* task, const uint8_t* original_plan_sha256);
int32_t lance_ffi_indexed_btree_begin_readback(
    LanceCOrdinaryRewriteTask* task, const uint8_t* original_plan_sha256);
int32_t lance_ffi_ordinary_rewrite_reopen_stage(
    LanceCOrdinaryRewriteTask* task, const LanceCOrdinaryRewriteGroup* original_group,
    const uint8_t* attempt, const LanceCRewriteBytes* receipts, LanceCJoinedReadOwner* owners,
    size_t count, size_t original_output_files, uint64_t original_output_bytes);
// Intent SHA-256 (32 bytes), transaction UUID (16 bytes) and timestamp belong to
// the original final metadata reservation. Bytes are frozen only in bounded memory.
int32_t lance_ffi_ordinary_rewrite_prepare_final(LanceCOrdinaryRewriteTask* task,
    const uint8_t* intent_sha256, const uint8_t* transaction_uuid, uint64_t timestamp_nanos);
// Only a new indexed producer with an explicit bounded spill grant may freeze a new successor.
int32_t lance_ffi_indexed_btree_prepare_final(LanceCOrdinaryRewriteTask* task,
    const uint8_t* intent_sha256, const uint8_t* transaction_uuid, uint64_t timestamp_nanos,
    const char* spill_directory, size_t output_objects, uint64_t output_bytes);
typedef struct LanceCIndexedBTreeFinalInventory {
  uint8_t successor[16];
  int32_t field_id;
  size_t index_files;
} LanceCIndexedBTreeFinalInventory;
int32_t lance_ffi_indexed_btree_final_inventory(const LanceCOrdinaryRewriteTask* task,
    LanceCIndexedBTreeFinalInventory* output);
// Manifest at 0 and transaction at 1; an indexed owner appends its sealed members.
int32_t lance_ffi_ordinary_rewrite_final_output(const LanceCOrdinaryRewriteTask* task,
    size_t index, LanceCOrdinaryRewriteOutput* output);
int32_t lance_ffi_ordinary_rewrite_final_read(const LanceCOrdinaryRewriteTask* task,
    size_t index, uint64_t offset, uint8_t* destination, size_t count);
typedef struct LanceCOrdinaryRewriteObservation {
  uint64_t version, rows;
  size_t retained, generated;
  uint8_t source_manifest_sha256[32], schema_sha256[32], manifest_sha256[32], transaction_sha256[32];
} LanceCOrdinaryRewriteObservation;
typedef struct LanceCOrdinaryRewriteMember {
  size_t path_len;
  uint8_t path[PANGROVA_LANCE_ORDINARY_REWRITE_MAX_PATH];
  uint64_t bytes;
} LanceCOrdinaryRewriteMember;
// Fresh original readback handle only. Manifest then transaction (two immutable receipts).
// SDK observation is separate from durable receipt reconciliation and catalog publication.
int32_t lance_ffi_ordinary_rewrite_observe_final(LanceCOrdinaryRewriteTask* task,
    const uint8_t* intent_sha256, const uint8_t* transaction_uuid, uint64_t timestamp_nanos,
    const LanceCRewriteBytes* receipts, LanceCJoinedReadOwner* owners, size_t count,
    LanceCOrdinaryRewriteObservation* output);
int32_t lance_ffi_ordinary_rewrite_observed_member(const LanceCOrdinaryRewriteTask* task,
    uint32_t generated, size_t index, LanceCOrdinaryRewriteMember* output);
// Failed close retains original handle for retry. Successful close is
// SDK-local join only; outer host task must still retire actual resources.
int32_t lance_ffi_ordinary_rewrite_close(LanceCOrdinaryRewriteTask* task);

typedef enum LanceCStatStatus {
  LANCE_C_STAT_OK = 0,
  LANCE_C_STAT_TRANSPORT = -1,
  LANCE_C_STAT_DEADLINE = -2,
  LANCE_C_STAT_AUTHORIZATION = -3,
  LANCE_C_STAT_RESPONSE = -4
} LanceCStatStatus;
int32_t lance_ffi_version_reader_stat(const LanceCVersionReader* reader,
    uint64_t timeout_ms, LanceCObjectStat* out);
void lance_ffi_version_reader_close(LanceCVersionReader* reader);

/** Returns canonical DatasetScanPartitionsResult metadata for a bounded immutable manifest page. */
int32_t lance_ffi_scan_partitions(const LanceCStorage* storage,
                                const uint8_t* canonical_request, size_t request_len,
                                LanceCBuffer* out_page);

/**
 * Returns canonical DatasetPlanPartitionReadResult metadata: the accepted
 * manifest partition and final physical projection are echoed verbatim, and the
 * SDK-selected physical objects are listed in strictly ascending relative-path
 * order. A private Blob-field request instead observes the semantic V3 schema
 * and descriptor dependencies from the same exact retained manifest; it does
 * not open carriers or payloads. Neither variant issues provider receipts.
 */
int32_t lance_ffi_plan_partition_read(const LanceCStorage* storage,
                                const uint8_t* canonical_request, size_t request_len,
                                LanceCBuffer* out_result);

/**
 * Compute the canonical Lance write schema fence. The contract is SHA-256 of
 * the Arrow IPC schema message after recursively removing non-semantic schema
 * and field metadata. The caller supplies exactly 32 writable output bytes.
 */
int32_t lance_ffi_schema_fingerprint(
    const struct ArrowSchema* schema_ptr,
    uint8_t* out_sha256,
    size_t out_len);

/**
 * Private managed Blob schema observation. Borrows the ordinary Native input,
 * transfers the official logical Arrow schema into an empty output slot, and
 * returns its separate exact target manifest shape digest.
 */
int32_t lance_ffi_managed_blob_fields_input_schema(
    const struct ArrowSchema* input,
    const char* const* columns,
    size_t column_count,
    struct ArrowSchema* out_logical,
    uint8_t* out_sha256,
    size_t out_len);

/**
 * Set column projection on the reader. Must be called before lance_ffi_reader_next.
 *
 * @param reader   Reader handle from lance_ffi_reader_open.
 * @param columns       Array of null-terminated column names. Ownership stays
 *                      with the caller and names may contain punctuation.
 * @param column_count  Number of entries in columns; must be greater than zero.
 * @return 0 on success, -1 on error.
 */
int32_t lance_ffi_reader_set_projection(
    LanceCReader* reader,
    const char* const* columns,
    size_t column_count);

/**
 * Read the next batch from the dataset via Arrow C Data Interface.
 *
 * The caller must provide pre-allocated ArrowArray and ArrowSchema structs.
 * On success (return 1), ownership of the array data transfers to the caller
 * who must release it per the Arrow C Data Interface specification.
 *
 * @param reader      Reader handle.
 * @param out_array   Pointer to caller-allocated ArrowArray (populated on success).
 * @param out_schema  Pointer to caller-allocated ArrowSchema (populated on success).
 * @param max_rows    Maximum rows per batch. Pass 0 for default (8192). Values
 *                    above PANGROVA_LANCE_C_FFI_MAX_BATCH_ROWS are rejected.
 * A source or Arrow export failure is terminal for this handle, because the
 * underlying stream may already have consumed rows. Close it rather than
 * retrying next() on a partially advanced cursor. An invalid max_rows request
 * alone does not consume rows or start the scan.
 *
 * @return  1 if a non-empty batch was produced (deleted-only batches skipped),
 *          0 if end of dataset (no more data),
 *         -1 on error (check lance_ffi_last_error).
 */
int32_t lance_ffi_reader_next(
    LanceCReader* reader,
    struct ArrowArray* out_array,
    struct ArrowSchema* out_schema,
    uint64_t max_rows);

/**
 * Get the schema of the opened dataset via Arrow C Data Interface.
 *
 * @param reader      Reader handle.
 * @param out_schema  Pointer to caller-allocated ArrowSchema (populated on success).
 * @return 0 on success, -1 on error.
 */
int32_t lance_ffi_reader_schema(
    const LanceCReader* reader,
    struct ArrowSchema* out_schema);

/**
 * Close and free the reader handle. Safe to call with NULL.
 * After this call, the reader pointer is invalid.
 */
void lance_ffi_reader_close(LanceCReader* reader);

/* ==========================================================================
 * Writer API
 * ========================================================================== */

/**
 * Create a task-attempt-private uncommitted Lance writer.
 *
 * @param uri         Null-terminated output path for the Lance dataset.
 * @param schema_ptr  Arrow C Data Interface schema describing output columns.
 *                    Ownership is NOT transferred; caller retains the schema.
 * @param operation   Exact CREATE/APPEND/OVERWRITE operation.
 * @param expected_read_version  0 only for CREATE, non-zero otherwise.
 * @param schema_fence_sha256    Connector-issued 32-byte schema fence.
 * @param schema_fence_len       Must be exactly 32.
 * @param write_id     Coordinator-issued idempotency identity.
 * @param tenant_id    Canonical TaskRequest security tenant.
 * @param generation   Connector-issued durable write generation.
 * @param transaction_staging_prefix Dataset-relative attempt-private prefix.
 * @param task_attempt Deterministically serialized canonical TaskAttemptId.
 * @param task_attempt_len Serialized TaskAttemptId byte length.
 * @return Opaque writer handle on success, NULL on failure.
 */
LanceCWriter* lance_ffi_writer_open(
    const LanceCStorage* storage,
    const char* uri,
    const struct ArrowSchema* schema_ptr,
    int32_t operation,
    uint64_t expected_read_version,
    const uint8_t* accepted_base_snapshot,
    size_t accepted_base_snapshot_len,
    const uint8_t* schema_fence_sha256,
    size_t schema_fence_len,
    const char* write_id,
    const char* tenant_id,
    const char* generation,
    const char* transaction_staging_prefix,
    const uint8_t* task_attempt,
    size_t task_attempt_len);

/**
 * Write a record batch to the Lance dataset via Arrow C Data Interface.
 *
 * Ownership of array_ptr data transfers to the writer (caller must not release).
 *
 * @param writer      Writer handle.
 * @param array_ptr   Consumed even on error and reset to an empty ArrowArray.
 * @param schema_ptr  Pointer to ArrowSchema describing the batch.
 * @return 0 on success, -1 on error.
 */
int32_t lance_ffi_writer_write_batch(
    LanceCWriter* writer,
    struct ArrowArray* array_ptr,
    struct ArrowSchema* schema_ptr);

/**
 * Flush all buffered batches to immutable data files without publishing a
 * dataset manifest. The returned protobuf is typed, checksummed connector
 * commit metadata and must be durably collected before publication.
 *
 * @param writer        Writer handle.
 * @param out_fragment  Receives owned metadata; release with buffer_free.
 * @return 0 on success, -1 on error.
 */
int32_t lance_ffi_writer_finish(
    LanceCWriter* writer,
    LanceCBuffer* out_fragment);

/** Release a buffer returned by lance_ffi_writer_finish. */
void lance_ffi_buffer_free(LanceCBuffer buffer);

/**
 * Prepare the official SDK candidate at its PG-reserved immutable private address.
 * Accepts canonical PrepareDistributedWriteRequest and returns canonical
 * PrepareDistributedWriteResult, containing one bounded object membership page.
 * This never publishes visibility. Errors are UNKNOWN: retain candidate objects
 * until exact PG reconciliation and persisted prepare drain permit cleanup.
 */
int32_t lance_ffi_prepare_write(
    const LanceCStorage* storage,
    const uint8_t* request_bytes,
    size_t request_len,
    LanceCBuffer* out_result);

/**
 * Await actual idempotent SDK deletion of an exact canonical PG-reserved batch.
 * Accepted-source cleanup contains winner sidecars only. ABORTED source cleanup
 * requires durable prepare drain and exclusion of all accepted/current/history
 * and other candidate references in the same source authority transaction.
 */
int32_t lance_ffi_cleanup_objects(
    const LanceCStorage* storage, const uint8_t* request_bytes, size_t request_len, LanceCBuffer* out_result);

/**
 * OSS stable DELETE uses only the authenticated V4 callbacks from this command.
 * command_type is the canonical scan, row delete preparation or observation type.
 * Supply manifest, DATA in receipt order and (only for observation) the candidate
 * manifest and transaction. A consumed slot is cleared, even on failure. The
 * caller closes remaining slots and accounts actual reads before any response.
 */
int32_t lance_ffi_oss_row_delete_from_joined(
    int32_t command_type, const uint8_t* request_bytes, size_t request_len,
    LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* out_result);

/**
 * Prepare a bounded stable-row-ID deletion against the accepted manifest.
 * Returns original transaction bytes and the candidate manifest digest for
 * the catalog to persist and publish. No data object is allocated.
 */
int32_t lance_ffi_prepare_row_delete(
    const LanceCStorage* storage, const uint8_t* request_bytes, size_t request_len, LanceCBuffer* out_result);

/**
 * Prepares one bounded typed metadata-only rename or drop of a stable field
 * in the exact retained manifest. Returns the original SDK transaction and
 * candidate manifest bytes after the command's owned SDK runtime joins.
 * The candidate is not published and no data file is rewritten here.
 */
int32_t lance_ffi_prepare_schema_evolution(
    const LanceCStorage* storage, const uint8_t* request_bytes, size_t request_len, LanceCBuffer* out_result);

/** Independently reopen the exact previously written candidate and sidecar.
 * No publication or mutation candidate regeneration occurs in this call. */
int32_t lance_ffi_observe_schema_mutation(
    const LanceCStorage* storage, const uint8_t* request_bytes, size_t request_len, LanceCBuffer* out_result);

/* Independently observe the original joined inline-row deletion. */
int32_t lance_ffi_observe_row_deletion(
    const LanceCStorage* storage, const uint8_t* request_bytes, size_t request_len, LanceCBuffer* out_result);

/** Private bounded canonical Blob descriptor plan and exact range read.
 * Each call returns only after its original selected provider task joins. */
/* Original exact selected extent-member proof, no data/payload grant. */
int32_t lance_ffi_blob_extent_proof(const LanceCStorage* storage, const uint8_t* bytes, size_t len, LanceCBuffer* out);
int32_t lance_ffi_blob_extent_proof_from_joined(const uint8_t* bytes, size_t len,
    LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* out);
int32_t lance_ffi_blob_plan(
    const LanceCStorage* storage, const uint8_t* request_bytes, size_t request_len, LanceCBuffer* out_result);
int32_t lance_ffi_blob_read(
    const LanceCStorage* storage, const uint8_t* request_bytes, size_t request_len, LanceCBuffer* out_result);
/** Private read-only accepted OSS Blob. Native supplies its exact finite
 * roster of already-admitted V4 joined member owners, never credentials or
 * a write grant. Mutable slots are cleared as transferred. */
int32_t lance_ffi_plan_oss_blob_manifest_from_joined(const uint8_t* request_bytes,
    size_t request_len, LanceCJoinedReadOwner* manifest_owner, LanceCBuffer* out_result);
int32_t lance_ffi_blob_plan_from_joined(const uint8_t* request_bytes, size_t request_len,
    LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* out_result);
int32_t lance_ffi_blob_read_from_joined(const uint8_t* request_bytes, size_t request_len,
    LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* out_result);
/** Independent read-only observation of a retired exact managed Blob candidate. */
int32_t lance_ffi_blob_observe_candidate(
    const LanceCStorage* storage, const uint8_t* request_bytes, size_t request_len, LanceCBuffer* out_result);
/** Private read-only OSS original initial candidate with its finite verified V4 roster. */
int32_t lance_ffi_oss_blob_observe_candidate_from_joined(const uint8_t* request_bytes,
    size_t request_len, LanceCJoinedReadOwner* owners, size_t owner_count, LanceCBuffer* out_result);
/** Private original OSS APPEND, with its already accepted exact parent readers only. */
LanceCBlobStage* lance_ffi_blob_stage_append_from_joined(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const uint8_t* parent_proof, size_t parent_len,
    LanceCJoinedReadOwner* parent_owners, size_t parent_count, uint64_t deadline_epoch_ms, LanceCBlobStageInfo* info);
/* Explicit bounded first conversion with the same original joined OSS readers. */
LanceCBlobStage* lance_ffi_blob_stage_append_extent_migration_from_joined(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const uint8_t* parent_proof, size_t parent_len,
    LanceCJoinedReadOwner* parent_owners, size_t parent_count, uint64_t deadline_epoch_ms, LanceCBlobStageInfo* info);
LanceCBlobStage* lance_ffi_blob_stage_append_extent_successor_from_joined(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const uint8_t* base, size_t base_len,
    const uint8_t* witness, size_t witness_len, LanceCJoinedReadOwner* parent_owners,
    size_t parent_count, uint64_t deadline_epoch_ms, LanceCBlobStageInfo* info);
LanceCBlobStage* lance_ffi_blob_stage_append_extent_successor_retained_from_joined(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const uint8_t* base, size_t base_len,
    const uint8_t* witness, size_t witness_len, const uint8_t* media, size_t media_len,
    LanceCJoinedReadOwner* owners, size_t count, uint64_t deadline, LanceCBlobStageInfo* info);
/** Independent APPEND observation; two finite exact rosters share the original host read lease. */
int32_t lance_ffi_oss_blob_observe_append_from_joined(const uint8_t* request_bytes, size_t request_len,
    LanceCJoinedReadOwner* parent_owners, size_t parent_count,
    LanceCJoinedReadOwner* candidate_owners, size_t candidate_count, LanceCBuffer* out_result);
LanceCBlobStage* lance_ffi_blob_stage_append_retained_from_joined(struct ArrowArrayStream* stream,
    const LanceCBlobStageOptions* options, const uint8_t* parent_proof, size_t parent_len,
    const uint8_t* media_proof, size_t media_len, LanceCJoinedReadOwner* parent_owners,
    size_t parent_count, uint64_t deadline_epoch_ms, LanceCBlobStageInfo* info);
int32_t lance_ffi_oss_blob_observe_retained_append_from_joined(const uint8_t* request_bytes, size_t request_len,
    LanceCJoinedReadOwner* parent_owners, size_t parent_count,
    LanceCJoinedReadOwner* candidate_owners, size_t candidate_count, LanceCBuffer* out_result);
int32_t lance_ffi_plan_oss_selected_manifest_from_joined(const uint8_t* request_bytes, size_t request_len,
    LanceCJoinedReadOwner* owner, LanceCBuffer* out_result);
int32_t lance_ffi_scan_oss_selected_manifest_from_joined(const uint8_t* request_bytes, size_t request_len,
    LanceCJoinedReadOwner* owner, LanceCBuffer* out_result);

int32_t lance_ffi_scan_oss_blob_manifest_from_joined(const uint8_t* request_bytes, size_t request_len,
    LanceCJoinedReadOwner* owner, LanceCBuffer* out_result);


/**
 * Stops new Dataset input and joins the retained writer thread. An SDK error
 * can leave abort completion unconfirmed. Retains handle and runtime.
 * Dataset has no private FileStage; staging publication is unobserved (0).
 * Nonzero preserves the real operation/cleanup error, not a GC authorization.
 */
int32_t lance_ffi_writer_drain(LanceCWriter* writer, LanceCWriteDrainEvidence* evidence);
/** Frees only the local handle after the host thread joins (or never starts).
 * Does not certify an SDK drain or authorize cleanup of Dataset objects. */
int32_t lance_ffi_writer_destroy(LanceCWriter* writer);

#ifdef __cplusplus
}  /* extern "C" */
#endif

#endif /* LANCE_C_FFI_H */
