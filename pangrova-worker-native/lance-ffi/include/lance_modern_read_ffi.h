#ifndef LANCE_MODERN_READ_FFI_H
#define LANCE_MODERN_READ_FFI_H

#include "lance_c_ffi.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Private standalone official SDK15 read ABI. Never link this cohort with the
 * old production Lance SDK. The caller is the actual admitted Native host;
 * no provider, catalog, or public execution authority is created here. */
typedef struct LanceCModernReadTask LanceCModernReadTask;
typedef struct LanceCModernPartitionPlan LanceCModernPartitionPlan;
typedef struct LanceCModernPartitionReader LanceCModernPartitionReader;

typedef struct LanceCModernText {
  const uint8_t* data;
  size_t len;
} LanceCModernText;

/* A canonical store-local object path, original positive provider revision
 * and a host-owned exact Reader. Strings are borrowed only during an open.
 * Each consumed callback slot is zeroed before it transfers. On failure the
 * caller must release all remaining nonempty slots; consumed slots have
 * already been released or retained by an entered joined operation. */
typedef struct LanceCModernReadObject {
  LanceCModernText path;
  LanceCModernText version;
  uint64_t size;
  LanceCJoinedReadOwner owner;
} LanceCModernReadObject;

/* First ordinary managed V1 read cohort: original root-local files and the
 * exact accepted prepared manifest. The canonical protobuf/route and grants
 * remain checked by the host before these bounded views are constructed.
 * There is no implicit latest version, schema version fallback or base lookup. */
typedef struct LanceCModernReadUnit {
  LanceCModernText dataset_root;
  LanceCModernText membership_id;
  uint64_t version;
  uint64_t partition_id;
  uint64_t physical_rows;
  uint8_t manifest_sha256[32];
  uint8_t schema_sha256[32];
  const LanceCModernText* projection;
  size_t projection_count;
  uint64_t row_budget;
  uint64_t metadata_bytes;
  uint64_t decoded_bytes;
} LanceCModernReadUnit;

/* Format-neutral original S3 object owner for the same modern SDK process.
 * This is the first managed-source-v2 typed route only. The existing C++
 * filesystem SPI/StorageReadLease validates the canonical original receipt,
 * catalog, tenant, task and route before constructing this view. This ABI
 * independently compares the original scope using the same legacy codec.
 * Credentials are explicit from that admitted task, never ambient.
 * All views are borrowed only during open. No provider mutation or new
 * catalog authority. The returned handle uses the existing stat/read/close
 * contract; do not link the legacy Rust archive into this process. */
typedef struct LanceCModernS3ReadRoute {
  LanceCModernText root_uri;
  LanceCModernText bucket;
  LanceCModernText object_key;
  LanceCModernText endpoint;
  LanceCModernText region;
  LanceCModernText access_key_id;
  LanceCModernText secret_access_key;
  LanceCModernText session_token;
  LanceCModernText version;
  uint8_t scope_sha256[32];
  uint64_t object_size;
  uint32_t path_style;
  uint32_t tls;
} LanceCModernS3ReadRoute;

/* One admitted managed root and credential generation own one actual SDK
 * client/HTTP connection pool, never shared across tasks or tenants. The
 * seed is the original admitted manifest route. Member opening copies only
 * the original exact revision. The caller serializes session lifetime;
 * readers retain the shared pool even after the session itself closes. */
typedef struct LanceCModernS3ReadSession LanceCModernS3ReadSession;
typedef struct LanceCModernS3ReadOriginal {
  LanceCModernText object_key;
  LanceCModernText version;
  uint8_t scope_sha256[32];
  uint64_t object_size;
} LanceCModernS3ReadOriginal;

LanceCModernS3ReadSession* lance_modern_s3_managed_session_open(
    const LanceCModernS3ReadRoute* manifest_seed);
LanceCVersionReader* lance_modern_s3_managed_session_reader_open(
    const LanceCModernS3ReadSession* session,
    const LanceCModernS3ReadOriginal* original);
void lance_modern_s3_managed_session_close(LanceCModernS3ReadSession** session);

/* Single-object callers use the same session implementation. */
LanceCVersionReader* lance_modern_s3_managed_version_reader_open(
    const LanceCModernS3ReadRoute* route);

/* Existing ordinary exact source profiles. They keep the original admitted
 * root and literal path-style route; this is not a new storage authority.
 * The caller validates the canonical split, tenant, catalog and task lease.
 * All three use the same modern exact Reader and stat/read/close ABI. */
#define PANGROVA_LANCE_S3_ORDINARY_SOURCE 1u
#define PANGROVA_LANCE_S3_ICEBERG_WAREHOUSE 2u
#define PANGROVA_LANCE_S3_PAIMON_RETAINED_SOURCE 3u
LanceCVersionReader* lance_modern_s3_source_version_reader_open(
    const LanceCModernS3ReadRoute* route, uint32_t profile);

typedef struct LanceCModernObjectRequirement {
  LanceCModernText path;
  uint32_t has_expected_size;
  uint64_t expected_size;
} LanceCModernObjectRequirement;

/* One standalone runtime is shared by these handles. The actual external task
 * owner supplies/cancels the host lease. Close joins the SDK task and consumes
 * its handle only on success, nulling the slot. Close individual cursors
 * separately: releasing a cursor never cancels the shared task. */
const char* lance_modern_read_last_error(void);
LanceCModernReadTask* lance_modern_read_task_open(void);
int32_t lance_modern_read_task_close(LanceCModernReadTask** task);

/* Metadata-only phase: exactly one admitted manifest, no discovery and no
 * data-carrier IO. Requirement path views live until plan_close. */
LanceCModernPartitionPlan* lance_modern_partition_plan(
    const LanceCModernReadTask* task, const LanceCModernReadUnit* unit,
    LanceCModernReadObject* manifest);
size_t lance_modern_partition_plan_count(const LanceCModernPartitionPlan* plan);
int32_t lance_modern_partition_plan_requirement(
    const LanceCModernPartitionPlan* plan, size_t index, LanceCModernObjectRequirement* out);
void lance_modern_partition_plan_close(LanceCModernPartitionPlan** plan);

/* Reader phase: original manifest plus exactly the hydrated selected
 * objects. The projection is frozen before any carrier read. Host serializes
 * calls on each reader and owns the task's deadline and storage budget. */
LanceCModernPartitionReader* lance_modern_partition_reader_open(
    const LanceCModernReadTask* task, const LanceCModernReadUnit* unit,
    LanceCModernReadObject* manifest, LanceCModernReadObject* objects, size_t object_count);
int32_t lance_modern_partition_reader_schema(
    const LanceCModernPartitionReader* reader, struct ArrowSchema* out);
/* Arrow C Data out slots must be initialized empty by the caller. 1=batch,
 * 0=EOF, -1=error. Successfully exported batches own their allocations and
 * survive closing the cursor. */
int32_t lance_modern_partition_reader_next(
    LanceCModernPartitionReader* reader, struct ArrowArray* array,
    struct ArrowSchema* schema, uint64_t max_rows);
void lance_modern_partition_reader_close(LanceCModernPartitionReader** reader);

#ifdef __cplusplus
}
#endif
#endif
