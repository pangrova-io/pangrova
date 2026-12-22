/* Format-neutral Native filesystem ABI in the pinned Native Rust archive. */
#ifndef PANGROVA_FS_FFI_H
#define PANGROVA_FS_FFI_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define PANGROVA_FS_ABI_VERSION 3u
#define PANGROVA_FS_STAT_MAX_VERSION_BYTES 1024u
#define PANGROVA_FS_STAT_MAX_ETAG_BYTES 4096u

typedef struct PangrovaFsVersionReader PangrovaFsVersionReader;
typedef struct PangrovaFsObjectStat {
  uint64_t size;
  int64_t last_modified_seconds;
  uint32_t version_len;
  uint32_t etag_len;
  uint8_t version[PANGROVA_FS_STAT_MAX_VERSION_BYTES];
  uint8_t etag[PANGROVA_FS_STAT_MAX_ETAG_BYTES];
} PangrovaFsObjectStat;

typedef enum PangrovaFsStatus {
  PANGROVA_FS_OK = 0,
  PANGROVA_FS_TRANSPORT = -1,
  PANGROVA_FS_DEADLINE = -2,
  PANGROVA_FS_AUTHORIZATION = -3,
  PANGROVA_FS_RESPONSE = -4
} PangrovaFsStatus;

typedef struct PangrovaFsS3Storage PangrovaFsS3Storage;
typedef struct PangrovaFsBuffer {
  uint8_t* data;
  size_t len;
  size_t capacity;
} PangrovaFsBuffer;
typedef struct PangrovaFsNativePayload {
  uint8_t* data;
  size_t len;
  void* owner;
  void (*release)(void* owner);
} PangrovaFsNativePayload;

uint32_t pangrova_fs_abi_version(void);

/* Ordinary auxiliary objects only. Open observes a local file or an S3
 * ETag once. No retained snapshot or version authority can be derived.
 * Each synchronous read writes caller-owned storage, at most 8 MiB.
 * Discard the entire destination on error. Close only after all calls join. */
typedef struct PangrovaFsOrdinaryReader PangrovaFsOrdinaryReader;
PangrovaFsOrdinaryReader* pangrova_fs_ordinary_reader_open(
    const uint8_t* binding, size_t binding_len, const char* uri, uint64_t timeout_ms);
int32_t pangrova_fs_ordinary_reader_read(const PangrovaFsOrdinaryReader* reader,
    uint64_t offset, uint8_t* destination, size_t count, uint64_t timeout_ms);
void pangrova_fs_ordinary_reader_close(PangrovaFsOrdinaryReader* reader);
int32_t pangrova_fs_runtime_init(void);
void pangrova_fs_runtime_shutdown(void);

/* Private exact source opener using the original canonical Worker-local
 * binding and exact original catalog/scope/receipt. No grant or provider I/O
 * occurs at open. The admitted reader owns its provider session and runtime. */
typedef enum PangrovaFsSourceProfile {
  PANGROVA_FS_SOURCE_ORDINARY = 0,
  PANGROVA_FS_SOURCE_ICEBERG = 1,
  PANGROVA_FS_SOURCE_PAIMON = 2
} PangrovaFsSourceProfile;
PangrovaFsVersionReader* pangrova_fs_source_version_reader_open(
    const uint8_t* canonical_binding, size_t binding_len, const char* uri,
    const char* version, uint64_t object_size, const uint8_t* scope_sha256,
    const uint8_t* canonical_catalog, size_t catalog_len, const char* tenant,
    uint32_t profile, const char* table_root);

/* These operations take an already admitted handle. GET and HEAD are joined
 * and bounded. Failed calls invalidate any output. Release only after all
 * entered calls have joined. */
int32_t pangrova_fs_version_reader_read(const PangrovaFsVersionReader* reader,
    uint64_t offset, uint8_t* destination, size_t count, uint64_t timeout_ms);
int32_t pangrova_fs_version_reader_stat(const PangrovaFsVersionReader* reader,
    uint64_t timeout_ms, PangrovaFsObjectStat* out);
void pangrova_fs_version_reader_close(PangrovaFsVersionReader* reader);

/* Canonical Worker-local binding; the resulting session is provider-owned.
 * Artifact create transfers the actual allocation owner on entry and returns
 * the provider's exact completion version, never a locally inferred value. */
PangrovaFsS3Storage* pangrova_fs_s3_open(const uint8_t* canonical_binding, size_t binding_len);
void pangrova_fs_s3_close(PangrovaFsS3Storage* storage);
void pangrova_fs_buffer_free(PangrovaFsBuffer buffer);
int32_t pangrova_fs_artifact_put_versioned(const PangrovaFsS3Storage* storage,
    const char* uri, const uint8_t* sha256, PangrovaFsNativePayload payload,
    PangrovaFsBuffer* out_version);
/* Reopen the original version once, then read directly into caller-owned
 * bounded windows with pangrova_fs_version_reader_read. The reader owns its
 * provider session/runtime until all entered reads join and it is closed. */
PangrovaFsVersionReader* pangrova_fs_artifact_version_reader_open(
    const PangrovaFsS3Storage* storage, const char* uri, const char* version,
    uint64_t object_size);
int32_t pangrova_fs_artifact_read_version_range(const PangrovaFsS3Storage* storage,
    const char* uri, const char* version, uint64_t object_size, uint64_t offset,
    uint64_t length, PangrovaFsBuffer* out_buffer);

#ifdef __cplusplus
}
#endif
#endif
