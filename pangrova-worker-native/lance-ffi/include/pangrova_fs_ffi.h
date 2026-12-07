/* Format-neutral Native filesystem ABI in the pinned Native Rust archive. */
#ifndef PANGROVA_FS_FFI_H
#define PANGROVA_FS_FFI_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define PANGROVA_FS_ABI_VERSION 1u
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

uint32_t pangrova_fs_abi_version(void);
int32_t pangrova_fs_runtime_init(void);
void pangrova_fs_runtime_shutdown(void);

/* These operations take an already admitted handle. GET and HEAD are joined
 * and bounded. Failed calls invalidate any output. Release only after all
 * entered calls have joined. */
int32_t pangrova_fs_version_reader_read(const PangrovaFsVersionReader* reader,
    uint64_t offset, uint8_t* destination, size_t count, uint64_t timeout_ms);
int32_t pangrova_fs_version_reader_stat(const PangrovaFsVersionReader* reader,
    uint64_t timeout_ms, PangrovaFsObjectStat* out);
void pangrova_fs_version_reader_close(PangrovaFsVersionReader* reader);

#ifdef __cplusplus
}
#endif
#endif
