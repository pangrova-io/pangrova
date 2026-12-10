#pragma once

#include "lance_c_ffi.h"

#ifdef __cplusplus
extern "C" {
#endif

// Local actual SDK-file bytes only, passed by our qualification test. This is
// not a provider API or a network/production task admission.
typedef struct PangrovaSelectedFixtureBytes {
  const uint8_t* bytes;
  size_t length;
} PangrovaSelectedFixtureBytes;

typedef struct PangrovaSelectedFixtureFacts {
  uint64_t metadata_calls;
  uint64_t payload_calls;
  uint64_t requested_bytes;
  uint64_t returned_bytes;
  uint64_t active;
  uint64_t closed;
  uint64_t stopped;
} PangrovaSelectedFixtureFacts;

int32_t pangrova_selected_owner_fixture_create(const uint8_t* partition, size_t partition_len,
    const PangrovaSelectedFixtureBytes* data, size_t count, uint64_t deadline_epoch_ms, void** out);
// Explicit actual isolated versioned-S3 variant. Input binding is the same
// original Worker-local fixture storage already authorized by its test.
int32_t pangrova_selected_s3_owner_fixture_create(const uint8_t* partition, size_t partition_len,
    const uint8_t* binding, size_t binding_len, uint64_t deadline_epoch_ms, void** out);
int32_t pangrova_selected_owner_fixture_slots(void* task, LanceCJoinedReadOwner* out, size_t count);
int32_t pangrova_selected_owner_fixture_require_active(void* task);
int32_t pangrova_selected_owner_fixture_facts(void* task, PangrovaSelectedFixtureFacts* out);
int32_t pangrova_selected_owner_fixture_close(void* task);
// Exercise the exact C++ reader used by the Worker LanceBatchReader, on
// the existing joined-owner fixture. Test-only, not the release ABI.
int32_t pangrova_selected_reader_fixture_open(void* task, uint64_t row_bound,
    uint64_t metadata_bytes, uint64_t decoded_bytes, void** cursor);
int32_t pangrova_selected_reader_fixture_schema(void* cursor, struct ArrowSchema* schema);
int32_t pangrova_selected_reader_fixture_next(void* cursor, uint64_t max_rows,
    struct ArrowArray* array, struct ArrowSchema* schema);
void pangrova_selected_reader_fixture_close(void* cursor);

#ifdef __cplusplus
}
#endif
