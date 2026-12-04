#pragma once

// Existing ordinary Native fixture uses the same private Lance callback
// contract as the official modern SDK reader, not a second ABI.
#include "lance_c_ffi.h"

#ifdef __cplusplus
extern "C" {
#endif

// 0: ordinary exact historical read; 1: ordinary delayed read/cancel.
// A successful callback table owns one context; close must occur once,
// only after all caller-owned joined callback operations have completed.
int32_t pangrova_joined_owner_fixture_open(uint16_t port, const char* ca, uint32_t scenario,
    LanceCJoinedReadOwner* out);
int32_t pangrova_joined_owner_fixture_counts(void* owner, uint64_t* heads,
    uint64_t* payload_calls, uint64_t* requested_bytes, uint64_t* active);

#ifdef __cplusplus
}
#endif
