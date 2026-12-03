#pragma once

// Test-only callback table. It uses the real bounded ABI15 observed stat
// fields; this is not a registered Native or production Lance host ABI.
#include "lance_c_ffi.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct PangrovaJoinedOwnerCallbacks {
  void* owner;
  int32_t (*stat)(void*, LanceCObjectStat*);
  int32_t (*read)(void*, uint64_t, uint8_t*, size_t);
  void (*cancel)(void*);
  void (*close)(void*);
} PangrovaJoinedOwnerCallbacks;

// 0: ordinary exact historical read; 1: ordinary delayed read/cancel.
// A successful callback table owns one context; close must occur once,
// only after all caller-owned joined callback operations have completed.
int32_t pangrova_joined_owner_fixture_open(uint16_t port, const char* ca, uint32_t scenario,
    PangrovaJoinedOwnerCallbacks* out);
int32_t pangrova_joined_owner_fixture_counts(void* owner, uint64_t* heads,
    uint64_t* payload_calls, uint64_t* requested_bytes, uint64_t* active);

#ifdef __cplusplus
}
#endif
