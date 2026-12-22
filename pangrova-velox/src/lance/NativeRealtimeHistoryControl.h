#pragma once

#include "pangrova/protocol/v2/runtime.pb.h"

namespace pangrova::jni {

// Read-only official history dependency observation. No writer or generic
// executor entry; the existing current retained query owner is joined first.
class NativeRealtimeHistoryControl final {
 public:
  static protocol::v2::RuntimeCommandResponse observe(const protocol::v2::RuntimeCommand& command);
};

}  // namespace pangrova::jni
