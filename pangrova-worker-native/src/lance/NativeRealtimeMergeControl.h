#pragma once

#include "pangrova/protocol/v2/runtime.pb.h"

namespace pangrova::velox { class VeloxMemoryGovernor; }
namespace pangrova::lance {

// Private, single-generation maintenance. Only the original enrollment can
// issue an immutable stage or transfer its exact reserved data member.
class NativeRealtimeMergeControl final {
 public:
  static protocol::v2::RuntimeCommandResponse execute(
      const protocol::v2::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor);
  static void activate();
  static void drain();
};

}  // namespace pangrova::lance
