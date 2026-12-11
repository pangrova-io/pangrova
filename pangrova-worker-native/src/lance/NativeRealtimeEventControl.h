#pragma once

namespace pangrova::protocol::v2 {
class RuntimeCommand;
class RuntimeCommandResponse;
}

namespace pangrova::velox {
class VeloxMemoryGovernor;
}

namespace pangrova::jni {

/** The original event-table control is separate from ordinary dataset publication. */
class NativeRealtimeEventControl final {
 public:
  static protocol::v2::RuntimeCommandResponse prepareInitialization(
      const protocol::v2::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor);
  static protocol::v2::RuntimeCommandResponse observeInitialization(
      const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse observe(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse publish(
      const protocol::v2::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor);
};

}  // namespace pangrova::jni
