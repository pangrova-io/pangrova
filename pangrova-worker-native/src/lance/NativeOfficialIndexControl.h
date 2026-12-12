// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "pangrova/protocol/v2/runtime.pb.h"

namespace pangrova::velox { class VeloxMemoryGovernor; }
namespace pangrova::lance {

// Private actual original official index stage and independent Native observer.
// Admission and durable current owner/receipts remain with the existing
// Worker/Coordinator services, not this process-local dispatch.
class NativeOfficialIndexControl final {
 public:
  static protocol::v2::RuntimeCommandResponse execute(
      const protocol::v2::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor);
  static void activate();
  static void drain();
};

}  // namespace pangrova::lance
