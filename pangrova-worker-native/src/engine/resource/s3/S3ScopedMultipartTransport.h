#pragma once

#include <memory>
#include <string>
#include <string_view>

#include "engine/resource/NativeMultipartTransfer.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {

// Resolve only the existing Worker-local scope and already supplied original
// policy. The caller owns the initialized AWS SDK runtime; this factory
// neither starts a new runtime nor admits any public capability.
std::unique_ptr<ScopedMultipartTransport> openScopedS3MultipartTransport(
    const protocol::v2::ObjectStoreExecutionBinding& storage, std::string_view uri,
    const NativeMultipartWritePolicy& policy, const std::string& workerCaBundle = {});

}  // namespace pangrova::resource
