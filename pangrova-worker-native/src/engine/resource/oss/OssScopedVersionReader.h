#pragma once

#include <memory>
#include <string>
#include "engine/resource/ScopedObjectVersionReader.h"

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {

// Opt-in native provider component only. The default Worker build and
// dispatch intentionally do not link or select this factory. Trust material
// is Worker-local, never supplied by the split or an external signed URL.
std::unique_ptr<ScopedObjectVersionReader> openPrivateOssSourceReader(
    const protocol::v2::DataSplit& split,
    const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const std::string& workerCaBundle = {});

}  // namespace pangrova::resource
