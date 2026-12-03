#pragma once

#include <memory>
#include <string>

#include "engine/resource/ScopedObjectVersionReader.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {

// Private provider implementation; opening independently validates the
// original route as does the shared exact-source factory.
std::unique_ptr<ScopedObjectVersionReader> openScopedS3SourceReader(
    const protocol::v2::DataSplit& selected,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

}  // namespace pangrova::resource
