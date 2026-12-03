#pragma once

#include "engine/resource/ScopedArtifactStorage.h"

namespace pangrova::resource {

// Existing qualified S3 artifact implementation; the exact Worker-local
// authority and immutable provider acknowledgement remain with the FFI.
std::unique_ptr<ScopedArtifactStorage> openScopedS3ArtifactStorage(const std::string& binding);

}  // namespace pangrova::resource
