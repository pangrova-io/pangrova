#pragma once

#include "engine/resource/ScopedArtifactStorage.h"

namespace pangrova::resource {

// Private qualified OSS artifact implementation. The Worker-local authority
// and immutable provider acknowledgement remain with the shared exact-source
// factory; this backend owns only the OSS PUT and versioned range transport.
std::unique_ptr<ScopedArtifactStorage> openScopedOssArtifactStorage(const std::string& binding);
std::unique_ptr<ScopedArtifactStorage> openScopedOriginalOssBlobArtifactStorage(const std::string& binding,
    const OriginalOssBlobRoute& original, std::string_view exactChild);


}  // namespace pangrova::resource
