#pragma once

#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include "engine/resource/ScopedObjectVersionReader.h"
#include "engine/resource/StorageReadLease.h"

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {

// The opt-in Worker link and qualification probe share this signer. Trust material
// is Worker-local, never supplied by the split or an external signed URL.
std::unique_ptr<ScopedObjectVersionReader> openPrivateOssSourceReader(
    const protocol::v2::DataSplit& split,
    const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const std::string& workerCaBundle = {});

// Private read-only artifact qualification; the already retained original
// revision is supplied by a trusted owner in the common exact-version wire
// format, never reconstructed from a path or current HEAD. The URI and
// content digest belong to the original artifact owner. The consumer writes
// exclusively to caller-owned private output, published only after success.
void readPrivateOssArtifact(const protocol::v2::ExactObjectRevisionRef& original,
    std::string_view uri, std::string_view contentSha256,
    const protocol::v2::CatalogExecutionBinding& catalog, std::string_view generationRoot,
    const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const std::shared_ptr<StorageReadLease>& lease,
    uint64_t taskDeadlineEpochMs, StorageReadLease::Deadline until,
    std::span<char> scratch, const std::function<void(std::string_view)>& consume,
    const std::string& workerCaBundle = {});

}  // namespace pangrova::resource
