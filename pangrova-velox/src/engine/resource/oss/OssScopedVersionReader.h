#pragma once

#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/ScopedObjectVersionReader.h"
#include "engine/resource/storage/lease/ScopedVersionReadLease.h"
#include "engine/resource/storage/lease/StorageReadLease.h"

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::split { struct ExactSourceIdentity; }

namespace pangrova::resource {

// The opt-in Worker link and qualification probe share this signer. Trust material
// is Worker-local, never supplied by the split or an external signed URL.
std::unique_ptr<ScopedObjectVersionReader> openPrivateOssSourceReader(
    const protocol::v2::DataSplit& split,
    const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const std::string& workerCaBundle = {});

// Existing private provider, borrowing a member of an already validated
// original group. Does not change the ordinary OSS admission policy.
std::unique_ptr<ScopedObjectVersionReader> openPrivateOssSourceReader(
    const split::ExactSourceIdentity& source, const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const std::string& workerCaBundle = {});

// One private original retained object reader. The caller owns its original
// publication/member proof and existing task lease; this opens only the
// same actual OSS route and returns the joined reader under that lease.
ScopedVersionReadLease openPrivateOssRetainedObjectReader(
    const protocol::v2::ExactObjectRevisionRef& original, std::string_view uri,
    const protocol::v2::CatalogExecutionBinding& catalog, std::string_view root,
    ExactObjectRouteProfile profile, const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, std::shared_ptr<StorageReadLease> lease,
    uint64_t taskDeadlineEpochMs, StorageReadLease::Deadline until,
    const std::string& workerCaBundle = {});

// Private read-only artifact qualification; the already retained original
// revision is supplied by a trusted owner in the common typed ArtifactObject
// wire, never reconstructed from a path or current HEAD. Its URI, original
// receipt and content digest belong to the same artifact owner. The consumer writes
// exclusively to caller-owned private output, published only after success.
void readPrivateOssArtifact(const protocol::v2::ArtifactObject& object,
    const protocol::v2::CatalogExecutionBinding& catalog, std::string_view generationRoot,
    const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const std::shared_ptr<StorageReadLease>& lease,
    uint64_t taskDeadlineEpochMs, StorageReadLease::Deadline until,
    std::span<char> scratch, const std::function<void(std::string_view)>& consume,
    const std::string& workerCaBundle = {});

}  // namespace pangrova::resource
