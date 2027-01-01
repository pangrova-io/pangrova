#pragma once

#include <memory>
#include <string>

#include "engine/resource/ScopedObjectVersionReader.h"
#include "engine/resource/ArtifactObjectRevision.h"
#include "pangrova_fs_ffi.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::split { struct ExactSourceIdentity; }

namespace pangrova::resource {

// Private provider implementation; opening independently validates the
// original route as does the shared exact-source factory.
std::unique_ptr<ScopedObjectVersionReader> openScopedS3SourceReader(
    const protocol::v2::DataSplit& selected,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

// Internal positive identity already proved by the original source/merge-group
// owner. The provider still checks its exact scope and opens the same ABI.
std::unique_ptr<ScopedObjectVersionReader> openScopedS3SourceReader(
    const split::ExactSourceIdentity& source,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

// Only the scalar index factory selects the already validated split binding.
using S3IndexStorage = std::unique_ptr<PangrovaFsS3Storage, decltype(&pangrova_fs_s3_close)>;
S3IndexStorage openScopedS3IndexStorage(const protocol::v2::ObjectStoreExecutionBinding& storage);

struct S3VersionReaderCloser {
  void operator()(PangrovaFsVersionReader* reader) const noexcept { pangrova_fs_version_reader_close(reader); }
};
using S3VersionReaderHandle = std::unique_ptr<PangrovaFsVersionReader, S3VersionReaderCloser>;

// Transfer ownership only after the original authority has opened the version.
std::unique_ptr<ScopedObjectVersionReader> adoptS3VersionReader(S3VersionReaderHandle reader);

// The artifact route already has its exact scoped provider receipt. It
// shares the same direct bounded reader without inventing a source split.
// Bottom-level exact S3 transport. Its caller must independently validate the original managed or artifact scope.
std::unique_ptr<ScopedObjectVersionReader> openScopedS3VersionReader(
    const PangrovaFsS3Storage* storage, const std::string& uri, const std::string& version, uint64_t size);

std::unique_ptr<ScopedObjectVersionReader> openScopedS3ArtifactReader(
    const PangrovaFsS3Storage* storage, const ArtifactObjectRevision& original);

}  // namespace pangrova::resource
