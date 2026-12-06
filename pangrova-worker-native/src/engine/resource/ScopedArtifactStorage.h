#pragma once

#include <cstdint>
#include <iosfwd>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

#include "engine/resource/ArtifactObjectDraft.h"
#include "engine/resource/ArtifactObjectRevision.h"

namespace facebook::velox::memory { class MemoryPool; }

namespace pangrova::resource {

// Scoped, version-aware artifact owner SPI. Native task identity and root
// membership are resolved before construction; credentials stay in Worker
// provider implementations. Range bytes are verified against the complete
// content digest by the caller when materializing an object.
class ScopedArtifactStorage {
 public:
  virtual ~ScopedArtifactStorage() = default;
  ScopedArtifactStorage(const ScopedArtifactStorage&) = delete;
  ScopedArtifactStorage& operator=(const ScopedArtifactStorage&) = delete;

  virtual ArtifactObjectProvider provider() const noexcept = 0;

  // One prepared intent from the original spool crosses this SPI. The scoped
  // provider retains all deployment admission, joined I/O and acknowledgement
  // ownership; this common boundary verifies the resulting original identity.
  ArtifactObjectRevision putVersionedFile(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool) {
    const auto expectedProvider = provider();
    std::string_view scheme;
    switch (expectedProvider) {
      case ArtifactObjectProvider::S3: scheme = "s3://"; break;
      case ArtifactObjectProvider::OSS: scheme = "oss://"; break;
      default: throw std::invalid_argument("Unknown scoped artifact provider");
    }
    if (!draft.uri().starts_with(scheme)) {
      throw std::invalid_argument("Prepared artifact differs from its scoped provider");
    }
    auto original = putPreparedVersion(source, draft, pool);
    if (original.provider() != expectedProvider || !draft.matches(original)) {
      throw std::logic_error("Prepared artifact differs from its original provider acknowledgement");
    }
    return original;
  }

  virtual void readVersionRange(const ArtifactObjectRevision& object,
      uint64_t offset, uint64_t count, char* destination) = 0;

 protected:
  ScopedArtifactStorage() = default;

  virtual ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool) = 0;
};

// The public artifact receipt admits both S3 and OSS providers when the
// Native OSS backend is linked; without PANGROVA_LINK_OSS_READER, OSS is
// rejected at the factory boundary.
std::unique_ptr<ScopedArtifactStorage> openScopedArtifactStorage(
    ArtifactObjectProvider provider, const std::string& binding);

}  // namespace pangrova::resource
