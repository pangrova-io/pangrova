#pragma once

#include <cstdint>
#include <iosfwd>
#include <memory>
#include <string>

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
  virtual ArtifactObjectRevision putVersionedFile(std::istream& source, const std::string& uri,
      uint64_t size, const std::string& sha256, facebook::velox::memory::MemoryPool* pool) = 0;
  virtual void readVersionRange(const ArtifactObjectRevision& object,
      uint64_t offset, uint64_t count, char* destination) = 0;

 protected:
  ScopedArtifactStorage() = default;
};

// The current public artifact receipt is explicitly S3-only. An OSS source
// reader is not an artifact owner and cannot admit OSS writes or reclamation.
std::unique_ptr<ScopedArtifactStorage> openScopedArtifactStorage(
    ArtifactObjectProvider provider, const std::string& binding);

}  // namespace pangrova::resource
