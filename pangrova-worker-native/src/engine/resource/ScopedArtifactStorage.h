#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "engine/resource/ScopedObjectVersionReader.h"

namespace facebook::velox::memory { class MemoryPool; }

namespace pangrova::split { struct ExactSourceIdentity; }

namespace pangrova::resource {

// Scoped, version-aware backend I/O. Native task identity and root membership
// are resolved before construction; credentials stay inside the Worker.
class ScopedArtifactStorage final {
 public:
  explicit ScopedArtifactStorage(const std::string& binding);
  ~ScopedArtifactStorage();
  ScopedArtifactStorage(const ScopedArtifactStorage&) = delete;
  ScopedArtifactStorage& operator=(const ScopedArtifactStorage&) = delete;

  std::string putVersionedFile(const std::string& local_path, const std::string& uri,
      uint64_t size, const std::string& sha256, facebook::velox::memory::MemoryPool* pool);
  void readVersionRange(const std::string& uri, const std::string& version,
      uint64_t object_size, uint64_t offset, uint64_t count, char* destination);

  std::unique_ptr<ScopedObjectVersionReader> openSourceReader(
      const split::ExactSourceIdentity& source, const std::string& tenant) const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace pangrova::resource
