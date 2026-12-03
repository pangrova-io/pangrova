#pragma once

#include <cstdint>
#include <iosfwd>
#include <memory>
#include <string>

namespace facebook::velox::memory { class MemoryPool; }

namespace pangrova::resource {

// Scoped, version-aware backend I/O. Native task identity and root membership
// are resolved before construction; credentials stay inside the Worker.
class ScopedArtifactStorage final {
 public:
  explicit ScopedArtifactStorage(const std::string& binding);
  ~ScopedArtifactStorage();
  ScopedArtifactStorage(const ScopedArtifactStorage&) = delete;
  ScopedArtifactStorage& operator=(const ScopedArtifactStorage&) = delete;

  std::string putVersionedFile(std::istream& source, const std::string& uri,
      uint64_t size, const std::string& sha256, facebook::velox::memory::MemoryPool* pool);
  void readVersionRange(const std::string& uri, const std::string& version,
      uint64_t object_size, uint64_t offset, uint64_t count, char* destination);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace pangrova::resource
