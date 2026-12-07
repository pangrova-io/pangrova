#pragma once

#include <cstdint>
#include <functional>
#include <iosfwd>
#include <span>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

#include "engine/resource/ArtifactObjectDraft.h"
#include "engine/resource/ArtifactObjectRevision.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskObjectReadBudget.h"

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
    if (!draft.uri().starts_with(artifactObjectProviderScheme(expectedProvider))) {
      throw std::invalid_argument("Prepared artifact differs from its scoped provider");
    }
    auto original = putPreparedVersion(source, draft, pool);
    if (original.provider() != expectedProvider || !draft.matches(original)) {
      throw std::logic_error("Prepared artifact differs from its original provider acknowledgement");
    }
    return original;
  }

  // Neither caller nor provider can bypass the common immutable version
  // envelope and bounded payload window. Provider owns actual route/receipt
  // verification and joined transport.
  void readVersionRange(const ArtifactObjectRevision& original,
      uint64_t offset, uint64_t count, char* destination) {
    if (original.provider() != provider() || !destination || count == 0 || count > kExactReadRangeBytes) {
      throw std::invalid_argument("Invalid scoped artifact version range");
    }
    requireExactReadRange(original.size(), offset, count);
    readOriginalVersionRange(original, offset, count, destination);
  }

  // Materialize a retained original version to caller-owned private output,
  // using bounded scratch and exactly one charge per backend window. The
  // caller retains its original task/credential/cache lifecycle owner until
  // the output and any failure cleanup have completed.
  void copyVersionedFile(const ArtifactObjectRevision& original, std::span<char> scratch,
      TaskObjectReadBudget& budget, const std::function<void(std::string_view)>& consume,
      const std::function<void()>& checkpoint) {
    if (original.provider() != provider() || scratch.empty() || scratch.size() > kExactReadRangeBytes) {
      throw std::invalid_argument("Invalid scoped artifact materialization");
    }
    copyExactFileRanges({original.sha256(), original.size()}, scratch,
        [&](uint64_t offset, std::span<char> window) -> std::string_view {
          auto attempt = budget.begin(window.size());
          checkpoint();
          attempt.startCall();
          readVersionRange(original, offset, window.size(), window.data());
          attempt.completeCall(window.size());
          return {window.data(), window.size()};
        }, consume, checkpoint);
  }

 protected:
  ScopedArtifactStorage() = default;

  virtual void readOriginalVersionRange(const ArtifactObjectRevision& original,
      uint64_t offset, uint64_t count, char* destination) = 0;

  virtual ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool) = 0;
};

// The public artifact receipt admits both S3 and OSS providers when the
// Native OSS backend is linked; without PANGROVA_LINK_OSS_READER, OSS is
// rejected at the factory boundary.
std::unique_ptr<ScopedArtifactStorage> openScopedArtifactStorage(
    ArtifactObjectProvider provider, const std::string& binding);

}  // namespace pangrova::resource
