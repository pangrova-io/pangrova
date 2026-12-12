#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <iosfwd>
#include <span>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include "engine/resource/ArtifactObjectDraft.h"
#include "engine/resource/ArtifactObjectRevision.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/ScopedObjectVersionReader.h"
#include "engine/resource/TaskBudgetFileRanges.h"

namespace facebook::velox::memory { class MemoryPool; }

namespace pangrova::resource {
class ScopedMultipartTransport;
struct OriginalOssBlobRoute;
struct NativeMultipartWritePolicy;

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
  // The caller's checkpoint is used only before joined provider publication.
  // A returned original receipt must reach the caller before any later check.
  ArtifactObjectRevision putVersionedFile(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool, const std::function<void()>& checkpoint = {}) {
    const auto expectedProvider = provider();
    if (!draft.uri().starts_with(artifactObjectProviderScheme(expectedProvider))) {
      throw std::invalid_argument("Prepared artifact differs from its scoped provider");
    }
    if (checkpoint) checkpoint();
    auto original = putPreparedVersion(source, draft, pool, checkpoint);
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
    if (requiresCopyStat()) throw std::invalid_argument("This artifact requires a budgeted exact-version stat");
    requireExactReadRange(original.size(), offset, count);
    auto reader = requireOriginalReader(original);
    reader->readRange(offset, count, destination);
  }

  // Materialize a retained original version to caller-owned private output.
  // Reserve the complete immutable payload once, before any range request.
  // Each joined provider call reports actual returned bytes; the common owner
  // remains active through output consumption and final digest verification.
  void copyVersionedFile(const ArtifactObjectRevision& original, std::span<char> scratch,
      TaskObjectReadBudget& budget, const std::function<void(std::string_view)>& consume,
      const std::function<void()>& checkpoint) {
    copyVersioned(original, scratch, budget, nullptr, consume, checkpoint);
  }

  // Consume the output readback allowance already reserved by the same
  // task before its original provider publication.
  void copyReservedVersionedFile(const ArtifactObjectRevision& original, std::span<char> scratch,
      TaskObjectReadBudget& budget, TaskObjectReadBudget::Attempt& reserved,
      const std::function<void(std::string_view)>& consume, const std::function<void()>& checkpoint) {
    copyVersioned(original, scratch, budget, &reserved, consume, checkpoint);
  }

 protected:
  ScopedArtifactStorage() = default;
  virtual bool requiresCopyStat() const noexcept { return false; }

  virtual std::unique_ptr<ScopedObjectVersionReader> openOriginalVersion(
      const ArtifactObjectRevision& original) = 0;

  virtual ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool, const std::function<void()>& checkpoint) = 0;

 private:
  void copyVersioned(const ArtifactObjectRevision& original, std::span<char> scratch,
      TaskObjectReadBudget& budget, TaskObjectReadBudget::Attempt* reserved,
      const std::function<void(std::string_view)>& consume, const std::function<void()>& checkpoint) {
    if (original.provider() != provider() || scratch.empty() || scratch.size() > kExactReadRangeBytes) {
      throw std::invalid_argument("Invalid scoped artifact materialization");
    }
    // Open lazily after whole-file budget admission and its first entered
    // operation. One immutable provider reader survives every joined window.
    std::unique_ptr<ScopedObjectVersionReader> reader;
    // Keep the original task cancellation visible while a synchronous provider
    // range is in flight, not only between ranges. The attempt already owns
    // the call and byte accounting; do not enter or charge it a second time.
    ScopedRangeReadContext context;
    context.stopped = [&budget] { return budget.stopped(); };
    const auto read = [&](uint64_t offset, std::span<char> window) -> std::string_view {
      requireExactReadRange(original.size(), offset, window.size());
      if (!reader) reader = requireOriginalReader(original);
      reader->readRange(offset, window.size(), window.data(), context);
      return {window.data(), window.size()};
    };
    const FileContentIdentity expected{original.sha256(), original.size()};
    requireFileRangeCopyInputs(expected, scratch, read, consume, checkpoint);
    std::optional<TaskObjectReadBudget::Attempt> owned;
    if (!reserved) {
      checkpoint();
      owned.emplace(budget.begin(expected.size));
      reserved = &*owned;
    }
    if (requiresCopyStat()) {
      reserved->requireUnusedPayloadReservation(budget, expected.size);
      checkpoint();
      reader = requireOriginalReader(original);
      auto metadata = budget.begin(0, TaskObjectReadBudget::Operation::METADATA);
      ScopedRangeReadContext stat;
      stat.deadline = ScopedRangeReadContext::Clock::now() + std::chrono::seconds(30);
      stat.stopped = [&] { checkpoint(); return budget.stopped(); };
      stat.beforeCall = [&] { checkpoint(); metadata.startCall(); };
      const auto observed = reader->statExact(stat);
      metadata.completeCall(0);
      if (observed.version != original.version() || observed.size != expected.size) {
        throw std::runtime_error("Exact artifact stat differs from its original version or size");
      }
    }
    copyReservedFileRanges(expected, scratch, budget, *reserved, read, consume, checkpoint);
  }

  std::unique_ptr<ScopedObjectVersionReader> requireOriginalReader(const ArtifactObjectRevision& original) {
    auto reader = openOriginalVersion(original);
    if (!reader) throw std::logic_error("Scoped artifact has no original version reader");
    return reader;
  }
};

// The public artifact receipt admits both S3 and OSS providers when the
// Native OSS backend is linked; without PANGROVA_LINK_OSS_READER, OSS is
// rejected at the factory boundary.
std::unique_ptr<ScopedArtifactStorage> openScopedArtifactStorage(
    ArtifactObjectProvider provider, const std::string& binding);

/** Private original Blob CREATE, never a generic artifact qualification or an ordinary writer. */
std::unique_ptr<ScopedArtifactStorage> openScopedOriginalOssBlobStorage(const std::string& binding,
    const OriginalOssBlobRoute& original, std::string_view exactChild);

// Same scoped provider factory, with explicit original multipart transport
// selection with the caller's explicit original policy. S3 uses the existing
// runtime's initialized AWS SDK. No fallback to single PUT or inferred policy.
std::unique_ptr<ScopedMultipartTransport> openScopedMultipartTransport(
    ArtifactObjectProvider provider, const std::string& binding, std::string_view uri,
    const NativeMultipartWritePolicy& policy, const std::string& workerCaBundle = {});

}  // namespace pangrova::resource
