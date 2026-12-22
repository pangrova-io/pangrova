#pragma once

#include <functional>
#include <iosfwd>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "engine/resource/ArtifactObjectDraft.h"
#include "engine/resource/NativeMultipartReceipts.h"

namespace pangrova::resource {

// An already scoped provider transport. Multipart selection, durable sequencing,
// content verification and publication ownership remain outside the SDK.
class ScopedMultipartTransport {
 public:
  virtual ~ScopedMultipartTransport() = default;
  virtual NativeMultipartUploadReceipt begin(const NativeMultipartTarget& target,
      const std::string& encryption, const std::string& kmsKey = {}) const = 0;
  virtual NativeMultipartPartReceipt uploadPart(const NativeMultipartUploadReceipt& upload,
      uint32_t partNumber, const std::shared_ptr<std::iostream>& source, uint64_t size) const = 0;
  virtual NativeMultipartCompletionReceipt complete(const NativeMultipartUploadReceipt& upload,
      std::span<const NativeMultipartPartReceipt> parts) const = 0;
  // Only transports with a part checksum in their completion protocol need this.
  virtual std::string resumedPartChecksum(std::iostream&) const { return {}; }
  // Provider-specific policy checks run after the immutable completion is journaled,
  // before the independent reader can attest to that version.
  virtual void verifyCompletedPolicy(const NativeMultipartCompletionReceipt&) const {}
  virtual void abort(const NativeMultipartUploadReceipt& upload) const = 0;
};

class ScopedArtifactStorage;
class TaskObjectReadBudget;

enum class NativeMultipartPhase {
  RESERVED, INITIATING, UPLOADING, PART_ISSUED, COMPLETING, COMPLETED, ABORTING, ABORTED
};

/** A complete measured independent exact-version readback of the original ACK. */
struct NativeMultipartReadback {
  ArtifactObjectProvider provider;
  NativeMultipartTarget target;
  std::string versionId;
  std::string sha256;
  bool operator==(const NativeMultipartReadback&) const = default;
};

struct NativeMultipartState {
  NativeMultipartTarget target;
  std::string sha256;
  NativeMultipartPhase phase;
  std::optional<NativeMultipartUploadReceipt> upload;
  uint32_t acknowledgedParts;
  std::optional<NativeMultipartCompletionReceipt> completion;
  std::optional<NativeMultipartReadback> verification = std::nullopt;
};

// A synchronous, already issued generation-page journal. The actual control
// owner commits each START/ACK before returning. Neither an in-memory cursor
// nor an observed current provider object may stand in for this authority.
class NativeMultipartJournal {
 public:
  virtual ~NativeMultipartJournal() = default;
  virtual NativeMultipartState reserve(const ArtifactObjectDraft& draft, uint32_t ordinal) = 0;
  virtual NativeMultipartState load(uint32_t ordinal) = 0;
  virtual void beginInitiation() = 0;
  virtual void recordUpload(const NativeMultipartUploadReceipt& receipt) = 0;
  virtual void beginPart(uint32_t number) = 0;
  virtual void recordPart(const NativeMultipartPartReceipt& receipt) = 0;
  virtual std::vector<NativeMultipartPartReceipt> partsAfter(uint32_t after) = 0;
  virtual void beginCompletion() = 0;
  virtual void recordCompletion(const NativeMultipartCompletionReceipt& receipt) = 0;
  virtual void recordVerified(const NativeMultipartReadback& receipt) = 0;
  virtual void beginAbort() = 0;
  virtual void recordAbort(const NativeMultipartUploadReceipt& receipt) = 0;
};

// Task-owned source of independent ordinal journals. It is not a provider,
// transport or process-global authority.
class NativeMultipartJournalFactory {
 public:
  virtual ~NativeMultipartJournalFactory() = default;
  virtual std::unique_ptr<NativeMultipartJournal> create(uint32_t ordinal) const = 0;
};

// Drives the current explicitly bounded ordered tabular object contract using
// one reusable task-owned part. The resulting ACK is not readback or publication.
class NativeMultipartTransfer final {
 public:
  static constexpr uint64_t kPartBytes = 8ULL * 1024 * 1024;
  static constexpr uint64_t kMaximumObjectBytes = 64ULL * 1024 * 1024;

  static NativeMultipartCompletionReceipt upload(
      std::istream& source, const ArtifactObjectDraft& draft, uint32_t ordinal,
      std::span<char> partBuffer, const ScopedMultipartTransport& transport,
      NativeMultipartJournal& journal, const std::string& encryption, const std::string& kmsKey,
      const std::function<void()>& checkpoint);

  // Use an independently scoped exact-version reader and its actual task
  // grant; no current-key observation or synthetic digest can verify the ACK.
  static NativeMultipartReadback verifyOriginal(const ArtifactObjectDraft& draft, uint32_t ordinal,
      std::span<char> scratch, ScopedArtifactStorage& independent, TaskObjectReadBudget& readBudget,
      NativeMultipartJournal& journal, const std::function<void()>& checkpoint);

  // Composes the joined original upload and independently measured readback
  // into one ordinary immutable writer result. No unverified version may
  // reach the reporting boundary.
  static ArtifactObjectRevision publishVerified(
      std::istream& source, const ArtifactObjectDraft& draft, uint32_t ordinal,
      std::span<char> partBuffer, const ScopedMultipartTransport& transport,
      ScopedArtifactStorage& independent, TaskObjectReadBudget& readBudget,
      const NativeMultipartJournalFactory& journals, const std::string& encryption,
      const std::string& kmsKey, const std::function<void()>& checkpoint);

  // Cancellation is an explicit joined original abort, not a replacement upload.
  // Unknown in-flight operations are deliberately left for owner recovery.
  static void abortKnown(const ArtifactObjectDraft& draft, uint32_t ordinal,
      const ScopedMultipartTransport& transport, NativeMultipartJournal& journal,
      const std::function<void()>& checkpoint);
};

}  // namespace pangrova::resource
