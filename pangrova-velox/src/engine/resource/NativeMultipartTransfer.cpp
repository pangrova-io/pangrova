#include "engine/resource/NativeMultipartTransfer.h"
#include "engine/resource/ScopedArtifactStorage.h"

#include <algorithm>
#include <istream>
#include <stdexcept>
#include <streambuf>
#include <utility>

namespace pangrova::resource {
namespace {
// A non-owning seekable input stream over the exact bytes in one caller-owned
// part. The synchronous provider must join before that part can be reused.
class PartBuffer final : public std::streambuf {
 public:
  explicit PartBuffer(std::span<char> bytes) {
    setg(bytes.data(), bytes.data(), bytes.data() + bytes.size());
  }

 protected:
  pos_type seekoff(off_type offset, std::ios_base::seekdir direction,
      std::ios_base::openmode mode) override {
    if ((mode & std::ios_base::in) == 0 || (mode & std::ios_base::out) != 0) return pos_type(off_type(-1));
    const off_type length = egptr() - eback();
    const off_type base = direction == std::ios_base::beg ? 0
        : direction == std::ios_base::cur ? gptr() - eback()
        : direction == std::ios_base::end ? length : -1;
    if (base < 0 || offset < -base || offset > length - base) return pos_type(off_type(-1));
    const off_type next = base + offset;
    setg(eback(), eback() + next, egptr());
    return pos_type(next);
  }

  pos_type seekpos(pos_type position, std::ios_base::openmode mode) override {
    return seekoff(static_cast<off_type>(position), std::ios_base::beg, mode);
  }
};

class PartStream final : public std::iostream {
 public:
  explicit PartStream(std::span<char> bytes) : std::iostream(nullptr), buffer_(bytes) {
    rdbuf(&buffer_);
  }

 private:
  PartBuffer buffer_;
};

uint32_t partCount(uint64_t bytes) {
  if (bytes <= NativeMultipartTransfer::kPartBytes || bytes > NativeMultipartTransfer::kMaximumObjectBytes) {
    throw std::invalid_argument("Multipart object differs from the current bounded chunk contract");
  }
  return static_cast<uint32_t>(1 + (bytes - 1) / NativeMultipartTransfer::kPartBytes);
}

uint64_t partSize(uint64_t size, uint32_t part) {
  if (part == 0 || part > partCount(size)) throw std::invalid_argument("Invalid multipart part number");
  return std::min<uint64_t>(NativeMultipartTransfer::kPartBytes,
      size - (part - 1ULL) * NativeMultipartTransfer::kPartBytes);
}

void requireOriginalUpload(const NativeMultipartUploadReceipt& upload, const NativeMultipartTarget& target) {
  if (upload.target != target || upload.uploadId.empty()) {
    throw std::logic_error("Multipart upload does not identify its durable draft");
  }
}

void requireOriginalPart(const NativeMultipartPartReceipt& part, const NativeMultipartUploadReceipt& upload,
    uint32_t number) {
  if (part.uploadId != upload.uploadId || part.partNumber != number
      || part.size != partSize(upload.target.size, number) || part.etag.empty()) {
    throw std::logic_error("Multipart ACK differs from its exact original part");
  }
}

void requireOriginalCompletion(const NativeMultipartCompletionReceipt& receipt,
    const NativeMultipartUploadReceipt& upload) {
  if (receipt.upload != upload || receipt.versionId.empty() || receipt.etag.empty()) {
    throw std::logic_error("Multipart completion differs from its original upload");
  }
}

void requireDraft(const NativeMultipartState& state, const ArtifactObjectDraft& draft) {
  NativeMultipartTarget target{draft.uri(), draft.content().size};
  const auto count = partCount(target.size);
  if (state.target != target || state.sha256 != draft.content().sha256 || state.acknowledgedParts > count) {
    throw std::logic_error("Multipart journal differs from its exact prepared draft");
  }
  const bool beforeUpload = state.phase == NativeMultipartPhase::RESERVED
      || state.phase == NativeMultipartPhase::INITIATING;
  if (beforeUpload == state.upload.has_value() || (beforeUpload && state.acknowledgedParts != 0)
      || (state.phase == NativeMultipartPhase::COMPLETED) != state.completion.has_value()) {
    throw std::logic_error("Multipart original journal cursor is incomplete");
  }
  if (state.upload) requireOriginalUpload(*state.upload, target);
  if (state.completion) {
    if (state.acknowledgedParts != count) throw std::logic_error("Multipart completion has incomplete parts");
    requireOriginalCompletion(*state.completion, *state.upload);
  }
  if (state.verification && (!state.completion
      || state.verification->target != target || state.verification->sha256 != state.sha256
      || state.verification->versionId != state.completion->versionId)) {
    throw std::logic_error("Multipart readback differs from original completed draft");
  }
}


void requireUploadRequest(const ArtifactObjectDraft& draft, uint32_t ordinal,
    std::span<char> partBuffer, const std::function<void()>& checkpoint) {
  (void)partCount(draft.content().size);
  if (!checkpoint || partBuffer.size() != NativeMultipartTransfer::kPartBytes || ordinal >= 1024) {
    throw std::invalid_argument("Multipart requires its task-owned bounded part and live owner");
  }
}

void requirePublishablePhase(const NativeMultipartState& state) {
  if (state.phase != NativeMultipartPhase::COMPLETED && state.phase != NativeMultipartPhase::RESERVED &&
      state.phase != NativeMultipartPhase::UPLOADING) {
    throw std::runtime_error("Multipart has unresolved original provider evidence");
  }
}

NativeMultipartCompletionReceipt uploadReserved(std::istream& source, const ArtifactObjectDraft& draft,
    std::span<char> partBuffer, const ScopedMultipartTransport& transport, NativeMultipartJournal& journal,
    const NativeMultipartState& state, const std::string& encryption, const std::string& kmsKey,
    const std::function<void()>& checkpoint) {
  const auto count = partCount(draft.content().size);
  requireDraft(state, draft);
  requirePublishablePhase(state);
  if (state.phase == NativeMultipartPhase::COMPLETED) return *state.completion;

  // Reuse the original opened spool, including previously ACKed part windows.
  // Only complete digest verification permits the provider's completion.
  rewindFileContent(source);
  ExactFilePayloadReader payload(source, draft.content());
  NativeMultipartUploadReceipt upload{state.target, {}};
  if (state.phase == NativeMultipartPhase::RESERVED) {
    checkpoint();
    journal.beginInitiation();
    upload = transport.begin(state.target, encryption, kmsKey);
    requireOriginalUpload(upload, state.target);
    journal.recordUpload(upload);
  } else {
    upload = *state.upload;
  }
  std::vector<std::string> checksums(count);
  for (uint32_t number = 1; number <= count; ++number) {
    checkpoint();
    const auto expected = partSize(state.target.size, number);
    const auto bytes = payload.readNext(partBuffer.first(expected));
    if (bytes.size() != expected) throw FileContentError("Multipart spool window is incomplete");
    if (number <= state.acknowledgedParts) {
      PartStream stream(partBuffer.first(expected));
      checksums[number - 1] = transport.resumedPartChecksum(stream);
      continue;
    }
    auto stream = std::make_shared<PartStream>(partBuffer.first(expected));
    checkpoint();
    journal.beginPart(number);
    const auto receipt = transport.uploadPart(upload, number, stream, expected);
    requireOriginalPart(receipt, upload, number);
    // Preserve the original ACK before any later checkpoint or reuse.
    journal.recordPart(receipt);
    checksums[number - 1] = receipt.checksumCrc32;
  }
  payload.finish();

  std::vector<NativeMultipartPartReceipt> original;
  original.reserve(count);
  while (original.size() < count) {
    checkpoint();
    auto page = journal.partsAfter(static_cast<uint32_t>(original.size()));
    if (page.empty() || page.size() > count - original.size()) {
      throw std::logic_error("Multipart journal part cohort is incomplete");
    }
    for (auto& part : page) {
      requireOriginalPart(part, upload, static_cast<uint32_t>(original.size() + 1));
      part.checksumCrc32 = std::move(checksums[original.size()]);
      original.push_back(std::move(part));
    }
  }
  checkpoint();
  journal.beginCompletion();
  auto receipt = transport.complete(upload, original);
  requireOriginalCompletion(receipt, upload);
  journal.recordCompletion(receipt);
  return receipt;
}

NativeMultipartReadback verifyReserved(const ArtifactObjectDraft& draft, uint32_t ordinal,
    std::span<char> scratch, ScopedArtifactStorage& independent, TaskObjectReadBudget& readBudget,
    TaskObjectReadBudget::Attempt* reserved, NativeMultipartJournal& journal,
    const std::function<void()>& checkpoint) {
  if (!checkpoint || ordinal >= 1024 || scratch.empty() || scratch.size() > kExactReadRangeBytes) {
    throw std::invalid_argument("Multipart readback requires an independent exact reader and task grant");
  }
  checkpoint();
  const auto state = journal.load(ordinal);
  requireDraft(state, draft);
  if (state.phase != NativeMultipartPhase::COMPLETED) {
    throw std::runtime_error("Multipart readback requires the already durable original COMPLETE acknowledgement");
  }
  const auto provider = independent.provider();
  const ArtifactObjectRevision original(provider, draft.uri(), state.completion->versionId,
      draft.content().size, draft.content().sha256);
  const NativeMultipartReadback expected{provider, state.target, original.version(), original.sha256()};
  if (state.verification) {
    if (*state.verification != expected) throw std::logic_error("Multipart readback differs from original provider");
    return *state.verification;
  }
  // The shared file reader measures every joined range and verifies the
  // complete actual SHA-256 against the original draft. Only a successful
  // whole-file comparison may produce the independently verified identity.
  if (reserved) {
    independent.copyReservedVersionedFile(original, scratch, readBudget, *reserved,
        [](std::string_view) {}, checkpoint);
  } else {
    independent.copyVersionedFile(original, scratch, readBudget,
        [](std::string_view) {}, checkpoint);
  }
  journal.recordVerified(expected);
  return expected;
}

}  // namespace

NativeMultipartCompletionReceipt NativeMultipartTransfer::upload(
    std::istream& source, const ArtifactObjectDraft& draft, uint32_t ordinal,
    std::span<char> partBuffer, const ScopedMultipartTransport& transport,
    NativeMultipartJournal& journal, const std::string& encryption, const std::string& kmsKey,
    const std::function<void()>& checkpoint) {
  requireUploadRequest(draft, ordinal, partBuffer, checkpoint);
  checkpoint();
  auto state = journal.reserve(draft, ordinal);
  return uploadReserved(source, draft, partBuffer, transport, journal, state, encryption, kmsKey, checkpoint);
}

NativeMultipartReadback NativeMultipartTransfer::verifyOriginal(const ArtifactObjectDraft& draft, uint32_t ordinal,
    std::span<char> scratch, ScopedArtifactStorage& independent, TaskObjectReadBudget& readBudget,
    NativeMultipartJournal& journal, const std::function<void()>& checkpoint) {
  return verifyReserved(draft, ordinal, scratch, independent, readBudget, nullptr, journal, checkpoint);
}

ArtifactObjectRevision NativeMultipartTransfer::publishVerified(
    std::istream& source, const ArtifactObjectDraft& draft, uint32_t ordinal,
    std::span<char> partBuffer, const ScopedMultipartTransport& transport,
    ScopedArtifactStorage& independent, TaskObjectReadBudget& readBudget,
    const NativeMultipartJournalFactory& journals, const std::string& encryption,
    const std::string& kmsKey, const std::function<void()>& checkpoint) {
  if (!checkpoint || partBuffer.size() != kPartBytes || encryption.empty() ||
      !draft.uri().starts_with(artifactObjectProviderScheme(independent.provider()))) {
    throw std::invalid_argument("Multipart publication requires its original provider and live task allocation");
  }
  auto journal = journals.create(ordinal);
  if (!journal) throw std::logic_error("Multipart publication has no original ordinal control");
  requireUploadRequest(draft, ordinal, partBuffer, checkpoint);
  checkpoint();
  const auto state = journal->reserve(draft, ordinal);
  requireDraft(state, draft);
  requirePublishablePhase(state);
  // Reserve the whole independent output read before initiating any new
  // provider operation. The same task Attempt owns all later exact ranges.
  // A previously verified durable result requires neither a second debit nor I/O.
  std::optional<TaskObjectReadBudget::Attempt> reserved;
  if (!state.verification) reserved.emplace(readBudget.begin(draft.content().size));
  auto completion = uploadReserved(source, draft, partBuffer, transport, *journal, state,
      encryption, kmsKey, checkpoint);
  if (!state.verification) {
    checkpoint();
    transport.verifyCompletedPolicy(completion);
  }
  auto readback = verifyReserved(draft, ordinal, partBuffer, independent, readBudget,
      reserved ? &*reserved : nullptr, *journal, checkpoint);
  if (readback.versionId != completion.versionId || readback.target != completion.upload.target ||
      readback.sha256 != draft.content().sha256) {
    throw std::logic_error("Multipart publication differs from its original completion and readback");
  }
  return ArtifactObjectRevision(readback.provider, readback.target.uri, readback.versionId,
      readback.target.size, readback.sha256);
}

void NativeMultipartTransfer::abortKnown(const ArtifactObjectDraft& draft, uint32_t ordinal,
    const ScopedMultipartTransport& transport, NativeMultipartJournal& journal,
    const std::function<void()>& checkpoint) {
  if (!checkpoint || ordinal >= 1024) throw std::invalid_argument("Multipart requires its live original owner");
  checkpoint();
  auto state = journal.load(ordinal);
  requireDraft(state, draft);
  if (state.phase == NativeMultipartPhase::ABORTED) return;
  if (state.phase != NativeMultipartPhase::UPLOADING) {
    throw std::runtime_error("Multipart abort requires a known, joined original upload");
  }
  checkpoint();
  journal.beginAbort();
  transport.abort(*state.upload);
  journal.recordAbort(*state.upload);
}

}  // namespace pangrova::resource
