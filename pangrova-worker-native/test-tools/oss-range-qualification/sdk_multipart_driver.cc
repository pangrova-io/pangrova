// Actual SDK provider calls, with a component-only recorded owner for the
// normal resume sequencing. PostgreSQL journal qualification is separate.
#include "engine/resource/ScopedArtifactStorage.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "engine/resource/oss/OssSdkMultipartClient.h"

#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <thread>

using namespace pangrova::resource;
namespace {

class RecordingJournal final : public NativeMultipartJournal {
 public:
  NativeMultipartState reserve(const ArtifactObjectDraft& draft, uint32_t ordinal) override {
    if (!state_) {
      ordinal_ = ordinal;
      state_ = NativeMultipartState{{draft.uri(), draft.content().size}, draft.content().sha256,
          NativeMultipartPhase::RESERVED, {}, 0, {}};
    }
    return load(ordinal);
  }

  NativeMultipartState load(uint32_t ordinal) override {
    if (!state_ || ordinal != ordinal_) throw std::logic_error("No original recorded draft");
    return *state_;
  }

  void beginInitiation() override { advance(NativeMultipartPhase::RESERVED, NativeMultipartPhase::INITIATING); }
  void recordUpload(const NativeMultipartUploadReceipt& original) override {
    advance(NativeMultipartPhase::INITIATING, NativeMultipartPhase::UPLOADING);
    state_->upload = original;
  }
  void beginPart(uint32_t number) override {
    if (number != parts_.size() + 1) throw std::logic_error("Unexpected part");
    advance(NativeMultipartPhase::UPLOADING, NativeMultipartPhase::PART_ISSUED);
  }
  void recordPart(const NativeMultipartPartReceipt& original) override {
    advance(NativeMultipartPhase::PART_ISSUED, NativeMultipartPhase::UPLOADING);
    parts_.push_back(original);
    state_->acknowledgedParts = parts_.size();
  }
  std::vector<NativeMultipartPartReceipt> partsAfter(uint32_t after) override {
    if (after >= parts_.size()) return {};
    // Force one-item pages to prove the common driver consumes a complete
    // ordered manifest rather than only the first metadata page.
    return {parts_.at(after)};
  }
  void beginCompletion() override { advance(NativeMultipartPhase::UPLOADING, NativeMultipartPhase::COMPLETING); }
  void recordCompletion(const NativeMultipartCompletionReceipt& original) override {
    advance(NativeMultipartPhase::COMPLETING, NativeMultipartPhase::COMPLETED);
    state_->completion = original;
  }
  void recordVerified(const NativeMultipartReadback& original) override {
    if (state_->phase != NativeMultipartPhase::COMPLETED) throw std::logic_error("Readback preceded completion");
    state_->verification = original;
  }
  void beginAbort() override { advance(NativeMultipartPhase::UPLOADING, NativeMultipartPhase::ABORTING); }
  void recordAbort(const NativeMultipartUploadReceipt& original) override {
    if (state_->upload != original) throw std::logic_error("Unexpected original abort");
    advance(NativeMultipartPhase::ABORTING, NativeMultipartPhase::ABORTED);
  }
  size_t acknowledged() const { return parts_.size(); }

 private:
  void advance(NativeMultipartPhase before, NativeMultipartPhase after) {
    if (!state_ || state_->phase != before) throw std::logic_error("Unexpected durable sequencing");
    state_->phase = after;
  }
  std::optional<NativeMultipartState> state_;
  std::vector<NativeMultipartPartReceipt> parts_;
  uint32_t ordinal_ = 0;
};

// The common storage path uses a freshly scoped real OSS exact version reader.
// This qualification wrapper has no write interface; it cannot manufacture an ACK.
class ReadbackStorage final : public ScopedArtifactStorage {
 public:
  explicit ReadbackStorage(std::shared_ptr<const OssProviderSession> session) : session_(std::move(session)) {}
  ArtifactObjectProvider provider() const noexcept override { return ArtifactObjectProvider::OSS; }

 private:
  std::unique_ptr<ScopedObjectVersionReader> openOriginalVersion(const ArtifactObjectRevision& original) override {
    return session_->openVersion(original.uri(), original.version(), original.size());
  }
  ArtifactObjectRevision putPreparedVersion(std::istream&, const ArtifactObjectDraft&,
      facebook::velox::memory::MemoryPool*, const std::function<void()>&) override {
    throw std::logic_error("Readback fixture does not write");
  }
  std::shared_ptr<const OssProviderSession> session_;
};

// Request cancellation only after the TLS fixture has started sending the
// original version. A range completing first is not evidence of joined cancel.
void cancelInFlightReadback(ScopedArtifactStorage& storage, const ArtifactObjectRevision& revision,
    std::span<char> buffer, const std::filesystem::path& issued) {
  using namespace std::chrono_literals;
  auto budget = std::make_shared<TaskObjectReadBudget>(revision.size());
  size_t delivered = 0;
  auto read = std::async(std::launch::async, [&] {
    try {
      storage.copyVersionedFile(revision, buffer, *budget,
          [&](std::string_view part) { delivered += part.size(); }, [] {});
      return false;
    } catch (const ScopedRangeReadError& error) {
      return error.status() == RangeStatus::REVOKED;
    }
  });
  const auto limit = std::chrono::steady_clock::now() + 20s;
  while (!std::filesystem::exists(issued) && std::chrono::steady_clock::now() < limit
      && read.wait_for(10ms) != std::future_status::ready) {}
  budget->stopAndDrain();
  const auto counts = budget->snapshot();
  if (!read.get() || !std::filesystem::exists(issued) || delivered || budget->activeReads()
      || counts.requested_bytes != revision.size() || counts.payload_calls != 1
      || counts.returned_bytes || counts.failed_calls != 1) {
    throw std::runtime_error("In-flight versioned readback did not cancel and drain its original task");
  }
}

struct StopAfterPart {};

}  // namespace

int main(int argc, char** argv) {
  if (argc != 4) return 1;
  const std::string bucket = "test-bucket", key = "native/component-multipart.bin";
  const std::string uri = "oss://" + bucket + "/" + key;
  constexpr uint64_t firstSize = NativeMultipartTransfer::kPartBytes, tailSize = 137;
  std::stringstream source(std::string(firstSize, 'a') + std::string(tailSize, 'b'));
  std::vector<char> partBuffer(firstSize);
  const auto checkpoint = [] {};
  const auto identity = inspectFileContent(source, std::span(partBuffer).first(64 * 1024));
  rewindFileContent(source);
  const auto draft = ArtifactObjectDraft::inspectReserved(source, uri, identity,
      std::span(partBuffer).first(64 * 1024), checkpoint);

  pangrova::protocol::v2::ObjectStoreExecutionBinding storage;
  storage.set_tenant_id("fixture-tenant");
  storage.set_warehouse_uri("oss://" + bucket + "/native");
  auto* catalog = storage.mutable_catalog();
  catalog->set_catalog_name("fixture");
  catalog->set_catalog_incarnation_id("component");
  catalog->set_catalog_revision(1);
  auto* settings = storage.mutable_oss();
  settings->set_endpoint(argv[1]);
  settings->set_region("cn-hangzhou");
  settings->set_access_key("fixture");
  settings->set_secret_key("fixture");
  settings->set_path_style_access(true);
  settings->set_tls_enabled(true);
  auto open = [&] { return openScopedOssMultipartClient(storage, uri, argv[2]); };

  try {
    RecordingJournal journal;
    {
      auto first = open();
      try {
        NativeMultipartTransfer::upload(source, draft, 0, partBuffer, *first, journal,
            "AES256", {}, [&] {
              if (journal.acknowledged() == 1) throw StopAfterPart{};
            });
        return 2;
      } catch (const StopAfterPart&) {
        const auto state = journal.load(0);
        if (state.phase != NativeMultipartPhase::UPLOADING || state.acknowledgedParts != 1) return 3;
        std::ofstream receipt(argv[3]);
        receipt << state.upload->uploadId << "\n" << journal.partsAfter(0).front().etag << "\n";
        if (!receipt) return 4;
      }
    }
    std::string version;
    {
      auto second = open();
      auto completion = NativeMultipartTransfer::upload(source, draft, 0, partBuffer, *second,
          journal, "AES256", {}, checkpoint);
      const auto replay = NativeMultipartTransfer::upload(source, draft, 0, partBuffer, *second,
          journal, "AES256", {}, checkpoint);
      if (completion.versionId != replay.versionId || completion.etag != replay.etag || journal.acknowledged() != 2) {
        return 5;
      }
      version = completion.versionId;
    }
    {
      ReadbackStorage independent(openScopedOssProviderSession(storage, argv[2]));
      auto budget = std::make_shared<TaskObjectReadBudget>(draft.content().size);
      auto observed = NativeMultipartTransfer::verifyOriginal(
          draft, 0, partBuffer, independent, *budget, journal, checkpoint);
      auto replay = NativeMultipartTransfer::verifyOriginal(
          draft, 0, partBuffer, independent, *budget, journal, checkpoint);
      const auto counters = budget->snapshot();
      if (observed != replay || observed.versionId != version || observed.sha256 != identity.sha256
          || counters.payload_calls != 2 || counters.requested_bytes != identity.size
          || counters.returned_bytes != identity.size) return 8;
      cancelInFlightReadback(independent,
          ArtifactObjectRevision(independent.provider(), draft.uri(), version, identity.size, identity.sha256),
          partBuffer, std::string(argv[3]) + ".reading");
      std::cout << "OSS_MULTIPART_COMPONENT " << version << " " << identity.size << "\n";
    }

    rewindFileContent(source);
    const auto canceled = ArtifactObjectDraft::inspectReserved(source,
        "oss://" + bucket + "/native/component-aborted.bin", identity,
        std::span(partBuffer).first(64 * 1024), checkpoint);
    RecordingJournal abandoned;
    {
      auto first = openScopedOssMultipartClient(storage, canceled.uri(), argv[2]);
      auto initial = abandoned.reserve(canceled, 1);
      abandoned.beginInitiation();
      abandoned.recordUpload(first->begin(initial.target, "AES256"));
    }
    {
      auto second = openScopedOssMultipartClient(storage, canceled.uri(), argv[2]);
      NativeMultipartTransfer::abortKnown(canceled, 1, *second, abandoned, checkpoint);
      NativeMultipartTransfer::abortKnown(canceled, 1, *second, abandoned, checkpoint);
      if (abandoned.load(1).phase != NativeMultipartPhase::ABORTED) return 9;
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 10;
  }
  return 0;
}
