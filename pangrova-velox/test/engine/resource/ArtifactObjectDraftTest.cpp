// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "TestMemoryHelper.h"
#include "TestTempDirectory.h"
#include "engine/resource/ArtifactObjectDraft.h"
#include "engine/resource/PreparedArtifactPayload.h"
#include "engine/resource/ScopedArtifactStorage.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace pangrova::resource {
namespace {

TEST(ArtifactObjectDraftTest, SharesOriginalContentAddressAcrossScopedProviders) {
  const std::string bytes("ordinary artifact bytes\0\xff\x10", 26);
  constexpr std::string_view suffix =
      "/TABULAR_DATA-530641882b171936bacd6216f600d0a813845f9d818c7e4759bf13fef5bc3adb.bin";
  for (const auto provider : {ArtifactObjectProvider::S3, ArtifactObjectProvider::OSS}) {
    const auto root = (provider == ArtifactObjectProvider::S3 ? std::string("s3://warehouse") :
        std::string("oss://warehouse")) + "/generation/attempt-original/chunk-0";
    std::istringstream source(bytes);
    std::array<char, 4> window{};
    const auto draft = ArtifactObjectDraft::inspect(source, root, "TABULAR_DATA", window);
    EXPECT_EQ(draft.uri(), root + std::string(suffix));
    EXPECT_EQ(draft.content().size, bytes.size());
    ArtifactObjectRevision original(provider, draft.uri(), "original-version",
        bytes.size(), draft.content().sha256);
    EXPECT_TRUE(draft.matches(original));
    rewindFileContent(source);
    std::string observed;
    copyExactFileContent(source, draft.content(), window, [&](std::string_view part) {
      EXPECT_LE(part.size(), window.size());
      observed.append(part);
    });
    EXPECT_EQ(observed, bytes);
  }
}

// A transport-free ordinary recording owner. Its positive fixture receipt
// tests common SPI composition, not physical S3/OSS backend qualification.
class RecordingArtifactStorage final : public ScopedArtifactStorage {
 public:
  explicit RecordingArtifactStorage(ArtifactObjectProvider provider, bool stat = false)
      : provider_(provider), stat_(stat) {}
  bool requiresCopyStat() const noexcept override { return stat_; }
  ArtifactObjectProvider provider() const noexcept override { return provider_; }
  const std::vector<std::pair<uint64_t, uint64_t>>& reads() const { return reads_; }
  const std::string& observed() const { return observed_; }
  int calls() const { return calls_; }
  int opens() const { return opens_; }

 private:
  class Reader final : public ScopedObjectVersionReader {
   public:
    explicit Reader(RecordingArtifactStorage& owner) : owner_(owner) {}
    ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
      EXPECT_LT(ScopedRangeReadContext::Clock::now(), context.deadline);
      EXPECT_NE(context.deadline, ScopedRangeReadContext::Clock::time_point::max());
      EXPECT_FALSE(context.stopped());
      context.beforeCall();
      return {"recorded-original", owner_.observed_.size(), std::chrono::sys_seconds{}, std::nullopt};
    }
    void readRange(uint64_t offset, uint64_t count, char* destination,
        const ScopedRangeReadContext&) const override {
      owner_.reads_.emplace_back(offset, count);
      std::copy_n(owner_.observed_.data() + offset, count, destination);
    }
   private:
    RecordingArtifactStorage& owner_;
  };

  std::unique_ptr<ScopedObjectVersionReader> openOriginalVersion(const ArtifactObjectRevision& original) override {
    if (original.version() != "recorded-original" || original.uri() != originalUri_
        || original.size() != observed_.size()) {
      throw std::logic_error("Recording test requires the original write receipt");
    }
    ++opens_;
    return std::make_unique<Reader>(*this);
  }

  ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool*, const std::function<void()>& checkpoint) override {
    ++calls_;
    originalUri_ = draft.uri();
    std::array<char, 3> window{};
    copyExactFileContent(source, draft.content(), window, [&](std::string_view bytes) {
      observed_.append(bytes);
    });
    if (checkpoint) checkpoint();
    return ArtifactObjectRevision(provider_, draft.uri(), "recorded-original",
        draft.content().size, draft.content().sha256);
  }

  const ArtifactObjectProvider provider_;
  const bool stat_;
  std::string observed_;
  std::string originalUri_;
  std::vector<std::pair<uint64_t, uint64_t>> reads_;
  int calls_ = 0;
  int opens_ = 0;
};

TEST(ArtifactObjectDraftTest, TransfersOnePreparedIdentityThroughTheCommonScopedSpi) {
  const std::string bytes = "ordinary prepared spool contents";
  for (const auto provider : {ArtifactObjectProvider::S3, ArtifactObjectProvider::OSS}) {
    pangrova::test::TestTempDirectory directory;
    const auto spool = directory.path() / "prepared.bin";
    const auto replacement = directory.path() / "next.bin";
    ASSERT_TRUE(std::ofstream(spool, std::ios::binary).write(bytes.data(), bytes.size()));
    const std::string next = "next ordinary spool";
    ASSERT_TRUE(std::ofstream(replacement, std::ios::binary).write(next.data(), next.size()));
    std::ifstream source(spool, std::ios::binary);
    ASSERT_TRUE(source.is_open());
    const auto root = provider == ArtifactObjectProvider::S3 ?
        "s3://warehouse/generation" : "oss://warehouse/generation";
    std::array<char, 4> window{};
    size_t inspectionChecks = 0;
    const auto draft = ArtifactObjectDraft::inspect(source, root, "TABULAR_DATA", window,
        [&] { ++inspectionChecks; });
    EXPECT_EQ(inspectionChecks, 2 * (bytes.size() / window.size() + 1) + 1);
    // Rotating the spool path between inspection and transfer keeps the original open file intact.
    std::filesystem::rename(replacement, spool);
    ASSERT_EQ(std::filesystem::file_size(spool), next.size());
    rewindFileContent(source);
    RecordingArtifactStorage storage(provider);
    size_t checks = 0;
    const auto original = storage.putVersionedFile(source, draft, nullptr, [&] { ++checks; });
    EXPECT_EQ(checks, 2U);  // Common entry and provider pre-publication, never after the original ACK.
    EXPECT_EQ(storage.calls(), 1);
    EXPECT_EQ(storage.observed(), bytes);
    EXPECT_EQ(original.provider(), provider);
    EXPECT_EQ(artifactObjectProviderForUri(original.uri()), provider);
    EXPECT_EQ(original.version(), "recorded-original");
    EXPECT_TRUE(draft.matches(original));
  }
}

TEST(ArtifactObjectDraftTest, ReadsOriginalProviderVersionWithBoundedCommonBudget) {
  const std::string bytes = "original version contents";
  for (const auto provider : {ArtifactObjectProvider::S3, ArtifactObjectProvider::OSS}) {
    const auto root = provider == ArtifactObjectProvider::S3 ?
        "s3://warehouse/generation" : "oss://warehouse/generation";
    std::istringstream source(bytes);
    std::array<char, 4> window{};
    const auto draft = ArtifactObjectDraft::inspect(source, root, "TABULAR_DATA", window);
    rewindFileContent(source);
    RecordingArtifactStorage storage(provider, provider == ArtifactObjectProvider::OSS);
    const auto original = storage.putVersionedFile(source, draft, nullptr);

    std::string output;
    auto budget = std::make_shared<TaskObjectReadBudget>(bytes.size());
    const auto owner = budget->begin(0, TaskObjectReadBudget::Operation::METADATA);
    storage.copyVersionedFile(original, window, *budget,
        [&](std::string_view part) {
          EXPECT_LE(part.size(), window.size());
          output.append(part);
        }, [] {});
    EXPECT_EQ(output, bytes);
    EXPECT_EQ(storage.opens(), 1);
    EXPECT_EQ(storage.reads().size(), (bytes.size() + window.size() - 1) / window.size());
    uint64_t offset = 0;
    for (const auto& [start, count] : storage.reads()) {
      EXPECT_EQ(start, offset);
      EXPECT_GT(count, 0U);
      EXPECT_LE(count, window.size());
      offset += count;
    }
    EXPECT_EQ(offset, bytes.size());
    const auto counters = budget->snapshot();
    EXPECT_EQ(counters.requested_bytes, bytes.size());
    EXPECT_EQ(counters.returned_bytes, bytes.size());
    EXPECT_EQ(counters.payload_calls, storage.reads().size());
    EXPECT_EQ(counters.metadata_calls, provider == ArtifactObjectProvider::OSS ? 1U : 0U);
    EXPECT_EQ(counters.failed_calls, 0U);
    EXPECT_EQ(budget->activeReads(), 1U);
  }
}

TEST(ArtifactObjectDraftTest, ReadsOriginalVersionThroughProspectiveReservationWithoutSecondDebit) {
  const std::string bytes = "ordinary version with prospective verification";
  std::istringstream source(bytes);
  std::array<char, 7> window{};
  const auto draft = ArtifactObjectDraft::inspect(source, "oss://warehouse/generation", "TABULAR_DATA", window);
  rewindFileContent(source);
  auto budget = std::make_shared<TaskObjectReadBudget>(bytes.size());
  RecordingArtifactStorage storage(ArtifactObjectProvider::OSS);
  std::string output;
  {
    auto reservation = budget->begin(bytes.size());
    EXPECT_EQ(budget->requestedBytes(), bytes.size());
    const auto original = storage.putVersionedFile(source, draft, nullptr, [&] {
      EXPECT_EQ(budget->activeReads(), 1U);
      EXPECT_EQ(budget->requestedBytes(), bytes.size());
    });
    storage.copyReservedVersionedFile(original, window, *budget, reservation,
        [&](std::string_view part) {
          EXPECT_EQ(budget->requestedBytes(), bytes.size());
          output.append(part);
        }, [] {});
    EXPECT_EQ(budget->activeReads(), 1U);
  }
  EXPECT_EQ(output, bytes);
  EXPECT_EQ(storage.opens(), 1);
  const auto counters = budget->snapshot();
  EXPECT_EQ(counters.requested_bytes, bytes.size());
  EXPECT_EQ(counters.returned_bytes, bytes.size());
  EXPECT_EQ(counters.payload_calls, (bytes.size() + window.size() - 1) / window.size());
  EXPECT_EQ(counters.failed_calls, 0U);
  EXPECT_EQ(budget->activeReads(), 0U);
}

TEST(ArtifactObjectDraftTest, LoadsPreparedPayloadWithOriginalContentIdentity) {
  const std::string bytes("ordinary payload with binary\0suffix", 35);
  std::array<char, 5> scratch{};
  std::istringstream source(bytes);
  const auto expected = inspectFileContent(source, scratch);
  rewindFileContent(source);
  std::string payload(bytes.size(), '\0');
  readExactFileBytes(source, {payload.data(), payload.size()}, expected);
  EXPECT_EQ(payload, bytes);
}

TEST(ArtifactObjectDraftTest, SequentialFilePayloadProvesCompleteContentAndBorrowedBuffer) {
  const std::string bytes("sequential-physical-payload");
  std::array<char, 8> scratch{};
  std::istringstream source(bytes);
  const auto identity = inspectFileContent(source, scratch);
  rewindFileContent(source);
  ExactFilePayloadReader reader(source, identity);
  std::string consumed;
  while (reader.remaining() != 0) {
    auto window = reader.readNext(scratch);
    EXPECT_EQ(window.data(), scratch.data());
    EXPECT_LE(window.size(), scratch.size());
    consumed.append(window);
  }
  EXPECT_EQ(consumed, bytes);
  EXPECT_NO_THROW(reader.finish());
  EXPECT_THROW(reader.finish(), FileContentError);
  EXPECT_THROW(reader.readNext(scratch), FileContentError);

  rewindFileContent(source);
  ExactFilePayloadReader incomplete(source, identity);
  incomplete.readNext(scratch);
  EXPECT_THROW(incomplete.finish(), FileContentError);
}

TEST(ArtifactObjectDraftTest, SharedPreparedPayloadRetainsActualVeloxPoolThroughProviderOwnership) {
  auto root = pangrova::test::testRootPool("original-prepared-payload-root");
  auto pool = root->addLeafChild("original-prepared-payload");
  const auto baseline = pool->usedBytes();
  const std::string bytes(128 * 1024 + 13, 'r');
  std::array<char, 4096> window{};
  for (const auto abiTransfer : {false, true}) {
    std::istringstream source(bytes);
    const auto draft = ArtifactObjectDraft::inspect(source,
        abiTransfer ? "s3://warehouse/generation" : "oss://warehouse/generation", "TABULAR_DATA", window);
    rewindFileContent(source);
    auto retained = prepareArtifactPayload(source, draft, pool);
    EXPECT_EQ(std::string_view(retained->data(), retained->size()), bytes);
    EXPECT_GE(pool->usedBytes(), baseline + static_cast<int64_t>(bytes.size()));
    if (abiTransfer) {
      releasePreparedArtifactPayload<facebook::velox::memory::MemoryPool>(retained.release());
    } else {
      retained.reset();
    }
    EXPECT_EQ(pool->usedBytes(), baseline);
  }
}

TEST(ArtifactObjectDraftTest, PreservesLocalAndTrailingSlashContentAddress) {
  std::istringstream a("abc"), b("abc");
  std::array<char, 2> window{};
  const auto first = ArtifactObjectDraft::inspect(a, "/warehouse/generation", "ROW_LOCATORS", window);
  const auto second = ArtifactObjectDraft::inspect(b, "/warehouse/generation/", "ROW_LOCATORS", window);
  EXPECT_EQ(first.uri(), second.uri());
  EXPECT_EQ(first.uri(),
      "/warehouse/generation/ROW_LOCATORS-ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad.bin");
  EXPECT_EQ(first.content(), second.content());
}

}  // namespace
}  // namespace pangrova::resource
