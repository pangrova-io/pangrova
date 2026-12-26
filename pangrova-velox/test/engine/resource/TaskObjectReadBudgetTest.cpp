#include <gtest/gtest.h>
#include <openssl/evp.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <thread>
#include <vector>

#include "TestTempDirectory.h"
#include "TestMemoryHelper.h"
#include "folly/CancellationToken.h"
#include "engine/resource/TaskBudgetReadFile.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/storage/lease/StorageReadLease.h"
#include "velox/common/file/FileSystems.h"

namespace pangrova::resource::test {
namespace {

class TaskObjectReadBudgetTest : public ::testing::Test {
 protected:
  void SetUp() override {
    facebook::velox::filesystems::registerLocalFileSystem();
    std::ofstream output(path_, std::ios::binary);
    output << "0123456789abcdefghijklmnopqrstuvwxyz";
    output.close();
    ASSERT_TRUE(output.good());
  }
  std::shared_ptr<facebook::velox::ReadFile> open() {
    return facebook::velox::filesystems::getFileSystem(path_.string(), nullptr)
        ->openFileForRead(path_.string());
  }
  pangrova::test::TestTempDirectory directory_;
  const std::filesystem::path path_ = directory_.path() / "input";
};

std::string fileDigest() {
  constexpr std::string_view bytes = "0123456789abcdefghijklmnopqrstuvwxyz";
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  EXPECT_EQ(EVP_Digest(bytes.data(), bytes.size(), digest.data(), &size, EVP_sha256(), nullptr), 1);
  return {reinterpret_cast<const char*>(digest.data()), size};
}

TEST_F(TaskObjectReadBudgetTest, PinnedContentQualificationAndScanConsumeTheSameAllowance) {
  auto owner = std::make_shared<TaskObjectReadBudget>(40);
  TaskBudgetReadFile input(open(), owner, {});
  input.verifySha256(fileDigest(), 36);
  EXPECT_EQ(owner->requestedBytes(), 36);
  std::array<char, 4> bytes{};
  EXPECT_EQ(input.pread(0, 4, bytes.data()), "0123");
  EXPECT_EQ(owner->requestedBytes(), 40);
  EXPECT_THROW(input.pread(0, 1, bytes.data()), std::runtime_error);
  EXPECT_EQ(owner->activeReads(), 0);
}

TEST_F(TaskObjectReadBudgetTest, ContentQualificationRejectsCorruptionAfterActualAdmittedRead) {
  auto owner = std::make_shared<TaskObjectReadBudget>(36);
  TaskBudgetReadFile input(open(), owner, {});
  { std::fstream output(path_, std::ios::in | std::ios::out | std::ios::binary); output << "X"; }
  EXPECT_THROW(input.verifySha256(fileDigest(), 36), std::runtime_error);
  EXPECT_EQ(owner->requestedBytes(), 36);
  EXPECT_EQ(owner->completedReturnedBytes(), 36);
  EXPECT_EQ(owner->activeReads(), 0);
}

TEST_F(TaskObjectReadBudgetTest, ContentQualificationRejectsBadPinsAndInsufficientGrantBeforeReading) {
  auto owner = std::make_shared<TaskObjectReadBudget>(35);
  TaskBudgetReadFile input(open(), owner, {});
  EXPECT_THROW(input.verifySha256(fileDigest(), 35), std::runtime_error);
  EXPECT_THROW(input.verifySha256("invalid-sha256", 36), std::runtime_error);
  EXPECT_THROW(input.verifySha256(fileDigest(), 36), std::runtime_error);
  EXPECT_EQ(owner->requestedBytes(), 0);
  EXPECT_EQ(owner->activeReads(), 0);
}

TEST_F(TaskObjectReadBudgetTest, ContentQualificationHonorsCancellationBeforeBackendEntry) {
  auto owner = std::make_shared<TaskObjectReadBudget>(36);
  folly::CancellationSource cancelled;
  TaskBudgetReadFile input(open(), owner, cancelled.getToken());
  cancelled.requestCancellation();
  EXPECT_THROW(input.verifySha256(fileDigest(), 36), std::runtime_error);
  EXPECT_EQ(owner->requestedBytes(), 0);
  EXPECT_EQ(owner->activeReads(), 0);
}

TEST_F(TaskObjectReadBudgetTest, WholeContentQualificationAdmitsBeforeAnyMultiWindowRead) {
  constexpr uint64_t window = 64U * 1024U;
  const std::string contents(2 * window + 17, 'q');
  {
    std::ofstream output(path_, std::ios::binary | std::ios::trunc);
    output.write(contents.data(), static_cast<std::streamsize>(contents.size()));
    output.close();
    ASSERT_TRUE(output.good());
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> actual{};
  unsigned int size = 0;
  ASSERT_EQ(EVP_Digest(contents.data(), contents.size(), actual.data(), &size, EVP_sha256(), nullptr), 1);
  ASSERT_EQ(size, 32u);
  const std::string digest(reinterpret_cast<const char*>(actual.data()), size);

  auto insufficient = std::make_shared<TaskObjectReadBudget>(window + 1);
  TaskBudgetReadFile refused(open(), insufficient, {});
  EXPECT_THROW(refused.verifySha256(digest, contents.size()), std::runtime_error);
  const auto denied = insufficient->snapshot();
  EXPECT_EQ(denied.requested_bytes, 0u);
  EXPECT_EQ(denied.returned_bytes, 0u);
  EXPECT_EQ(denied.payload_calls, 0u);
  EXPECT_EQ(insufficient->activeReads(), 0u);

  auto owner = std::make_shared<TaskObjectReadBudget>(contents.size() + 4);
  TaskBudgetReadFile admitted(open(), owner, {});
  admitted.verifySha256(digest, contents.size());
  const auto verified = owner->snapshot();
  EXPECT_EQ(verified.requested_bytes, contents.size());
  EXPECT_EQ(verified.returned_bytes, contents.size());
  EXPECT_EQ(verified.payload_calls, 3u);
  EXPECT_EQ(verified.metadata_calls, 1u);
  EXPECT_EQ(verified.failed_calls, 0u);
  EXPECT_EQ(owner->activeReads(), 0u);
  std::array<char, 4> bytes{};
  EXPECT_EQ(admitted.pread(0, bytes.size(), bytes.data()), "qqqq");
  EXPECT_EQ(owner->requestedBytes(), contents.size() + bytes.size());
  EXPECT_EQ(owner->snapshot().payload_calls, 4u);
}

TEST_F(TaskObjectReadBudgetTest, LargeBorrowedReadJoinsBoundedBackendRangesIntoCallerAllocation) {
  constexpr uint64_t offset = 13;
  constexpr uint64_t bytes = 2 * kExactReadRangeBytes + 17;
  std::string contents(offset + bytes, '\0');
  for (size_t i = 0; i < contents.size(); ++i) contents[i] = static_cast<char>(i % 251);
  {
    std::ofstream output(path_, std::ios::binary | std::ios::trunc);
    output.write(contents.data(), static_cast<std::streamsize>(contents.size()));
    output.close();
    ASSERT_TRUE(output.good());
  }
  auto owner = std::make_shared<TaskObjectReadBudget>(bytes + 4);
  TaskBudgetReadFile input(open(), owner, {});
  std::string output(bytes, '\0');
  const auto view = input.pread(offset, bytes, output.data());
  EXPECT_EQ(view.data(), output.data());
  EXPECT_TRUE(view == std::string_view(contents).substr(offset, bytes));
  const auto sample = owner->snapshot();
  EXPECT_EQ(sample.requested_bytes, bytes);
  EXPECT_EQ(sample.returned_bytes, bytes);
  EXPECT_EQ(sample.payload_calls, 3u);
  EXPECT_EQ(sample.metadata_calls, 1u);
  EXPECT_EQ(sample.failed_calls, 0u);
  EXPECT_EQ(owner->activeReads(), 0u);
  std::array<char, 4> small{};
  EXPECT_EQ(input.pread(0, small.size(), small.data()), std::string_view(contents).substr(0, small.size()));
  EXPECT_EQ(owner->snapshot().payload_calls, 4u);
  EXPECT_EQ(owner->completedReturnedBytes(), bytes + small.size());
}

TEST_F(TaskObjectReadBudgetTest, LargeBorrowedVectorUsesBoundedCoalescedGroupsAndJoinedAsyncResult) {
  constexpr uint64_t start = 13;
  constexpr uint64_t prefix = 6 * 1024 * 1024;
  constexpr uint64_t gap = 3 * 1024 * 1024;
  constexpr uint64_t span = 19 * 1024 * 1024 + 137;
  std::string contents(start + span, '\0');
  for (size_t i = 0; i < contents.size(); ++i) contents[i] = static_cast<char>(i % 251);
  {
    std::ofstream output(path_, std::ios::binary | std::ios::trunc);
    output.write(contents.data(), static_cast<std::streamsize>(contents.size()));
    output.close();
    ASSERT_TRUE(output.good());
  }
  auto owner = std::make_shared<TaskObjectReadBudget>(span * 2);
  auto backend = open();
  ASSERT_FALSE(backend->hasPreadvAsync());
  TaskBudgetReadFile input(std::move(backend), owner, {});
  std::string first(prefix, '\0'), last(span - prefix - gap, '\0');
  const std::vector<folly::Range<char*>> buffers{{first.data(), first.size()},
      {static_cast<char*>(nullptr), gap}, {last.data(), last.size()}};
  ASSERT_EQ(input.preadv(start, buffers), span);
  EXPECT_TRUE(first == std::string_view(contents).substr(start, first.size()));
  EXPECT_TRUE(last == std::string_view(contents).substr(start + prefix + gap, last.size()));
  EXPECT_EQ(owner->snapshot().payload_calls, 3u);
  std::fill(first.begin(), first.end(), '\0');
  std::fill(last.begin(), last.end(), '\0');
  auto future = input.preadvAsync(start, buffers);
  EXPECT_EQ(owner->activeReads(), 0u);
  ASSERT_EQ(std::move(future).get(), span);
  EXPECT_TRUE(first == std::string_view(contents).substr(start, first.size()));
  EXPECT_TRUE(last == std::string_view(contents).substr(start + prefix + gap, last.size()));
  const auto sample = owner->snapshot();
  EXPECT_EQ(sample.requested_bytes, span * 2);
  EXPECT_EQ(sample.returned_bytes, span * 2);
  EXPECT_EQ(sample.payload_calls, 6u);
  EXPECT_EQ(sample.metadata_calls, 1u);
  EXPECT_EQ(sample.failed_calls, 0u);
}

TEST_F(TaskObjectReadBudgetTest, DownloadQualificationAndHydrationShareOneActualReadGrant) {
  auto owner = std::make_shared<TaskObjectReadBudget>(24);
  TaskBudgetReadFile download(open(), owner, {});
  TaskBudgetReadFile qualification(open(), owner, {});
  TaskBudgetReadFile hydration(open(), owner, {});
  std::array<char, 8> buffer{};
  EXPECT_EQ(download.pread(0, 8, buffer.data()), "01234567");
  EXPECT_EQ(qualification.pread(8, 8, buffer.data()), "89abcdef");
  EXPECT_EQ(hydration.pread(16, 8, buffer.data()), "ghijklmn");
  EXPECT_EQ(owner->requestedBytes(), 24);
  EXPECT_EQ(owner->completedReturnedBytes(), 24);
  EXPECT_THROW(hydration.pread(24, 1, buffer.data()), std::runtime_error);
  EXPECT_EQ(owner->requestedBytes(), 24);
  EXPECT_EQ(owner->activeReads(), 0);
}

TEST_F(TaskObjectReadBudgetTest, CredentialRangeAndTaskFileConsumeOneActualGrant) {
  auto owner = std::make_shared<TaskObjectReadBudget>(8);
  TaskBudgetReadFile input(open(), owner, {});
  const auto deadline = StorageReadLease::Clock::now() + std::chrono::seconds(30);
  auto lease = std::make_shared<StorageReadLease>(owner, deadline, 1, 4);
  std::array<char, 4> bytes{};
  ASSERT_EQ(input.pread(0, bytes.size(), bytes.data()), "0123");
  {
    auto reservation = lease->admit(4, deadline);
    ASSERT_EQ(reservation.status(), RangeStatus::OK);
    EXPECT_EQ(lease->admit(4, deadline).status(), RangeStatus::BUSY);
    EXPECT_EQ(owner->requestedBytes(), 8);
    reservation.startCall();
    auto raw = open();
    auto exact = raw->pread(4, bytes.size(), bytes.data());
    ASSERT_EQ(exact, "4567");
    reservation.completeCall(exact.size());
  }
  auto stats = owner->snapshot();
  EXPECT_EQ(stats.requested_bytes, 8);
  EXPECT_EQ(stats.returned_bytes, 8);
  EXPECT_EQ(stats.payload_calls, 2);
  EXPECT_EQ(stats.failed_calls, 0);
  EXPECT_EQ(lease->admit(1, deadline).status(), RangeStatus::BUDGET_EXHAUSTED);
  EXPECT_THROW(input.pread(0, 1, bytes.data()), std::runtime_error);
  owner->stopAndDrain();
  EXPECT_EQ(lease->admit(1, deadline).status(), RangeStatus::REVOKED);
  EXPECT_EQ(owner->activeReads(), 0);
}

TEST_F(TaskObjectReadBudgetTest, S3ObservationsStayWithTheExactTaskAndDoNotSpendItsGrant) {
  auto owner = std::make_shared<TaskObjectReadBudget>(8);
  auto alternate = std::make_shared<TaskObjectReadBudget>(8);
  using facebook::velox::RuntimeCounter;
  auto* s3 = owner->s3IoStats();
  s3->addCounter("s3SdkReadAttempts", RuntimeCounter(2));
  s3->addCounter("s3SdkReadRetries", RuntimeCounter(1));
  s3->addCounter("s3SdkResponseBodyBytes", RuntimeCounter(13, RuntimeCounter::Unit::kBytes));

  TaskBudgetReadFile input(open(), owner, {});
  std::array<char, 8> bytes{};
  EXPECT_EQ(input.pread(0, bytes.size(), bytes.data()), "01234567");
  const auto stats = owner->snapshot();
  EXPECT_EQ(stats.requested_bytes, 8);
  EXPECT_EQ(stats.returned_bytes, 8);
  EXPECT_EQ(stats.s3_sdk_attempts, 2);
  EXPECT_EQ(stats.s3_sdk_retries, 1);
  EXPECT_EQ(stats.s3_response_body_bytes, 13);
  EXPECT_EQ(alternate->snapshot().s3_sdk_attempts, 0);
  EXPECT_EQ(alternate->snapshot().s3_response_body_bytes, 0);
}

TEST_F(TaskObjectReadBudgetTest, ActualDiscontiguousRegionsReadOnlyTheirAdmittedRanges) {
  auto owner = std::make_shared<TaskObjectReadBudget>(8);
  auto root = pangrova::test::testRootPool("owned-read-discontiguous-regions-root");
  auto pool = root->addLeafChild("owned-read-discontiguous-regions");
  ASSERT_TRUE(pool->trackUsage());
  TaskBudgetReadFile input(open(), owner, {}, nullptr, pool);
  const std::array<facebook::velox::common::Region, 2> regions{{{0, 4}, {24, 4}}};
  std::array<folly::IOBuf, 2> output;
  EXPECT_EQ(input.preadv(folly::Range(regions.data(), regions.size()),
      folly::Range(output.data(), output.size())), 8);
  EXPECT_EQ(std::string(reinterpret_cast<const char*>(output[0].data()), output[0].length()), "0123");
  EXPECT_EQ(std::string(reinterpret_cast<const char*>(output[1].data()), output[1].length()), "opqr");
  EXPECT_EQ(owner->requestedBytes(), 8);
  EXPECT_EQ(owner->completedReturnedBytes(), 8);
  EXPECT_EQ(owner->snapshot().payload_calls, 2);
  EXPECT_EQ(owner->snapshot().metadata_calls, 1);
  EXPECT_EQ(owner->snapshot().failed_calls, 0);
  EXPECT_EQ(owner->activeReads(), 0);
  EXPECT_GE(pool->usedBytes(), 8);
  EXPECT_GE(root->usedBytes(), 8);
  // A shared IOBuf clone must retain the same actual pool allocation even
  // after the original outputs have been released.
  auto retained = output[0].clone();
  EXPECT_EQ(retained->data(), output[0].data());
  output[0] = folly::IOBuf();
  output[1] = folly::IOBuf();
  EXPECT_GE(pool->usedBytes(), 4);
  EXPECT_EQ(std::string(reinterpret_cast<const char*>(retained->data()), retained->length()), "0123");
  retained.reset();
  EXPECT_EQ(pool->usedBytes(), 0);
  EXPECT_EQ(root->usedBytes(), 0);
}

TEST_F(TaskObjectReadBudgetTest, InvalidLaterRegionDoesNotAdmitOrReadAnyPayload) {
  auto owner = std::make_shared<TaskObjectReadBudget>(8);
  auto root = pangrova::test::testRootPool("owned-read-invalid-region-root");
  auto pool = root->addLeafChild("owned-read-invalid-region");
  ASSERT_TRUE(pool->trackUsage());
  TaskBudgetReadFile input(open(), owner, {}, nullptr, pool);
  const std::array<facebook::velox::common::Region, 2> regions{{{0, 4}, {100, 4}}};
  std::array<folly::IOBuf, 2> output;
  EXPECT_THROW(input.preadv(folly::Range(regions.data(), regions.size()),
      folly::Range(output.data(), output.size())), std::invalid_argument);
  const auto sample = owner->snapshot();
  EXPECT_EQ(sample.requested_bytes, 0u);
  EXPECT_EQ(sample.returned_bytes, 0u);
  EXPECT_EQ(sample.payload_calls, 0u);
  EXPECT_EQ(sample.failed_calls, 0u);
  EXPECT_EQ(owner->activeReads(), 0u);
  EXPECT_EQ(pool->usedBytes(), 0);
  EXPECT_EQ(root->usedBytes(), 0);
  EXPECT_EQ(output[0].length(), 0u);
  EXPECT_EQ(output[1].length(), 0u);
}

TEST_F(TaskObjectReadBudgetTest, LaterRegionFailurePreservesTheFirstBackendReturn) {
  auto owner = std::make_shared<TaskObjectReadBudget>(8);
  auto root = pangrova::test::testRootPool("owned-read-region-failure-root");
  auto pool = root->addLeafChild("owned-read-region-failure");
  ASSERT_TRUE(pool->trackUsage());
  auto oracle = open();
  TaskBudgetReadFile input(open(), owner, {}, nullptr, pool);
  ASSERT_EQ(input.size(), 36u);
  const std::array<facebook::velox::common::Region, 2> regions{{{0, 4}, {24, 4}}};
  // Both ranges belong to the originally admitted file. A genuine local
  // change after opening makes the second backend read short or exceptional.
  std::filesystem::resize_file(path_, 4);
  std::array<char, 4> probe{};
  uint64_t laterReturned = 0;
  bool laterFailed = false;
  try {
    laterReturned = oracle->pread(24, probe.size(), probe.data()).size();
  } catch (const std::exception&) {
    laterFailed = true;
  }
  ASSERT_TRUE(laterFailed || laterReturned < probe.size());
  std::array<folly::IOBuf, 2> output;
  EXPECT_THROW(input.preadv(folly::Range(regions.data(), regions.size()),
      folly::Range(output.data(), output.size())), std::exception);
  const auto sample = owner->snapshot();
  EXPECT_EQ(sample.requested_bytes, 8);
  EXPECT_EQ(sample.returned_bytes, 4 + laterReturned);
  EXPECT_EQ(sample.payload_calls, 2);
  EXPECT_EQ(sample.failed_calls, laterFailed ? 1u : 0u);
  EXPECT_EQ(owner->activeReads(), 0);
  EXPECT_EQ(pool->usedBytes(), 0);
  EXPECT_EQ(root->usedBytes(), 0);
  EXPECT_EQ(output[0].length(), 0u);
  EXPECT_EQ(output[1].length(), 0u);
}

TEST_F(TaskObjectReadBudgetTest, OwningRegionWithoutTheActualPoolCannotSpendTheReadGrant) {
  auto owner = std::make_shared<TaskObjectReadBudget>(8);
  TaskBudgetReadFile input(open(), owner, {});
  const std::array<facebook::velox::common::Region, 1> regions{{{0, 4}}};
  std::array<folly::IOBuf, 1> output;
  EXPECT_THROW(input.preadv(folly::Range(regions.data(), regions.size()),
      folly::Range(output.data(), output.size())), std::invalid_argument);
  EXPECT_EQ(owner->requestedBytes(), 0);
  EXPECT_EQ(owner->snapshot().payload_calls, 0);
  EXPECT_EQ(output[0].length(), 0u);
}

TEST_F(TaskObjectReadBudgetTest, LargeOwningRegionUsesBoundedCallsAndOneContiguousTaskPoolPayload) {
  constexpr uint64_t length = kExactReadRangeBytes + 17;
  {
    std::ofstream file(path_, std::ios::binary | std::ios::trunc);
    const std::string block(64 * 1024, 'x');
    for (uint64_t remaining = length; remaining != 0;) {
      const auto count = std::min<uint64_t>(block.size(), remaining);
      file.write(block.data(), static_cast<std::streamsize>(count));
      remaining -= count;
    }
    file.close();
    ASSERT_TRUE(file.good());
  }
  auto owner = std::make_shared<TaskObjectReadBudget>(length);
  auto root = pangrova::test::testRootPool("owned-read-large-contiguous-region-root");
  auto pool = root->addLeafChild("owned-read-large-contiguous-region");
  ASSERT_TRUE(pool->trackUsage());
  std::array<folly::IOBuf, 1> output;
  {
    TaskBudgetReadFile input(open(), owner, {}, nullptr, pool);
    const std::array<facebook::velox::common::Region, 1> regions{{{0, length}}};
    EXPECT_EQ(input.preadv(folly::Range(regions.data(), regions.size()),
        folly::Range(output.data(), output.size())), length);
  }
  EXPECT_FALSE(output[0].isChained());
  EXPECT_EQ(output[0].length(), length);
  EXPECT_EQ(output[0].data()[0], 'x');
  EXPECT_EQ(output[0].data()[length - 1], 'x');
  EXPECT_EQ(owner->requestedBytes(), length);
  EXPECT_EQ(owner->completedReturnedBytes(), length);
  EXPECT_EQ(owner->snapshot().payload_calls, 2);
  EXPECT_GE(pool->usedBytes(), static_cast<int64_t>(length));
  EXPECT_GE(root->usedBytes(), static_cast<int64_t>(length));
  output[0] = folly::IOBuf();
  EXPECT_EQ(pool->usedBytes(), 0);
  EXPECT_EQ(root->usedBytes(), 0);
}

TEST_F(TaskObjectReadBudgetTest, ActualSdkAsyncCompletionReleasesOwnerWithoutConsumerPolling) {
  auto owner = std::make_shared<TaskObjectReadBudget>(16);
  auto backend = open();
  ASSERT_FALSE(backend->hasPreadvAsync());  // Genuine fixed-SDK LocalReadFile contract.
  TaskBudgetReadFile input(std::move(backend), owner, {});
  EXPECT_FALSE(input.hasPreadvAsync());
  std::array<char, 8> first{};
  std::array<char, 8> second{};
  auto future = input.preadvAsync(0, {folly::Range(first.data(), first.size()),
      folly::Range(second.data(), second.size())});
  // LocalReadFile's genuine SDK implementation completes synchronously. This
  // checks the completion callback ran without consuming or cancelling its future.
  EXPECT_EQ(owner->activeReads(), 0);
  EXPECT_EQ(owner->requestedBytes(), 16);
  EXPECT_EQ(owner->completedReturnedBytes(), 16);
  EXPECT_EQ(std::move(future).get(), 16);
  EXPECT_EQ(std::string(first.data(), first.size()), "01234567");
  EXPECT_EQ(std::string(second.data(), second.size()), "89abcdef");
}

TEST_F(TaskObjectReadBudgetTest, CancellationNeverStartsARealBackendReadOrLeaksRejectedAttempt) {
  auto owner = std::make_shared<TaskObjectReadBudget>(8);
  folly::CancellationSource cancellation;
  TaskBudgetReadFile input(open(), owner, cancellation.getToken());
  cancellation.requestCancellation();
  std::array<char, 8> buffer{};
  EXPECT_THROW(input.pread(0, 8, buffer.data()), std::runtime_error);
  EXPECT_EQ(owner->requestedBytes(), 0);
  EXPECT_EQ(owner->completedReturnedBytes(), 0);
  owner->requestCancel();
  EXPECT_THROW(owner->begin(1), std::runtime_error);
  EXPECT_EQ(owner->activeReads(), 0);
  owner->stopAndDrain();
}

TEST_F(TaskObjectReadBudgetTest, DrainWaitsForTheActualReadAttemptOwnerRatherThanCancellingItsFuture) {
  auto owner = std::make_shared<TaskObjectReadBudget>(8);
  auto file = open();
  std::promise<void> read_completed;
  std::promise<void> release_owner;
  auto released = release_owner.get_future();
  auto reading = std::async(std::launch::async, [&] {
    auto attempt = owner->begin(8);
    std::array<char, 8> buffer{};
    attempt.startCall();
    auto bytes = file->pread(0, 8, buffer.data());
    attempt.completeCall(bytes.size());
    read_completed.set_value();
    released.wait();  // The genuine operation owner still retains its buffers.
  });
  read_completed.get_future().get();
  EXPECT_EQ(owner->activeReads(), 1);
  auto draining = std::async(std::launch::async, [&] { owner->stopAndDrain(); });
  EXPECT_EQ(draining.wait_for(std::chrono::milliseconds(25)), std::future_status::timeout);
  release_owner.set_value();
  reading.get();
  draining.get();
  EXPECT_EQ(owner->activeReads(), 0);
  EXPECT_EQ(owner->completedReturnedBytes(), 8);
  EXPECT_THROW(owner->begin(1), std::runtime_error);
}

// Exact object membership is not the total logical read allowance: repeated ranges and cache hits still consume it.
TEST_F(TaskObjectReadBudgetTest, RepeatedExactRangeAndCacheHitConsumeTheSameLogicalGrant) {
  auto uniqueOnly = std::make_shared<TaskObjectReadBudget>(8);
  {
    auto first = uniqueOnly->begin(8);
    first.startCall();
    first.completeCall(8);
  }
  EXPECT_THROW(uniqueOnly->begin(1), ObjectReadRejected);
  auto boundedLogical = std::make_shared<TaskObjectReadBudget>(12);
  {
    auto first = boundedLogical->begin(8);
    first.startCall();
    first.completeCall(8);
  }
  {
    auto cache = boundedLogical->begin(4);
    cache.parquetRangeServed(4, false);
  }
  EXPECT_EQ(boundedLogical->snapshot().requested_bytes, 12);
  EXPECT_EQ(boundedLogical->snapshot().returned_bytes, 8);
  EXPECT_EQ(boundedLogical->snapshot().parquet_range_hit_bytes, 4);
  EXPECT_THROW(boundedLogical->begin(1), ObjectReadRejected);
}

}  // namespace
}  // namespace pangrova::resource::test
