#include "engine/resource/storage/lease/StorageReadLease.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <memory>

namespace pangrova::resource::test {
namespace {

class OriginalReader final : public ScopedObjectVersionReader {
 public:
  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    context.beforeCall();
    return {"original", 4, {}, {}};
  }

  void readRange(uint64_t, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    context.beforeCall();
    std::fill_n(destination, count, 'x');
  }
};

TEST(StorageReadLeaseTest, RejectedMetadataReleasesTheOnlyCallAndPreservesThePayloadGrant) {
  using namespace std::chrono;
  constexpr auto until = StorageReadLease::Deadline::max();
  auto budget = std::make_shared<TaskObjectReadBudget>(4);
  auto lease = std::make_shared<StorageReadLease>(budget, until, 1, 4);
  const auto epoch = duration_cast<milliseconds>((system_clock::now() + minutes(1)).time_since_epoch());
  const auto deadline = lease->exactReadDeadline(epoch.count());
  ASSERT_TRUE(deadline);
  OriginalReader reader;
  try {
    (void)lease->statExact(reader, "different", 4, epoch.count(), until);
    FAIL() << "The provider returned a different version";
  } catch (const ScopedRangeReadError& error) {
    EXPECT_EQ(error.status(), RangeStatus::RESPONSE);
  }
  EXPECT_EQ(budget->activeReads(), 0U);
  EXPECT_EQ(budget->requestedBytes(), 0U);
  std::array<uint8_t, 4> bytes{};
  EXPECT_EQ(lease->readOriginalRange(reader, 4, *deadline, 1, bytes, until), RangeStatus::INVALID_RANGE);
  EXPECT_EQ(lease->readOriginalRange(reader, 4, *deadline, 0, bytes, until), RangeStatus::OK);
  EXPECT_EQ(bytes, (std::array<uint8_t, 4>{'x', 'x', 'x', 'x'}));
  const auto observed = budget->snapshot();
  EXPECT_EQ(observed.metadata_calls, 1U);
  EXPECT_EQ(observed.failed_calls, 1U);
  EXPECT_EQ(observed.payload_calls, 1U);
  EXPECT_EQ(observed.requested_bytes, 4U);
  EXPECT_EQ(observed.returned_bytes, 4U);
  EXPECT_EQ(budget->activeReads(), 0U);
}

TEST(StorageReadLeaseTest, SequentialLeasesShareOriginalBudgetWithoutStoppingTheirOwner) {
  constexpr auto until = StorageReadLease::Deadline::max();
  auto budget = std::make_shared<TaskObjectReadBudget>(1024, "original-tenant");
  auto descriptor = std::make_shared<StorageReadLease>(budget, until, 1, 1024);
  {
    auto read = descriptor->admit(256, until);
    ASSERT_EQ(read.status(), RangeStatus::OK);
    read.startCall();
    read.completeCall(256);
  }
  descriptor->revokeAndDrain();
  EXPECT_FALSE(budget->stopped());
  EXPECT_EQ(descriptor->admit(1, until).status(), RangeStatus::REVOKED);

  auto payload = std::make_shared<StorageReadLease>(budget, until, 1, 1024);
  {
    auto read = payload->admit(768, until);
    ASSERT_EQ(read.status(), RangeStatus::OK);
    read.startCall();
    read.completeCall(768);
  }
  EXPECT_EQ(payload->admit(1, until).status(), RangeStatus::BUDGET_EXHAUSTED);
  budget->requestCancel();
  EXPECT_EQ(payload->admit(0, until).status(), RangeStatus::REVOKED);
  payload->revokeAndDrain();
  budget->stopAndDrain();
  EXPECT_EQ(budget->requestedBytes(), 1024);
  EXPECT_EQ(budget->activeReads(), 0);
}

}  // namespace
}  // namespace pangrova::resource::test
