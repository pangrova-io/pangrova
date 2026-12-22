#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <memory>
#include <optional>

#include "engine/resource/ScopedVersionReadLease.h"

namespace pangrova::resource::test {
namespace {

// Ordinary transport-free provider oracle. The actual OSS SDK fixture also
// exercises this same retained-reader entry through the real artifact path.
class RetainedReader final : public ScopedObjectVersionReader {
 public:
  void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    EXPECT_EQ(offset, 2);
    EXPECT_EQ(count, 3);
    context.beforeCall();
    std::fill_n(destination, count, 'x');
  }
  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    context.beforeCall();
    return {"original", 17, std::chrono::sys_seconds{std::chrono::seconds{1}}, std::nullopt};
  }
};

TEST(ScopedVersionReadLeaseTest, RetainedMemberUsesOneOriginalTaskOwnerForStatAndRange) {
  using namespace std::chrono_literals;
  using namespace protocol::v2;
  ExactObjectRevisionRef original;
  original.set_provider(ExactObjectRevisionRef::PROVIDER_OSS);
  original.set_scope_sha256(std::string(32, 'a'));
  original.set_object_key("warehouse/table/metadata");
  original.set_version_id("original");
  original.set_size_bytes(17);
  auto budget = std::make_shared<TaskObjectReadBudget>(3);
  const auto until = StorageReadLease::Clock::now() + 1min;
  auto lease = std::make_shared<StorageReadLease>(budget, until, 1, 3);
  const auto deadline = std::chrono::duration_cast<std::chrono::milliseconds>(
      (std::chrono::system_clock::now() + 1min).time_since_epoch()).count();
  int opens = 0;
  const auto reader = ScopedVersionReadLease::openRetained(original, lease,
      static_cast<uint64_t>(deadline), until, [&](const auto& receipt) {
        EXPECT_EQ(receipt.SerializeAsString(), original.SerializeAsString());
        ++opens;
        return std::make_unique<RetainedReader>();
      });
  EXPECT_EQ(opens, 1);
  EXPECT_EQ(reader.statExact(until).version, "original");
  std::array<uint8_t, 3> destination{};
  EXPECT_EQ(reader.readAt(2, destination, until), RangeStatus::OK);
  EXPECT_EQ(destination, (std::array<uint8_t, 3>{'x', 'x', 'x'}));
  EXPECT_NO_THROW(reader.requireActive(until));
  const auto observed = budget->snapshot();
  EXPECT_EQ(observed.payload_calls, 1);
  EXPECT_EQ(observed.metadata_calls, 1);
  EXPECT_EQ(observed.requested_bytes, 3);
  EXPECT_EQ(observed.returned_bytes, 3);
  EXPECT_EQ(observed.failed_calls, 0);
  EXPECT_EQ(budget->activeReads(), 0);
  // Explicit ordinary task cancellation uses the exact original owner.
  reader.requestTaskCancel();
  EXPECT_TRUE(budget->stopped());
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST(ScopedVersionReadLeaseTest, SequentialLeasesShareOriginalBudgetWithoutStoppingTheirOwner) {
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
