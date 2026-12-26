#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/BoundedCallVersionReader.h"
#include "engine/resource/storage/lease/StorageReadLease.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <future>

namespace pangrova::resource {
namespace {

class TestProvider final : public ScopedObjectVersionReader {
 public:
  void readRange(uint64_t, uint64_t count, char* destination, const ScopedRangeReadContext& context) const override {
    context.beforeCall();
    std::fill_n(destination, count, 'a');
  }

  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    context.beforeCall();
    return {"original", 1, {}, {}};
  }
};

TEST(BoundedCallVersionReaderTest, MetadataAndPayloadShareCallsAcrossOriginalMembers) {
  auto remaining = std::make_shared<std::atomic_uint32_t>(2);
  BoundedCallVersionReader manifest(std::make_unique<TestProvider>(), remaining);
  BoundedCallVersionReader carrier(std::make_unique<TestProvider>(), remaining);
  int started = 0;
  ScopedRangeReadContext admitted;
  admitted.beforeCall = [&] { ++started; };
  EXPECT_EQ(manifest.statExact(admitted).version, "original");
  char byte = 0;
  carrier.readRange(0, 1, &byte, admitted);
  EXPECT_EQ(byte, 'a');
  try {
    (void)manifest.statExact(admitted);
    FAIL() << "No provider entry is allowed after the shared call cap is exhausted";
  } catch (const ScopedRangeReadError& error) {
    EXPECT_EQ(error.status(), RangeStatus::BUDGET_EXHAUSTED);
  }
  EXPECT_EQ(started, 2);
  EXPECT_EQ(remaining->load(), 0U);
}

class HeldTestProvider final : public ScopedObjectVersionReader {
 public:
  HeldTestProvider(std::promise<void>& entered, std::shared_future<void> release)
      : entered_(entered), release_(std::move(release)) {}

  void readRange(uint64_t, uint64_t count, char* destination, const ScopedRangeReadContext& context) const override {
    context.beforeCall();
    entered_.set_value();
    release_.wait();
    std::fill_n(destination, count, 'a');
  }

 private:
  std::promise<void>& entered_;
  const std::shared_future<void> release_;
};

TEST(BoundedCallVersionReaderTest, CancellingAnEnteredPhysicalRangeJoinsBeforeRetiringItsTaskBudget) {
  using namespace std::chrono;
  constexpr size_t kBytes = 8;
  const auto until = StorageReadLease::Deadline::max();
  const auto deadlineMs = duration_cast<milliseconds>((system_clock::now() + seconds(30)).time_since_epoch());
  auto original = std::make_shared<TaskObjectReadBudget>(kBytes + 2, "tenant");
  auto lease = std::make_shared<StorageReadLease>(original, until, 1, kExactReadRangeBytes);
  auto deadline = lease->exactReadDeadline(deadlineMs.count());
  ASSERT_TRUE(deadline);
  {
    auto prior = original->beginCall(2);
    prior.completeCall(2);
  }
  auto remainingCalls = std::make_shared<std::atomic_uint32_t>(3);
  std::promise<void> entered, returned;
  BoundedCallVersionReader carrier(
      std::make_unique<HeldTestProvider>(entered, returned.get_future().share()), remainingCalls);
  std::array<uint8_t, kBytes> bytes{};
  auto read = std::async(std::launch::async, [&] {
    return lease->readOriginalRange(carrier, kBytes, *deadline, 0, bytes, until);
  });
  const auto beforeCancel = entered.get_future().wait_for(seconds(5));
  const auto activeAtCancel = original->activeReads();
  original->requestCancel();
  // Always unblock the real entered call before any fatal test assertion.
  returned.set_value();
  EXPECT_EQ(beforeCancel, std::future_status::ready);
  EXPECT_EQ(activeAtCancel, 1U);
  EXPECT_EQ(read.get(), RangeStatus::REVOKED);
  EXPECT_EQ(original->activeReads(), 0U);
  EXPECT_EQ(original->completedReturnedBytes(), kBytes + 2);
  EXPECT_EQ(remainingCalls->load(), 2U);
  EXPECT_TRUE(std::all_of(bytes.begin(), bytes.end(), [](uint8_t value) { return value == 0; }));
  lease->revokeAndDrain();
}

}  // namespace
}  // namespace pangrova::resource
