#include <memory>

#include <gtest/gtest.h>

#include "lance/LanceFinalProviderReads.h"

namespace pangrova::lance {
namespace {

TEST(LanceFinalProviderReadsTest, UsesTheOriginalRemainingSdkBudgetAndCountsVerifiedBytes) {
  auto budget = std::make_shared<LanceFinalProviderReads::Budget>(12);
  {
    auto sdk = budget->beginCall(5);
    sdk.completeCall(5);
  }
  LanceFinalProviderReads provider(budget);
  provider.begin(3, 3);
  EXPECT_EQ(budget->activeReads(), 1);
  provider.finish(3);
  EXPECT_THROW(provider.begin(5, 5), resource::ObjectReadRejected);
  provider.begin(4, 4);
  provider.finish(4);
  EXPECT_THROW(provider.begin(1, 1), std::logic_error);
  budget->stopAndDrain();
  EXPECT_EQ(provider.completed(), 2);
  EXPECT_EQ(budget->snapshot().requested_bytes, 12);
  EXPECT_EQ(budget->snapshot().returned_bytes, 12);
  EXPECT_EQ(budget->snapshot().payload_calls, 3);
}

TEST(LanceFinalProviderReadsTest, BadLengthAndAbortedReadsCannotBecomeVerified) {
  auto budget = std::make_shared<LanceFinalProviderReads::Budget>(16);
  LanceFinalProviderReads provider(budget);
  EXPECT_THROW(provider.begin(4, 5), std::invalid_argument);
  provider.begin(4, 4);
  EXPECT_THROW(provider.finish(3), std::logic_error);
  provider.abort();
  EXPECT_THROW(provider.begin(4, 4), std::logic_error);
  budget->stopAndDrain();
  EXPECT_EQ(provider.completed(), 0);
  EXPECT_EQ(budget->snapshot().requested_bytes, 4);
  EXPECT_EQ(budget->snapshot().returned_bytes, 0);
  EXPECT_EQ(budget->snapshot().failed_calls, 1);
}

}  // namespace
}  // namespace pangrova::lance
