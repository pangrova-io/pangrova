#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <memory>
#include <type_traits>
#include <utility>

#include "engine/result/ResultFrameSource.h"
#include "engine/result/ResultOwnershipState.h"

namespace pangrova::result::test {
namespace {
class ResultOwnershipStateTest : public ::testing::Test {
 protected:
  std::shared_ptr<ResultOwnershipState> state_ = std::make_shared<ResultOwnershipState>();
};

TEST_F(ResultOwnershipStateTest, DeliversOnceOnlyAfterProducerQueueAndAllBorrowsExit) {
  auto owner = std::make_shared<ResultOwnershipState>();
  const auto reader_epoch = owner->acquireReader();
  owner->acquireBatch();
  std::atomic<int> calls{0};
  owner->watchDrain([&] {
    EXPECT_TRUE(owner->evidence().drained());
    ++calls;
  });
  owner->stopProducer();
  owner->revokeAndClearQueue();
  EXPECT_EQ(calls, 0);
  auto reader = std::async(std::launch::async, [&] { owner->releaseReader(reader_epoch); });
  auto batch = std::async(std::launch::async, [&] { owner->releaseBatch(); });
  reader.get();
  batch.get();
  EXPECT_EQ(calls, 1);
  owner->stopProducer();
  owner->revokeAndClearQueue();
  EXPECT_EQ(calls, 1);
}

TEST_F(ResultOwnershipStateTest, DetachKeepsAuthorityForAnExactResume) {
  const auto first_reader = state_->acquireReader();
  const auto generation = state_->beginDetach();
  ASSERT_TRUE(generation.has_value());
  // The detach is committed with its action, before the reader's stream finishes closing.
  EXPECT_TRUE(state_->detached());
  EXPECT_FALSE(state_->evidence().drained());
  EXPECT_FALSE(state_->isCurrentReader(first_reader));
  // A fresh claim must not bypass the resume authority of a detached attempt.
  EXPECT_THROW(state_->acquireReader(), std::runtime_error);
  EXPECT_THROW(state_->resumeReader(*generation + 1), std::runtime_error);
  const auto resumed_reader = state_->resumeReader(*generation);
  EXPECT_FALSE(state_->detached());
  state_->releaseReader(resumed_reader);
}

TEST_F(ResultOwnershipStateTest, SupersededReaderCannotEndTheResumedAttempt) {
  const auto first_reader = state_->acquireReader();
  const auto generation = state_->beginDetach();
  ASSERT_TRUE(generation.has_value());
  const auto resumed_reader = state_->resumeReader(*generation);
  EXPECT_TRUE(state_->isCurrentReader(resumed_reader));
  EXPECT_FALSE(state_->isCurrentReader(first_reader));
  // The detached stream closes after its successor was admitted, so its teardown releases nothing
  // and leaves the resumed reader in charge of the attempt.
  state_->releaseReader(first_reader);
  EXPECT_TRUE(state_->isCurrentReader(resumed_reader));
  EXPECT_FALSE(state_->evidence().drained());
  state_->releaseReader(resumed_reader);
  state_->stopProducer();
  state_->revokeAndClearQueue();
  EXPECT_TRUE(state_->evidence().drained());
}

TEST_F(ResultOwnershipStateTest, DetachRequiresTheOnlyActiveReader) {
  EXPECT_FALSE(state_->beginDetach().has_value());
  state_->acquireReader();
  EXPECT_TRUE(state_->beginDetach().has_value());
  EXPECT_FALSE(state_->beginDetach().has_value());
}

TEST_F(ResultOwnershipStateTest, RevokedAuthorityRefusesDetach) {
  const auto reader = state_->acquireReader();
  state_->revokeAuthority();
  EXPECT_FALSE(state_->beginDetach().has_value());
  state_->releaseReader(reader);
}

TEST_F(ResultOwnershipStateTest, EveryDetachMintsANewGeneration) {
  state_->acquireReader();
  const auto first = state_->beginDetach();
  ASSERT_TRUE(first.has_value());
  const auto resumed = state_->resumeReader(*first);
  const auto second = state_->beginDetach();
  ASSERT_TRUE(second.has_value());
  EXPECT_NE(*first, *second);
  EXPECT_THROW(state_->resumeReader(*first), std::runtime_error);
  const auto latest = state_->resumeReader(*second);
  state_->releaseReader(resumed);
  state_->releaseReader(latest);
}

TEST_F(ResultOwnershipStateTest, SupersededReaderCannotRevokeOrRetireTheResumedAuthority) {
  const auto first_reader = state_->acquireReader();
  const auto generation = state_->beginDetach();
  ASSERT_TRUE(generation.has_value());
  const auto resumed_reader = state_->resumeReader(*generation);
  // A completion that interleaved with detach/resume must not touch its successor.
  EXPECT_FALSE(state_->revokeAuthorityFor(first_reader));
  EXPECT_FALSE(state_->retireReader(first_reader));
  EXPECT_FALSE(state_->authorityRevoked());
  EXPECT_TRUE(state_->isCurrentReader(resumed_reader));
  // The current reader owns the single destructive transition.
  EXPECT_TRUE(state_->retireReader(resumed_reader));
  EXPECT_TRUE(state_->authorityRevoked());
  EXPECT_FALSE(state_->retireReader(resumed_reader));
  state_->stopProducer();
  state_->revokeAndClearQueue();
  EXPECT_TRUE(state_->evidence().drained());
}

TEST_F(ResultOwnershipStateTest, RevokedAuthorityRefusesResume) {
  state_->acquireReader();
  const auto generation = state_->beginDetach();
  ASSERT_TRUE(generation.has_value());
  state_->revokeAuthority();
  EXPECT_THROW(state_->resumeReader(*generation), std::runtime_error);
}

TEST_F(ResultOwnershipStateTest, RegistrationReplaysCompletedDrainOnce) {
  ResultOwnershipState owner;
  owner.revokeAndClearQueue();
  owner.stopProducer();
  int calls = 0;
  owner.watchDrain([&] { ++calls; });
  EXPECT_EQ(calls, 1);
  EXPECT_THROW(owner.watchDrain([&] { ++calls; }), std::logic_error);
  EXPECT_EQ(calls, 1);
}

TEST_F(ResultOwnershipStateTest, NoReadersDoesNotProveUnclaimedProducerOrQueueDrained) {
  EXPECT_FALSE(state_->evidence().drained());
  state_->stopProducer();
  EXPECT_FALSE(state_->evidence().drained());
  state_->revokeAndClearQueue();
  EXPECT_TRUE(state_->evidence().drained());
  EXPECT_THROW(state_->acquireReader(), std::runtime_error);
}

TEST_F(ResultOwnershipStateTest, ReaderLifetimeRemainsChargedAfterProducerEofAndRevocation) {
  const auto reader = state_->acquireReader();
  state_->stopProducer();
  state_->revokeAndClearQueue();
  EXPECT_EQ(state_->evidence().active_readers, 1);
  EXPECT_FALSE(state_->evidence().drained());
  state_->releaseReader(reader);
  EXPECT_TRUE(state_->evidence().drained());
}

TEST_F(ResultOwnershipStateTest, ConcurrentRevocationKeepsTheActiveReaderCharged) {
  const auto reader = state_->acquireReader();
  EXPECT_FALSE(state_->authorityRevoked());
  auto first = std::async(std::launch::async, [&] { return state_->revokeAuthority(); });
  auto second = std::async(std::launch::async, [&] { return state_->revokeAuthority(); });
  EXPECT_NE(first.get(), second.get());
  EXPECT_TRUE(state_->authorityRevoked());
  EXPECT_TRUE(state_->evidence().authority_revoked);
  EXPECT_FALSE(state_->tryAcquireBatch());
  state_->stopProducer();
  state_->revokeAndClearQueue();
  EXPECT_FALSE(state_->evidence().drained());
  state_->releaseReader(reader);
  EXPECT_TRUE(state_->evidence().drained());
}

TEST_F(ResultOwnershipStateTest, DeferredSourceTransfersItsUniqueActualOwnerAndReleasesOnlyOnce) {
  using Source = ResultFrameSource<int>;
  static_assert(!std::is_copy_constructible_v<Source>);
  static_assert(!std::is_copy_assignable_v<Source>);
  static_assert(std::is_nothrow_move_constructible_v<Source>);
  static_assert(std::is_nothrow_move_assignable_v<Source>);
  struct ReleaseBatch {
    void operator()(ResultOwnershipState* state) const noexcept { state->releaseBatch(); }
  };
  ASSERT_TRUE(state_->tryAcquireBatch());
  Source original([owner = std::unique_ptr<ResultOwnershipState, ReleaseBatch>(state_.get())](int64_t bytes) {
    return owner ? static_cast<int>(bytes) : -1;
  });
  auto queued = std::move(original);
  EXPECT_FALSE(static_cast<bool>(original));
  EXPECT_EQ(state_->evidence().retained_batch_owners, 1u);
  Source active;
  active = std::move(queued);
  EXPECT_FALSE(static_cast<bool>(queued));
  EXPECT_EQ(active(37), 37);
  EXPECT_EQ(active(41), 41);
  std::atomic<int> drains{0};
  state_->watchDrain([&] { ++drains; });
  state_->stopProducer();
  state_->revokeAndClearQueue();
  EXPECT_FALSE(state_->evidence().drained());
  EXPECT_EQ(drains.load(), 0);
  active = {};
  EXPECT_FALSE(static_cast<bool>(active));
  EXPECT_TRUE(state_->evidence().drained());
  EXPECT_EQ(drains.load(), 1);
  EXPECT_THROW(active(1), std::bad_function_call);
}

TEST_F(ResultOwnershipStateTest, PreparationAndRevocationCannotReportDrainEarly) {
  ASSERT_TRUE(state_->tryAcquireBatch());
  state_->stopProducer();
  state_->revokeAndClearQueue();
  EXPECT_FALSE(state_->tryAcquireBatch());
  EXPECT_FALSE(state_->evidence().drained());
  state_->releaseBatch();
  EXPECT_TRUE(state_->evidence().drained());
}
}  // namespace
}  // namespace pangrova::result::test

// behaviour: result.detach-reopen
