#include <gtest/gtest.h>

#include <arrow/array/builder_primitive.h>
#include <arrow/buffer.h>
#include <atomic>
#include <chrono>
#include <future>
#include <thread>

#include "TestMemoryHelper.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/result/ResultOwnershipState.h"
#include "engine/result/ResultBatchCursor.h"
#include "engine/result/ResultPayloadQueue.h"

namespace pangrova::result::test {
namespace {

class ResultPayloadQueueTest : public ::testing::Test {
 protected:
  ResultPayloadQueue::Frame frame(int64_t value, const std::shared_ptr<void>& source = {}) {
    arrow::Int64Builder builder(pool_.get());
    EXPECT_TRUE(builder.Append(value).ok());
    auto array = builder.Finish().ValueOrDie();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", arrow::int64())}), 1, {array});
    auto options = arrow::ipc::IpcWriteOptions::Defaults();
    options.memory_pool = pool_.get();
    arrow::ipc::IpcPayload payload;
    EXPECT_TRUE(arrow::ipc::GetRecordBatchPayload(*batch, options, &payload).ok());
    const auto bytes = arrow::ipc::GetPayloadSize(payload, options);
    return ResultPayloadQueue::Frame(std::move(payload), bytes, pool_, state_, source);
  }

  arrow::Status stage(const std::shared_ptr<ResultPayloadQueue>& queue, int64_t value,
      std::shared_ptr<void> source = {}) {
    return queue->submit(frame(value).wireBytes(), [this, value, source = std::move(source)](int64_t) {
      return ResultPayloadQueue::Step{frame(value, source), true};
    }, [](const auto& status) { EXPECT_TRUE(status.ok()); });
  }

  arrow::Result<ResultPayloadQueue::Frame> next(const std::shared_ptr<ResultPayloadQueue>& queue) {
    return queue->next(std::chrono::steady_clock::now() + std::chrono::seconds(1), [] { return false; });
  }

  void expectValue(const ResultPayloadQueue::Frame& input, int64_t value) {
    auto payload = input.flightPayload();
    ASSERT_NE(payload.ipc_message.metadata, nullptr);
    const auto& body = payload.ipc_message.body_buffers.back();
    ASSERT_GE(body->size(), static_cast<int64_t>(sizeof(value)));
    EXPECT_EQ(*reinterpret_cast<const int64_t*>(body->data()), value);
  }

  std::shared_ptr<facebook::velox::memory::MemoryPool> leaf_ =
      pangrova::test::testLeafPool("result-wire-credit");
  std::shared_ptr<memory::ColumnarMemoryPool> pool_ =
      std::make_shared<memory::ColumnarMemoryPool>(leaf_);
  std::shared_ptr<ResultOwnershipState> state_ = std::make_shared<ResultOwnershipState>();
};

TEST_F(ResultPayloadQueueTest, PayloadBodySliceRetainsCreditAllocatorAndPhysicalOwner) {
  auto source = std::make_shared<int>(7);
  std::weak_ptr<int> sourceWitness = source;
  const auto window = frame(42).wireBytes();
  auto queue = std::make_shared<ResultPayloadQueue>(window);
  ASSERT_TRUE(stage(queue, 42, source).ok());
  source.reset();
  auto popped = next(queue).ValueOrDie();
  auto payload = popped.flightPayload();
  auto body = arrow::SliceBuffer(payload.ipc_message.body_buffers.back(), 0);
  popped = {};
  payload = {};
  ASSERT_EQ(queue->retainedBytes(), window);
  EXPECT_FALSE(sourceWitness.expired());
  ASSERT_GT(pool_->bytes_allocated(), 0);
  queue->abort(arrow::Status::Cancelled("revoked"));
  state_->stopProducer();
  state_->revokeAndClearQueue();
  EXPECT_FALSE(state_->evidence().drained());
  EXPECT_EQ(*reinterpret_cast<const int64_t*>(body->data()), 42);
  body.reset();
  EXPECT_TRUE(state_->evidence().drained());
  EXPECT_TRUE(sourceWitness.expired());
  EXPECT_EQ(queue->retainedBytes(), 0);
  EXPECT_EQ(pool_->bytes_allocated(), 0);
  EXPECT_EQ(leaf_->usedBytes(), 0);
}

TEST_F(ResultPayloadQueueTest, CreditIsReservedBeforeEveryFrameAndWakesOnlyAfterLastPublication) {
  const auto window = frame(41).wireBytes();
  auto queue = std::make_shared<ResultPayloadQueue>(window);
  ASSERT_TRUE(stage(queue, 41).ok());
  auto transport = next(queue).ValueOrDie();
  expectValue(transport, 41);
  int nextValue = 42;
  int preparations = 0;
  int wakes = 0;
  ASSERT_TRUE(queue->submit(window, [&](int64_t) {
    EXPECT_EQ(queue->retainedBytes(), window);
    ++preparations;
    const auto value = nextValue++;
    return ResultPayloadQueue::Step{frame(value), value == 43};
  }, [&](const auto& status) {
    EXPECT_TRUE(status.ok());
    ++wakes;
  }).ok());
  EXPECT_EQ(preparations, 0);
  EXPECT_EQ(wakes, 0);
  EXPECT_TRUE(queue->seal().IsInvalid());
  transport = {};
  EXPECT_EQ(preparations, 1);
  EXPECT_EQ(wakes, 0);
  transport = next(queue).ValueOrDie();
  expectValue(transport, 42);
  transport = {};
  EXPECT_EQ(preparations, 2);
  EXPECT_EQ(wakes, 1);
  ASSERT_TRUE(queue->seal().ok());
  transport = next(queue).ValueOrDie();
  expectValue(transport, 43);
  EXPECT_FALSE(next(queue).ValueOrDie());
  EXPECT_EQ(queue->retainedBytes(), window);
  transport = {};
  EXPECT_EQ(queue->retainedBytes(), 0);
}

TEST_F(ResultPayloadQueueTest, AbortDiscardsUnpreparedSourcesAndRetainsTheOriginalFailure) {
  const auto window = frame(7).wireBytes();
  auto queue = std::make_shared<ResultPayloadQueue>(window);
  ASSERT_TRUE(stage(queue, 7).ok());
  auto owner = std::make_shared<int>(7);
  std::weak_ptr<int> witness = owner;
  int wakeups = 0;
  const auto cause = arrow::Status::ExecutionError("producer fault");
  ASSERT_TRUE(queue->submit(window, [this, owner](int64_t) {
    ADD_FAILURE() << "Preparation without credit";
    return ResultPayloadQueue::Step{frame(8, owner), true};
  }, [&](const auto& status) {
    EXPECT_EQ(status.ToString(), cause.ToString());
    EXPECT_TRUE(witness.expired());
    ++wakeups;
  }).ok());
  owner.reset();
  queue->abort(cause);
  queue->abort(arrow::Status::Cancelled("subsequent cancellation"));
  EXPECT_EQ(wakeups, 1);
  EXPECT_EQ(next(queue).status().ToString(), cause.ToString());
  EXPECT_EQ(queue->retainedBytes(), 0);
  EXPECT_EQ(state_->evidence().retained_batch_owners, 0u);
}

TEST_F(ResultPayloadQueueTest, OversizedFrameIsRejectedEvenWithEmptyQueue) {
  const auto actual = frame(42).wireBytes();
  auto queue = std::make_shared<ResultPayloadQueue>(actual - 1);
  int wakes = 0;
  ASSERT_TRUE(queue->submit(actual - 1, [this](int64_t) {
    return ResultPayloadQueue::Step{frame(42), true};
  }, [&](const auto& status) {
    EXPECT_TRUE(status.IsCapacityError());
    ++wakes;
  }).ok());
  EXPECT_EQ(wakes, 1);
  EXPECT_EQ(queue->retainedBytes(), 0);
  EXPECT_EQ(state_->evidence().retained_batch_owners, 0u);
  EXPECT_TRUE(queue->seal().IsCapacityError());
  EXPECT_TRUE(next(queue).status().IsCapacityError());
}

TEST_F(ResultPayloadQueueTest, CancellationRetainsActualSourceUntilActivePreparationStops) {
  std::function<void()> scheduled;
  auto queue = std::make_shared<ResultPayloadQueue>(4096, [&](auto work) { scheduled = std::move(work); });
  std::promise<void> started;
  std::promise<void> resume;
  auto resumeFuture = resume.get_future();
  std::promise<arrow::Status> woke;
  auto wokeFuture = woke.get_future();
  auto batchSource = ResultBatchCursor::makeSource([&]() -> arrow::Result<std::shared_ptr<arrow::RecordBatch>> {
    started.set_value();
    resumeFuture.wait();
    return arrow::Status::ExecutionError("late serialization fault");
  }, queue->windowBytes(), pool_, state_, {});
  ASSERT_TRUE(batchSource.ok());
  std::atomic<int> drainCalls{0};
  state_->watchDrain([&] {
    EXPECT_TRUE(state_->evidence().drained());
    ++drainCalls;
  });
  ASSERT_TRUE(queue->submit(queue->windowBytes(), std::move(*batchSource),
      [&](const auto& status) { woke.set_value(status); }).ok());
  EXPECT_FALSE(static_cast<bool>(*batchSource));
  ASSERT_TRUE(scheduled);
  auto begun = started.get_future();
  auto run = std::async(std::launch::async, std::move(scheduled));
  const auto didStart = begun.wait_for(std::chrono::seconds(1));
  if (didStart != std::future_status::ready) {
    resume.set_value();
    FAIL() << "Serialization did not start";
  }
  EXPECT_EQ(queue->retainedBytes(), queue->windowBytes());
  EXPECT_EQ(state_->evidence().retained_batch_owners, 1u);
  const auto cause = arrow::Status::Cancelled("reader revoked");
  state_->revokeAuthority();
  queue->abort(cause);
  state_->stopProducer();
  state_->revokeAndClearQueue();
  EXPECT_FALSE(state_->evidence().drained());
  EXPECT_EQ(drainCalls.load(), 0);
  EXPECT_EQ(wokeFuture.wait_for(std::chrono::milliseconds(0)), std::future_status::timeout);
  resume.set_value();
  run.get();
  EXPECT_EQ(wokeFuture.get().ToString(), cause.ToString());
  EXPECT_EQ(queue->retainedBytes(), 0);
  EXPECT_EQ(state_->evidence().retained_batch_owners, 0u);
  EXPECT_TRUE(state_->evidence().drained());
  EXPECT_EQ(drainCalls.load(), 1);
}

TEST_F(ResultPayloadQueueTest, SchedulingFailureWakesAndRetainsExactError) {
  auto queue = std::make_shared<ResultPayloadQueue>(4096, [](auto) {
    throw std::runtime_error("executor rejected work");
  });
  int calls = 0;
  ASSERT_TRUE(queue->submit(queue->windowBytes(), [this](int64_t) {
    ADD_FAILURE() << "Unexpected preparation";
    return ResultPayloadQueue::Step{frame(42), true};
  }, [&](const auto& failure) {
    EXPECT_TRUE(failure.IsIOError());
    ++calls;
  }).ok());
  EXPECT_EQ(calls, 1);
  EXPECT_TRUE(next(queue).status().IsIOError());
  EXPECT_EQ(queue->retainedBytes(), 0);
}

TEST_F(ResultPayloadQueueTest, ZeroColumnMessageRetainsMetadataAfterQueueAndReaderExit) {
  auto queue = std::make_shared<ResultPayloadQueue>(1024);
  auto batch = arrow::RecordBatch::Make(arrow::schema({}), 7, arrow::ArrayVector{});
  const auto options = arrow::ipc::IpcWriteOptions::Defaults();
  arrow::ipc::IpcPayload message;
  ASSERT_TRUE(arrow::ipc::GetRecordBatchPayload(*batch, options, &message).ok());
  const auto bytes = arrow::ipc::GetPayloadSize(message, options);
  ASSERT_TRUE(queue->submit(bytes, [&, message = std::move(message)](int64_t) mutable {
    return ResultPayloadQueue::Step{ResultPayloadQueue::Frame(std::move(message), bytes, pool_, state_), true};
  }, [](const auto& status) { EXPECT_TRUE(status.ok()); }).ok());
  auto metadata = next(queue).ValueOrDie().flightPayload().ipc_message.metadata;
  ASSERT_NE(metadata, nullptr);
  ASSERT_TRUE(queue->seal().ok());
  EXPECT_FALSE(next(queue).ValueOrDie());
  state_->stopProducer();
  state_->revokeAndClearQueue();
  EXPECT_FALSE(state_->evidence().drained());
  metadata.reset();
  EXPECT_TRUE(state_->evidence().drained());
  EXPECT_EQ(queue->retainedBytes(), 0);
}

TEST_F(ResultPayloadQueueTest, ElapsedWaitAndCancellationNeverReturnEof) {
  auto queue = std::make_shared<ResultPayloadQueue>(1024);
  auto result = queue->next(std::chrono::steady_clock::now(), [] { return false; });
  EXPECT_TRUE(result.status().IsCancelled());
  auto pending = next(queue);
  EXPECT_TRUE(pending.status().IsCancelled());
  result = queue->next(std::chrono::steady_clock::now() + std::chrono::seconds(1),
      [] { return true; });
  EXPECT_TRUE(result.status().IsCancelled());
  ASSERT_TRUE(queue->seal().ok());
  EXPECT_FALSE(next(queue).ValueOrDie());
}

}  // namespace
}  // namespace pangrova::result::test
