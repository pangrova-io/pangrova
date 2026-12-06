#include "engine/result/ResultPayloadQueue.h"

#include "engine/result/ResultOwnershipState.h"
#include "engine/result/ResultFrameCredit.h"

#include <arrow/ipc/dictionary.h>

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace pangrova::result {
namespace detail {

struct ResultDelivery {
  ResultDelivery(arrow::ipc::IpcPayload payload, int64_t bytes,
      std::shared_ptr<arrow::MemoryPool> memory, std::shared_ptr<ResultOwnershipState> ownership,
      std::shared_ptr<void> source)
      : ownership(std::move(ownership)), memory(std::move(memory)), source(std::move(source)), payload(std::move(payload)), bytes(bytes) {
    this->ownership->acquireBatch();
  }

  ~ResultDelivery() {
    payload = arrow::ipc::IpcPayload{};
    memory.reset();
    source.reset();
    ownership->releaseBatch();
    if (const auto destination = queue.lock()) destination->release(bytes);
  }

  std::weak_ptr<ResultPayloadQueue> queue;
  std::shared_ptr<ResultOwnershipState> ownership;
  std::shared_ptr<arrow::MemoryPool> memory;
  std::shared_ptr<void> source;
  arrow::ipc::IpcPayload payload;
  int64_t bytes;
};

}  // namespace detail

ResultPayloadQueue::Frame::Frame(arrow::ipc::IpcPayload payload, int64_t bytes,
    std::shared_ptr<arrow::MemoryPool> memory, std::shared_ptr<ResultOwnershipState> ownership,
      std::shared_ptr<void> source) {
  if (!payload.metadata || bytes <= 0 || !memory || !ownership) {
    throw std::invalid_argument("Result delivery lacks its frame or authority");
  }
  owner_ = std::make_shared<detail::ResultDelivery>(
      std::move(payload), bytes, std::move(memory), std::move(ownership), std::move(source));
}

arrow::Result<ResultPayloadQueue::Frame> ResultPayloadQueue::Frame::encodeSchema(
    const arrow::Schema& schema, int64_t maximumBytes, std::shared_ptr<arrow::MemoryPool> memory,
    std::shared_ptr<ResultOwnershipState> ownership) {
  if (!memory || !ownership || maximumBytes <= 0) {
    return arrow::Status::Invalid("Result schema lacks its allocation or frame authority");
  }
  auto options = arrow::ipc::IpcWriteOptions::Defaults();
  options.memory_pool = memory.get();
  options.use_threads = false;
  arrow::ipc::IpcPayload payload;
  const arrow::ipc::DictionaryFieldMapper mapper(schema);
  ARROW_RETURN_NOT_OK(arrow::ipc::GetSchemaPayload(schema, options, mapper, &payload));
  const auto bytes = arrow::ipc::GetPayloadSize(payload, options);
  if (!ResultFrameCredit::fits(maximumBytes, bytes)) {
    return arrow::Status::CapacityError("Result schema exceeds its admitted frame ceiling");
  }
  return Frame(std::move(payload), bytes, std::move(memory), std::move(ownership));
}

int64_t ResultPayloadQueue::Frame::wireBytes() const {
  return owner_ ? owner_->bytes : 0;
}

arrow::flight::FlightPayload ResultPayloadQueue::Frame::flightPayload() const {
  if (!owner_) return {};
  auto payload = owner_->payload;
  payload.metadata = std::shared_ptr<arrow::Buffer>(owner_, payload.metadata.get());
  for (auto& body : payload.body_buffers) {
    if (body) body = std::shared_ptr<arrow::Buffer>(owner_, body.get());
  }
  return {nullptr, nullptr, std::move(payload)};
}

ResultPayloadQueue::ResultPayloadQueue(int64_t windowBytes, Schedule schedule)
    : window_bytes_(windowBytes),
      schedule_(schedule ? std::move(schedule) : Schedule([](auto work) { work(); })) {
  if (windowBytes <= 0) throw std::invalid_argument("Result window must be positive");
}

bool ResultPayloadQueue::hasCredit(int64_t bytes) const {
  return ResultFrameCredit::available(window_bytes_, retained_bytes_, bytes);
}

arrow::Status ResultPayloadQueue::submit(int64_t maximumFrameBytes, FrameSource source, WakeProducer wake) {
  if (!source || !wake || !ResultFrameCredit::fits(window_bytes_, maximumFrameBytes)) {
    return arrow::Status::Invalid("Result publication lacks its source, waiter or valid frame grant");
  }
  {
    std::lock_guard<std::mutex> guard(mutex_);
    if (!failure_.ok()) return failure_;
    if (sealed_) return arrow::Status::Invalid("Result producer already completed");
    pending_.push_back(PendingSource{maximumFrameBytes, 1, std::move(source), std::move(wake)});
  }
  requestPump();
  return arrow::Status::OK();
}

arrow::Result<ResultPayloadQueue::Frame> ResultPayloadQueue::next(
    std::chrono::steady_clock::time_point deadline, const std::function<bool()>& cancelled) {
  std::unique_lock<std::mutex> lock(mutex_);
  while (true) {
    if (!failure_.ok()) return failure_;
    if (cancelled()) return arrow::Status::Cancelled("Result consumer cancelled");
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return arrow::Status::Cancelled("Result read deadline elapsed");
    if (!ready_.empty()) {
      auto next = std::move(ready_.front());
      ready_.pop_front();
      ++delivered_frames_;
      delivered_bytes_ += next.wireBytes();
      return next;
    }
    if (sealed_) return Frame{};
    available_.wait_until(lock, std::min(deadline, now + std::chrono::milliseconds(100)));
  }
}

arrow::Status ResultPayloadQueue::seal() {
  std::lock_guard<std::mutex> guard(mutex_);
  if (!failure_.ok()) return failure_;
  if (preparing_ || !pending_.empty()) return arrow::Status::Invalid("Producer completed with pending result sources");
  sealed_ = true;
  available_.notify_all();
  return arrow::Status::OK();
}

void ResultPayloadQueue::abort(const arrow::Status& failure) {
  if (failure.ok()) throw std::invalid_argument("Result abort requires an error");
  std::list<Frame> discarded;
  std::list<PendingSource> waiting;
  {
    std::lock_guard<std::mutex> guard(mutex_);
    if (!failure_.ok()) return;
    failure_ = failure;
    discarded.swap(ready_);
    waiting.swap(pending_);
    available_.notify_all();
  }
  discarded.clear();
  for (auto& producer : waiting) {
    // Release the source and its task owner before resuming a cancelled driver.
    producer.source = {};
    producer.wake(failure);
  }
  // A running preparation retains its reservation and source until it exits;
  // pump() observes the terminal failure and completes that waiter.
}

void ResultPayloadQueue::release(int64_t bytes) {
  {
    std::lock_guard<std::mutex> guard(mutex_);
    retained_bytes_ -= bytes;
    if (retained_bytes_ < 0) std::terminate();
  }
  requestPump();
}

void ResultPayloadQueue::requestPump() {
  {
    std::lock_guard<std::mutex> guard(mutex_);
    if (running_ || !failure_.ok() || pending_.empty() ||
        !hasCredit(pending_.front().minimum_required_bytes)) return;
    running_ = true;
  }
  try {
    schedule_([self = shared_from_this()] { self->pump(); });
  } catch (const std::exception& error) {
    abort(arrow::Status::IOError("Cannot schedule result serialization: ", error.what()));
  } catch (...) {
    abort(arrow::Status::UnknownError("Cannot schedule result serialization"));
  }
}

void ResultPayloadQueue::pump() {
  for (;;) {
    std::list<PendingSource> work;
    // Allocate the publication node before allocating/serializing a payload.
    std::list<Frame> publication;
    int64_t reserved;
    {
      std::lock_guard<std::mutex> guard(mutex_);
      if (!failure_.ok() || pending_.empty() || !hasCredit(pending_.front().minimum_required_bytes)) {
        running_ = false;
        return;
      }
      work.splice(work.end(), pending_, pending_.begin());
      preparing_ = true;
      reserved = std::min(work.front().maximum_frame_bytes, window_bytes_ - retained_bytes_);
      retained_bytes_ += reserved;
    }
    auto& producer = work.front();
    auto prepared = [&]() -> arrow::Result<Step> {
      try {
        publication.emplace_back();
        return producer.source(reserved);
      } catch (const std::exception& error) {
        return arrow::Status::IOError("Result serialization failed: ", error.what());
      } catch (...) {
        return arrow::Status::UnknownError("Unknown result serialization failure");
      }
    }();
    auto status = prepared.status();
    if (status.ok()) {
      const bool publishedFrame = prepared->frame && prepared->required_bytes == 0 &&
          ResultFrameCredit::fits(reserved, prepared->frame.wireBytes());
      const bool awaitsCredit = !prepared->frame && !prepared->finished &&
          prepared->required_bytes > reserved && prepared->required_bytes <= producer.maximum_frame_bytes;
      if (!publishedFrame && !awaitsCredit) {
        status = arrow::Status::CapacityError("Result frame exceeds its reserved serialized output credit");
      }
    }
    WakeProducer wake;
    {
      std::lock_guard<std::mutex> guard(mutex_);
      if (!failure_.ok()) status = failure_;
      preparing_ = false;
      retained_bytes_ -= reserved;
      if (status.ok() && prepared->required_bytes > 0) {
        producer.minimum_required_bytes = prepared->required_bytes;
        // Retain only this prepared source, not an encoded frame. Do not
        // retry until the next required reservation is available.
        pending_.splice(pending_.begin(), work);
      } else if (status.ok()) {
        producer.minimum_required_bytes = 1;
        // Transfer, rather than release and reacquire, the exact reservation
        // to the lifetime of the frame. No serialization runs under this lock.
        publication.front() = std::move(prepared->frame);
        auto& frame = publication.front();
        frame.owner_->queue = weak_from_this();
        retained_bytes_ += frame.wireBytes();
        ready_.splice(ready_.end(), publication);
        available_.notify_one();
        if (prepared->finished) wake = std::move(producer.wake);
        else pending_.splice(pending_.end(), work);
      } else {
        wake = std::move(producer.wake);
      }
    }
    if (!status.ok()) {
      // The frame was not published. Destroy it before waking the driver.
      prepared = status;
      abort(status);
      std::lock_guard<std::mutex> guard(mutex_);
      status = failure_;
    }
    work.clear();
    if (wake) wake(status);
  }
}

uint64_t ResultPayloadQueue::deliveredFrames() const {
  std::lock_guard<std::mutex> guard(mutex_);
  return delivered_frames_;
}

int64_t ResultPayloadQueue::deliveredBytes() const {
  std::lock_guard<std::mutex> guard(mutex_);
  return delivered_bytes_;
}

int64_t ResultPayloadQueue::retainedBytes() const {
  std::lock_guard<std::mutex> guard(mutex_);
  return retained_bytes_;
}

bool ResultPayloadQueue::sealed() const {
  std::lock_guard<std::mutex> guard(mutex_);
  return sealed_ && failure_.ok();
}

}  // namespace pangrova::result
