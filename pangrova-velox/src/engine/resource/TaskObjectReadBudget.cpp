#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/resource/storage/lease/ScopedTaskReadDeadline.h"

#include <stdexcept>
#include <utility>

namespace pangrova::resource {

TaskObjectReadBudget::TaskObjectReadBudget(uint64_t limit, std::string tenant_id)
    : limit_(limit), tenant_id_(std::move(tenant_id)) {}
TaskObjectReadBudget::~TaskObjectReadBudget() = default;

std::shared_ptr<const ScopedTaskReadDeadline> TaskObjectReadBudget::exactReadDeadline(uint64_t deadlineEpochMs) {
  std::lock_guard lock(mutex_);
  if (exact_deadline_epoch_ms_) {
    if (*exact_deadline_epoch_ms_ != deadlineEpochMs) {
      throw std::invalid_argument("Exact task read deadline changed");
    }
    return exact_read_deadline_;
  }
  // Record even an expired admission (or allocation failure). Neither another
  // split nor a wall-clock rollback can create a new task deadline.
  exact_deadline_epoch_ms_ = deadlineEpochMs;
  auto admitted = ScopedTaskReadDeadline::admit(deadlineEpochMs);
  if (admitted) {
    exact_read_deadline_ = std::make_shared<ScopedTaskReadDeadline>(std::move(*admitted));
  }
  return exact_read_deadline_;
}

std::shared_ptr<const ScopedTaskReadDeadline> TaskObjectReadBudget::requireExactReadDeadline(
    uint64_t deadlineEpochMs) const {
  std::lock_guard lock(mutex_);
  if (!exact_deadline_epoch_ms_ || *exact_deadline_epoch_ms_ != deadlineEpochMs) {
    throw std::invalid_argument("Exact task read deadline was not originally admitted");
  }
  return exact_read_deadline_;
}

TaskObjectReadBudget::Attempt TaskObjectReadBudget::beginAttempt(uint64_t bytes, Operation operation, bool started) {
  auto owner = shared_from_this();
  std::lock_guard<std::mutex> lock(mutex_);
  if (stopped_) throw ObjectReadRejected(ObjectReadRejected::Reason::CANCELLED);
  if (bytes > limit_ - counters_.requested_bytes) {
    throw ObjectReadRejected(ObjectReadRejected::Reason::EXHAUSTED);
  }
  counters_.requested_bytes += bytes;
  ++active_;
  return Attempt(std::move(owner), bytes, operation, started);
}

TaskObjectReadBudget::Attempt::Attempt(std::shared_ptr<TaskObjectReadBudget> owner, uint64_t bytes,
                                       Operation operation, bool started) noexcept
    : owner_(std::move(owner)), reserved_bytes_(bytes), operation_(operation), calls_(started ? 1 : 0) {}

TaskObjectReadBudget::Attempt::~Attempt() {
  if (!owner_) return;
  std::lock_guard<std::mutex> lock(owner_->mutex_);
  auto& counts = owner_->counters_;
  if (operation_ == Operation::METADATA) {
    counts.metadata_calls += calls_;
  } else {
    counts.payload_calls += calls_;
  }
  counts.failed_calls += calls_ - completed_calls_;
  counts.returned_bytes += returned_bytes_;
  counts.parquet_range_hit_bytes += range_hit_bytes_;
  counts.parquet_range_fill_bytes += range_fill_bytes_;
  counts.cache_evictions += evictions_;
  switch (lookup_) {
    case Lookup::HIT:
      ++counts.cache_hits;
      counts.cache_hit_bytes += artifact_bytes_;
      break;
    case Lookup::MISS:
      ++counts.cache_misses;
      counts.cache_miss_bytes += artifact_bytes_;
      break;
    case Lookup::REJECTED:
      ++counts.cache_rejections;
      break;
    case Lookup::NONE:
      break;
  }
  --owner_->active_;
  if (owner_->active_ == 0) owner_->drained_.notify_all();
}

void TaskObjectReadBudget::Attempt::requireUnusedPayloadReservation(
    const TaskObjectReadBudget& owner, uint64_t bytes) const {
  if (owner_.get() != &owner || operation_ != Operation::PAYLOAD ||
      reserved_bytes_ != bytes || calls_ != 0 || returned_bytes_ != 0) {
    throw std::logic_error("File verification requires its original unused whole-file reservation");
  }
}

void TaskObjectReadBudget::Attempt::startCall() {
  if (!owner_) throw std::logic_error("Backend call lacks an active task read owner");
  std::lock_guard<std::mutex> lock(owner_->mutex_);
  if (owner_->stopped_) throw ObjectReadRejected(ObjectReadRejected::Reason::CANCELLED);
  if (completed_calls_ != calls_) throw std::logic_error("Previous backend read call is not complete");
  ++calls_;
}

void TaskObjectReadBudget::Attempt::completeCall(uint64_t bytes) {
  if (!owner_ || completed_calls_ == calls_ || bytes > reserved_bytes_ - returned_bytes_) {
    throw std::runtime_error("Task object read completion exceeds its admitted range or call count");
  }
  returned_bytes_ += bytes;
  ++completed_calls_;
}

void TaskObjectReadBudget::requestCancel() {
  std::lock_guard<std::mutex> lock(mutex_);
  stopped_ = true;
}

bool TaskObjectReadBudget::stopped() const noexcept { return stopped_.load(); }

void TaskObjectReadBudget::stopAndDrain() {
  std::unique_lock<std::mutex> lock(mutex_);
  stopped_ = true;
  drained_.wait(lock, [this] { return active_ == 0; });
}

TaskObjectReadBudget::Counters TaskObjectReadBudget::snapshot() const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto result = counters_;
  if (s3_metrics_) s3_metrics_(result);
  return result;
}
uint64_t TaskObjectReadBudget::activeReads() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return active_;
}

}  // namespace pangrova::resource
