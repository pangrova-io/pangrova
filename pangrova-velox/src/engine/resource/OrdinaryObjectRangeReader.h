#pragma once

#include "engine/resource/storage/lease/ScopedTaskReadDeadline.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/resource/TaskReadBuffer.h"
#include "folly/CancellationToken.h"
#include "pangrova_fs_ffi.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace pangrova::resource {

// One ordinary open observes the object once. The provider guards subsequent
// windows against replacement; this handle never issues a version receipt.
class OrdinaryObjectRangeReader final {
 public:
  struct Task {
    std::string_view binding;
    uint64_t deadline_epoch_ms;
    std::shared_ptr<TaskObjectReadBudget> budget;
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool;
    folly::CancellationToken cancellation;
  };

  OrdinaryObjectRangeReader(const Task& task, const std::string& uri)
      : budget_(task.budget), pool_(task.pool), cancellation_(task.cancellation) {
    if (!budget_ || !pool_ || task.binding.empty() || !task.deadline_epoch_ms ||
        uri.empty() || uri.find('\0') != std::string::npos) {
      throw std::invalid_argument("Ordinary object range requires an admitted task and storage route");
    }
    // All splits share the same monotonic task deadline, including exact inputs.
    deadline_ = budget_->exactReadDeadline(task.deadline_epoch_ms);
    const auto timeout = timeoutMs();
    opening_.emplace(budget_->beginCall(0, TaskObjectReadBudget::Operation::METADATA));
    reader_.reset(pangrova_fs_ordinary_reader_open(reinterpret_cast<const uint8_t*>(task.binding.data()),
        task.binding.size(), uri.c_str(), timeout));
    if (!reader_) throw std::runtime_error("Ordinary object metadata is unavailable");
    opening_->completeCall(0);
    timeoutMs();
  }

  template <typename Consumer>
  void read(uint64_t offset, uint64_t length, const Consumer& consume) const {
    if (!length || offset > std::numeric_limits<uint64_t>::max() - length) {
      throw std::invalid_argument("Ordinary object extent is outside the addressable range");
    }
    timeoutMs();
    auto attempt = budget_->begin(length);
    TaskReadBuffer buffer(pool_, length);
    for (uint64_t done = 0; done < length;) {
      const auto count = std::min<uint64_t>(length - done, 8 * 1024 * 1024);
      const auto timeout = timeoutMs();
      attempt.startCall();
      const auto status = pangrova_fs_ordinary_reader_read(reader_.get(), offset + done,
          reinterpret_cast<uint8_t*>(buffer.data() + done), static_cast<size_t>(count), timeout);
      if (status == -2) throw std::runtime_error("Ordinary object read exceeded the task deadline");
      if (status != 0) throw std::runtime_error("Ordinary object range is unconfirmed");
      attempt.completeCall(count);
      done += count;
    }
    timeoutMs();
    consume(std::string_view(buffer.data(), buffer.size()));
    timeoutMs();
  }

 private:
  uint64_t timeoutMs() const {
    if (cancellation_.isCancellationRequested() || budget_->stopped()) {
      throw ObjectReadRejected(ObjectReadRejected::Reason::CANCELLED);
    }
    const auto until = deadline_ ? deadline_->callDeadline() : std::nullopt;
    if (until) {
      const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
          *until - ScopedTaskReadDeadline::Clock::now()).count();
      if (remaining > 0) return static_cast<uint64_t>(remaining);
    }
    throw std::runtime_error("Ordinary object read exceeded the task deadline");
  }

  std::shared_ptr<TaskObjectReadBudget> budget_;
  std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  folly::CancellationToken cancellation_;
  std::shared_ptr<const ScopedTaskReadDeadline> deadline_;
  // Drain waits for the provider handle to close, including exception paths.
  std::optional<TaskObjectReadBudget::Attempt> opening_;
  std::unique_ptr<PangrovaFsOrdinaryReader, decltype(&pangrova_fs_ordinary_reader_close)>
      reader_{nullptr, pangrova_fs_ordinary_reader_close};
};

}  // namespace pangrova::resource
