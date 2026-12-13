#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

#include "engine/resource/TaskObjectReadBudget.h"

namespace pangrova::lance {

// The Java provider reads borrow the same original task budget as the SDK.
// The attempt remains live until the checked provider body has joined.
class LanceFinalProviderReads final {
 public:
  using Budget = resource::TaskObjectReadBudget;

  explicit LanceFinalProviderReads(std::shared_ptr<Budget> original) : original_(std::move(original)) {
    if (!original_) throw std::invalid_argument("Missing original Lance metadata task budget");
  }

  size_t completed() const noexcept { return completed_; }

  void begin(uint64_t expectedBytes, uint64_t requestedBytes) {
    if (failed_ || active_ || completed_ >= 2) {
      throw std::logic_error("Original final metadata provider read is not the next reserved member");
    }
    if (requestedBytes == 0 || expectedBytes != requestedBytes) {
      throw std::invalid_argument("Original final metadata provider read differs from the frozen bound");
    }
    active_.emplace(original_->beginCall(requestedBytes));
    bytes_ = requestedBytes;
  }

  void finish(uint64_t verifiedBytes) {
    if (!active_ || verifiedBytes != bytes_) {
      throw std::logic_error("Original metadata provider range has not been verified");
    }
    active_->completeCall(verifiedBytes);
    active_.reset();
    bytes_ = 0;
    ++completed_;
  }

  void abort() noexcept {
    if (active_) failed_ = true;
    active_.reset();
    bytes_ = 0;
  }

 private:
  const std::shared_ptr<Budget> original_;
  std::optional<Budget::Attempt> active_;
  uint64_t bytes_ = 0;
  size_t completed_ = 0;
  bool failed_ = false;
};

}  // namespace pangrova::lance
