#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskObjectReadBudget.h"

namespace pangrova::lance {

// The Java provider reads borrow the same original task budget as the SDK.
// The attempt remains live until the checked provider body has joined.
class LanceFinalProviderReads final {
 public:
  using Budget = resource::TaskObjectReadBudget;

  LanceFinalProviderReads(std::shared_ptr<Budget> original, size_t members)
      : original_(std::move(original)), members_(members) {
    if (!original_ || !members_) throw std::invalid_argument("Missing original Lance provider read roster");
  }

  size_t completed() const noexcept { return completed_; }

  void begin(uint64_t expectedBytes, uint64_t requestedBytes) {
    if (failed_ || active_ || completed_ >= members_) {
      throw std::logic_error("Original final metadata provider read is not the next reserved member");
    }
    if (expectedBytes <= offset_ || (extent_ && extent_ != expectedBytes)
        || requestedBytes != std::min(resource::kExactReadRangeBytes, expectedBytes - offset_)) {
      throw std::invalid_argument("Original final metadata provider read differs from the frozen bound");
    }
    active_.emplace(original_->beginCall(requestedBytes));
    extent_ = expectedBytes;
    bytes_ = requestedBytes;
  }

  void finish(uint64_t verifiedBytes) {
    if (!active_ || verifiedBytes != bytes_) {
      throw std::logic_error("Original metadata provider range has not been verified");
    }
    active_->completeCall(verifiedBytes);
    active_.reset();
    offset_ += verifiedBytes;
    bytes_ = 0;
    if (offset_ == extent_) {
      ++completed_;
      offset_ = 0;
      extent_ = 0;
    }
  }

  void abort() noexcept {
    if (active_) failed_ = true;
    active_.reset();
    bytes_ = 0;
  }

 private:
  const std::shared_ptr<Budget> original_;
  const size_t members_;
  std::optional<Budget::Attempt> active_;
  uint64_t extent_ = 0;
  uint64_t offset_ = 0;
  uint64_t bytes_ = 0;
  size_t completed_ = 0;
  bool failed_ = false;
};

}  // namespace pangrova::lance
