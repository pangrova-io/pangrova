#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskObjectReadBudget.h"

namespace pangrova::lance {

// The Java provider reads borrow the same original task budget as the SDK.
// The attempt remains live until the checked provider body has joined.
class LanceFinalProviderReads final {
 public:
  using Budget = resource::TaskObjectReadBudget;

  LanceFinalProviderReads(std::shared_ptr<Budget> original, std::vector<uint64_t> memberExtents)
      : original_(std::move(original)), member_extents_(std::move(memberExtents)) {
    if (!original_ || member_extents_.empty() || std::any_of(member_extents_.begin(), member_extents_.end(),
          [](uint64_t extent) { return extent == 0; })) {
      throw std::invalid_argument("Missing original Lance provider read roster");
    }
  }

  size_t completed() const noexcept { return completed_; }

  void begin(uint64_t requestedBytes) {
    if (failed_ || active_ || completed_ >= member_extents_.size()) {
      throw std::logic_error("Original final provider read is not the next frozen member");
    }
    const uint64_t remainingBytes = member_extents_[completed_] - offset_;
    if (requestedBytes != std::min(resource::kExactReadRangeBytes, remainingBytes)) {
      throw std::invalid_argument("Original final provider read differs from the frozen bound");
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
    offset_ += verifiedBytes;
    bytes_ = 0;
    if (offset_ == member_extents_[completed_]) {
      ++completed_;
      offset_ = 0;
    }
  }

  void abort() noexcept {
    if (active_) failed_ = true;
    active_.reset();
    bytes_ = 0;
  }

 private:
  const std::shared_ptr<Budget> original_;
  const std::vector<uint64_t> member_extents_;
  std::optional<Budget::Attempt> active_;
  uint64_t offset_ = 0;
  uint64_t bytes_ = 0;
  size_t completed_ = 0;
  bool failed_ = false;
};

}  // namespace pangrova::lance
