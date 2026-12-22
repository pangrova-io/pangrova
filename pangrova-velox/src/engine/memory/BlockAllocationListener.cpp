// BlockAllocationListener: Batches small allocations into block-sized JNI calls.
// See BlockAllocationListener.h for design rationale.
//
// All logical accounting uses one short state lock. External callbacks are
// deliberately outside that lock because Java memory reclaim can re-enter it.
#include "engine/memory/BlockAllocationListener.h"

#include <exception>
#include <stdexcept>
#include <string>
#include <utility>

#include "engine/memory/PangrovaAllocationListener.h"
#include "engine/observability/PangrovaLog.h"
#include "velox/common/base/Exceptions.h"

namespace pangrova::memory {

BlockAllocationListener::BlockAllocationListener(
    std::unique_ptr<PangrovaAllocationListener> delegate,
    int64_t block_size)
    : delegate_(std::move(delegate)),
      reservation_(block_size, [this](int64_t diff) {
        return delegate_->allocationChanged(diff);
      }) {
  VELOX_CHECK_NOT_NULL(delegate_, "PangrovaAllocationListener delegate must not be null");
}

BlockAllocationListener::~BlockAllocationListener() {
  try {
    const auto retired = reservation_.close();
    if (retired > 0) {
      PANGROVA_LOG(INFO) << "event=block_listener_destructor_release"
                       << " reserved_bytes=" << retired;
    }
  } catch (const std::exception& error) {
    PANGROVA_LOG(ERROR) << "event=block_listener_destructor_release_failed"
                      << " reason=" << error.what();
  } catch (...) {
    PANGROVA_LOG(ERROR) << "event=block_listener_destructor_release_failed"
                      << " reason=unknown";
  }
}

int64_t BlockAllocationListener::allocationChanged(int64_t diff) {
  const auto changed = reservation_.change(diff);
  if (diff < 0 && changed < -diff) {
    PANGROVA_LOG(WARNING) << "event=deallocation_clamped"
                        << " requested=" << -diff
                        << " clamped_to=" << changed;
  }
  return changed;
}

void BlockAllocationListener::closeAfterDrain() {
  const auto state = reservation_.snapshot();
  const auto external = nonJvmAllocatedBytes();
  if (state.used_bytes != 0 || state.transfers_in_flight != 0 || external != 0) {
    throw std::logic_error("Native allocation listener still in use: used=" +
        std::to_string(state.used_bytes) + " reserved=" + std::to_string(state.reserved_bytes) +
        " transfers=" + std::to_string(state.transfers_in_flight) +
        " non_jvm=" + std::to_string(external));
  }
  reservation_.closeAfterDrain();
  delegate_->verifyDrained();
}

int64_t BlockAllocationListener::nonJvmAllocatedBytes() const {
  return delegate_ ? delegate_->nonJvmAllocatedBytes() : 0;
}

void BlockAllocationListener::setNonJvmRootPoolDelegate(
    PangrovaArbitrator* arbitrator) {
  if (delegate_) {
    delegate_->setNonJvmRootPoolDelegate(arbitrator);
  }
}

}  // namespace pangrova::memory
