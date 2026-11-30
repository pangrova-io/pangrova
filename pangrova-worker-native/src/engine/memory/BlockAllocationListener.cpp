// BlockAllocationListener: Batches small allocations into block-sized JNI calls.
// See BlockAllocationListener.h for design rationale.
//
// All logical accounting uses one short state lock. External callbacks are
// deliberately outside that lock because Java memory reclaim can re-enter it.
#include "engine/memory/BlockAllocationListener.h"

#include <exception>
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
