#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <type_traits>

#include "lance/LanceSelectedPartitionReader.h"
#include "lance/SelectedLanceMemoryPlan.h"
#include "lance/SelectedLanceReadUnit.h"

namespace pangrova::lance {

// A single actual Native execution owner's SDK task. Shares its original
// byte budget/cancellation/deadline across all selected source partitions.
// Keeps no scheduling queue and cannot admit a candidate or grant resources.
class SelectedLanceTaskFactory final {
 public:
  SelectedLanceTaskFactory(std::shared_ptr<resource::TaskObjectReadBudget> originalBudget,
      std::string tenant, uint64_t deadlineEpochMs, int64_t memoryBytes, uint32_t maxDrivers)
      : budget_(std::move(originalBudget)), tenant_(std::move(tenant)),
        memory_(SelectedLanceMemoryPlan::fromOriginalGrant(memoryBytes, maxDrivers)),
        slots_(std::make_shared<Slots>(memory_.slots)) {
    if (!budget_ || tenant_.empty() || !deadlineEpochMs) {
      throw std::invalid_argument("Selected Lance source requires its original admitted task");
    }
    // Individual range calls retain the anchored original <=60-second call
    // deadline; the task itself may live until its original deadline.
    const auto until = resource::StorageReadLease::Deadline::max();
    lease_ = std::make_shared<resource::StorageReadLease>(budget_, until, maxDrivers,
        static_cast<uint64_t>(maxDrivers) * resource::kExactReadRangeBytes);
    task_ = std::make_shared<LanceSelectedReadTask>(lease_, deadlineEpochMs, until,
        1'048'576, memory_.metadataBytes, memory_.decodedBytes);
  }

  SelectedLanceTaskFactory(const SelectedLanceTaskFactory&) = delete;
  SelectedLanceTaskFactory& operator=(const SelectedLanceTaskFactory&) = delete;
  int64_t veloxMemoryBytes() const noexcept { return memory_.veloxBytes; }

  std::unique_ptr<LanceSelectedPartitionReader> open(const SelectedLanceReadUnit& unit,
      const std::shared_ptr<resource::TaskObjectReadBudget>& originalBudget) const {
    if (originalBudget != budget_ || !unit.storage || !unit.retainedFactory ||
        !unit.hasOriginalReceipts() ||
        unit.accepted().tenant_id() != tenant_ || unit.storage->tenant_id() != tenant_) {
      throw std::invalid_argument("Selected Lance source differs from its original task read unit");
    }
    std::shared_ptr<Slot> charge;
    std::shared_ptr<LanceSelectedReadTask> task;
    {
      std::lock_guard lock(lifecycle_);
      if (!task_) throw std::logic_error("Original selected SDK task was retired");
      task_->requireActive();
      charge = std::make_shared<Slot>(slots_);
      task = task_;
    }
    return std::visit([&](const auto& selection) {
      if constexpr (std::is_same_v<std::decay_t<decltype(selection)>, SelectedLanceReadUnit::History>) {
        return std::make_unique<LanceSelectedPartitionReader>(std::move(task), selection, *unit.storage,
            tenant_, unit.retainedFactory, budget_->admittedReadBytes(), std::move(charge));
      } else {
        return std::make_unique<LanceSelectedPartitionReader>(std::move(task), selection, *unit.storage,
            tenant_, unit.retainedFactory, std::move(charge));
      }
    }, unit.selection);
  }

  // Called only after the real Velox Task/driver deletion barrier. The outer
  // driver already stopped new task-budget admission; now close the SDK latch
  // and then retire its original credential/read owner.
  void retire() const {
    std::lock_guard lock(lifecycle_);
    if (!task_) return;
    if (slots_->active.load() != 0) {
      throw std::runtime_error("Selected SDK readers still own original cursor windows");
    }
    task_.reset();
    lease_->revokeAndDrain();
  }

 private:
  struct Slots final {
    explicit Slots(uint32_t maximum) : limit(maximum) {}
    const uint32_t limit;
    std::atomic_uint32_t active{0};
  };
  class Slot final {
   public:
    explicit Slot(std::shared_ptr<Slots> slots) : slots_(std::move(slots)) {
      auto observed = slots_->active.load();
      do {
        if (observed >= slots_->limit) throw std::runtime_error("Original selected SDK cursor window is exhausted");
      } while (!slots_->active.compare_exchange_weak(observed, observed + 1));
    }
    ~Slot() { --slots_->active; }
    Slot(const Slot&) = delete;
    Slot& operator=(const Slot&) = delete;
   private:
    const std::shared_ptr<Slots> slots_;
  };

  const std::shared_ptr<resource::TaskObjectReadBudget> budget_;
  const std::string tenant_;
  const SelectedLanceMemoryPlan memory_;
  const std::shared_ptr<Slots> slots_;
  // SDK handle release joins first, then the task lease can retire. Existing
  // PlanExecutionDriver owns read-budget cancellation/drain and task deletion.
  std::shared_ptr<resource::StorageReadLease> lease_;
  mutable std::mutex lifecycle_;
  mutable std::shared_ptr<LanceSelectedReadTask> task_;
};

}  // namespace pangrova::lance
