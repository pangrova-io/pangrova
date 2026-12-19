// VeloxMemoryGovernor: Integrates PangrovaArbitrator with JNI layer.
// Memory governance delegated to Java via Listener chain.
#include "engine/velox/memory/VeloxMemoryGovernor.h"

#include <folly/ScopeGuard.h>
#include <iostream>
#include <limits>
#include <mutex>
#include <stdexcept>

#include "engine/memory/PangrovaArbitrator.h"
#include "engine/memory/BlockAllocationListener.h"
#include "engine/memory/MemoryPressure.h"
#include "velox/common/memory/SharedArbitrator.h"

// AsyncDataCache for memory pressure signaling and cache stats.
#include "engine/compat/NativeFeatureDetection.h"

namespace pangrova::velox {

namespace {

using Manager = facebook::velox::memory::MemoryManager;

void requireIdle(Manager& manager) {
  const auto pools = manager.numPools();
  const auto used = manager.getTotalBytes();
  // This SDK excludes shared leaves from numPools(), but counts its own
  // spill, cache and trace leaves. Never learn the baseline from a possibly
  // busy instance: even a single additional empty leaf fences replacement.
  constexpr size_t kInternalPools = 3;
  if (pools != kInternalPools || used != 0) {
    throw std::logic_error("Velox memory is still owned: pools=" + std::to_string(pools) +
        " bytes=" + std::to_string(used) + " " + manager.toString(true));
  }
}

// The pinned SDK offers one-time initialize but no production replacement
// API. Reinitialization can change both the allocator capacity and the JNI
// listener. Never replace an instance with outstanding client pools or bytes.
Manager* installManager(const Manager::Options& options) {
#if PANGROVA_HAS_VELOX_ASYNC_CACHE
  if (facebook::velox::cache::AsyncDataCache::getInstance()) {
    throw std::logic_error("Cannot replace a Velox allocator with an attached cache");
  }
#endif
  if (!Manager::testInstance()) {
    Manager::initialize(options);
    return Manager::getInstance();
  }
  requireIdle(*Manager::getInstance());
  return &Manager::testingSetInstance(options);
}

}  // namespace

VeloxMemoryGovernor::VeloxMemoryGovernor(
    int64_t total_memory_bytes,
    pangrova::memory::BlockAllocationListener* listener,
    const VeloxMemoryGovernorConfig& config)
    : total_memory_bytes_(total_memory_bytes),
      config_(config),
      listener_(listener) {
  if (total_memory_bytes_ <= 0) {
    throw std::invalid_argument(
        "VeloxMemoryGovernor: total_memory_bytes must be positive, got " +
        std::to_string(total_memory_bytes_));
  }

  int64_t capacity = config_.arbitrator_capacity > 0
      ? config_.arbitrator_capacity
      : total_memory_bytes_;

  facebook::velox::memory::MemoryManager::Options options;
  options.allocatorCapacity = capacity;
  options.arbitratorCapacity = capacity;

  if (listener_) {
    // Production path: PangrovaArbitrator delegates to Java via Listener chain.
    options.arbitratorKind = pangrova::memory::PangrovaArbitrator::kKind;
    pangrova::memory::PangrovaArbitrator::registerFactory(listener_);
    owns_factory_ = true;
  } else {
    // The embedded runtime has no Java grant listener. Select the Velox arbitrator
    // explicitly so bounded query pools can reclaim and spill under pressure.
    static std::once_flag register_shared;
    std::call_once(register_shared, facebook::velox::memory::SharedArbitrator::registerFactory);
    options.arbitratorKind = "SHARED";
  }

  try {
    velox_mgr_ = installManager(options);
  } catch (...) {
    if (owns_factory_) {
      facebook::velox::memory::MemoryArbitrator::unregisterFactory(options.arbitratorKind);
    }
    throw;
  }
}

VeloxMemoryGovernor::~VeloxMemoryGovernor() = default;

void VeloxMemoryGovernor::sealTaskPools() {
  std::lock_guard lock(task_pools_mutex_);
  accepting_pools_ = false;
}

void VeloxMemoryGovernor::shutdown() {
  sealTaskPools();
  {
    std::lock_guard lock(task_pools_mutex_);
    if (pending_pools_ != 0) throw std::logic_error("Velox task pool creation in progress");
  }
  if (velox_mgr_) {
    if (Manager::getInstance() != velox_mgr_) {
      throw std::logic_error("Velox memory manager ownership changed");
    }
    requireIdle(*velox_mgr_);
    if (listener_) listener_->closeAfterDrain();
    // Deleting the arbitrator clears its reverse delegate before either the
    // factory or the JNI owner can disappear.
    installManager({});
    velox_mgr_ = nullptr;
  }
  if (owns_factory_) {
    facebook::velox::memory::MemoryArbitrator::unregisterFactory(
        pangrova::memory::PangrovaArbitrator::kKind);
    owns_factory_ = false;
  }
}

std::shared_ptr<facebook::velox::memory::MemoryPool>
VeloxMemoryGovernor::createTaskPool(
    const std::string& query_id,
    const std::string& task_id,
    int64_t max_bytes) {
  {
    std::lock_guard lock(task_pools_mutex_);
    if (!accepting_pools_) throw std::logic_error("Velox task pool admission is closed");
    ++pending_pools_;
  }
  // Root construction can arbitrate and re-enter the governor through JNI.
  auto admission = folly::makeGuard([this] {
    std::lock_guard lock(task_pools_mutex_);
    --pending_pools_;
  });
  auto pool_name = query_id + "." + task_id;
  // Without a root reclaimer Velox refuses to build task/node/exchange
  // reclaimers, so reclaimableBytes() stays nullopt and arbitration-driven
  // spill can never release anything. The base reclaimer walks child pools.
  auto pool = velox_mgr_->addRootPool(
      pool_name,
      max_bytes,
      facebook::velox::memory::MemoryReclaimer::create());
  std::lock_guard lock(task_pools_mutex_);
  if (!accepting_pools_) throw std::logic_error("Velox task pool admission closed during creation");
  pruneExpiredTaskPoolsLocked();
  if (task_pools_.size() >=
      static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
    throw std::overflow_error("Active task pool count exceeds snapshot capacity");
  }
  task_pools_.emplace_back(pool);
  return pool;
}

void VeloxMemoryGovernor::pruneExpiredTaskPoolsLocked() const {
  std::erase_if(task_pools_, [](const auto& pool) { return pool.expired(); });
}

int32_t VeloxMemoryGovernor::activeTaskPoolCount() const {
  std::lock_guard lock(task_pools_mutex_);
  pruneExpiredTaskPoolsLocked();
  return static_cast<int32_t>(task_pools_.size());
}

int64_t VeloxMemoryGovernor::usedMemory() const {
  return velox_mgr_->getTotalBytes();
}

int64_t VeloxMemoryGovernor::totalMemory() const {
  return total_memory_bytes_;
}

MemorySnapshot VeloxMemoryGovernor::getMemorySnapshot() const {
  MemorySnapshot snapshot;
  // P1-COLLAB-7: Return valid snapshot even when governor is partially initialized.
  if (!velox_mgr_) {
    snapshot.current_used_bytes = 0;
    snapshot.peak_used_bytes = 0;
    snapshot.arbitrator_capacity_bytes = total_memory_bytes_;
    snapshot.arbitrator_free_bytes = total_memory_bytes_;
    return snapshot;
  }
  snapshot.current_used_bytes = usedMemory();
  // P1-12: Include non-JVM thread allocations in the snapshot.
  // These are tracked by PangrovaAllocationListener::non_jvm_allocated_bytes_
  // and are invisible to Java-side NativeMemoryCoordinator.
  if (listener_) {
    snapshot.current_used_bytes += listener_->nonJvmAllocatedBytes();
  }
  // P0-BUG-5: Track actual peak via monotonic CAS update.
  // No ABA risk because peak only increases. Use acq_rel for visibility
  // across threads reading the snapshot concurrently.
  int64_t prev_peak = peak_used_bytes_.load(std::memory_order_acquire);
  while (snapshot.current_used_bytes > prev_peak &&
         !peak_used_bytes_.compare_exchange_weak(
             prev_peak, snapshot.current_used_bytes,
             std::memory_order_acq_rel, std::memory_order_acquire)) {
    // prev_peak is updated by compare_exchange_weak on failure.
  }
  snapshot.peak_used_bytes = peak_used_bytes_.load(std::memory_order_acquire);
  snapshot.arbitrator_capacity_bytes = total_memory_bytes_;
  snapshot.arbitrator_free_bytes =
      total_memory_bytes_ - snapshot.current_used_bytes;

  // G.2: Populate spill_bytes from cumulative task spill counter.
  snapshot.spill_bytes = cumulative_spill_bytes_.load(std::memory_order_relaxed);

  // G.2: Populate cache_used_bytes from AsyncDataCache stats.
  auto* cache = async_data_cache_.load(std::memory_order_acquire);
#if PANGROVA_HAS_VELOX_ASYNC_CACHE
  if (cache) {
    auto cacheStats = cache->refreshStats();
    snapshot.cache_used_bytes = cacheStats.tinySize + cacheStats.largeSize;
  }
#else
  (void)cache;
#endif

  snapshot.active_pool_count = activeTaskPoolCount();

  return snapshot;
}

void VeloxMemoryGovernor::signalMemoryPressure(
    facebook::velox::cache::AsyncDataCache* cache,
    double usage_percent) {
  if (!cache) {
    return;
  }
#if PANGROVA_HAS_VELOX_ASYNC_CACHE
  if (usage_percent >= pangrova::memory::kPressureThresholdHigh) {
    // Velox AsyncDataCache::shrink evicts RAM and unmaps allocator pages,
    // even when it has an SSD backing store. Keep the original 25% memory
    // pressure policy, using the actual shared RAM allocator capacity.
    const auto capacity = cache->allocator()->capacity();
    const auto shrink_bytes = capacity / 4;
    if (shrink_bytes <= 0) {
      return;
    }
    cache->shrink(shrink_bytes);
    std::cerr << "level=INFO event=memory_pressure_cache_shrink"
              << " usage_percent=" << usage_percent
              << " shrink_bytes=" << shrink_bytes
              << std::endl;
  }
#else
  (void)cache;
  (void)usage_percent;
#endif
}

void VeloxMemoryGovernor::setAsyncDataCache(
    facebook::velox::cache::AsyncDataCache* cache) {
  async_data_cache_.store(cache, std::memory_order_release);
}

void VeloxMemoryGovernor::reportSpillBytes(int64_t bytes) {
  if (bytes > 0) {
    cumulative_spill_bytes_.fetch_add(bytes, std::memory_order_relaxed);
  }
}

}  // namespace pangrova::velox
