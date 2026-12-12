// PangrovaArbitrator: Custom Velox MemoryArbitrator delegating to Java via
// BlockAllocationListener chain.
// See PangrovaArbitrator.h for design rationale.
#include "engine/memory/PangrovaArbitrator.h"

#include <algorithm>
#include <limits>
#include <sstream>

#include "engine/memory/BlockAllocationListener.h"
#include "engine/memory/MemoryPressure.h"
#include "engine/observability/PangrovaLog.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/MemoryArbitrator.h"
#include "velox/common/memory/MemoryPool.h"

namespace pangrova::memory {

PangrovaArbitrator::PangrovaArbitrator(
    const Config& config,
    BlockAllocationListener* listener)
    : MemoryArbitrator(config), listener_(listener) {
  VELOX_CHECK_NOT_NULL(
      listener_, "BlockAllocationListener must not be null");

  // Task 27.7: install this arbitrator as the non-JVM root pool delegate
  // for the listener. This replaces the listener's local 512MB CAS-drain
  // counter with the arbitrator-managed reserveNonJvm/releaseNonJvm path.
  // Lifetime: shutdown() and the destructor both clear the delegate
  // pointer before the arbitrator is freed (the listener outlives the
  // arbitrator in NativeEngineLifecycle::shutdownInternal).
  listener_->setNonJvmRootPoolDelegate(this);

  PANGROVA_LOG(INFO) << "event=pangrova_arbitrator_created"
            << " kind=" << kKind
            << " capacity=" << config.capacity
            << " non_jvm_cap_bytes=" << nonJvmCapBytes();
}

PangrovaArbitrator::~PangrovaArbitrator() {
  // Task 27.7: defensive — guarantees the listener never sees a dangling
  // delegate pointer even if shutdown() was never called.
  if (listener_) {
    listener_->setNonJvmRootPoolDelegate(nullptr);
  }
}

void PangrovaArbitrator::registerFactory(BlockAllocationListener* listener) {
  VELOX_CHECK_NOT_NULL(
      listener, "BlockAllocationListener must not be null for factory registration");

  facebook::velox::memory::MemoryArbitrator::registerFactory(
      kKind,
      [listener](const Config& config) -> std::unique_ptr<MemoryArbitrator> {
        return std::make_unique<PangrovaArbitrator>(config, listener);
      });

  PANGROVA_LOG(INFO) << "event=pangrova_arbitrator_factory_registered"
            << " kind=" << kKind;
}

std::string PangrovaArbitrator::kind() const {
  return kKind;
}

void PangrovaArbitrator::shutdown() {
  shutdown_.store(true, std::memory_order_release);
  // Task 27.7: detach the non-JVM root pool delegate before Velox
  // MemoryManager frees us. Without this clear, PangrovaAllocationListener
  // would dangle on a destroyed arbitrator if any non-JVM allocation
  // arrives between MemoryManager teardown and BlockAllocationListener
  // teardown (NativeEngineLifecycle destroys governor then listener).
  if (listener_) {
    listener_->setNonJvmRootPoolDelegate(nullptr);
  }
}

void PangrovaArbitrator::addPool(
    const std::shared_ptr<facebook::velox::memory::MemoryPool>& pool) {
  VELOX_CHECK_NOT_NULL(pool, "Cannot add null pool to arbitrator");

  std::lock_guard<std::mutex> lock(pools_mutex_);
  // PERF-T9: O(1) duplicate check via unordered_map.
  if (pools_.count(pool.get())) {
    PANGROVA_LOG(WARNING) << "event=pangrova_arbitrator_add_pool_duplicate"
                        << " pool=" << pool->name();
    return;
  }

  PoolEntry entry;
  entry.pool = pool;
  entry.priority = kDefaultPriority;
  entry.capacity = pool->capacity();
  pools_[pool.get()] = entry;

  PANGROVA_LOG(INFO) << "event=pangrova_arbitrator_pool_added"
                   << " pool=" << pool->name()
                   << " capacity=" << entry.capacity
                   << " priority=" << entry.priority
                   << " pool_count=" << pools_.size();
}

void PangrovaArbitrator::removePool(
    facebook::velox::memory::MemoryPool* pool) {
  VELOX_CHECK_NOT_NULL(pool, "Cannot remove null pool from arbitrator");

  size_t remaining_pools;
  {
    std::lock_guard<std::mutex> lock(pools_mutex_);
    // PERF-T9: O(1) lookup and erase via unordered_map.
    auto it = pools_.find(pool);
    if (it == pools_.end()) {
      PANGROVA_LOG(WARNING) << "event=pangrova_arbitrator_remove_pool_not_found"
                          << " pool=" << pool->name();
      return;
    }
    pools_.erase(it);
    remaining_pools = pools_.size();
  }

  // The MemoryManager still owns the pool for this callback. Never hold the
  // registry lock across pool work or a reservation callback into Java.
  const uint64_t capacity = pool->capacity();
  const uint64_t used = pool->usedBytes();
  const uint64_t reclaimable = capacity > used ? capacity - used : 0;
  uint64_t freed = 0;
  if (reclaimable > 0) {
    freed = returnCapacity(shrinkPool(pool, reclaimable));
  }

  PANGROVA_LOG(INFO) << "event=pangrova_arbitrator_pool_removed"
                   << " pool=" << pool->name()
                   << " reclaimed_bytes=" << freed
                   << " pool_count=" << remaining_pools;
}

bool PangrovaArbitrator::commitCapacity(
    facebook::velox::memory::MemoryPool* pool, int64_t granted, uint64_t requested) {
  bool committed = false;
  try {
    if (granted > 0 && static_cast<uint64_t>(granted) == requested) {
      committed = growPool(pool, static_cast<uint64_t>(granted), requested);
    }
  } catch (...) {
    returnExternalCredit(granted);
    throw;
  }
  if (!committed) {
    // Another Driver may have consumed capacity since the observation.
    // This external grant was never committed to the root.
    returnExternalCredit(granted);
    return false;
  }
  grow_successes_.fetch_add(1, std::memory_order_relaxed);
  total_grown_bytes_.fetch_add(granted, std::memory_order_relaxed);
  return true;
}

bool PangrovaArbitrator::reserveFromSelf(
    facebook::velox::memory::MemoryPool* pool, uint64_t requested) {
  // Already-accounted root capacity, e.g. after another Driver releases.
  if (!growPool(pool, 0, requested)) return false;
  grow_successes_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

void PangrovaArbitrator::returnExternalCredit(int64_t bytes) {
  VELOX_CHECK_GT(bytes, 0);
  // A logical shrink has retired exact credit. If the external owner cannot
  // confirm that credit, do not advertise it as capacity available to retry.
  VELOX_CHECK_EQ(listener_->allocationChanged(-bytes), bytes,
      "External capacity release did not confirm its exact retired credit");
}

uint64_t PangrovaArbitrator::returnCapacity(uint64_t actualBytes) {
  if (actualBytes == 0) return 0;
  VELOX_CHECK_LE(actualBytes, static_cast<uint64_t>(std::numeric_limits<int64_t>::max()));
  returnExternalCredit(static_cast<int64_t>(actualBytes));
  total_shrunk_bytes_.fetch_add(static_cast<int64_t>(actualBytes), std::memory_order_relaxed);
  return actualBytes;
}

std::shared_ptr<std::mutex> PangrovaArbitrator::reclaimPermit(
    facebook::velox::memory::MemoryPool* pool) {
  std::lock_guard lock(pools_mutex_);
  auto existing = pools_.find(pool);
  return existing == pools_.end() ? nullptr : existing->second.reclaim_permit;
}

uint64_t PangrovaArbitrator::reclaimAndShrink(
    facebook::velox::memory::MemoryPool* pool, uint64_t target,
    const std::shared_ptr<std::mutex>& permit, bool local) {
  if (!permit || target == 0) return 0;
  uint64_t actual = 0;
  {
    // A synchronous listener may re-enter global reclaim; do not wait on
    // another in-flight reclaim on the same root.
    std::unique_lock owner(*permit, std::try_to_lock);
    if (!owner.owns_lock() || pool->reclaimableBytes().value_or(0) == 0) return 0;
    facebook::velox::memory::MemoryReclaimer::Stats stats;
    if (local) {
      // Pinned MemoryPoolImpl already entered the requesting leaf's section.
      facebook::velox::memory::ScopedMemoryArbitrationContext context(pool);
      pool->reclaim(target, kReclaimMaxWaitMs, stats);
    } else {
      facebook::velox::memory::MemoryPoolArbitrationSection section(pool);
      pool->reclaim(target, kReclaimMaxWaitMs, stats);
    }
    // Operator reclaim can release reservations rather than capacity. Mirror
    // pinned ArbitrationParticipant: only account actual root shrink.
    actual = shrinkPool(pool, target);
  }
  return returnCapacity(actual);
}

namespace {
uint64_t localShortfall(facebook::velox::memory::MemoryPool* pool, uint64_t requested) {
  const uint64_t maximum = pool->maxCapacity();
  const uint64_t current = pool->capacity();
  VELOX_CHECK_LE(current, maximum);
  const uint64_t room = maximum - current;
  return requested > room ? requested - room : 0;
}
}  // namespace

bool PangrovaArbitrator::ensureLocalCapacity(
    facebook::velox::memory::MemoryPool* pool, uint64_t requested) {
  auto shortfall = localShortfall(pool, requested);
  if (shortfall == 0) return true;
  returnCapacity(shrinkPool(pool, shortfall));
  shortfall = localShortfall(pool, requested);
  if (shortfall == 0) return true;
  reclaimAndShrink(pool, shortfall, reclaimPermit(pool), true);
  return localShortfall(pool, requested) == 0;
}

void PangrovaArbitrator::growCapacity(
    facebook::velox::memory::MemoryPool* pool, uint64_t targetBytes) {
  VELOX_CHECK_NOT_NULL(pool, "Capacity growth requires a pool");
  VELOX_CHECK(pool->isRoot(), "Capacity growth requires the original root");
  grow_requests_.fetch_add(1, std::memory_order_relaxed);
  if (targetBytes == 0) return;
  if (targetBytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
      || static_cast<int64_t>(targetBytes) > pool->maxCapacity()) {
    grow_failures_.fetch_add(1, std::memory_order_relaxed);
    VELOX_MEM_POOL_CAP_EXCEEDED("Capacity request exceeds its original task or accounting domain");
  }

  try {
    bool triedGlobal = false;
    // One bounded retry for a concurrent change or an actual external denial.
    // A task-local shortfall must never enlarge the grant or spill its peers.
    for (int attempt = 0; attempt < 2; ++attempt) {
      if (reserveFromSelf(pool, targetBytes)) return;
      if (!ensureLocalCapacity(pool, targetBytes)) {
        if (reserveFromSelf(pool, targetBytes)) return;
        continue;
      }
      if (reserveFromSelf(pool, targetBytes)) return;
      const int64_t granted = listener_->allocationChanged(static_cast<int64_t>(targetBytes));
      if (granted > 0) {
        if (commitCapacity(pool, granted, targetBytes)) return;
        continue;
      }
      if (!triedGlobal) {
        triedGlobal = true;
        const uint64_t returned = returnCapacity(shrinkPool(pool, targetBytes));
        if (returned < targetBytes) {
          reclaimCapacity(targetBytes - returned, /*allowSpill=*/true);
        }
      }
    }
  } catch (...) {
    grow_failures_.fetch_add(1, std::memory_order_relaxed);
    throw;
  }
  grow_failures_.fetch_add(1, std::memory_order_relaxed);
  VELOX_MEM_POOL_CAP_EXCEEDED(fmt::format(
      "Capacity growth denied: pool={} requested_bytes={} capacity_bytes={} max_capacity_bytes={}",
      pool->name(), targetBytes, pool->capacity(), pool->maxCapacity()));
}

uint64_t PangrovaArbitrator::shrinkCapacity(
    facebook::velox::memory::MemoryPool* pool,
    uint64_t targetBytes) {
  shrink_requests_.fetch_add(1, std::memory_order_relaxed);

  if (targetBytes == 0) {
    return 0;
  }

  // Actually shrink the pool's capacity first, then notify Java side.
  return returnCapacity(shrinkPool(pool, targetBytes));
}

uint64_t PangrovaArbitrator::shrinkCapacity(
    uint64_t targetBytes,
    bool allowSpill,
    bool allowAbort) {
  // Aborting a query is never an acceptable way to satisfy a capacity request.
  (void)allowAbort;
  return reclaimCapacity(targetBytes, allowSpill);
}

uint64_t PangrovaArbitrator::reclaimCapacity(
    uint64_t targetBytes,
    bool allowSpill) {
  if (targetBytes == 0 || shutdown_.load(std::memory_order_acquire)) {
    return 0;
  }

  // Marks this thread as under arbitration so spill-time allocations do not
  // recursively trigger arbitration (velox MemoryPool checks
  // underMemoryArbitration()). Mirrors SharedArbitrator::shrinkCapacity.
  facebook::velox::memory::ScopedMemoryArbitrationContext arbitrationCtx{};

  // Snapshot candidates under the registry lock, then release it before doing
  // any pool work: Velox reclaim re-enters growCapacity, so holding
  // pools_mutex_ across it would deadlock. weak_ptr keeps the snapshot safe
  // against a pool being destroyed in the meantime.
  struct Candidate {
    std::weak_ptr<facebook::velox::memory::MemoryPool> pool;
    int32_t priority;
    uint64_t capacity;
    std::shared_ptr<std::mutex> reclaim_permit;
  };
  std::vector<Candidate> candidates;
  {
    std::lock_guard<std::mutex> lock(pools_mutex_);
    candidates.reserve(pools_.size());
    for (const auto& [key, entry] : pools_) {
      candidates.push_back(Candidate{entry.pool, entry.priority, entry.capacity, entry.reclaim_permit});
    }
  }
  if (candidates.empty()) {
    return 0;
  }

  // Largest low-priority pools yield first.
  std::sort(candidates.begin(), candidates.end(),
      [](const Candidate& a, const Candidate& b) {
        if (a.priority != b.priority) {
          return a.priority > b.priority;
        }
        return a.capacity > b.capacity;
      });

  uint64_t totalFreed = 0;

  // Pass 1: give back unused capacity. Cheap and never blocks.
  for (const auto& candidate : candidates) {
    if (totalFreed >= targetBytes) {
      break;
    }
    auto pool = candidate.pool.lock();
    if (pool == nullptr) {
      continue;
    }
    totalFreed += returnCapacity(shrinkPool(pool.get(), targetBytes - totalFreed));
  }

  // Pass 2: unused capacity is ~0 under real pressure, so drive operator
  // reclaim (spill) for the shortfall.
  if (allowSpill && totalFreed < targetBytes) {
    for (const auto& candidate : candidates) {
      if (totalFreed >= targetBytes) {
        break;
      }
      auto pool = candidate.pool.lock();
      if (pool == nullptr) {
        continue;
      }
      const uint64_t shortfall = targetBytes - totalFreed;
      totalFreed += reclaimAndShrink(pool.get(), shortfall, candidate.reclaim_permit, false);
    }
  }

  if (totalFreed > 0) {
    PANGROVA_LOG(INFO) << "event=pangrova_arbitrator_global_shrink"
                     << " target_bytes=" << targetBytes
                     << " freed_bytes=" << totalFreed
                     << " allow_spill=" << allowSpill
                     << " pool_count=" << candidates.size();
  }

  return totalFreed;
}

size_t PangrovaArbitrator::poolCount() const {
  std::lock_guard<std::mutex> lock(pools_mutex_);
  return pools_.size();
}

// ---------------------------------------------------------------------------
// Task 27.7: non-JVM root pool implementation.
//
// Unlike the JVM-driven pools tracked in pools_, the non-JVM root pool is
// a flat byte counter against a configurable cap. Allocations and frees
// are perfectly paired (the caller — PangrovaAllocationListener — drives both
// sides), so a simple atomic CAS suffices without any drain heuristic.
// ---------------------------------------------------------------------------

void PangrovaArbitrator::initNonJvmRootPool(uint64_t capacity_bytes) {
  if (capacity_bytes == 0) {
    return;
  }
  VELOX_USER_CHECK_LE(capacity_bytes,
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max()),
      "Non-JVM capacity exceeds its signed accounting domain");
  non_jvm_cap_bytes_.store(static_cast<int64_t>(capacity_bytes),
                           std::memory_order_relaxed);
  PANGROVA_LOG(INFO) << "event=pangrova_arbitrator_non_jvm_root_pool_init"
                   << " cap_bytes=" << capacity_bytes;
}

int64_t PangrovaArbitrator::reserveNonJvm(int64_t bytes) {
  if (bytes <= 0) {
    return 0;
  }
  const int64_t cap = non_jvm_cap_bytes_.load(std::memory_order_relaxed);
  while (true) {
    int64_t current =
        non_jvm_reserved_bytes_.load(std::memory_order_relaxed);
    if (current < 0 || current > cap || bytes > cap - current) {
      PANGROVA_LOG(WARNING) << "event=non_jvm_root_pool_cap_exceeded"
                          << " current_bytes=" << current
                          << " requested_bytes=" << bytes
                          << " cap_bytes=" << cap;
      return 0;
    }
    if (non_jvm_reserved_bytes_.compare_exchange_weak(
            current, current + bytes, std::memory_order_relaxed)) {
      return bytes;
    }
  }
}

int64_t PangrovaArbitrator::releaseNonJvm(int64_t bytes) {
  if (bytes <= 0) {
    return 0;
  }
  while (true) {
    int64_t current =
        non_jvm_reserved_bytes_.load(std::memory_order_relaxed);
    if (current <= 0) {
      return 0;
    }
    int64_t drain = std::min(bytes, current);
    if (non_jvm_reserved_bytes_.compare_exchange_weak(
            current, current - drain, std::memory_order_relaxed)) {
      return drain;
    }
  }
}

int64_t PangrovaArbitrator::nonJvmReservedBytes() const {
  return non_jvm_reserved_bytes_.load(std::memory_order_relaxed);
}

int64_t PangrovaArbitrator::nonJvmCapBytes() const {
  return non_jvm_cap_bytes_.load(std::memory_order_relaxed);
}

facebook::velox::memory::MemoryArbitrator::Stats
PangrovaArbitrator::stats() const {
  Stats result;
  result.numRequests = static_cast<uint64_t>(
      grow_requests_.load(std::memory_order_relaxed));
  result.numSucceeded = static_cast<uint64_t>(
      grow_successes_.load(std::memory_order_relaxed));
  // P1-MISC-2: Track numAborted and numFailures separately.
  // numAborted = tasks killed due to memory pressure (currently 0, no abort path).
  // numFailures = grow requests denied by Java-side memory coordinator.
  result.numAborted = static_cast<uint64_t>(
      grow_aborted_.load(std::memory_order_relaxed));
  result.numFailures = static_cast<uint64_t>(
      grow_failures_.load(std::memory_order_relaxed));
  result.freeCapacityBytes = 0;
  result.freeReservedCapacityBytes = 0;
  result.reclaimedFreeBytes = static_cast<uint64_t>(
      total_shrunk_bytes_.load(std::memory_order_relaxed));
  return result;
}

std::string PangrovaArbitrator::toString() const {
  std::ostringstream oss;
  oss << "PangrovaArbitrator["
      << "kind=" << kKind
      << " pool_count=" << poolCount()
      << " grow_requests=" << grow_requests_.load(std::memory_order_relaxed)
      << " grow_successes=" << grow_successes_.load(std::memory_order_relaxed)
      << " grow_failures=" << grow_failures_.load(std::memory_order_relaxed)
      << " shrink_requests=" << shrink_requests_.load(std::memory_order_relaxed)
      << " total_grown_bytes=" << total_grown_bytes_.load(std::memory_order_relaxed)
      << " total_shrunk_bytes=" << total_shrunk_bytes_.load(std::memory_order_relaxed)
      << " listener_reserved_bytes=" << listener_->reservedBytes()
      << "]";
  return oss.str();
}

}  // namespace pangrova::memory
