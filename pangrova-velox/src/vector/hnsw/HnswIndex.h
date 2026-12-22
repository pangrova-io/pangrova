#pragma once

#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>
#include "engine/resource/OwnerMemoryResource.h"
#include "vector/VectorDistance.h"
#include "vector/hnsw/HnswConnectivity.h"

namespace pangrova::vector::hnsw {

struct HnswConfig final {
  int64_t dimension{0};
  int64_t max_connections{16};
  int64_t ef_construction{200};
  DistanceMetric metric{DistanceMetric::L2};
};

struct HnswCandidate final {
  int64_t node_id{0};
  double distance{0};
};

/** Immutable deterministic HNSW graph. Search is lock-free after publication. */
class HnswIndex final {
 public:
  // Build artifacts can retain resident storage in the live task owner.
  // Process-cache loads use the standalone owner and their existing quota.
  explicit HnswIndex(HnswConfig config,
      resource::OwnerMemoryResource& owner = resource::standaloneHeapResource());

  HnswIndex(const HnswIndex&) = delete;
  HnswIndex& operator=(const HnswIndex&) = delete;

  /** Conservative peak estimate, including retained input and graph scratch. */
  static uint64_t estimatePeakBuildBytes(
      int64_t count, int64_t dimension, int64_t max_connections,
      int64_t ef_construction);
  void build(
      const float* vectors, int64_t count, int64_t dimension,
      uint64_t memory_grant_bytes = std::numeric_limits<uint64_t>::max(),
      uint64_t retained_input_bytes = 0, const std::function<void()>& checkpoint = [] {});
  std::vector<HnswCandidate> search(
      const float* query, int64_t limit, int64_t ef_search) const;
  // Live search scratch and its returned candidates belong to the caller's
  // task, not to the shared immutable graph or process cache.
  resource::OwnerVector<HnswCandidate> search(
      const float* query, int64_t limit, int64_t ef_search,
      resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint) const;
  bool save(const std::string& path, const std::function<void()>& checkpoint = [] {}) const;
  bool load(const std::string& path, uint64_t max_resident_bytes);

  static std::optional<uint64_t> residentBytesFromDisk(
      const std::string& path, int64_t expected_dimension);
  uint64_t memoryBytes() const;
  int64_t dimension() const { return config_.dimension; }
  DistanceMetric metric() const { return config_.metric; }
  int64_t size() const { return static_cast<int64_t>(levels_.size()); }

 private:
  struct Neighbor final {
    int64_t node_id{0};
    double distance{0};
  };

  // Preserve construction's existing graph topology independently of the
  // query result's canonical tie order. The frontier remains distance-only.
  enum class CandidateTieOrder { kConstruction, kCanonicalQuery };
  int32_t deterministicLevel(int64_t node_id) const;
  template <CandidateTieOrder TieOrder>
  resource::OwnerVector<Neighbor> searchLayer(
      const float* query, int64_t entry, int32_t level, int64_t ef,
      int64_t visible_count, resource::OwnerMemoryResource& owner,
      const std::function<void()>* checkpoint = nullptr) const;
  int64_t greedySearch(
      const float* query, int64_t entry, int32_t level,
      const std::function<void()>* checkpoint = nullptr) const;
  void connect(int64_t node, int64_t neighbor, int32_t level,
               resource::OwnerVector<Neighbor>& scratch, const std::function<void()>& checkpoint);
  void prune(int64_t node, int32_t level, int64_t maximum,
             resource::OwnerVector<Neighbor>& scratch, const std::function<void()>& checkpoint);
  const float* vectorAt(int64_t node) const;
  double vectorDistance(const float* left, const float* right, size_t dimension) const {
    return metricDistance(config_.metric, left, right, dimension);
  }

  resource::OwnerMemoryResource& allocationOwner() const noexcept {
    return *vectors_.get_allocator().resource();
  }
  void initializeGraph(size_t count);
  void initializeLevels(size_t node, size_t count);

  HnswConfig config_;
  resource::OwnerVector<float> vectors_;
  resource::OwnerVector<int32_t> levels_;
  detail::LevelGraph links_;
  int64_t entry_point_{-1};
  int32_t maximum_level_{-1};
};

/** Shared quota-backed cache for parsed HNSW artifacts. */
class HnswIndexCache final {
 public:
  static HnswIndexCache& instance();
  std::shared_ptr<HnswIndex> getOrLoad(
      const std::string& path, int64_t dimension,
      const std::function<void()>& checkpoint = {});

 private:
  HnswIndexCache() = default;
};

}  // namespace pangrova::vector::hnsw
