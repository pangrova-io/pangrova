#pragma once

#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>
#include "engine/resource/OwnerMemoryResource.h"
#include "vector/VectorDistance.h"

namespace pangrova::vector::ivfpq {

struct IvfPqConfig final {
  int64_t dimension{0};
  int64_t coarse_clusters{64};
  int64_t pq_subvectors{8};
  int64_t bits_per_code{8};
  int64_t training_iterations{20};
  int64_t training_samples{100'000};
  DistanceMetric metric{DistanceMetric::L2};
};

struct IvfPqCandidate final {
  int64_t node_id{0};
  double distance{0};
};

/** Task-scoped build admission; callbacks are serialized even during parallel assignment. */
struct IvfPqBuildContext final {
  std::function<void()> checkpoint = [] {};
  uint64_t memory_grant_bytes = std::numeric_limits<uint64_t>::max();
  // Retained source and other external allocations; build adds any old
  // resident index allocations itself when replacing an existing index.
  uint64_t retained_input_bytes = 0;
  // The existing standalone path allows up to 32 participating threads.
  // Live execution supplies its canonical task thread grant instead.
  uint32_t max_threads = 32;
};

/** Immutable IVF-PQ index with deterministic sampled Lloyd training. */
class IvfPqIndex final {
 public:
  // A task owner must outlive the index and every copy of it. Standalone
  // builders and process-cache loads retain the existing heap ownership.
  explicit IvfPqIndex(IvfPqConfig config,
      resource::OwnerMemoryResource& owner = resource::standaloneHeapResource());

  /** Checked phase peak of resident/scratch allocation requests and the index object floor, plus retained input. */
  static uint64_t estimatePeakBuildBytes(int64_t count, int64_t dimension,
      const IvfPqConfig& config, uint64_t retained_input_bytes = 0);
  void build(const float* vectors, int64_t count, int64_t dimension,
      const IvfPqBuildContext& context = {});
  std::vector<IvfPqCandidate> search(
      const float* query, int64_t limit, int64_t probes) const;
  // The process-cache index remains immutable; live search allocations
  // and returned candidates use the executing task's owner.
  resource::OwnerVector<IvfPqCandidate> search(
      const float* query, int64_t limit, int64_t probes,
      resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint) const;
  /** Write the immutable format in bounded chunks under the executing task. */
  bool save(const std::string& path,
      const std::function<void()>& checkpoint = [] {}) const;
  bool load(const std::string& path, uint64_t max_resident_bytes);

  static std::optional<uint64_t> residentBytesFromDisk(
      const std::string& path, int64_t expected_dimension);
  uint64_t memoryBytes() const;
  int64_t dimension() const { return config_.dimension; }
  DistanceMetric metric() const { return config_.metric; }
  int64_t size() const { return static_cast<int64_t>(node_ids_.size()); }
  int64_t coarseClusters() const { return config_.coarse_clusters; }

 private:
  template <typename SampleAt>
  void trainCentroids(SampleAt&& sample_at, int64_t sample_count,
      int64_t sample_dimension, int64_t clusters, std::span<float> centroids,
      const IvfPqBuildContext& context) const;
  template <typename Checkpoint>
  int64_t nearest(const float* value, const float* centroids,
      int64_t clusters, int64_t dimension, const Checkpoint& checkpoint) const;
  void assignCoarse(const float* vectors, int64_t count, int64_t dimension,
      std::span<int64_t> assignments, const IvfPqBuildContext& context) const;
  void buildPrepared(const float* vectors, int64_t count, int64_t dimension,
      const IvfPqBuildContext& context);
  resource::OwnerMemoryResource* allocationOwner() const noexcept {
    return coarse_centroids_.get_allocator().resource();
  }

  IvfPqConfig config_;
  int64_t codebook_size_{0};
  int64_t subvector_dimension_{0};
  resource::OwnerVector<float> coarse_centroids_;
  resource::OwnerVector<float> pq_codebooks_;
  resource::OwnerVector<uint64_t> list_offsets_;
  resource::OwnerVector<int64_t> node_ids_;
  resource::OwnerVector<uint8_t> codes_;
};

/** Shared quota-backed cache for parsed IVF-PQ artifacts. */
class IvfPqIndexCache final {
 public:
  static IvfPqIndexCache& instance();
  std::shared_ptr<IvfPqIndex> getOrLoad(
      const std::string& path, int64_t dimension,
      const std::function<void()>& checkpoint = {});

 private:
  IvfPqIndexCache() = default;
};

}  // namespace pangrova::vector::ivfpq
