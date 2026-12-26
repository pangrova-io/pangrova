#include "vector/ivfpq/IvfPqIndex.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <exception>
#include <fstream>
#include <future>
#include <initializer_list>
#include <limits>
#include <mutex>
#include <numeric>
#include <queue>
#include <stdexcept>
#include <thread>
#include <utility>

#include "engine/resource/artifact/cache/ParsedArtifactCache.h"
#include "vector/VectorDistance.h"
#include "vector/ann/BinaryIndexIo.h"

namespace pangrova::vector::ivfpq {
namespace {

constexpr uint64_t kMagic = 0x4956465051000002ULL;
constexpr uint64_t kMaximumNodes = 1'000'000;
constexpr uint64_t kMaximumDimension = 65'536;
constexpr uint64_t kMaximumClusters = 4'096;
constexpr uint64_t kMaximumSubvectors = 1'024;

uint64_t checkedMultiply(uint64_t left, uint64_t right) {
  if (left != 0 && right > std::numeric_limits<uint64_t>::max() / left) {
    throw std::overflow_error("IVF-PQ artifact size overflows");
  }
  return left * right;
}

uint64_t checkedAdd(uint64_t left, uint64_t right) {
  if (right > std::numeric_limits<uint64_t>::max() - left) {
    throw std::overflow_error("IVF-PQ artifact size overflows");
  }
  return left + right;
}

constexpr uint32_t kMaximumBuildThreads = 32;
constexpr int64_t kCheckpointRows = 64;
constexpr int64_t kCheckpointClusters = 256;

struct BuildShape final {
  uint64_t count;
  uint64_t dimension;
  uint64_t samples;
  uint64_t coarse;
  uint64_t subvectors;
  uint64_t subdimension;
  uint64_t codebook;
};

BuildShape validatedShape(int64_t count, int64_t dimension, const IvfPqConfig& config) {
  if (count <= 0 || static_cast<uint64_t>(count) > kMaximumNodes ||
      dimension <= 0 || static_cast<uint64_t>(dimension) > kMaximumDimension ||
      config.dimension != dimension ||
      !validDistanceMetric(static_cast<uint64_t>(config.metric)) ||
      config.coarse_clusters <= 0 || static_cast<uint64_t>(config.coarse_clusters) > kMaximumClusters ||
      config.pq_subvectors <= 0 || static_cast<uint64_t>(config.pq_subvectors) > kMaximumSubvectors ||
      dimension % config.pq_subvectors != 0 || config.bits_per_code < 1 || config.bits_per_code > 8 ||
      config.training_iterations < 1 || config.training_iterations > 100 ||
      config.training_samples < 1 || config.training_samples > 1'000'000) {
    throw std::invalid_argument("IVF-PQ build configuration is outside safe bounds");
  }
  const auto samples = static_cast<uint64_t>(std::min(count, config.training_samples));
  return {static_cast<uint64_t>(count), static_cast<uint64_t>(dimension), samples,
      static_cast<uint64_t>(config.coarse_clusters), static_cast<uint64_t>(config.pq_subvectors),
      static_cast<uint64_t>(dimension / config.pq_subvectors),
      std::min<uint64_t>(uint64_t{1} << config.bits_per_code, samples)};
}

uint64_t bytes(uint64_t count, uint64_t width) {
  const auto result = checkedMultiply(count, width);
  if (result > std::numeric_limits<size_t>::max()) {
    throw std::overflow_error("IVF-PQ allocation exceeds addressable storage");
  }
  return result;
}

uint64_t sumBytes(std::initializer_list<uint64_t> counts) {
  uint64_t result = 0;
  for (auto count : counts) result = checkedAdd(result, count);
  return result;
}

uint64_t lloydScratch(uint64_t samples, uint64_t clusters, uint64_t dimension) {
  return sumBytes({bytes(samples, sizeof(int64_t)),
      bytes(checkedMultiply(clusters, dimension), sizeof(double)),
      bytes(clusters, sizeof(uint64_t))});
}

}  // namespace

IvfPqIndex::IvfPqIndex(IvfPqConfig config, resource::OwnerMemoryResource& owner)
    : config_(config), coarse_centroids_(&owner), pq_codebooks_(&owner),
      list_offsets_(&owner), node_ids_(&owner), codes_(&owner) {}

uint64_t IvfPqIndex::estimatePeakBuildBytes(int64_t count, int64_t dimension,
    const IvfPqConfig& config, uint64_t retained_input_bytes) {
  const auto shape = validatedShape(count, dimension, config);
  const auto sample_rows = bytes(shape.samples, sizeof(int64_t));
  const auto coarse_centers = bytes(checkedMultiply(shape.coarse, shape.dimension), sizeof(float));
  const auto pq_centers = bytes(checkedMultiply(shape.codebook, shape.dimension), sizeof(float));
  const auto assignments = bytes(shape.count, sizeof(int64_t));
  const auto residual_samples = bytes(checkedMultiply(shape.samples, shape.subdimension), sizeof(float));
  const auto offsets = bytes(shape.coarse + 1, sizeof(uint64_t));
  // Coarse Lloyd reads sampled source rows directly, rather than retaining a
  // second full dense training matrix. PQ trains into the final codebooks.
  const auto coarse_phase = sumBytes({sample_rows, coarse_centers,
      lloydScratch(shape.samples, shape.coarse, shape.dimension)});
  const auto assign_phase = sumBytes({sample_rows, assignments, coarse_centers});
  const auto pq_phase = sumBytes({sample_rows, assignments, coarse_centers, pq_centers,
      residual_samples, lloydScratch(shape.samples, shape.codebook, shape.subdimension)});
  // Sampling and PQ scratch are destroyed before encoding. One residual
  // vector and offsets cursor are reused for every source row/subvector.
  const auto encode_phase = sumBytes({assignments, coarse_centers, pq_centers, offsets, offsets,
      bytes(shape.count, sizeof(int64_t)), bytes(shape.count, shape.subvectors),
      bytes(shape.subdimension, sizeof(float))});
  return sumBytes({retained_input_bytes, sizeof(IvfPqIndex),
      std::max({coarse_phase, assign_phase, pq_phase, encode_phase})});
}

template <typename Checkpoint>
int64_t IvfPqIndex::nearest(const float* value, const float* centroids,
    int64_t clusters, int64_t dimension, const Checkpoint& checkpoint) const {
  int64_t best = 0;
  double best_distance = std::numeric_limits<double>::infinity();
  for (int64_t begin = 0; begin < clusters; begin += kCheckpointClusters) {
    if (begin != 0) checkpoint();
    const int64_t end = std::min(clusters, begin + kCheckpointClusters);
    for (int64_t cluster = begin; cluster < end; ++cluster) {
      const double distance = l2Distance(
          value, centroids + cluster * dimension, static_cast<size_t>(dimension));
      if (distance < best_distance) {
        best_distance = distance;
        best = cluster;
      }
    }
  }
  return best;
}

template <typename SampleAt>
void IvfPqIndex::trainCentroids(SampleAt&& sample_at, int64_t sample_count,
    int64_t sample_dimension, int64_t clusters, std::span<float> centroids,
    const IvfPqBuildContext& context) const {
  for (int64_t cluster = 0; cluster < clusters; ++cluster) {
    if (cluster % kCheckpointRows == 0) context.checkpoint();
    const int64_t row = static_cast<int64_t>(
        (static_cast<__int128>(cluster) * sample_count) / clusters);
    std::copy_n(sample_at(row), sample_dimension,
        centroids.data() + cluster * sample_dimension);
  }
  resource::OwnerVector<int64_t> assignments(static_cast<size_t>(sample_count), allocationOwner());
  resource::OwnerVector<double> sums(static_cast<size_t>(clusters * sample_dimension), allocationOwner());
  resource::OwnerVector<uint64_t> counts(static_cast<size_t>(clusters), allocationOwner());
  for (int64_t iteration = 0; iteration < config_.training_iterations; ++iteration) {
    context.checkpoint();
    std::fill(sums.begin(), sums.end(), 0.0);
    std::fill(counts.begin(), counts.end(), 0);
    bool changed = false;
    for (int64_t row = 0; row < sample_count; ++row) {
      if (row % kCheckpointRows == 0) context.checkpoint();
      const auto* sample = sample_at(row);
      const int64_t selected = nearest(sample, centroids.data(), clusters, sample_dimension, context.checkpoint);
      changed = changed || assignments[static_cast<size_t>(row)] != selected || iteration == 0;
      assignments[static_cast<size_t>(row)] = selected;
      ++counts[static_cast<size_t>(selected)];
      for (int64_t dimension = 0; dimension < sample_dimension; ++dimension) {
        sums[static_cast<size_t>(selected * sample_dimension + dimension)] += sample[dimension];
      }
    }
    for (int64_t cluster = 0; cluster < clusters; ++cluster) {
      if (cluster % kCheckpointRows == 0) context.checkpoint();
      if (counts[static_cast<size_t>(cluster)] == 0) continue;
      for (int64_t dimension = 0; dimension < sample_dimension; ++dimension) {
        centroids[static_cast<size_t>(cluster * sample_dimension + dimension)] =
            static_cast<float>(sums[static_cast<size_t>(cluster * sample_dimension + dimension)] /
                static_cast<double>(counts[static_cast<size_t>(cluster)]));
      }
    }
    if (!changed) break;
  }
}

void IvfPqIndex::assignCoarse(const float* vectors, int64_t count, int64_t dimension,
    std::span<int64_t> assignments, const IvfPqBuildContext& context) const {
  const auto assign_range = [&](int64_t begin, int64_t end, const auto& checkpoint) {
    for (int64_t row = begin; row < end; ++row) {
      if ((row - begin) % kCheckpointRows == 0) checkpoint();
      assignments[static_cast<size_t>(row)] = nearest(
          vectors + row * dimension, coarse_centroids_.data(), config_.coarse_clusters,
          dimension, checkpoint);
    }
  };
  constexpr int64_t kParallelAssignThreshold = 1000;
  const auto hardware = std::max(1U, std::thread::hardware_concurrency());
  const int64_t worker_count = std::min<int64_t>(count,
      std::min<uint32_t>({hardware, context.max_threads, kMaximumBuildThreads}));
  if (count < kParallelAssignThreshold || worker_count == 1) {
    assign_range(0, count, context.checkpoint);
    return;
  }

  // The calling driver participates; never create a hidden extra worker.
  // Assignment outputs are disjoint and all workers are joined on failure.
  // Serialize owner callbacks and preserve the first genuine exception.
  std::atomic<bool> stopped{false};
  std::mutex state_mutex;
  std::exception_ptr failure;
  const auto record_failure = [&] {
    std::lock_guard lock(state_mutex);
    if (!failure) failure = std::current_exception();
    stopped.store(true, std::memory_order_release);
  };
  const auto checkpoint = [&] {
    if (stopped.load(std::memory_order_acquire)) throw std::runtime_error("IVF-PQ assignment stopped");
    std::lock_guard lock(state_mutex);
    if (stopped.load(std::memory_order_relaxed)) throw std::runtime_error("IVF-PQ assignment stopped");
    try {
      context.checkpoint();
    } catch (...) {
      // Capture the actual callback failure while it still owns the lock,
      // before another worker can observe the stop and emit a generic error.
      if (!failure) failure = std::current_exception();
      stopped.store(true, std::memory_order_release);
      throw;
    }
  };
  const int64_t chunk = (count + worker_count - 1) / worker_count;
  const auto run = [&](int64_t worker) {
    try {
      const int64_t begin = worker * chunk;
      assign_range(begin, std::min(count, begin + chunk), checkpoint);
    } catch (...) {
      record_failure();
    }
  };
  std::array<std::future<void>, kMaximumBuildThreads - 1> futures;
  size_t launched = 0;
  try {
    for (int64_t worker = 1; worker < worker_count &&
         !stopped.load(std::memory_order_acquire); ++worker) {
      auto future = std::async(std::launch::async, run, worker);
      futures[launched++] = std::move(future);
    }
    if (!stopped.load(std::memory_order_acquire)) run(0);
  } catch (...) {
    record_failure();
  }
  for (size_t i = 0; i < launched; ++i) {
    try {
      futures[i].get();
    } catch (...) {
      record_failure();
    }
  }
  if (failure) std::rethrow_exception(failure);
}

void IvfPqIndex::build(const float* vectors, int64_t count, int64_t dimension,
    const IvfPqBuildContext& context) {
  if (!vectors || !context.checkpoint || context.max_threads == 0) {
    throw std::invalid_argument("IVF-PQ build requires source, checkpoint and thread grant");
  }
  const auto retained = checkedAdd(context.retained_input_bytes, memoryBytes() - sizeof(*this));
  if (estimatePeakBuildBytes(count, dimension, config_, retained) > context.memory_grant_bytes) {
    throw std::runtime_error("RESOURCE_EXHAUSTED: IVF-PQ estimated peak exceeds memory grant");
  }
  context.checkpoint();
  // Build transactionally: cancelled or failed work leaves the previous
  // index intact and releases every newly admitted allocation.
  IvfPqIndex prepared(config_, *allocationOwner());
  prepared.buildPrepared(vectors, count, dimension, context);
  context.checkpoint();
  *this = std::move(prepared);
}

void IvfPqIndex::buildPrepared(const float* vectors, int64_t count, int64_t dimension,
    const IvfPqBuildContext& context) {
  const int64_t sample_count = std::min(count, config_.training_samples);
  codebook_size_ = std::min<int64_t>(int64_t{1} << config_.bits_per_code, sample_count);
  subvector_dimension_ = dimension / config_.pq_subvectors;
  resource::OwnerVector<int64_t> coarse_assignments(allocationOwner());
  {
    resource::OwnerVector<int64_t> sample_rows(static_cast<size_t>(sample_count), allocationOwner());
    for (int64_t index = 0; index < sample_count; ++index) {
      if (index % kCheckpointRows == 0) context.checkpoint();
      sample_rows[static_cast<size_t>(index)] =
          static_cast<int64_t>((static_cast<__int128>(index) * count) / sample_count);
    }
    coarse_centroids_.resize(static_cast<size_t>(config_.coarse_clusters * dimension));
    trainCentroids([&](int64_t sample) {
      return vectors + sample_rows[static_cast<size_t>(sample)] * dimension;
    }, sample_count, dimension, config_.coarse_clusters, coarse_centroids_, context);
    coarse_assignments.resize(static_cast<size_t>(count));
    assignCoarse(vectors, count, dimension, coarse_assignments, context);

    pq_codebooks_.resize(static_cast<size_t>(config_.pq_subvectors * codebook_size_ * subvector_dimension_));
    resource::OwnerVector<float> residual_samples(
        static_cast<size_t>(sample_count * subvector_dimension_), allocationOwner());
    for (int64_t subvector = 0; subvector < config_.pq_subvectors; ++subvector) {
      context.checkpoint();
      const int64_t offset = subvector * subvector_dimension_;
      for (int64_t sample = 0; sample < sample_count; ++sample) {
        if (sample % kCheckpointRows == 0) context.checkpoint();
        const int64_t row = sample_rows[static_cast<size_t>(sample)];
        const int64_t coarse = coarse_assignments[static_cast<size_t>(row)];
        for (int64_t dim = 0; dim < subvector_dimension_; ++dim) {
          residual_samples[static_cast<size_t>(sample * subvector_dimension_ + dim)] =
              vectors[row * dimension + offset + dim] -
              coarse_centroids_[static_cast<size_t>(coarse * dimension + offset + dim)];
        }
      }
      const auto codebook_size = static_cast<size_t>(codebook_size_ * subvector_dimension_);
      trainCentroids([&](int64_t sample) {
        return residual_samples.data() + sample * subvector_dimension_;
      }, sample_count, subvector_dimension_, codebook_size_,
          std::span<float>(pq_codebooks_).subspan(static_cast<size_t>(subvector) * codebook_size,
                                               codebook_size), context);
    }
  }
  list_offsets_.assign(static_cast<size_t>(config_.coarse_clusters + 1), 0);
  for (int64_t cluster : coarse_assignments) ++list_offsets_[static_cast<size_t>(cluster + 1)];
  std::partial_sum(list_offsets_.begin(), list_offsets_.end(), list_offsets_.begin());
  resource::OwnerVector<uint64_t> cursor = list_offsets_;
  node_ids_.resize(static_cast<size_t>(count));
  codes_.resize(static_cast<size_t>(count * config_.pq_subvectors));
  resource::OwnerVector<float> residual(static_cast<size_t>(subvector_dimension_), allocationOwner());
  for (int64_t row = 0; row < count; ++row) {
    if (row % kCheckpointRows == 0) context.checkpoint();
    const int64_t coarse = coarse_assignments[static_cast<size_t>(row)];
    const uint64_t position = cursor[static_cast<size_t>(coarse)]++;
    node_ids_[static_cast<size_t>(position)] = row;
    for (int64_t subvector = 0; subvector < config_.pq_subvectors; ++subvector) {
      if (subvector != 0 && subvector % kCheckpointRows == 0) context.checkpoint();
      const int64_t offset = subvector * subvector_dimension_;
      for (int64_t dim = 0; dim < subvector_dimension_; ++dim) {
        residual[static_cast<size_t>(dim)] = vectors[row * dimension + offset + dim] -
            coarse_centroids_[static_cast<size_t>(coarse * dimension + offset + dim)];
      }
      const float* codebook = pq_codebooks_.data() + subvector * codebook_size_ * subvector_dimension_;
      codes_[static_cast<size_t>(position * config_.pq_subvectors + subvector)] =
          static_cast<uint8_t>(nearest(residual.data(), codebook, codebook_size_, subvector_dimension_,
                                       context.checkpoint));
    }
  }
}

std::vector<IvfPqCandidate> IvfPqIndex::search(
    const float* query, int64_t limit, int64_t probes) const {
  const auto result = search(query, limit, probes, resource::standaloneHeapResource(), [] {});
  return {result.begin(), result.end()};
}

resource::OwnerVector<IvfPqCandidate> IvfPqIndex::search(
    const float* query, int64_t limit, int64_t probes,
    resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint) const {
  if (!checkpoint || query == nullptr || limit <= 0 || probes <= 0 ||
      probes > config_.coarse_clusters || node_ids_.empty()) {
    throw std::invalid_argument("IVF-PQ search configuration is outside safe bounds");
  }
  checkpoint();
  resource::OwnerVector<std::pair<double, int64_t>> coarse(&owner);
  coarse.reserve(static_cast<size_t>(config_.coarse_clusters));
  for (int64_t cluster = 0; cluster < config_.coarse_clusters; ++cluster) {
    checkpoint();
    coarse.emplace_back(
        metricDistance(config_.metric, query,
                       coarse_centroids_.data() + cluster * config_.dimension,
                       static_cast<size_t>(config_.dimension)),
        cluster);
  }
  std::partial_sort(
      coarse.begin(), coarse.begin() + probes, coarse.end());

  struct CandidateLess {
    bool operator()(const IvfPqCandidate& left,
                    const IvfPqCandidate& right) const {
      // The heap must retain the same canonical prefix that the final
      // rank reports. PQ codes commonly tie; traversal/list order must
      // not decide which tied graph ordinal survives truncation.
      return left.distance < right.distance ||
          (left.distance == right.distance && left.node_id < right.node_id);
    }
  };
  const CandidateLess better;
  std::priority_queue<
      IvfPqCandidate, resource::OwnerVector<IvfPqCandidate>, CandidateLess> best{
      better, resource::OwnerVector<IvfPqCandidate>(&owner)};
  const size_t lookup_size = static_cast<size_t>(
      config_.pq_subvectors * codebook_size_);
  resource::OwnerVector<double> lookup(lookup_size, &owner);
  resource::OwnerVector<double> norms(
      config_.metric == DistanceMetric::COSINE ? lookup_size : 0, &owner);
  double query_norm = 0;
  for (int64_t dim = 0; dim < config_.dimension; ++dim) {
    query_norm += static_cast<double>(query[dim]) * query[dim];
  }
  for (int64_t selected = 0; selected < probes; ++selected) {
    checkpoint();
    const int64_t cluster = coarse[static_cast<size_t>(selected)].second;
    const uint64_t begin = list_offsets_[static_cast<size_t>(cluster)];
    const uint64_t end = list_offsets_[static_cast<size_t>(cluster + 1)];
    if (begin == end) continue;

    const auto fill_lookup = [&](int64_t subvector, int64_t code) {
      checkpoint();
      const int64_t offset = subvector * subvector_dimension_;
      const float* centroid = pq_codebooks_.data() +
          (subvector * codebook_size_ + code) * subvector_dimension_;
      double value = 0;
      double norm = 0;
      for (int64_t dim = 0; dim < subvector_dimension_; ++dim) {
        const double reconstructed = static_cast<double>(centroid[dim]) +
            coarse_centroids_[static_cast<size_t>(
                cluster * config_.dimension + offset + dim)];
        const double query_value = query[offset + dim];
        if (config_.metric == DistanceMetric::L2) {
          const double delta = query_value - reconstructed;
          value += delta * delta;
        } else {
          value += query_value * reconstructed;
          norm += reconstructed * reconstructed;
        }
      }
      const size_t ordinal = static_cast<size_t>(subvector * codebook_size_ + code);
      lookup[ordinal] = config_.metric == DistanceMetric::INNER_PRODUCT ? -value : value;
      if (config_.metric == DistanceMetric::COSINE) {
        norms[ordinal] = norm;
      }
    };

    // A short list needs only the codes its rows actually use. Even with
    // duplicates, this evaluates at most one quarter of a complete lookup.
    // Every code read by the rank loop is refreshed for this list; unused
    // scratch cells are never consulted. Retain the same task owner.
    if (end - begin <= static_cast<uint64_t>(codebook_size_ / 4)) {
      for (uint64_t position = begin; position < end; ++position) {
        for (int64_t subvector = 0; subvector < config_.pq_subvectors; ++subvector) {
          const uint8_t code = codes_[static_cast<size_t>(
              position * config_.pq_subvectors + subvector)];
          fill_lookup(subvector, code);
        }
      }
    } else {
      for (int64_t subvector = 0; subvector < config_.pq_subvectors; ++subvector) {
        for (int64_t code = 0; code < codebook_size_; ++code) {
          fill_lookup(subvector, code);
        }
      }
    }
    for (uint64_t position = list_offsets_[static_cast<size_t>(cluster)];
         position < list_offsets_[static_cast<size_t>(cluster + 1)]; ++position) {
      if (position % kCheckpointRows == 0) checkpoint();
      double score = 0;
      double norm = 0;
      for (int64_t subvector = 0; subvector < config_.pq_subvectors; ++subvector) {
        const uint8_t code = codes_[static_cast<size_t>(
            position * config_.pq_subvectors + subvector)];
        const size_t ordinal = static_cast<size_t>(
            subvector * codebook_size_ + code);
        score += lookup[ordinal];
        if (config_.metric == DistanceMetric::COSINE) {
          norm += norms[ordinal];
        }
      }
      if (config_.metric == DistanceMetric::L2) {
        score = std::sqrt(score);
      } else if (config_.metric == DistanceMetric::COSINE) {
        score = query_norm == 0 || norm == 0 ? 1.0
            : 1.0 - std::clamp(score / std::sqrt(query_norm * norm), -1.0, 1.0);
      }
      IvfPqCandidate candidate{
          node_ids_[static_cast<size_t>(position)], score};
      if (best.size() < static_cast<size_t>(limit)) {
        best.push(candidate);
      } else if (better(candidate, best.top())) {
        best.pop();
        best.push(candidate);
      }
    }
  }
  resource::OwnerVector<IvfPqCandidate> result(&owner);
  result.reserve(best.size());
  while (!best.empty()) {
    result.push_back(best.top());
    best.pop();
  }
  std::sort(result.begin(), result.end(), better);
  checkpoint();
  return result;
}

bool IvfPqIndex::save(const std::string& path, const std::function<void()>& checkpoint) const {
  checkpoint();
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  if (!output || node_ids_.empty()) {
    return false;
  }
  for (uint64_t value : {
           kMagic, static_cast<uint64_t>(size()),
           static_cast<uint64_t>(config_.dimension),
           static_cast<uint64_t>(config_.coarse_clusters),
           static_cast<uint64_t>(config_.pq_subvectors),
           static_cast<uint64_t>(config_.bits_per_code),
           static_cast<uint64_t>(codebook_size_),
           static_cast<uint64_t>(config_.metric)}) {
    ann::writeUint64(output, value);
  }
  if (!ann::writeLittleEndianArray<float>(output, coarse_centroids_, checkpoint) ||
      !ann::writeLittleEndianArray<float>(output, pq_codebooks_, checkpoint) ||
      !ann::writeLittleEndianArray<uint64_t>(output, list_offsets_, checkpoint) ||
      !ann::writeLittleEndianArray<int64_t>(output, node_ids_, checkpoint) ||
      !ann::writeLittleEndianArray<uint8_t>(output, codes_, checkpoint)) {
    return false;
  }
  checkpoint();
  output.close();
  return output.good();
}

std::optional<uint64_t> IvfPqIndex::residentBytesFromDisk(
    const std::string& path, int64_t expected_dimension) {
  std::ifstream input(path, std::ios::binary);
  uint64_t magic = 0;
  uint64_t count = 0;
  uint64_t dimension = 0;
  uint64_t coarse = 0;
  uint64_t subvectors = 0;
  uint64_t bits = 0;
  uint64_t codebook = 0;
  uint64_t metric = 0;
  if (!ann::readUint64(input, magic) || magic != kMagic ||
      !ann::readUint64(input, count) || count == 0 || count > kMaximumNodes ||
      !ann::readUint64(input, dimension) || dimension == 0 ||
      dimension > kMaximumDimension ||
      dimension != static_cast<uint64_t>(expected_dimension) ||
      !ann::readUint64(input, coarse) || coarse == 0 ||
      coarse > kMaximumClusters ||
      !ann::readUint64(input, subvectors) || subvectors == 0 ||
      subvectors > kMaximumSubvectors || dimension % subvectors != 0 ||
      !ann::readUint64(input, bits) || bits == 0 || bits > 8 ||
      !ann::readUint64(input, codebook) || codebook == 0 ||
      codebook > (uint64_t{1} << bits) || codebook > count ||
      !ann::readUint64(input, metric) || !validDistanceMetric(metric)) {
    return std::nullopt;
  }
  try {
    const uint64_t float_values = checkedAdd(
        checkedMultiply(coarse, dimension),
        checkedMultiply(codebook, dimension));
    uint64_t result = checkedAdd(
        sizeof(IvfPqIndex), checkedMultiply(float_values, sizeof(float)));
    result = checkedAdd(result, checkedMultiply(coarse + 1, sizeof(uint64_t)));
    result = checkedAdd(result, checkedMultiply(count, sizeof(int64_t)));
    result = checkedAdd(result, checkedMultiply(count, subvectors));
    return result;
  } catch (const std::overflow_error&) {
    return std::nullopt;
  }
}

bool IvfPqIndex::load(
    const std::string& path, uint64_t max_resident_bytes) {
  const auto estimate = residentBytesFromDisk(path, config_.dimension);
  if (!estimate || *estimate > max_resident_bytes) {
    return false;
  }
  std::ifstream input(path, std::ios::binary);
  uint64_t values[8]{};
  for (uint64_t& value : values) {
    if (!ann::readUint64(input, value)) {
      return false;
    }
  }
  IvfPqIndex loaded({
      static_cast<int64_t>(values[2]), static_cast<int64_t>(values[3]),
      static_cast<int64_t>(values[4]), static_cast<int64_t>(values[5]), 1, 1,
      static_cast<DistanceMetric>(values[7])}, *allocationOwner());
  loaded.codebook_size_ = static_cast<int64_t>(values[6]);
  loaded.subvector_dimension_ = loaded.config_.dimension /
      loaded.config_.pq_subvectors;
  loaded.coarse_centroids_.resize(static_cast<size_t>(
      loaded.config_.coarse_clusters * loaded.config_.dimension));
  loaded.pq_codebooks_.resize(static_cast<size_t>(
      loaded.config_.pq_subvectors * loaded.codebook_size_ *
      loaded.subvector_dimension_));
  for (auto* centroids : {&loaded.coarse_centroids_, &loaded.pq_codebooks_}) {
    if (!ann::readLittleEndianArray<float>(input, *centroids) ||
        std::any_of(centroids->begin(), centroids->end(),
                    [](float value) { return !std::isfinite(value); })) {
      return false;
    }
  }
  loaded.list_offsets_.resize(
      static_cast<size_t>(loaded.config_.coarse_clusters + 1));
  if (!ann::readLittleEndianArray<uint64_t>(input, loaded.list_offsets_)) {
    return false;
  }
  const uint64_t count = values[1];
  if (loaded.list_offsets_.front() != 0 ||
      loaded.list_offsets_.back() != count ||
      !std::is_sorted(loaded.list_offsets_.begin(), loaded.list_offsets_.end())) {
    return false;
  }
  loaded.node_ids_.resize(static_cast<size_t>(count));
  if (!ann::readLittleEndianArray<int64_t>(input, loaded.node_ids_)) {
    return false;
  }
  std::vector<bool> seen(static_cast<size_t>(count));
  for (const int64_t node : loaded.node_ids_) {
    if (node < 0 || static_cast<uint64_t>(node) >= count || seen[node]) {
      return false;
    }
    seen[node] = true;
  }
  loaded.codes_.resize(static_cast<size_t>(count * values[4]));
  if (!ann::readLittleEndianArray<uint8_t>(input, loaded.codes_) ||
      input.peek() != std::char_traits<char>::eof() ||
      std::any_of(loaded.codes_.begin(), loaded.codes_.end(),
                  [&](uint8_t code) { return code >= values[6]; })) {
    return false;
  }
  *this = std::move(loaded);
  return true;
}

uint64_t IvfPqIndex::memoryBytes() const {
  return sizeof(*this) + coarse_centroids_.capacity() * sizeof(float) +
      pq_codebooks_.capacity() * sizeof(float) +
      list_offsets_.capacity() * sizeof(uint64_t) +
      node_ids_.capacity() * sizeof(int64_t) + codes_.capacity();
}

IvfPqIndexCache& IvfPqIndexCache::instance() {
  static IvfPqIndexCache cache;
  return cache;
}

std::shared_ptr<IvfPqIndex> IvfPqIndexCache::getOrLoad(
    const std::string& path, int64_t dimension,
    const std::function<void()>& checkpoint) {
  return resource::ParsedArtifactCache::instance().getOrLoad<IvfPqIndex>(
      "ivfpq:" + path,
      [path, dimension] {
        return IvfPqIndex::residentBytesFromDisk(path, dimension).value_or(0);
      },
      [path, dimension](uint64_t reservation) {
        auto value = std::make_shared<IvfPqIndex>(
            IvfPqConfig{dimension, 1, 1, 1, 1, 1});
        if (!value->load(path, reservation)) {
          value.reset();
        }
        return resource::ParsedArtifactCache::LoadedArtifact<IvfPqIndex>{
            value, value ? value->memoryBytes() : 0};
      }, checkpoint);
}

}  // namespace pangrova::vector::ivfpq
