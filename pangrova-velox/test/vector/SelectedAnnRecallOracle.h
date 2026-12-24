// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.
#pragma once

#include <algorithm>
#include <chrono>
#include <compare>
#include <cstddef>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <numeric>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "capabilities/artifact/RowLocatorSidecar.h"
#include "capabilities/artifact/VectorCandidateRescorer.h"
#include "engine/resource/OwnerMemoryResource.h"
#include "vector/ann/RawVectorSidecar.h"
#include "vector/diskann/VamanaGraph.h"
#include "vector/hnsw/HnswIndex.h"
#include "vector/ivfpq/IvfPqIndex.h"

namespace pangrova::vector::test::quality {

struct SourceObject {
  std::string id;
  uint64_t physical_rows;
  std::vector<uint64_t> positions;
  std::vector<float> values;
};

struct SelectedCorpus {
  std::string source_identity;
  uint64_t snapshot;
  size_t dimension;
  std::vector<SourceObject> objects;
};

struct Measurement {
  size_t query;
  size_t k;
  size_t budget;
  size_t physical_rows;
  size_t eligible_rows;
  size_t artifact_rows;
  size_t discovered_rows;
  size_t candidate_hits;
  size_t final_hits;
  size_t truth_rows;
  uint64_t search_rescore_microseconds;
};

struct Identity {
  std::string object;
  uint64_t position;
  auto operator<=>(const Identity&) const = default;
};

struct Rank {
  Identity id;
  long double distance;
};

inline void require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

inline bool better(const Rank& left, const Rank& right) {
  return std::tie(left.distance, left.id) < std::tie(right.distance, right.id);
}

// Independent arithmetic and identity order; does not call VectorDistance or
// VectorTopKHeap. FLOAT32 inputs are promoted before subtraction and summation.
inline long double truthDistance(std::span<const float> row, std::span<const float> query) {
  long double squared = 0;
  for (size_t dimension = 0; dimension < query.size(); ++dimension) {
    long double delta = static_cast<long double>(row[dimension]) - static_cast<long double>(query[dimension]);
    squared += delta * delta;
  }
  return std::sqrt(squared);
}

inline std::vector<Rank> truth(const SelectedCorpus& selected, std::span<const float> query) {
  std::vector<Rank> ranks;
  for (const auto& object : selected.objects) {
    for (size_t row = 0; row < object.positions.size(); ++row) {
      ranks.push_back({{object.id, object.positions[row]}, truthDistance(
          std::span(object.values).subspan(row * selected.dimension, selected.dimension), query)});
    }
  }
  std::sort(ranks.begin(), ranks.end(), better);
  return ranks;
}

inline void validate(const SelectedCorpus& selected) {
  require(!selected.source_identity.empty() && selected.snapshot != 0 && selected.dimension >= 4 &&
          selected.dimension % 4 == 0 && !selected.objects.empty(), "invalid selected corpus scope");
  std::set<std::string> identities;
  for (const auto& object : selected.objects) {
    require(!object.id.empty() && identities.insert(object.id).second, "source object identity is duplicated");
    require(object.positions.size() >= 16 && object.positions.size() <= object.physical_rows &&
            object.values.size() == object.positions.size() * selected.dimension, "incomplete source vectors");
    std::set<uint64_t> positions;
    for (auto position : object.positions) {
      require(position < object.physical_rows && positions.insert(position).second, "invalid physical position");
    }
    require(std::all_of(object.values.begin(), object.values.end(), [](float value) {
      return std::isfinite(value);
    }), "non-finite actual vector");
  }
}

inline std::vector<std::vector<float>> queries(const SelectedCorpus& selected) {
  std::vector<std::vector<float>> result;
  std::vector<float> tie(selected.dimension);
  for (size_t dim = 0; dim < tie.size(); ++dim) tie[dim] = static_cast<float>(dim) * 0.125F;
  result.push_back(tie);
  for (const auto& object : selected.objects) {
    const auto start = object.values.begin() + static_cast<ptrdiff_t>((object.positions.size() / 2) * selected.dimension);
    result.emplace_back(start, start + static_cast<ptrdiff_t>(selected.dimension));
  }
  result.emplace_back(selected.dimension, -4.0F);
  result.emplace_back(selected.dimension, 9.5F);
  return result;
}

// A deterministic additional test-only cohort, including repeated local row
// positions across objects, sparse locators, cross-object ties and size skew.
inline SelectedCorpus componentFixture() {
  SelectedCorpus selected{"component-test-selected-source", 1, 16, {}};
  for (size_t file = 0; file < 4; ++file) {
    SourceObject source{"object-" + std::to_string(file), 64 + 32 * file, {}, {}};
    for (uint64_t position = 0; position < source.physical_rows; ++position) {
      if (position % 13 == 0) continue;
      source.positions.push_back(position);
      for (size_t dim = 0; dim < selected.dimension; ++dim) {
        const auto mixed = (position * 31 + file * 19 + dim * 17 + position * dim * 7) % 129;
        source.values.push_back(position % 23 == 1 ? static_cast<float>(dim) * 0.125F
            : static_cast<float>(file) * 2.0F + (static_cast<int>(mixed) - 64) * 0.125F);
      }
    }
    selected.objects.push_back(std::move(source));
  }
  return selected;
}

struct HnswPolicy {
  using Index = hnsw::HnswIndex;
  static hnsw::HnswConfig config(size_t dimension, size_t) {
    return {static_cast<int64_t>(dimension), 8, 64, DistanceMetric::L2};
  }
  static void build(Index& index, const SourceObject& object, size_t dimension) {
    index.build(object.values.data(), object.positions.size(), dimension);
  }
  static std::vector<int64_t> discover(const Index& index, std::span<const float> query,
                                        size_t k, size_t budget, size_t n) {
    const size_t limit = budget == 2 ? n : std::min(n, budget == 0 ? k : 4 * k);
    const size_t ef = budget == 2 ? n : std::min(n, std::max(limit, budget == 0 ? size_t{32} : size_t{64}));
    std::vector<int64_t> nodes;
    for (const auto& item : index.search(query.data(), limit, ef)) nodes.push_back(item.node_id);
    return nodes;
  }
};

struct IvfPqPolicy {
  using Index = ivfpq::IvfPqIndex;
  static ivfpq::IvfPqConfig config(size_t dimension, size_t n) {
    return {static_cast<int64_t>(dimension), 8, 4, 4, 8, static_cast<int64_t>(n), DistanceMetric::L2};
  }
  static void build(Index& index, const SourceObject& object, size_t dimension) {
    ivfpq::IvfPqBuildContext context;
    context.max_threads = 2;
    index.build(object.values.data(), object.positions.size(), dimension, context);
  }
  static std::vector<int64_t> discover(const Index& index, std::span<const float> query,
                                        size_t k, size_t budget, size_t n) {
    const size_t limit = budget == 2 ? n : std::min(n, budget == 0 ? k : 4 * k);
    const size_t probes = budget == 2 ? 8 : budget == 0 ? 1 : 4;
    std::vector<int64_t> nodes;
    for (const auto& item : index.search(query.data(), limit, probes)) nodes.push_back(item.node_id);
    return nodes;
  }
};

// Reuse the same exact physical-row oracle for the persisted Vamana graph.
// This test adapter does not replace the production DiskANN loader or planner.
struct DiskAnnPolicy {
  class Index final {
   public:
    explicit Index(diskann::VamanaConfig config) : graph(config, "") {}
    bool save(const std::string& path) const { return graph.saveToDisk(path); }
    bool load(const std::string& path, uint64_t limit) { return graph.loadFromDisk(path, limit); }
    int64_t size() const { return graph.numVectors(); }
    diskann::VamanaIndex graph;
  };
  static diskann::VamanaConfig config(size_t dimension, size_t) {
    diskann::VamanaConfig result;
    result.dimension = static_cast<int64_t>(dimension);
    result.maxDegree = 12;
    result.searchListSize = 64;
    result.pqSubvectors = 4;
    result.pqBitsPerCode = 4;
    return result;
  }
  static void build(Index& index, const SourceObject& object, size_t dimension) {
    index.graph.build(object.values.data(), object.positions.size(), dimension);
  }
  static std::vector<int64_t> discover(const Index& index, std::span<const float> query,
                                        size_t k, size_t budget, size_t n) {
    const size_t limit = budget == 2 ? n : std::min(n, budget == 0 ? k : 4 * k);
    const size_t expanded = budget == 2 ? n : std::min(n, std::max(limit, budget == 0 ? size_t{32} : size_t{64}));
    std::vector<int64_t> nodes;
    for (const auto& item : index.graph.searchCandidates(query.data(), limit, expanded,
        resource::standaloneHeapResource(), [] {})) nodes.push_back(item.nodeId);
    return nodes;
  }
};

template <typename Policy>
std::vector<Measurement> measure(const SelectedCorpus& selected, const std::filesystem::path& directory) {
  validate(selected);
  using Index = typename Policy::Index;
  struct Loaded {
    const SourceObject& source;
    std::string raw;
    std::string locators;
    std::unique_ptr<Index> index;
  };
  std::vector<Loaded> loaded;
  size_t physical_rows = 0, eligible_rows = 0, artifact_rows = 0;
  auto& owner = resource::standaloneHeapResource();
  for (size_t file = 0; file < selected.objects.size(); ++file) {
    const auto& object = selected.objects[file];
    const auto prefix = (directory / std::to_string(file)).string();
    const std::string raw = prefix + ".raw", locators = prefix + ".locators", graph = prefix + ".graph";
    ann::writeRawVectorSidecar(raw, object.values);
    artifact::RowLocatorSidecar::writePhysicalRowPositions(locators, object.positions);
    { // Actual algorithm builds and writes its own immutable artifact representation.
      Index index(Policy::config(selected.dimension, object.positions.size()));
      Policy::build(index, object, selected.dimension);
      require(index.save(graph), "failed to persist actual ANN artifact");
    }
    auto reopened = std::make_unique<Index>(Policy::config(selected.dimension, object.positions.size()));
    require(reopened->load(graph, std::numeric_limits<uint64_t>::max()), "failed to reopen actual ANN artifact");
    require(reopened->size() == static_cast<int64_t>(object.positions.size()), "artifact coverage differs from source");
    physical_rows += object.physical_rows;
    eligible_rows += object.positions.size();
    artifact_rows += reopened->size();
    loaded.push_back({object, raw, locators, std::move(reopened)});
  }
  std::vector<Measurement> measurements;
  size_t query_id = 0;
  for (const auto& point : queries(selected)) {
    const auto all_truth = truth(selected, point);
    for (size_t k : {size_t{1}, size_t{5}, size_t{20}}) {
      const size_t top = std::min(k, all_truth.size());
      for (size_t budget : {size_t{0}, size_t{1}, size_t{2}}) {
        std::set<Identity> discovered;
        std::vector<Rank> rescored;
        const auto start = std::chrono::steady_clock::now();
        for (const auto& file : loaded) {
          auto nodes = Policy::discover(*file.index, point, k, budget, file.source.positions.size());
          for (auto node : nodes) {
            require(node >= 0 && static_cast<size_t>(node) < file.source.positions.size(), "unknown ANN ordinal");
            require(discovered.insert({file.source.id, file.source.positions[node]}).second,
                    "ANN duplicate physical source row");
          }
          auto local = artifact::VectorCandidateRescorer::select(file.raw, file.locators, file.source.positions.size(),
              file.source.values.size() * sizeof(float), nodes, point, DistanceMetric::L2, k, owner, [] {});
          for (const auto& ranked : local) {
            rescored.push_back({{file.source.id, static_cast<uint64_t>(ranked.rowId)}, ranked.distance});
          }
        }
        std::sort(rescored.begin(), rescored.end(), better);
        rescored.resize(std::min(top, rescored.size()));
        const auto micros = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start).count();
        // Independent exact top-K over only the actual discovered candidate set.
        std::vector<Rank> expected;
        for (const auto& row : all_truth) {
          if (discovered.contains(row.id) && expected.size() < top) expected.push_back(row);
        }
        require(rescored.size() == expected.size(), "candidate rank cardinality mismatch");
        for (size_t rank = 0; rank < expected.size(); ++rank) {
          require(rescored[rank].id == expected[rank].id, "exact rescore rank differs from candidate oracle");
          const auto error = std::abs(rescored[rank].distance - expected[rank].distance);
          require(error <= 1e-12L * (1 + expected[rank].distance), "exact rescore distance differs from oracle");
        }
        size_t candidate_hits = 0, final_hits = 0;
        std::set<Identity> returned;
        for (const auto& row : rescored) returned.insert(row.id);
        for (size_t rank = 0; rank < top; ++rank) {
          candidate_hits += discovered.contains(all_truth[rank].id);
          final_hits += returned.contains(all_truth[rank].id);
        }
        require(candidate_hits == final_hits, "exact final rank lost a ground truth row already discovered");
        measurements.push_back({query_id, k, budget, physical_rows, eligible_rows, artifact_rows, discovered.size(),
                                candidate_hits, final_hits, top, static_cast<uint64_t>(micros)});
      }
    }
    ++query_id;
  }
  return measurements;
}

}  // namespace pangrova::vector::test::quality
