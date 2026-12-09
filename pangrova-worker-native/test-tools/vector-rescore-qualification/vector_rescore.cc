// Real immutable ANN companion files, exact selected-row score oracle.
#include "capabilities/artifact/RowLocatorIndex.h"
#include "capabilities/artifact/RowLocatorSidecar.h"
#include "capabilities/artifact/VectorCandidateRescorer.h"
#include "vector/ann/BinaryIndexIo.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
using namespace pangrova;
constexpr size_t kDimension = 16;
constexpr size_t kRows = 8192;
constexpr size_t kTop = 37;

void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}

class ObservedMemory final : public resource::OwnerMemoryResource {
 public:
  size_t live() const { return live_; }
  size_t peak() const { return peak_; }

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    auto* pointer = resource::standaloneHeapResource().allocate(bytes, alignment);
    live_ += bytes;
    peak_ = std::max(peak_, live_);
    return pointer;
  }
  void do_deallocate(void* pointer, size_t bytes, size_t alignment) override {
    resource::standaloneHeapResource().deallocate(pointer, bytes, alignment);
    live_ -= bytes;
  }
  bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
    return this == &other;
  }
  size_t live_ = 0;
  size_t peak_ = 0;
};

std::vector<int64_t> selectedNodes() {
  std::vector<int64_t> selected;
  // Three dense runs of known candidates and a sparse tail. Ordinals arrive
  // in a different score/exploration order from their physical file offsets.
  for (const auto begin : {size_t{64}, size_t{2048}, size_t{4096}}) {
    for (size_t i = begin; i < begin + 1024; ++i) selected.push_back(i);
  }
  for (size_t i = 6500; i < 6600; i += 7) selected.push_back(i);
  std::reverse(selected.begin(), selected.end());
  return selected;
}

long double reference(std::span<const float> query, std::span<const float> row,
    vector::DistanceMetric metric) {
  long double squared = 0, dot = 0, leftNorm = 0, rightNorm = 0;
  for (size_t i = 0; i < query.size(); ++i) {
    const long double left = query[i], right = row[i], delta = left - right;
    squared += delta * delta;
    dot += left * right;
    leftNorm += left * left;
    rightNorm += right * right;
  }
  switch (metric) {
    case vector::DistanceMetric::L2: return std::sqrt(squared);
    case vector::DistanceMetric::COSINE: return leftNorm == 0 || rightNorm == 0
        ? 1 : 1 - dot / std::sqrt(leftNorm * rightNorm);
    case vector::DistanceMetric::INNER_PRODUCT: return -dot;
  }
  throw std::logic_error("Unexpected reference metric");
}

void checkRanks(const resource::OwnerVector<vector::ScoredRow>& actual,
    const std::vector<std::pair<long double, int64_t>>& expected) {
  require(actual.size() == expected.size(), "Exact candidate count differs");
  for (size_t i = 0; i < expected.size(); ++i) {
    require(actual[i].rowId == expected[i].second, "Exact ranked physical identity differs");
    require(std::abs(actual[i].distance - expected[i].first) <=
        1e-12L * (1 + std::abs(expected[i].first)), "Exact distance differs from independent oracle");
  }
}

void qualification(const std::filesystem::path& directory) {
  const auto raw = (directory / "rescore.vecs").string();
  const auto locators = (directory / "rescore.locators").string();
  std::vector<float> values(kRows * kDimension);
  std::vector<uint64_t> positions(kRows);
  for (size_t row = 0; row < kRows; ++row) {
    // Repeated vector values establish exact ties; a permuted physical
    // locator sequence proves that graph insertion ordinal is not the tie.
    positions[row] = 10000 + (row * 4099) % kRows;
    for (size_t column = 0; column < kDimension; ++column) {
      values[row * kDimension + column] =
          static_cast<float>(static_cast<int>((row % 29) * 5 + column * 3) % 17 - 8);
    }
  }
  {
    std::ofstream output(raw, std::ios::binary);
    require(vector::ann::writeLittleEndianArray<float>(output, values), "Cannot prepare actual raw companion");
    output.close();
    require(static_cast<bool>(output), "Cannot seal actual raw companion");
  }
  artifact::RowLocatorSidecar::writePhysicalRowPositions(locators, positions);
  const auto nodes = selectedNodes();
  const std::array<float, kDimension> query{1, 2, -3, 4, 2, -1, 3, 1,
      2, 3, 4, 5, -3, 1, 2, 3};
  ObservedMemory owner;
  for (const auto metric : {vector::DistanceMetric::L2, vector::DistanceMetric::COSINE,
      vector::DistanceMetric::INNER_PRODUCT}) {
    std::vector<std::pair<long double, int64_t>> expected;
    for (const auto node : nodes) {
      expected.emplace_back(reference(query,
          std::span<const float>(values).subspan(node * kDimension, kDimension), metric),
          static_cast<int64_t>(positions[node]));
    }
    std::sort(expected.begin(), expected.end());
    expected.resize(kTop);
    {
      const auto actual = artifact::VectorCandidateRescorer::select(raw, locators, kRows,
          values.size() * sizeof(float), nodes, query, metric, kTop, owner, [] {});
      checkRanks(actual, expected);
    }
    require(owner.live() == 0, "Single-search scratch did not return to original owner");
    {
      artifact::RowLocatorIndex retained(owner);
      retained.load(locators, kRows, artifact::RowLocatorIndex::Lookup::FORWARD_ONLY, [] {});
      const auto retainedBytes = owner.live();
      // The DiskANN execution already owns this validated selected mapping.
      // Its common exact rank must not retain additional locator storage.
      const auto copyNodes = [&] {
        return resource::OwnerVector<int64_t>(nodes.begin(), nodes.end(), &owner);
      };
      {
        auto actual = artifact::VectorCandidateRescorer::select(raw, retained,
            values.size() * sizeof(float), copyNodes(), query, metric, kTop, owner, [] {});
        checkRanks(actual, expected);
      }
      require(owner.live() == retainedBytes, "Retained-locator path kept transient ranking memory");
      size_t checks = 0;
      struct OrdinaryStop {};
      bool stopped = false;
      try {
        (void)artifact::VectorCandidateRescorer::select(raw, retained,
            values.size() * sizeof(float), copyNodes(), query, metric, kTop, owner, [&] {
              if (++checks == 64) throw OrdinaryStop{};
            });
      } catch (const OrdinaryStop&) {
        stopped = true;
      }
      require(stopped && owner.live() == retainedBytes, "Stopped exact rank retained transient task memory");
    }
    require(owner.live() == 0, "Retained locator owner did not release");
  }
  std::cout << "PASS " << nodes.size() << " actual selected vectors of " << kRows
            << ", three metrics, canonical physical ties, independent exact top-" << kTop
            << ", both original and already-owned locator paths and normal cancellation"
            << ", peak live owner bytes=" << owner.peak() << '\n';
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 2) return 2;
  try {
    qualification(argv[1]);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
