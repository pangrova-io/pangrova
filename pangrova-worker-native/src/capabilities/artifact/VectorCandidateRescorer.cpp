// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/VectorCandidateRescorer.h"

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <utility>

#include "capabilities/artifact/RowLocatorIndex.h"
#include "vector/ann/BinaryIndexIo.h"

namespace pangrova::artifact {

ExactVectorReadCursor::ExactVectorReadCursor(const std::string& path, uint64_t rawBytes, size_t rowElements)
    : raw_bytes_(rawBytes), row_bytes_(rowElements * sizeof(float)) {
  // Adjacent selected rows already read in bounded owner-backed runs. Do
  // not buffer a second window of unselected bytes after each sparse seek.
  input_.rdbuf()->pubsetbuf(nullptr, 0);
  input_.open(path, std::ios::binary);
  if (!input_ || rowElements == 0 || rowElements > 65'536 || raw_bytes_ == 0 ||
      raw_bytes_ % row_bytes_ != 0 ||
      raw_bytes_ > static_cast<uint64_t>(std::numeric_limits<std::streamoff>::max()) ||
      std::filesystem::file_size(path) != raw_bytes_) {
    throw std::runtime_error("ANN raw vector object has an invalid exact extent");
  }
}

void ExactVectorReadCursor::read(uint64_t firstNode, std::span<float> rows) {
  const auto bytes = rows.size_bytes();
  if (rows.empty() || bytes % row_bytes_ != 0 ||
      firstNode >= raw_bytes_ / row_bytes_ || bytes > raw_bytes_ - firstNode * row_bytes_) {
    throw std::runtime_error("ANN full-precision rescore range differs from its exact object");
  }
  const auto offset = firstNode * row_bytes_;
  if (offset != next_offset_) input_.seekg(static_cast<std::streamoff>(offset));
  if (!input_ || !vector::ann::readLittleEndianArray<float>(input_, rows)) {
    throw std::runtime_error("ANN full-precision rescore could not read its exact candidate vectors");
  }
  next_offset_ = offset + bytes;
}

double ExactVectorReadCursor::score(std::span<const float> query, std::span<const float> row,
    vector::DistanceMetric metric) {
  if (query.empty() || query.size() != row.size() ||
      !std::all_of(row.begin(), row.end(), [](float value) { return std::isfinite(value); })) {
    throw std::runtime_error("ANN full-precision rescore read an invalid candidate vector");
  }
  const double distance = vector::metricDistance(metric, query.data(), row.data(), query.size());
  if (!std::isfinite(distance)) throw std::runtime_error("ANN exact distance is non-finite");
  return distance;
}

namespace {

constexpr uint64_t kRescoreReadBytes = 64 * 1024;

uint64_t validateLayout(
    const std::string& raw_path,
    uint64_t raw_bytes,
    uint64_t row_count,
    size_t candidate_count,
    std::span<const float> query,
    vector::DistanceMetric metric,
    uint64_t limit,
    const std::function<void()>& checkpoint) {
  if (!checkpoint || query.empty() || query.size() > 65'536 || row_count == 0 ||
      limit == 0 || candidate_count > row_count ||
      !vector::validDistanceMetric(static_cast<uint64_t>(metric)) ||
      !std::all_of(query.begin(), query.end(), [](float value) { return std::isfinite(value); })) {
    throw std::invalid_argument("ANN exact rescore input is outside its bound");
  }
  const uint64_t row_bytes = query.size_bytes();
  if (row_count > std::numeric_limits<uint64_t>::max() / row_bytes ||
      row_count * row_bytes != raw_bytes ||
      raw_bytes > static_cast<uint64_t>(std::numeric_limits<std::streamoff>::max()) ||
      std::filesystem::file_size(raw_path) != raw_bytes) {
    throw std::runtime_error("ANN raw vector object has an invalid size");
  }
  checkpoint();
  return row_bytes;
}

size_t endOfRun(std::span<const int64_t> nodes, size_t begin, size_t max_rows) {
  size_t end = begin + 1;
  while (end < nodes.size() && end - begin < max_rows &&
      nodes[end] - nodes[end - 1] == 1) {
    ++end;
  }
  return end;
}

resource::OwnerVector<vector::ScoredRow> selectOwned(
    const std::string& raw_path,
    const RowLocatorIndex& row_locators,
    uint64_t row_bytes,
    resource::OwnerVector<int64_t> nodes,
    std::span<const float> query,
    vector::DistanceMetric metric,
    uint64_t limit,
    resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) {
  if (nodes.empty()) return resource::OwnerVector<vector::ScoredRow>(&owner);
  ExactVectorReadCursor input(raw_path, row_locators.size() * row_bytes, query.size());
  resource::OwnerVector<float> values(&owner);
  vector::AllocatedVectorTopKHeap<resource::OwnerAllocator<vector::ScoredRow>> top(
      static_cast<size_t>(std::min<uint64_t>(limit, nodes.size())), &owner);
  input.visitCandidates(nodes, row_locators, query, metric, values, [&](auto scored) {
    top.push(scored.rowId, scored.distance);
  }, checkpoint);
  return top.drainSorted();
}

}  // namespace

void ExactVectorReadCursor::visitCandidates(std::span<int64_t> nodes,
    const RowLocatorIndex& row_locators, std::span<const float> query,
    vector::DistanceMetric metric, resource::OwnerVector<float>& values,
    const std::function<void(vector::ScoredRow)>& consume,
    const std::function<void()>& checkpoint) {
  if (!consume || !checkpoint || query.size_bytes() != row_bytes_ ||
      row_locators.size() != raw_bytes_ / row_bytes_) {
    throw std::invalid_argument("ANN exact rescore batch differs from its opened vector domain");
  }
  if (nodes.empty()) return;

  // The exact rescore order is independent of graph exploration order. Sort
  // just the bounded discovered ordinals, proving uniqueness and reading
  // each candidate exactly once. Never include an unselected gap.
  size_t comparisons = 0;
  std::sort(nodes.begin(), nodes.end(), [&](int64_t left, int64_t right) {
    if (++comparisons == 4096) {
      checkpoint();
      comparisons = 0;
    }
    return left < right;
  });
  checkpoint();
  if (nodes.front() < 0 || static_cast<uint64_t>(nodes.back()) >= row_locators.size() ||
      std::adjacent_find(nodes.begin(), nodes.end()) != nodes.end()) {
    throw std::runtime_error("ANN discovered candidate ordinals are invalid or duplicated");
  }

  // Bound an exact run to 64 KiB or one wider vector. Scratch grows only
  // when a larger selected run requires it, and remains charged to the
  // same task owner between batches.
  const size_t max_rows = static_cast<size_t>(std::max<uint64_t>(1, kRescoreReadBytes / row_bytes_));
  size_t largest_run = 1;
  for (size_t begin = 0; begin < nodes.size();) {
    checkpoint();
    const size_t end = endOfRun(nodes, begin, max_rows);
    largest_run = std::max(largest_run, end - begin);
    begin = end;
  }
  const auto required = largest_run * query.size();
  if (required > values.size()) {
    if (required > values.capacity()) {
      // Do not keep the previous allocation alive while reserving the
      // larger exact scratch region in a shared operator memory grant.
      resource::OwnerVector<float> retired(values.get_allocator());
      retired.swap(values);
    }
    values.resize(required);
  }
  for (size_t begin = 0; begin < nodes.size();) {
    checkpoint();
    const size_t end = endOfRun(nodes, begin, max_rows);
    auto run = std::span<float>(values).first((end - begin) * query.size());
    read(static_cast<uint64_t>(nodes[begin]), run);
    for (size_t i = begin; i < end; ++i) {
      checkpoint();
      const auto row = run.subspan((i - begin) * query.size(), query.size());
      const auto physical_position = row_locators.positionForNode(static_cast<size_t>(nodes[i]));
      consume({static_cast<int64_t>(physical_position), score(query, row, metric)});
    }
    begin = end;
  }
  checkpoint();
}

resource::OwnerVector<vector::ScoredRow> VectorCandidateRescorer::select(
    const std::string& raw_path,
    const std::string& locator_path,
    uint64_t row_count,
    uint64_t raw_bytes,
    std::span<const int64_t> discovered_nodes,
    std::span<const float> query,
    vector::DistanceMetric metric,
    uint64_t limit,
    resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) {
  const auto row_bytes = validateLayout(raw_path, raw_bytes, row_count,
      discovered_nodes.size(), query, metric, limit, checkpoint);
  RowLocatorIndex row_locators(owner);
  row_locators.load(locator_path, row_count, RowLocatorIndex::Lookup::FORWARD_ONLY, checkpoint);
  resource::OwnerVector<int64_t> nodes(discovered_nodes.begin(), discovered_nodes.end(), &owner);
  return selectOwned(raw_path, row_locators, row_bytes, std::move(nodes), query,
      metric, limit, owner, checkpoint);
}

resource::OwnerVector<vector::ScoredRow> VectorCandidateRescorer::select(
    const std::string& raw_path,
    const std::string& locator_path,
    uint64_t row_count,
    uint64_t raw_bytes,
    resource::OwnerVector<int64_t> discovered_nodes,
    std::span<const float> query,
    vector::DistanceMetric metric,
    uint64_t limit,
    resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) {
  const auto row_bytes = validateLayout(raw_path, raw_bytes, row_count,
      discovered_nodes.size(), query, metric, limit, checkpoint);
  RowLocatorIndex row_locators(owner);
  row_locators.load(locator_path, row_count, RowLocatorIndex::Lookup::FORWARD_ONLY, checkpoint);
  return selectOwned(raw_path, row_locators, row_bytes, std::move(discovered_nodes), query,
      metric, limit, owner, checkpoint);
}

resource::OwnerVector<vector::ScoredRow> VectorCandidateRescorer::select(
    const std::string& raw_path,
    const RowLocatorIndex& row_locators,
    uint64_t raw_bytes,
    resource::OwnerVector<int64_t> discovered_nodes,
    std::span<const float> query,
    vector::DistanceMetric metric,
    uint64_t limit,
    resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) {
  const auto row_bytes = validateLayout(raw_path, raw_bytes, row_locators.size(),
      discovered_nodes.size(), query, metric, limit, checkpoint);
  return selectOwned(raw_path, row_locators, row_bytes, std::move(discovered_nodes), query,
      metric, limit, owner, checkpoint);
}

}  // namespace pangrova::artifact
