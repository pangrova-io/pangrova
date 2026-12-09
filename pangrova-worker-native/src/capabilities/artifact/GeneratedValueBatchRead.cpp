// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/GeneratedValueBatchRead.h"
#include "capabilities/artifact/GeneratedValueSegment.h"

#include <algorithm>
#include <numeric>
#include <stdexcept>

namespace pangrova::artifact {

void GeneratedValueBatchRead::read(size_t rows, uint32_t dimension, std::span<float> output,
    const std::function<GeneratedValueReadKey(size_t)>& keyAt,
    const std::function<GeneratedValueSegmentReader&(size_t)>& openSource,
    const std::function<void(size_t, bool)>& validity,
    resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint) {
  if (rows == 0 || dimension == 0 || rows > output.size() / dimension ||
      output.size() != rows * dimension || !keyAt || !openSource || !validity || !checkpoint) {
    throw std::invalid_argument("Generated-value batch read differs from its selected row layout");
  }

  const auto before = [](const GeneratedValueReadKey& a, const GeneratedValueReadKey& b) {
    return a.source < b.source || (a.source == b.source && a.ordinal < b.ordinal);
  };
  // Long already contiguous runs are cheaper to read directly. Switch to
  // a single source/ordinal permutation only after observing repeated short
  // out-of-order runs; do not order or allocate for an ordinary source scan.
  constexpr size_t kSmallRunRows = 32;
  constexpr size_t kDisorderedRunsBeforeSort = 4;
  size_t disorderedRuns = 0;
  size_t permutationStart = rows;
  resource::OwnerVector<size_t> order(&owner);
  const auto outputRow = [&](size_t index) {
    return index < permutationStart ? index : order[index - permutationStart];
  };
  resource::OwnerVector<float> scratch(&owner);
  for (size_t begin = 0; begin < rows;) {
    checkpoint();
    const auto source = keyAt(outputRow(begin)).source;
    auto& reader = openSource(outputRow(begin));
    if (reader.dimension() != dimension) {
      throw std::runtime_error("Generated-value source dimension changed during batch read");
    }
    // Once ordered, one open reader per remaining source group. Before
    // ordering retain the existing direct-read path for long local runs.
    while (begin < rows && keyAt(outputRow(begin)).source == source) {
      checkpoint();
      auto previous = keyAt(outputRow(begin));
      const auto first = previous.ordinal;
      const auto firstRow = outputRow(begin);
      size_t end = begin + 1;
      bool direct = true;
      bool inversion = false;
      while (end < rows && end - begin < reader.maxRowsPerRead()) {
        const auto next = keyAt(outputRow(end));
        if (next.source != source || next.ordinal <= previous.ordinal ||
            next.ordinal - previous.ordinal != 1) {
          inversion = before(next, previous);
          break;
        }
        direct = direct && outputRow(end) == firstRow + (end - begin);
        previous = next;
        ++end;
      }

      const auto count = end - begin;
      if (order.empty()) {
        if (count > kSmallRunRows) disorderedRuns = 0;
        else if (inversion) ++disorderedRuns;
        if (disorderedRuns == kDisorderedRunsBeforeSort) {
          // All preceding rows are already in the correct output slots.
          // Group only the unread suffix, preserving precisely the same
          // selected keys and original output-row position.
          permutationStart = begin;
          order.resize(rows - begin);
          std::iota(order.begin(), order.end(), begin);
          size_t comparisons = 0;
          std::sort(order.begin(), order.end(), [&](size_t left, size_t right) {
            if ((++comparisons % 4096) == 0) checkpoint();
            return before(keyAt(left), keyAt(right));
          });
          break;
        }
      }

      std::span<float> destination;
      if (direct) {
        destination = output.subspan(firstRow * dimension, count * dimension);
      } else {
        // The same existing reader window bounds this scratch to 64 KiB
        // (or one naturally wider row). Nothing is retained per source.
        if (scratch.capacity() == 0) {
          scratch.reserve(reader.maxRowsPerRead() * dimension);
        }
        scratch.resize(count * dimension);
        destination = scratch;
      }
      reader.readRows(first, count, destination, [&](size_t relative, bool valid) {
        const auto row = outputRow(begin + relative);
        if (!direct) {
          const auto values = destination.subspan(relative * dimension, dimension);
          std::copy(values.begin(), values.end(), output.begin() + row * dimension);
        }
        validity(row, valid);
      }, checkpoint);
      begin = end;
    }
  }
  checkpoint();
}

}  // namespace pangrova::artifact
