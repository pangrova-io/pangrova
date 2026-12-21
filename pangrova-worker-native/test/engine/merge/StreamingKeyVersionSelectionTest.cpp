// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

#include "TestMemoryHelper.h"
#include "engine/merge/AggregationMergeReader.h"
#include "engine/merge/DeduplicateMergeReader.h"
#include "engine/merge/FirstRowMergeReader.h"
#include "engine/merge/PartialUpdateMergeReader.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::merge::test {
namespace {
using namespace facebook::velox;

constexpr size_t kVersions = 256;

class LazyHistoryReader final : public RowReaderWrapper {
 public:
  LazyHistoryReader(std::function<RowVectorPtr(size_t)> make,
      std::vector<std::weak_ptr<RowVector>>& observed, size_t& peak)
      : make_(std::move(make)), observed_(observed), peak_(peak) {}

  bool hasNext() const override { return next_ < kVersions; }

  RowVectorPtr next(uint64_t, facebook::velox::memory::MemoryPool*) override {
    if (!hasNext()) return nullptr;
    auto batch = make_(next_++);
    observed_.push_back(batch);
    const auto live = std::count_if(observed_.begin(), observed_.end(),
        [](const auto& value) { return !value.expired(); });
    peak_ = std::max(peak_, static_cast<size_t>(live));
    return batch;
  }

 private:
  std::function<RowVectorPtr(size_t)> make_;
  std::vector<std::weak_ptr<RowVector>>& observed_;
  size_t& peak_;
  size_t next_{0};
};

template <typename T>
VectorPtr cell(const facebook::velox::TypePtr& type, T value,
               facebook::velox::memory::MemoryPool* pool) {
  auto result = BaseVector::create(type, 1, pool);
  result->asFlatVector<T>()->set(0, value);
  return result;
}

RowVectorPtr historyRow(size_t source, size_t index, const RowTypePtr& type,
    facebook::velox::memory::MemoryPool* pool) {
  int64_t sequence = 100 + static_cast<int64_t>(index % 7);
  int8_t kind = 0;
  if ((source == 0 && (index == 8 || index == 240)) || (source == 1 && index == 9)) sequence = 1;
  if ((source == 0 && index == 20) || (source == 1 && (index == 10 || index == 250))) sequence = 1000;
  if (source == 0 && index == 0) {
    sequence = 0;
    kind = 3;
  } else if (source == 1 && index == 255) {
    sequence = 2000;
    kind = 3;
  }
  return std::make_shared<RowVector>(pool, type, nullptr, 1, std::vector<VectorPtr>{
      cell<int64_t>(BIGINT(), 1, pool), cell<int64_t>(BIGINT(), sequence, pool),
      cell<int64_t>(BIGINT(), static_cast<int64_t>(source * 1000 + index), pool),
      cell<int8_t>(TINYINT(), kind, pool)});
}

template <typename Reader>
void verifyHistory(int64_t expected) {
  auto pool = pangrova::test::testLeafPool("StreamingKeyVersionSelection");
  const auto type = ROW({"key", "_SEQUENCE_NUMBER", "value", "_VALUE_KIND"},
      {BIGINT(), BIGINT(), BIGINT(), TINYINT()});
  std::vector<std::weak_ptr<RowVector>> observed;
  size_t peak = 0;
  std::vector<std::unique_ptr<RowReaderWrapper>> sources;
  for (size_t source = 0; source < 2; ++source) {
    sources.push_back(std::make_unique<LazyHistoryReader>(
        [&, source](size_t row) { return historyRow(source, row, type, pool.get()); }, observed, peak));
  }
  Reader reader({0}, 1, type, MergeDeletePolicy{true, false});
  reader.initialize(std::move(sources));
  auto output = reader.next(4, pool.get());
  ASSERT_NE(output, nullptr);
  ASSERT_EQ(output->size(), 1);
  EXPECT_EQ(output->childAt(2)->template asFlatVector<int64_t>()->valueAt(0), expected);
  EXPECT_FALSE(reader.hasNext());
  auto stats = reader.getStats();
  EXPECT_EQ(stats.input_rows, 2 * kVersions);
  EXPECT_EQ(stats.merged_rows, 2 * kVersions - 1);
  EXPECT_EQ(stats.output_rows, 1);
  EXPECT_EQ(observed.size(), 2 * kVersions);
  // Current input heads, the first key anchor, one winner and a newly
  // generated batch are sufficient; do not pin the complete key history.
  EXPECT_LE(peak, 8);
}

TEST(StreamingKeyVersionSelectionTest, DedupRetainsLatestStableTieAcrossReadersAndBatches) {
  verifyHistory<DeduplicateMergeReader>(1250);
}

TEST(StreamingKeyVersionSelectionTest, FirstRowRetainsEarliestStableTieAcrossReadersAndBatches) {
  verifyHistory<FirstRowMergeReader>(8);
}

class OneBatchHistoryReader final : public RowReaderWrapper {
 public:
  explicit OneBatchHistoryReader(RowVectorPtr batch) : batch_(std::move(batch)) {}
  bool hasNext() const override { return static_cast<bool>(batch_); }
  RowVectorPtr next(uint64_t, facebook::velox::memory::MemoryPool*) override {
    return std::exchange(batch_, nullptr);
  }
 private:
  RowVectorPtr batch_;
};

TEST(StreamingKeyVersionSelectionTest, EveryMergeEngineObservesProgressInsideOneLargeBatch) {
  constexpr int64_t rows = 1024;
  auto pool = pangrova::test::testLeafPool("MergeReadProgress");
  auto type = ROW({"key", "_SEQUENCE_NUMBER", "value", "_VALUE_KIND"},
      {BIGINT(), BIGINT(), BIGINT(), TINYINT()});
  auto batch = std::dynamic_pointer_cast<RowVector>(BaseVector::create(type, rows, pool.get()));
  ASSERT_NE(batch, nullptr);
  for (vector_size_t i = 0; i < rows; ++i) {
    batch->childAt(0)->asFlatVector<int64_t>()->set(i, 1);
    batch->childAt(1)->asFlatVector<int64_t>()->set(i, i + 1);
    batch->childAt(2)->asFlatVector<int64_t>()->set(i, i + 1);
    batch->childAt(3)->asFlatVector<int8_t>()->set(i, 0);
  }
  const auto verify = [&](std::unique_ptr<MergeReader> reader, int64_t expected) {
    std::vector<std::unique_ptr<RowReaderWrapper>> sources;
    sources.push_back(std::make_unique<OneBatchHistoryReader>(batch));
    reader->initialize(std::move(sources));
    std::vector<int64_t> observed;
    auto result = reader->next(2, pool.get(), [&] {
      observed.push_back(reader->getStats().input_rows);
    });
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->size(), 1);
    EXPECT_EQ(result->childAt(2)->asFlatVector<int64_t>()->valueAt(0), expected);
    EXPECT_EQ(reader->getStats().input_rows, rows);
    EXPECT_EQ(reader->getStats().merged_rows, rows - 1);
    EXPECT_EQ(reader->getStats().output_rows, 1);
    ASSERT_FALSE(observed.empty());
    EXPECT_TRUE(std::is_sorted(observed.begin(), observed.end()));
    // No additional input reads happen inside this history. The owner still
    // observes progress throughout version consumption.
    for (int64_t i = kMergeCheckpointInterval; i < rows; i += kMergeCheckpointInterval) {
      EXPECT_TRUE(std::binary_search(observed.begin(), observed.end(), i));
    }
    EXPECT_EQ(observed.back(), rows);
  };
  verify(std::make_unique<DeduplicateMergeReader>(std::vector<column_index_t>{0}, 1,
      type, MergeDeletePolicy{}), rows);
  verify(std::make_unique<FirstRowMergeReader>(std::vector<column_index_t>{0}, 1,
      type, MergeDeletePolicy{}), 1);
  verify(std::make_unique<PartialUpdateMergeReader>(std::vector<column_index_t>{0}, 1,
      type, MergeDeletePolicy{}), rows);
  verify(std::make_unique<AggregationMergeReader>(std::vector<column_index_t>{0}, 1,
      type, std::unordered_map<column_index_t, AggFunction>{{2, AggFunction::SUM}},
      MergeDeletePolicy{}), rows * (rows + 1) / 2);
}

}  // namespace
}  // namespace pangrova::merge::test
