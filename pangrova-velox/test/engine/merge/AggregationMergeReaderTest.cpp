// Tests for AggregationMergeReader.
// Validates: Requirements R8.6

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "TestMemoryHelper.h"
#include "engine/merge/AggregationMergeReader.h"
#include "engine/velox/plan/OperatorMemoryResource.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::merge::test {
namespace {

using namespace facebook::velox;

// =============================================================================
// Test RowReaderWrapper: produces pre-built RowVectors in sequence.
// =============================================================================

class TestRowReaderWrapper : public RowReaderWrapper {
 public:
  explicit TestRowReaderWrapper(std::vector<RowVectorPtr> batches)
      : batches_(std::move(batches)), index_(0) {}

  RowVectorPtr next(uint64_t /*size*/, facebook::velox::memory::MemoryPool* /*pool*/) override {
    if (index_ >= batches_.size()) {
      return nullptr;
    }
    return batches_[index_++];
  }

  bool hasNext() const override {
    return index_ < batches_.size();
  }

 private:
  std::vector<RowVectorPtr> batches_;
  size_t index_;
};

// =============================================================================
// Test fixture with shared MemoryPool and schema helpers.
// =============================================================================

class AggregationMergeReaderTest : public ::testing::Test {
 protected:
  void SetUp() override {
    root_ = pangrova::test::testRootPool("aggregation_test");
    pool_ = root_->addLeafChild("merge");
  }

  // Schema: (key: BIGINT, seq: BIGINT, amount: BIGINT, count: BIGINT)
  RowTypePtr makeSumCountSchema() {
    return ROW(
        {"key", "seq", "amount", "count"},
        {BIGINT(), BIGINT(), BIGINT(), BIGINT()});
  }

  // Schema: (key: BIGINT, seq: BIGINT, value: BIGINT)
  RowTypePtr makeSimpleSchema() {
    return ROW({"key", "seq", "value"}, {BIGINT(), BIGINT(), BIGINT()});
  }

  // Schema: (key: BIGINT, seq: BIGINT, flag: BOOLEAN)
  RowTypePtr makeBoolSchema() {
    return ROW({"key", "seq", "flag"}, {BIGINT(), BIGINT(), BOOLEAN()});
  }

  // Schema: (key: BIGINT, seq: BIGINT, name: VARCHAR)
  RowTypePtr makeStringSchema() {
    return ROW({"key", "seq", "name"}, {BIGINT(), BIGINT(), VARCHAR()});
  }

  // Schema: (key: BIGINT, seq: BIGINT, val: DOUBLE)
  RowTypePtr makeDoubleSchema() {
    return ROW({"key", "seq", "val"}, {BIGINT(), BIGINT(), DOUBLE()});
  }

  RowVectorPtr makeBatch(
      const RowTypePtr& type,
      const std::vector<int64_t>& keys,
      const std::vector<int64_t>& seqs,
      const std::vector<int64_t>& col_a,
      const std::vector<int64_t>& col_b) {
    auto size = static_cast<vector_size_t>(keys.size());
    return std::make_shared<RowVector>(
        pool_.get(), type, nullptr, size,
        std::vector<VectorPtr>{
            makeFlatVector<int64_t>(keys),
            makeFlatVector<int64_t>(seqs),
            makeFlatVector<int64_t>(col_a),
            makeFlatVector<int64_t>(col_b)});
  }

  RowVectorPtr makeSimpleBatch(
      const RowTypePtr& type,
      const std::vector<int64_t>& keys,
      const std::vector<int64_t>& seqs,
      const std::vector<int64_t>& values) {
    auto size = static_cast<vector_size_t>(keys.size());
    return std::make_shared<RowVector>(
        pool_.get(), type, nullptr, size,
        std::vector<VectorPtr>{
            makeFlatVector<int64_t>(keys),
            makeFlatVector<int64_t>(seqs),
            makeFlatVector<int64_t>(values)});
  }

  RowVectorPtr makeBoolBatch(
      const RowTypePtr& type,
      const std::vector<int64_t>& keys,
      const std::vector<int64_t>& seqs,
      const std::vector<bool>& flags) {
    auto size = static_cast<vector_size_t>(keys.size());
    return std::make_shared<RowVector>(
        pool_.get(), type, nullptr, size,
        std::vector<VectorPtr>{
            makeFlatVector<int64_t>(keys),
            makeFlatVector<int64_t>(seqs),
            makeBoolFlatVector(flags)});
  }

  RowVectorPtr makeStringBatch(
      const RowTypePtr& type,
      const std::vector<int64_t>& keys,
      const std::vector<int64_t>& seqs,
      const std::vector<std::string>& names) {
    auto size = static_cast<vector_size_t>(keys.size());
    return std::make_shared<RowVector>(
        pool_.get(), type, nullptr, size,
        std::vector<VectorPtr>{
            makeFlatVector<int64_t>(keys),
            makeFlatVector<int64_t>(seqs),
            makeStringFlatVector(names)});
  }

  RowVectorPtr makeDoubleBatch(
      const RowTypePtr& type,
      const std::vector<int64_t>& keys,
      const std::vector<int64_t>& seqs,
      const std::vector<double>& values) {
    auto size = static_cast<vector_size_t>(keys.size());
    return std::make_shared<RowVector>(
        pool_.get(), type, nullptr, size,
        std::vector<VectorPtr>{
            makeFlatVector<int64_t>(keys),
            makeFlatVector<int64_t>(seqs),
            makeFlatVector<double>(values)});
  }

  RowVectorPtr makeNullableSimpleBatch(
      const RowTypePtr& type,
      const std::vector<int64_t>& keys,
      const std::vector<int64_t>& seqs,
      const std::vector<int64_t>& values,
      const std::vector<bool>& nulls) {
    auto size = static_cast<vector_size_t>(keys.size());
    return std::make_shared<RowVector>(
        pool_.get(), type, nullptr, size,
        std::vector<VectorPtr>{
            makeFlatVector<int64_t>(keys),
            makeFlatVector<int64_t>(seqs),
            makeFlatVectorNullable<int64_t>(values, nulls)});
  }

  template <typename T>
  FlatVectorPtr<T> makeFlatVector(const std::vector<T>& data) {
    auto vec = BaseVector::create(
        CppToType<T>::create(), data.size(), pool_.get());
    auto flat = vec->template asFlatVector<T>();
    for (vector_size_t i = 0; i < static_cast<vector_size_t>(data.size());
         ++i) {
      flat->set(i, data[i]);
    }
    return std::dynamic_pointer_cast<FlatVector<T>>(vec);
  }

  template <typename T>
  FlatVectorPtr<T> makeFlatVectorNullable(
      const std::vector<T>& data,
      const std::vector<bool>& nulls) {
    auto vec = BaseVector::create(
        CppToType<T>::create(), data.size(), pool_.get());
    auto flat = vec->template asFlatVector<T>();
    for (vector_size_t i = 0; i < static_cast<vector_size_t>(data.size());
         ++i) {
      if (nulls[i]) {
        flat->setNull(i, true);
      } else {
        flat->set(i, data[i]);
      }
    }
    return std::dynamic_pointer_cast<FlatVector<T>>(vec);
  }

  VectorPtr makeBoolFlatVector(const std::vector<bool>& data) {
    auto vec = BaseVector::create(BOOLEAN(), data.size(), pool_.get());
    auto flat = vec->asFlatVector<bool>();
    for (vector_size_t i = 0; i < static_cast<vector_size_t>(data.size());
         ++i) {
      flat->set(i, data[i]);
    }
    return vec;
  }

  VectorPtr makeStringFlatVector(const std::vector<std::string>& data) {
    auto vec = BaseVector::create(VARCHAR(), data.size(), pool_.get());
    auto flat = vec->asFlatVector<StringView>();
    for (vector_size_t i = 0; i < static_cast<vector_size_t>(data.size());
         ++i) {
      flat->set(i, StringView(data[i]));
    }
    return vec;
  }

  // Drain all output from a merge reader into a single RowVector.
  RowVectorPtr drainAll(AggregationMergeReader& reader) {
    std::vector<RowVectorPtr> results;
    while (reader.hasNext()) {
      auto batch = reader.next(4096, pool_.get());
      if (batch) {
        results.push_back(batch);
      }
    }
    if (results.empty()) {
      return nullptr;
    }
    if (results.size() == 1) {
      return results[0];
    }
    vector_size_t total = 0;
    for (auto& r : results) {
      total += r->size();
    }
    const auto& type = results[0]->type()->asRow();
    auto num_children = type.size();
    std::vector<VectorPtr> children(num_children);
    for (size_t col = 0; col < num_children; ++col) {
      children[col] = BaseVector::create(
          type.childAt(col), total, pool_.get());
      vector_size_t offset = 0;
      for (auto& r : results) {
        children[col]->copy(r->childAt(col).get(), offset, 0, r->size());
        offset += r->size();
      }
    }
    return std::make_shared<RowVector>(
        pool_.get(),
        std::dynamic_pointer_cast<const RowType>(results[0]->type()),
        nullptr, total, std::move(children));
  }

  std::shared_ptr<facebook::velox::memory::MemoryPool> root_;
  std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
};

// =============================================================================
// parseAggFunction tests
// =============================================================================

TEST_F(AggregationMergeReaderTest, ParseAggFunctionValid) {
  EXPECT_EQ(parseAggFunction("SUM"), AggFunction::SUM);
  EXPECT_EQ(parseAggFunction("sum"), AggFunction::SUM);
  EXPECT_EQ(parseAggFunction("MAX"), AggFunction::MAX);
  EXPECT_EQ(parseAggFunction("min"), AggFunction::MIN);
  EXPECT_EQ(parseAggFunction("LAST_VALUE"), AggFunction::LAST_VALUE);
  EXPECT_EQ(parseAggFunction("last_non_null_value"),
            AggFunction::LAST_NON_NULL_VALUE);
  EXPECT_EQ(parseAggFunction("LISTAGG"), AggFunction::LISTAGG);
  EXPECT_EQ(parseAggFunction("BOOL_AND"), AggFunction::BOOL_AND);
  EXPECT_EQ(parseAggFunction("BOOL_OR"), AggFunction::BOOL_OR);
}

TEST_F(AggregationMergeReaderTest, ParseAggFunctionInvalid) {
  EXPECT_THROW(parseAggFunction("UNKNOWN"), std::invalid_argument);
  EXPECT_THROW(parseAggFunction(""), std::invalid_argument);
}

// =============================================================================
// AGGREGATION: SUM — sums values across versions of the same key
// =============================================================================

TEST_F(AggregationMergeReaderTest, SumAggregation) {
  auto type = makeSumCountSchema();
  // key_indices={0}, sequence_index=1
  // amount at index 2 → SUM, count at index 3 → SUM

  // Reader 0: key=1 seq=1 amount=100 count=1
  auto b0 = makeBatch(type, {1}, {1}, {100}, {1});
  // Reader 1: key=1 seq=2 amount=200 count=3
  auto b1 = makeBatch(type, {1}, {2}, {200}, {3});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::SUM;  // amount → SUM
  agg_specs[3] = AggFunction::SUM;  // count → SUM

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 1);

  auto keys = result->childAt(0)->asFlatVector<int64_t>();
  auto amounts = result->childAt(2)->asFlatVector<int64_t>();
  auto counts = result->childAt(3)->asFlatVector<int64_t>();

  EXPECT_EQ(keys->valueAt(0), 1);
  EXPECT_EQ(amounts->valueAt(0), 300);  // 200 + 100
  EXPECT_EQ(counts->valueAt(0), 4);     // 3 + 1
}

// =============================================================================
// AGGREGATION: MAX and MIN
// =============================================================================

TEST_F(AggregationMergeReaderTest, MaxMinAggregation) {
  auto type = makeSumCountSchema();
  // amount at index 2 → MAX, count at index 3 → MIN

  auto b0 = makeBatch(type, {1, 2}, {1, 1}, {50, 10}, {100, 200});
  auto b1 = makeBatch(type, {1, 2}, {2, 2}, {80, 5}, {30, 300});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::MAX;
  agg_specs[3] = AggFunction::MIN;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 2);

  auto amounts = result->childAt(2)->asFlatVector<int64_t>();
  auto counts = result->childAt(3)->asFlatVector<int64_t>();

  // key=1: MAX(80, 50)=80, MIN(30, 100)=30
  EXPECT_EQ(amounts->valueAt(0), 80);
  EXPECT_EQ(counts->valueAt(0), 30);
  // key=2: MAX(5, 10)=10, MIN(300, 200)=200
  EXPECT_EQ(amounts->valueAt(1), 10);
  EXPECT_EQ(counts->valueAt(1), 200);
}

// =============================================================================
// Paimon SDK has no COUNT field aggregator; do not invent an accumulator.
// =============================================================================

TEST_F(AggregationMergeReaderTest, RejectsCountAsAnUnsupportedSdkFieldAggregator) {
  EXPECT_THROW(parseAggFunction("COUNT"), std::invalid_argument);
  EXPECT_THROW(parseAggFunction("count"), std::invalid_argument);
}

// =============================================================================
// AGGREGATION: BOOL_AND and BOOL_OR
// =============================================================================

TEST_F(AggregationMergeReaderTest, BoolAndAggregation) {
  auto type = makeBoolSchema();
  // flag at index 2 → BOOL_AND

  auto b0 = makeBoolBatch(type, {1}, {1}, {true});
  auto b1 = makeBoolBatch(type, {1}, {2}, {true});
  auto b2 = makeBoolBatch(type, {1}, {3}, {false});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b2}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::BOOL_AND;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 1);

  auto flags = result->childAt(2)->asFlatVector<bool>();
  // BOOL_AND(false, true, true) = false
  EXPECT_EQ(flags->valueAt(0), false);
}

TEST_F(AggregationMergeReaderTest, BoolOrAggregation) {
  auto type = makeBoolSchema();

  auto b0 = makeBoolBatch(type, {1}, {1}, {false});
  auto b1 = makeBoolBatch(type, {1}, {2}, {false});
  auto b2 = makeBoolBatch(type, {1}, {3}, {true});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b2}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::BOOL_OR;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 1);

  auto flags = result->childAt(2)->asFlatVector<bool>();
  // BOOL_OR(true, false, false) = true
  EXPECT_EQ(flags->valueAt(0), true);
}

// =============================================================================
// AGGREGATION: LISTAGG — concatenates strings with comma separator
// =============================================================================

TEST_F(AggregationMergeReaderTest, ListaggAggregation) {
  auto type = makeStringSchema();

  auto b0 = makeStringBatch(type, {1}, {1}, {"alice"});
  auto b1 = makeStringBatch(type, {1}, {2}, {"bob"});
  auto b2 = makeStringBatch(type, {1}, {3}, {"charlie"});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b2}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::LISTAGG;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 1);

  auto names = result->childAt(2)->asFlatVector<StringView>();
  // SDK AggregateMergeFunction applies ascending persisted sequence numbers;
  // FieldListaggAgg appends each input after the preceding accumulator.
  // The matching real SDK fixture asserts the same chronological result.
  EXPECT_EQ(names->valueAt(0).str(), "alice,bob,charlie");
}

TEST_F(AggregationMergeReaderTest, ListaggSkipsEmptyInputsLikeTheSdkAccumulator) {
  auto type = makeStringSchema();
  auto batch = makeStringBatch(type, {1, 1, 1, 1, 1}, {1, 2, 3, 4, 5}, {"", "alice", "", "bob", "charlie"});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::LISTAGG}}, MergeDeletePolicy{});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 1);
  EXPECT_EQ(result->childAt(2)->asFlatVector<StringView>()->valueAt(0).str(), "alice,bob,charlie");
}

TEST_F(AggregationMergeReaderTest, ListaggTextScratchIsOwnedAndReleasedByLeafPool) {
  const auto baseline = pool_->usedBytes();
  pangrova::velox::OperatorMemoryResource owner(pool_.get());
  ListaggAccumulator text(owner);
  for (int i = 0; i < 4096; ++i) text.add("ordinary-frame-telemetry");
  ASSERT_TRUE(text.value());
  EXPECT_EQ(text.value()->size(), 4096 * std::string_view("ordinary-frame-telemetry").size() + 4095);
  EXPECT_GT(pool_->usedBytes(), baseline);
  text.release();
  EXPECT_FALSE(text.value());
  EXPECT_EQ(pool_->usedBytes(), baseline);
}

TEST_F(AggregationMergeReaderTest, ListaggLongHistoryAndRawDeleteResetKeepOrderedText) {
  auto type = ROW({"key", "seq", "text", "_VALUE_KIND"},
      {BIGINT(), BIGINT(), VARCHAR(), TINYINT()});
  constexpr int64_t versions = 4096;
  std::vector<int64_t> keys, seqs;
  std::vector<int8_t> kinds;
  std::vector<std::string> texts;
  std::string expected;
  for (int64_t seq = 1; seq <= versions; ++seq) {
    keys.push_back(1);
    seqs.push_back(seq);
    const bool reset = seq == 2048;
    kinds.push_back(reset ? 3 : 0);
    auto text = seq % 7 == 0 ? " " : "frame-" + std::to_string(seq);
    texts.push_back(text);
    if (reset) {
      expected = text;
    } else if (text != " ") {
      if (!expected.empty()) expected += ",";
      expected += text;
    }
  }
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, versions, std::vector<VectorPtr>{
      makeFlatVector<int64_t>(keys), makeFlatVector<int64_t>(seqs),
      makeStringFlatVector(texts), makeFlatVector<int8_t>(kinds)});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::LISTAGG}}, MergeDeletePolicy{false, true});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 1);
  EXPECT_EQ(result->childAt(2)->asFlatVector<StringView>()->valueAt(0).str(), expected);
  EXPECT_EQ(merger.getStats().input_rows, versions);
}

TEST_F(AggregationMergeReaderTest, ListaggFirstBlankAndUnicodeWhitespaceMatchSdk) {
  auto type = makeStringSchema();
  auto batch = makeStringBatch(type, {1, 2, 2, 2, 2, 3}, {1, 1, 2, 3, 4, 1},
      {" \xE3\x80\x80\t", "alice", "\xE2\x80\x83", " ", "bob", "\xC2\xA0"});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::LISTAGG}}, MergeDeletePolicy{});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 3);
  auto* values = result->childAt(2)->asFlatVector<StringView>();
  EXPECT_TRUE(values->isNullAt(0));
  EXPECT_EQ(values->valueAt(1).str(), "alice,bob");
  EXPECT_EQ(values->valueAt(2).str(), "\xC2\xA0");
}

// =============================================================================
// AGGREGATION: LAST_VALUE — keeps the latest value (from winner)
// =============================================================================

TEST_F(AggregationMergeReaderTest, LastValueDefaultForNonAggColumn) {
  auto type = makeSumCountSchema();
  // amount at index 2 → SUM, count at index 3 → no spec (defaults to LAST_VALUE)

  auto b0 = makeBatch(type, {1}, {1}, {100}, {10});
  auto b1 = makeBatch(type, {1}, {5}, {200}, {50});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::SUM;
  // index 3 has no spec → defaults to LAST_VALUE

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 1);

  auto amounts = result->childAt(2)->asFlatVector<int64_t>();
  auto counts = result->childAt(3)->asFlatVector<int64_t>();

  EXPECT_EQ(amounts->valueAt(0), 300);  // SUM: 200 + 100
  // LAST_VALUE: winner is seq=5 (val=50), older rows do NOT overwrite.
  EXPECT_EQ(counts->valueAt(0), 50);
}

// =============================================================================
// AGGREGATION: LAST_NON_NULL_VALUE — keeps latest non-null
// =============================================================================

TEST_F(AggregationMergeReaderTest, LastNonNullValueAggregation) {
  auto type = makeSimpleSchema();

  // Reader 0 (oldest): key=1 seq=1 value=100
  auto b0 = makeSimpleBatch(type, {1}, {1}, {100});
  // Reader 1 (middle): key=1 seq=3 value=null
  auto b1 = makeNullableSimpleBatch(type, {1}, {3}, {0}, {true});
  // Reader 2 (newest): key=1 seq=5 value=null
  auto b2 = makeNullableSimpleBatch(type, {1}, {5}, {0}, {true});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b2}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::LAST_NON_NULL_VALUE;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 1);

  auto vals = result->childAt(2)->asFlatVector<int64_t>();
  // Winner seq=5 is null, seq=3 is null, seq=1 is 100 → keeps 100
  EXPECT_FALSE(vals->isNullAt(0));
  EXPECT_EQ(vals->valueAt(0), 100);
}

// =============================================================================
// AGGREGATION: SUM with DOUBLE type
// =============================================================================

TEST_F(AggregationMergeReaderTest, FloatingExtremaUsePaimonSdkOrderAndExactSelectedBits) {
  auto type = ROW({"key", "seq", "fmin", "fmax", "dmin", "dmax"},
      {BIGINT(), BIGINT(), REAL(), REAL(), DOUBLE(), DOUBLE()});
  const auto nanF = std::bit_cast<float>(uint32_t{0x7fc00000});
  const auto nextNanF = std::bit_cast<float>(uint32_t{0x7fc00003});
  const auto nanD = std::bit_cast<double>(uint64_t{0x7ff8000000000000});
  const auto nextNanD = std::bit_cast<double>(uint64_t{0x7ff8000000000003});
  const auto infF = std::numeric_limits<float>::infinity();
  const auto infD = std::numeric_limits<double>::infinity();
  const std::vector<float> f{-0.0F, 0.0F, 0.0F, -0.0F, 12.0F, nanF,
      nanF, 12.0F, nanF, nextNanF, -infF, infF};
  const std::vector<double> d{-0.0, 0.0, 0.0, -0.0, 12.0, nanD,
      nanD, 12.0, nanD, nextNanD, -infD, infD};
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, 12, std::vector<VectorPtr>{
      makeFlatVector<int64_t>({1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6}),
      makeFlatVector<int64_t>({1, 2, 1, 2, 1, 2, 1, 2, 1, 2, 1, 2}),
      makeFlatVector<float>(f), makeFlatVector<float>(f),
      makeFlatVector<double>(d), makeFlatVector<double>(d)});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::MIN}, {3, AggFunction::MAX},
      {4, AggFunction::MIN}, {5, AggFunction::MAX}}, MergeDeletePolicy{});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 6);
  const std::vector<float> fmin{-0.0F, -0.0F, 12.0F, 12.0F, nextNanF, -infF};
  const std::vector<float> fmax{0.0F, 0.0F, nanF, nanF, nanF, infF};
  const std::vector<double> dmin{-0.0, -0.0, 12.0, 12.0, nextNanD, -infD};
  const std::vector<double> dmax{0.0, 0.0, nanD, nanD, nanD, infD};
  for (vector_size_t row = 0; row < result->size(); ++row) {
    EXPECT_EQ(std::bit_cast<uint32_t>(result->childAt(2)->asFlatVector<float>()->valueAt(row)),
        std::bit_cast<uint32_t>(fmin[row]));
    EXPECT_EQ(std::bit_cast<uint32_t>(result->childAt(3)->asFlatVector<float>()->valueAt(row)),
        std::bit_cast<uint32_t>(fmax[row]));
    EXPECT_EQ(std::bit_cast<uint64_t>(result->childAt(4)->asFlatVector<double>()->valueAt(row)),
        std::bit_cast<uint64_t>(dmin[row]));
    EXPECT_EQ(std::bit_cast<uint64_t>(result->childAt(5)->asFlatVector<double>()->valueAt(row)),
        std::bit_cast<uint64_t>(dmax[row]));
  }
}

TEST_F(AggregationMergeReaderTest, SumDoubleAggregation) {
  auto type = makeDoubleSchema();

  auto b0 = makeDoubleBatch(type, {1}, {1}, {1.5});
  auto b1 = makeDoubleBatch(type, {1}, {2}, {2.5});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::SUM;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 1);

  auto vals = result->childAt(2)->asFlatVector<double>();
  EXPECT_DOUBLE_EQ(vals->valueAt(0), 4.0);  // 2.5 + 1.5
}

// =============================================================================
// AGGREGATION: multiple keys with different agg functions
// =============================================================================

TEST_F(AggregationMergeReaderTest, MultipleKeysWithAggregation) {
  auto type = makeSumCountSchema();

  // Reader 0: key=1 amount=10 count=1, key=2 amount=20 count=2
  auto b0 = makeBatch(type, {1, 2}, {1, 1}, {10, 20}, {1, 2});
  // Reader 1: key=1 amount=30 count=3, key=3 amount=50 count=5
  auto b1 = makeBatch(type, {1, 3}, {2, 1}, {30, 50}, {3, 5});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::SUM;
  agg_specs[3] = AggFunction::MAX;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 3);

  auto keys = result->childAt(0)->asFlatVector<int64_t>();
  auto amounts = result->childAt(2)->asFlatVector<int64_t>();
  auto counts = result->childAt(3)->asFlatVector<int64_t>();

  // key=1: SUM(30, 10)=40, MAX(3, 1)=3
  EXPECT_EQ(keys->valueAt(0), 1);
  EXPECT_EQ(amounts->valueAt(0), 40);
  EXPECT_EQ(counts->valueAt(0), 3);

  // key=2: only one version → amount=20, count=2
  EXPECT_EQ(keys->valueAt(1), 2);
  EXPECT_EQ(amounts->valueAt(1), 20);
  EXPECT_EQ(counts->valueAt(1), 2);

  // key=3: only one version → amount=50, count=5
  EXPECT_EQ(keys->valueAt(2), 3);
  EXPECT_EQ(amounts->valueAt(2), 50);
  EXPECT_EQ(counts->valueAt(2), 5);
}

// =============================================================================
// AGGREGATION: SUM with null values — null contributes nothing
// =============================================================================

TEST_F(AggregationMergeReaderTest, SumWithNullValues) {
  auto type = makeSimpleSchema();

  auto b0 = makeNullableSimpleBatch(type, {1}, {1}, {0}, {true});  // null
  auto b1 = makeSimpleBatch(type, {1}, {2}, {100});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::SUM;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 1);

  auto vals = result->childAt(2)->asFlatVector<int64_t>();
  // SUM(100, null) = 100
  EXPECT_FALSE(vals->isNullAt(0));
  EXPECT_EQ(vals->valueAt(0), 100);
}

// =============================================================================
// AGGREGATION: empty readers
// =============================================================================

TEST_F(AggregationMergeReaderTest, EmptyReaders) {
  auto type = makeSimpleSchema();
  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::SUM;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  merger.initialize(std::move(readers));
  EXPECT_FALSE(merger.hasNext());
  auto result = merger.next(100, pool_.get());
  EXPECT_EQ(result, nullptr);
}

// =============================================================================
// AGGREGATION: stats tracking
// =============================================================================

TEST_F(AggregationMergeReaderTest, StatsTracking) {
  auto type = makeSimpleSchema();

  auto b0 = makeSimpleBatch(type, {1, 2}, {1, 1}, {10, 20});
  auto b1 = makeSimpleBatch(type, {1}, {2}, {30});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::SUM;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));
  drainAll(merger);

  auto stats = merger.getStats();
  EXPECT_EQ(stats.input_rows, 3);
  EXPECT_EQ(stats.output_rows, 2);
  EXPECT_EQ(stats.merged_rows, 1);
}

// =============================================================================
// AGGREGATION: close is idempotent
// =============================================================================

TEST_F(AggregationMergeReaderTest, CloseIsIdempotent) {
  auto type = makeSimpleSchema();
  std::unordered_map<column_index_t, AggFunction> agg_specs;
  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  merger.initialize(std::move(readers));

  merger.close();
  merger.close();
  merger.close();
}

// =============================================================================
// AGGREGATION: constructor rejects empty key indices
// =============================================================================

TEST_F(AggregationMergeReaderTest, RejectsEmptyKeyIndices) {
  auto type = makeSimpleSchema();
  std::unordered_map<column_index_t, AggFunction> agg_specs;
  EXPECT_THROW(
      AggregationMergeReader({}, 1, type, agg_specs, MergeDeletePolicy{}),
      std::invalid_argument);
}

// =============================================================================
// AGGREGATION: output preserves primary key sort order
// =============================================================================

TEST_F(AggregationMergeReaderTest, OutputIsSortedByPrimaryKey) {
  auto type = makeSimpleSchema();

  auto b0 = makeSimpleBatch(type, {2, 4}, {1, 1}, {20, 40});
  auto b1 = makeSimpleBatch(type, {1, 3}, {1, 1}, {10, 30});

  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b0}));
  readers.push_back(std::make_unique<TestRowReaderWrapper>(
      std::vector<RowVectorPtr>{b1}));

  std::unordered_map<column_index_t, AggFunction> agg_specs;
  agg_specs[2] = AggFunction::SUM;

  AggregationMergeReader merger({0}, 1, type, agg_specs, MergeDeletePolicy{});
  merger.initialize(std::move(readers));

  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->size(), 4);

  auto keys = result->childAt(0)->asFlatVector<int64_t>();
  EXPECT_EQ(keys->valueAt(0), 1);
  EXPECT_EQ(keys->valueAt(1), 2);
  EXPECT_EQ(keys->valueAt(2), 3);
  EXPECT_EQ(keys->valueAt(3), 4);
}

TEST_F(AggregationMergeReaderTest, PersistedSumRetractionAndDeleteResetAreChronological) {
  auto type = ROW({"key", "seq", "value", "_VALUE_KIND"}, {BIGINT(), BIGINT(), BIGINT(), TINYINT()});
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, 5, std::vector<VectorPtr>{
      makeFlatVector<int64_t>({1, 1, 2, 2, 2}), makeFlatVector<int64_t>({1, 2, 1, 2, 3}),
      makeFlatVector<int64_t>({10, 3, 100, 0, 7}), makeFlatVector<int8_t>({0, 1, 0, 3, 0})});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::SUM}}, MergeDeletePolicy{false, true});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 2);
  EXPECT_EQ(result->childAt(2)->asFlatVector<int64_t>()->valueAt(0), 7);
  EXPECT_EQ(result->childAt(2)->asFlatVector<int64_t>()->valueAt(1), 7);
}

TEST_F(AggregationMergeReaderTest, FloatingSumFirstRetractionUsesExactSdkNegation) {
  auto type = ROW({"key", "seq", "float_sum", "double_sum", "_VALUE_KIND"},
      {BIGINT(), BIGINT(), REAL(), DOUBLE(), TINYINT()});
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, 7, std::vector<VectorPtr>{
      makeFlatVector<int64_t>({1, 2, 3, 3, 4, 4, 5}),
      makeFlatVector<int64_t>({1, 1, 1, 2, 1, 2, 1}),
      makeFlatVectorNullable<float>({0.0F, -0.0F, 0.0F, 0.0F, 0.0F, 0.0F, 12.5F},
          {false, false, false, false, true, false, false}),
      makeFlatVectorNullable<double>({0.0, -0.0, 0.0, 0.0, 0.0, 0.0, 12.5},
          {false, false, false, false, true, false, false}),
      makeFlatVector<int8_t>({1, 1, 0, 1, 1, 1, 1})});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type,
      {{2, AggFunction::SUM}, {3, AggFunction::SUM}}, MergeDeletePolicy{false, true});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 5);
  // Paimon 2.1.1 uses unary negation only while the accumulator is NULL.
  // Its existing +0 - +0 stays positive zero, across both floating widths.
  const std::vector<float> expectedF{-0.0F, 0.0F, 0.0F, -0.0F, -12.5F};
  const std::vector<double> expectedD{-0.0, 0.0, 0.0, -0.0, -12.5};
  for (vector_size_t row = 0; row < result->size(); ++row) {
    EXPECT_EQ(result->childAt(0)->asFlatVector<int64_t>()->valueAt(row), row + 1);
    EXPECT_EQ(std::bit_cast<uint32_t>(result->childAt(2)->asFlatVector<float>()->valueAt(row)),
        std::bit_cast<uint32_t>(expectedF[row]));
    EXPECT_EQ(std::bit_cast<uint64_t>(result->childAt(3)->asFlatVector<double>()->valueAt(row)),
        std::bit_cast<uint64_t>(expectedD[row]));
  }
}

TEST_F(AggregationMergeReaderTest, FirstValueStatesSurviveRawDeleteResetAndResetPerKey) {
  auto type = ROW({"key", "seq", "a", "b", "_VALUE_KIND"},
      {BIGINT(), BIGINT(), BIGINT(), BIGINT(), TINYINT()});
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, 13, std::vector<VectorPtr>{
      makeFlatVector<int64_t>({1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5}),
      makeFlatVector<int64_t>({1, 2, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2}),
      makeFlatVectorNullable<int64_t>({91, 30, 91, 0, 31, 10, 91, 30, 91, 92, 30, 0, 31},
          {false, false, false, true, false, false, false, false, false, false, false, true, false}),
      makeFlatVectorNullable<int64_t>({191, 130, 191, 130, 131, 110, 0, 130, 191, 192, 130, 0, 131},
          {false, false, false, false, false, false, true, false, false, false, false, true, false}),
      makeFlatVector<int8_t>({3, 0, 3, 0, 0, 0, 3, 0, 3, 3, 0, 0, 0})});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type,
      {{2, AggFunction::FIRST_VALUE}, {3, AggFunction::FIRST_NON_NULL_VALUE}},
      MergeDeletePolicy{false, true});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 5);
  auto* first = result->childAt(2)->asFlatVector<int64_t>();
  auto* nonNull = result->childAt(3)->asFlatVector<int64_t>();
  EXPECT_EQ(first->valueAt(0), 30);
  EXPECT_TRUE(first->isNullAt(1));
  EXPECT_EQ(first->valueAt(2), 91);
  EXPECT_EQ(first->valueAt(3), 30);
  EXPECT_TRUE(first->isNullAt(4));
  EXPECT_EQ(nonNull->valueAt(0), 130);
  EXPECT_EQ(nonNull->valueAt(1), 130);
  EXPECT_TRUE(nonNull->isNullAt(2));
  EXPECT_EQ(nonNull->valueAt(3), 130);
  EXPECT_EQ(nonNull->valueAt(4), 131);
  EXPECT_EQ(merger.getStats().input_rows, 13);
  EXPECT_EQ(merger.getStats().merged_rows, 8);
}

TEST_F(AggregationMergeReaderTest, DefaultLastNonNullAndDictionarySumUseEveryVersion) {
  auto type = makeSumCountSchema();
  auto batch = makeBatch(type, {1, 1, 1}, {1, 2, 3}, {5, 6, 7}, {10, 20, 30});
  batch->childAt(3)->setNull(2, true);
  auto indices = AlignedBuffer::allocate<vector_size_t>(3, pool_.get());
  for (vector_size_t row = 0; row < 3; ++row) indices->asMutable<vector_size_t>()[row] = row;
  batch->childAt(2) = BaseVector::wrapInDictionary(nullptr, indices, 3, batch->childAt(2));
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::SUM}}, MergeDeletePolicy{});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 1);
  EXPECT_EQ(result->childAt(2)->asFlatVector<int64_t>()->valueAt(0), 18);
  EXPECT_EQ(result->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 20);
}

TEST_F(AggregationMergeReaderTest, MergeMapOverridesKeysAndRetractsExactKeys) {
  auto type = ROW({"key", "seq", "value", "_VALUE_KIND"},
      {BIGINT(), BIGINT(), MAP(BIGINT(), BIGINT()), TINYINT()});
  auto offsets = AlignedBuffer::allocate<vector_size_t>(3, pool_.get());
  auto sizes = AlignedBuffer::allocate<vector_size_t>(3, pool_.get());
  for (vector_size_t row = 0; row < 3; ++row) {
    offsets->asMutable<vector_size_t>()[row] = row * 2;
    sizes->asMutable<vector_size_t>()[row] = 2;
  }
  auto values = std::make_shared<MapVector>(pool_.get(), type->childAt(2), nullptr, 3, offsets, sizes,
      makeFlatVector<int64_t>({1, 2, 2, 3, 1, 3}), makeFlatVector<int64_t>({10, 20, 200, 30, 0, 0}));
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, 3, std::vector<VectorPtr>{
      makeFlatVector<int64_t>({1, 1, 1}), makeFlatVector<int64_t>({1, 2, 3}), values,
      makeFlatVector<int8_t>({0, 0, 1})});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::MERGE_MAP}}, MergeDeletePolicy{});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  auto* map = result->childAt(2)->as<MapVector>();
  ASSERT_EQ(map->sizeAt(0), 1);
  EXPECT_EQ(map->mapKeys()->asFlatVector<int64_t>()->valueAt(map->offsetAt(0)), 2);
  EXPECT_EQ(map->mapValues()->asFlatVector<int64_t>()->valueAt(map->offsetAt(0)), 200);
}

TEST_F(AggregationMergeReaderTest, OrderedMapStatePreservesNullResetAndExactKeyRetraction) {
  auto type = ROW({"key", "seq", "value", "_VALUE_KIND"},
      {BIGINT(), BIGINT(), MAP(BIGINT(), BIGINT()), TINYINT()});
  auto offsets = AlignedBuffer::allocate<vector_size_t>(8, pool_.get());
  auto sizes = AlignedBuffer::allocate<vector_size_t>(8, pool_.get());
  const std::vector<vector_size_t> sourceOffsets{0, 1, 1, 3, 3, 3, 5, 7};
  const std::vector<vector_size_t> sourceSizes{1, 0, 2, 0, 0, 2, 2, 1};
  for (vector_size_t row = 0; row < 8; ++row) {
    offsets->asMutable<vector_size_t>()[row] = sourceOffsets[row];
    sizes->asMutable<vector_size_t>()[row] = sourceSizes[row];
  }
  auto values = std::make_shared<MapVector>(pool_.get(), type->childAt(2), nullptr, 8, offsets, sizes,
      makeFlatVector<int64_t>({1, 1, 2, 2, 3, 2, 4, 3}),
      makeFlatVectorNullable<int64_t>({42, 10, 0, 20, 0, 0, 40, 999},
          {false, false, true, false, true, true, false, false}));
  values->setNull(1, true);
  values->setNull(3, true);
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, 8, std::vector<VectorPtr>{
      makeFlatVector<int64_t>({1, 1, 2, 2, 3, 3, 3, 3}),
      makeFlatVector<int64_t>({1, 2, 1, 2, 1, 2, 3, 4}), values,
      makeFlatVector<int8_t>({1, 0, 3, 0, 0, 0, 0, 1})});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type,
      {{2, AggFunction::MERGE_MAP}}, MergeDeletePolicy{false, true});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 3);
  auto* output = result->childAt(2)->as<MapVector>();
  EXPECT_TRUE(output->isNullAt(0));
  ASSERT_EQ(output->sizeAt(1), 2);
  ASSERT_EQ(output->sizeAt(2), 2);
  auto* keys = output->mapKeys()->asFlatVector<int64_t>();
  auto* actual = output->mapValues()->asFlatVector<int64_t>();
  const auto reset = output->offsetAt(1);
  EXPECT_EQ(keys->valueAt(reset), 1);
  EXPECT_EQ(actual->valueAt(reset), 10);
  EXPECT_EQ(keys->valueAt(reset + 1), 2);
  EXPECT_TRUE(actual->isNullAt(reset + 1));
  const auto updated = output->offsetAt(2);
  EXPECT_EQ(keys->valueAt(updated), 2);
  EXPECT_TRUE(actual->isNullAt(updated));
  EXPECT_EQ(keys->valueAt(updated + 1), 4);
  EXPECT_EQ(actual->valueAt(updated + 1), 40);
  EXPECT_EQ(merger.getStats().input_rows, 8);
  EXPECT_EQ(merger.getStats().output_rows, 3);
}

TEST_F(AggregationMergeReaderTest, OrderedMapScratchIsOwnedAndReleasedByLeafPool) {
  const auto baseline = pool_->usedBytes();
  pangrova::velox::OperatorMemoryResource owner(pool_.get());
  OrderedMapAccumulator<int64_t> map(owner);
  const MergeCheckpoint checkpoint = [] {};
  const auto get = [](size_t i) {
    return std::pair{static_cast<int64_t>(i), static_cast<int64_t>(i * 2)};
  };
  map.resetRaw(true, 4096, get, checkpoint);
  ASSERT_TRUE(map.present());
  ASSERT_EQ(map.entries().size(), 4096);
  EXPECT_EQ(map.entries()[4095].second, 8190);
  EXPECT_GT(pool_->usedBytes(), baseline);
  map.release();
  EXPECT_FALSE(map.present());
  EXPECT_EQ(pool_->usedBytes(), baseline);
}

TEST_F(AggregationMergeReaderTest, OrderedArrayStatePreservesRawResetNullAndInitialRetract) {
  auto elementType = ROW({"value"}, {BIGINT()});
  auto type = ROW({"key", "seq", "collected", "nested", "_VALUE_KIND"},
      {BIGINT(), BIGINT(), ARRAY(BIGINT()), ARRAY(elementType), TINYINT()});
  auto offsets = AlignedBuffer::allocate<vector_size_t>(8, pool_.get());
  auto sizes = AlignedBuffer::allocate<vector_size_t>(8, pool_.get());
  const std::vector<vector_size_t> sourceOffsets{0, 4, 6, 9, 11, 11, 11, 12};
  const std::vector<vector_size_t> sourceSizes{4, 2, 3, 2, 0, 0, 1, 2};
  for (vector_size_t row = 0; row < 8; ++row) {
    offsets->asMutable<vector_size_t>()[row] = sourceOffsets[row];
    sizes->asMutable<vector_size_t>()[row] = sourceSizes[row];
  }
  const std::vector<int64_t> values{1, 0, 1, 2, 1, 0, 0, 3, 1, 4, 0, 9, 8, 0};
  const std::vector<bool> nulls{false, true, false, false, false, true, true, false,
      false, false, true, false, false, true};
  auto collected = std::make_shared<ArrayVector>(pool_.get(), type->childAt(2), nullptr, 8,
      offsets, sizes, makeFlatVectorNullable<int64_t>(values, nulls));
  auto nestedRows = std::make_shared<RowVector>(pool_.get(), elementType, nullptr, values.size(),
      std::vector<VectorPtr>{makeFlatVector<int64_t>(values)});
  for (vector_size_t row = 0; row < static_cast<vector_size_t>(values.size()); ++row) {
    if (nulls[row]) nestedRows->setNull(row, true);
  }
  auto nested = std::make_shared<ArrayVector>(pool_.get(), type->childAt(3), nullptr, 8,
      offsets, sizes, nestedRows);
  collected->setNull(4, true);
  nested->setNull(4, true);
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, 8, std::vector<VectorPtr>{
      makeFlatVector<int64_t>({1, 1, 1, 1, 1, 1, 2, 2}),
      makeFlatVector<int64_t>({1, 2, 3, 4, 5, 6, 1, 2}), collected, nested,
      makeFlatVector<int8_t>({0, 1, 0, 3, 0, 0, 1, 0})});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type,
      {{2, AggFunction::COLLECT}, {3, AggFunction::NESTED_UPDATE}}, MergeDeletePolicy{false, true});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 2);
  auto* outputCollect = result->childAt(2)->as<ArrayVector>();
  auto* outputNested = result->childAt(3)->as<ArrayVector>();
  for (vector_size_t row = 0; row < 2; ++row) {
    ASSERT_EQ(outputCollect->sizeAt(row), 2);
    const auto start = outputCollect->offsetAt(row);
    EXPECT_EQ(outputCollect->elements()->asFlatVector<int64_t>()->valueAt(start), row == 0 ? 4 : 8);
    EXPECT_TRUE(outputCollect->elements()->isNullAt(start + 1));
    ASSERT_EQ(outputNested->sizeAt(row), 1);
    const auto nestedStart = outputNested->offsetAt(row);
    auto* rows = outputNested->elements()->as<RowVector>();
    EXPECT_FALSE(rows->isNullAt(nestedStart));
    EXPECT_EQ(rows->childAt(0)->asFlatVector<int64_t>()->valueAt(nestedStart), row == 0 ? 4 : 8);
  }
  EXPECT_EQ(merger.getStats().input_rows, 8);
  EXPECT_EQ(merger.getStats().output_rows, 2);
}

TEST_F(AggregationMergeReaderTest, NestedUpdateFirstArrayFiltersNullRowsLikeSdk) {
  auto elementType = ROW({"value"}, {BIGINT()});
  auto type = ROW({"key", "seq", "value"}, {BIGINT(), BIGINT(), ARRAY(elementType)});
  auto offsets = AlignedBuffer::allocate<vector_size_t>(1, pool_.get());
  auto sizes = AlignedBuffer::allocate<vector_size_t>(1, pool_.get());
  offsets->asMutable<vector_size_t>()[0] = 0;
  sizes->asMutable<vector_size_t>()[0] = 3;
  auto elements = std::make_shared<RowVector>(pool_.get(), elementType, nullptr, 3,
      std::vector<VectorPtr>{makeFlatVector<int64_t>({10, 0, 20})});
  elements->setNull(1, true);
  auto values = std::make_shared<ArrayVector>(pool_.get(), type->childAt(2), nullptr, 1,
      offsets, sizes, elements);
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, 1, std::vector<VectorPtr>{
      makeFlatVector<int64_t>({1}), makeFlatVector<int64_t>({1}), values});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::NESTED_UPDATE}}, MergeDeletePolicy{});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->size(), 1);
  auto* array = result->childAt(2)->as<ArrayVector>();
  ASSERT_EQ(array->sizeAt(0), 2);
  auto* rows = array->elements()->as<RowVector>();
  auto* data = rows->childAt(0)->asFlatVector<int64_t>();
  EXPECT_FALSE(rows->isNullAt(array->offsetAt(0)));
  EXPECT_FALSE(rows->isNullAt(array->offsetAt(0) + 1));
  EXPECT_EQ(data->valueAt(array->offsetAt(0)), 10);
  EXPECT_EQ(data->valueAt(array->offsetAt(0) + 1), 20);
}

TEST_F(AggregationMergeReaderTest, CollectAndMergeMapPreserveSignedZeroLikeTheSdk) {
  const auto exercise = [&]<typename T>() {
    auto scalar = CppToType<T>::create();
    auto type = ROW({"key", "seq", "a", "m", "_VALUE_KIND"},
        {BIGINT(), BIGINT(), ARRAY(scalar), MAP(scalar, BIGINT()), TINYINT()});
    const auto offsets = [&](const std::vector<vector_size_t>& values) {
      auto buffer = AlignedBuffer::allocate<vector_size_t>(values.size(), pool_.get());
      std::copy(values.begin(), values.end(), buffer->asMutable<vector_size_t>());
      return buffer;
    };
    const auto encoded = [&](const std::vector<T>& data) {
      auto flat = makeFlatVector<T>(data);
      auto indices = AlignedBuffer::allocate<vector_size_t>(data.size(), pool_.get());
      for (vector_size_t row = 0; row < flat->size(); ++row) {
        indices->template asMutable<vector_size_t>()[row] = row;
      }
      return BaseVector::wrapInDictionary(nullptr, indices, flat->size(), flat);
    };
    const T minusZero = static_cast<T>(-0.0);
    const auto version = [&](int64_t sequence, int8_t kind, const std::vector<T>& a,
        const std::vector<T>& keys, const std::vector<int64_t>& values) {
      auto array = std::make_shared<ArrayVector>(pool_.get(), type->childAt(2), nullptr, 1,
          offsets({0}), offsets({static_cast<vector_size_t>(a.size())}), encoded(a));
      auto map = std::make_shared<MapVector>(pool_.get(), type->childAt(3), nullptr, 1,
          offsets({0}), offsets({static_cast<vector_size_t>(keys.size())}), encoded(keys),
          makeFlatVector<int64_t>(values));
      return std::make_shared<RowVector>(pool_.get(), type, nullptr, 1, std::vector<VectorPtr>{
          makeFlatVector<int64_t>({1}), makeFlatVector<int64_t>({sequence}), array, map,
          makeFlatVector<int8_t>({kind})});
    };
    std::vector<std::unique_ptr<RowReaderWrapper>> readers;
    readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{
        version(0, 0, {minusZero, T{0}, T{1}, T{0}}, {minusZero, T{0}, T{1}}, {10, 20, 30})}));
    readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{
        version(1, 1, {T{0}}, {T{0}}, {20})}));
    readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{
        version(2, 0, {T{2}}, {T{0}, T{2}}, {21, 40})}));
    AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::COLLECT}, {3, AggFunction::MERGE_MAP}},
        MergeDeletePolicy{false, true});
    merger.initialize(std::move(readers));
    auto result = drainAll(merger);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->size(), 1);
    auto* outArray = result->childAt(2)->as<ArrayVector>();
    ASSERT_EQ(outArray->sizeAt(0), 4);
    const auto start = outArray->offsetAt(0);
    auto* elements = outArray->elements()->asFlatVector<T>();
    EXPECT_EQ(elements->valueAt(start), T{0});
    EXPECT_TRUE(std::signbit(elements->valueAt(start)));
    EXPECT_EQ(elements->valueAt(start + 1), T{1});
    EXPECT_EQ(elements->valueAt(start + 2), T{0});
    EXPECT_FALSE(std::signbit(elements->valueAt(start + 2)));
    EXPECT_EQ(elements->valueAt(start + 3), T{2});

    auto* outMap = result->childAt(3)->as<MapVector>();
    ASSERT_EQ(outMap->sizeAt(0), 4);
    auto* keys = outMap->mapKeys()->asFlatVector<T>();
    auto* values = outMap->mapValues()->asFlatVector<int64_t>();
    std::vector<int64_t> observed(4, -1);
    for (auto index = outMap->offsetAt(0); index < outMap->offsetAt(0) + 4; ++index) {
      auto key = keys->valueAt(index);
      ASSERT_TRUE(key == T{0} || key == T{1} || key == T{2});
      const size_t position = key == T{0} ? (std::signbit(key) ? 0 : 1) : (key == T{1} ? 2 : 3);
      ASSERT_EQ(observed[position], -1);
      observed[position] = values->valueAt(index);
    }
    EXPECT_EQ(observed, (std::vector<int64_t>{10, 21, 30, 40}));
  };
  exercise.template operator()<float>();
  exercise.template operator()<double>();
}

TEST_F(AggregationMergeReaderTest, RowCollectAndUnkeyedNestedUpdateRefineSdkFloatingIdentity) {
  const auto exercise = [&]<typename T>(bool deep) {
    auto sampleType = ROW({"sample", "channel"}, {CppToType<T>::create(), BIGINT()});
    auto elementType = deep ? ROW({"label", "detail"}, {BIGINT(), sampleType}) : sampleType;
    auto type = ROW({"key", "seq", "a", "b", "_VALUE_KIND"},
        {BIGINT(), BIGINT(), ARRAY(elementType), ARRAY(elementType), TINYINT()});
    const auto offsets = [&](vector_size_t value) {
      auto buffer = AlignedBuffer::allocate<vector_size_t>(1, pool_.get());
      buffer->asMutable<vector_size_t>()[0] = value;
      return buffer;
    };
    const auto version = [&](int64_t seq, int8_t kind, const std::vector<T>& samples,
        const std::vector<int64_t>& channels) {
      const auto rows = static_cast<vector_size_t>(samples.size());
      auto fields = std::make_shared<RowVector>(pool_.get(), sampleType, nullptr, rows,
          std::vector<VectorPtr>{makeFlatVector<T>(samples), makeFlatVector<int64_t>(channels)});
      VectorPtr elements = fields;
      if (deep) {
        elements = std::make_shared<RowVector>(pool_.get(), elementType, nullptr, rows,
            std::vector<VectorPtr>{makeFlatVector<int64_t>(std::vector<int64_t>(rows, 7)), fields});
      }
      auto indices = AlignedBuffer::allocate<vector_size_t>(rows, pool_.get());
      for (vector_size_t index = 0; index < rows; ++index) indices->asMutable<vector_size_t>()[index] = index;
      elements = BaseVector::wrapInDictionary(nullptr, indices, rows, elements);
      auto a = std::make_shared<ArrayVector>(pool_.get(), type->childAt(2), nullptr, 1,
          offsets(0), offsets(rows), elements);
      auto b = std::make_shared<ArrayVector>(pool_.get(), type->childAt(3), nullptr, 1,
          offsets(0), offsets(rows), elements);
      return std::make_shared<RowVector>(pool_.get(), type, nullptr, 1, std::vector<VectorPtr>{
          makeFlatVector<int64_t>({1}), makeFlatVector<int64_t>({seq}), a, b, makeFlatVector<int8_t>({kind})});
    };
    const T minusZero = static_cast<T>(-0.0);
    std::vector<std::unique_ptr<RowReaderWrapper>> readers;
    readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{
        version(0, 0, {minusZero, T{0}, T{1}, T{0}}, {10, 10, 20, 10})}));
    readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{
        version(1, 1, {T{0}}, {10})}));
    readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{
        version(2, 0, {T{2}}, {30})}));
    AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::COLLECT}, {3, AggFunction::NESTED_UPDATE}},
        MergeDeletePolicy{false, true});
    merger.initialize(std::move(readers));
    auto result = drainAll(merger);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->size(), 1);
    for (int col : {2, 3}) {
      const auto* array = result->childAt(col)->as<ArrayVector>();
      ASSERT_EQ(array->sizeAt(0), col == 2 ? 4 : 3);
      const auto* rows = array->elements()->as<RowVector>();
      if (deep) rows = rows->childAt(1)->as<RowVector>();
      const auto* samples = rows->childAt(0)->asFlatVector<T>();
      const auto* channels = rows->childAt(1)->asFlatVector<int64_t>();
      auto offset = array->offsetAt(0);
      EXPECT_EQ(samples->valueAt(offset), T{0});
      EXPECT_TRUE(std::signbit(samples->valueAt(offset)));
      EXPECT_EQ(channels->valueAt(offset), 10);
      EXPECT_EQ(samples->valueAt(offset + 1), T{1});
      EXPECT_EQ(channels->valueAt(offset + 1), 20);
      if (col == 2) {
        EXPECT_EQ(samples->valueAt(offset + 2), T{0});
        EXPECT_FALSE(std::signbit(samples->valueAt(offset + 2)));
        EXPECT_EQ(channels->valueAt(offset + 2), 10);
      }
      EXPECT_EQ(samples->valueAt(offset + array->sizeAt(0) - 1), T{2});
      EXPECT_EQ(channels->valueAt(offset + array->sizeAt(0) - 1), 30);
    }
  };
  for (bool deep : {false, true}) {
    exercise.template operator()<float>(deep);
    exercise.template operator()<double>(deep);
  }
}

TEST_F(AggregationMergeReaderTest, CollectRetractsOneMatchingElementNotEveryDuplicate) {
  auto type = ROW({"key", "seq", "value", "_VALUE_KIND"},
      {BIGINT(), BIGINT(), ARRAY(BIGINT()), TINYINT()});
  auto offsets = AlignedBuffer::allocate<vector_size_t>(3, pool_.get());
  auto sizes = AlignedBuffer::allocate<vector_size_t>(3, pool_.get());
  offsets->asMutable<vector_size_t>()[0] = 0;
  offsets->asMutable<vector_size_t>()[1] = 2;
  offsets->asMutable<vector_size_t>()[2] = 4;
  sizes->asMutable<vector_size_t>()[0] = 2;
  sizes->asMutable<vector_size_t>()[1] = 2;
  sizes->asMutable<vector_size_t>()[2] = 1;
  auto values = std::make_shared<ArrayVector>(pool_.get(), type->childAt(2), nullptr, 3, offsets, sizes,
      makeFlatVector<int64_t>({1, 2, 2, 3, 2}));
  auto batch = std::make_shared<RowVector>(pool_.get(), type, nullptr, 3, std::vector<VectorPtr>{
      makeFlatVector<int64_t>({1, 1, 1}), makeFlatVector<int64_t>({1, 2, 3}), values,
      makeFlatVector<int8_t>({0, 0, 1})});
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<TestRowReaderWrapper>(std::vector<RowVectorPtr>{batch}));
  AggregationMergeReader merger({0}, 1, type, {{2, AggFunction::COLLECT}}, MergeDeletePolicy{});
  merger.initialize(std::move(readers));
  auto result = drainAll(merger);
  ASSERT_NE(result, nullptr);
  auto* array = result->childAt(2)->as<ArrayVector>();
  ASSERT_EQ(array->sizeAt(0), 3);
  auto* elements = array->elements()->asFlatVector<int64_t>();
  EXPECT_EQ(elements->valueAt(array->offsetAt(0)), 1);
  EXPECT_EQ(elements->valueAt(array->offsetAt(0) + 1), 2);
  EXPECT_EQ(elements->valueAt(array->offsetAt(0) + 2), 3);
}

}  // namespace
}  // namespace pangrova::merge::test
