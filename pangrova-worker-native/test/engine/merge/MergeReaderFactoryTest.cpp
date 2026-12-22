// Tests for MergeReaderFactory.
// Validates: Requirements R8.1, R10.4, R22.2

#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <memory>
#include <type_traits>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "TestMemoryHelper.h"
#include "engine/split/SplitConfig.h"
#include "engine/executor/NativeUnsupportedFeatureException.h"
#include "engine/merge/AggregationMergeReader.h"
#include "engine/merge/DeduplicateMergeReader.h"
#include "engine/merge/FirstRowMergeReader.h"
#include "engine/merge/MergeReaderFactory.h"
#include "engine/merge/PartialUpdateMergeReader.h"
#include "velox/type/Type.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::merge::test {
namespace {

using namespace facebook::velox;

// =============================================================================
// Test fixture with shared schema and config helpers.
// =============================================================================

class MergeReaderFactoryTest : public ::testing::Test {
 protected:
  // Schema: (key: BIGINT, seq: BIGINT, value: BIGINT)
  RowTypePtr makeSchema() {
    return ROW({"key", "seq", "value"}, {BIGINT(), BIGINT(), BIGINT()});
  }

  // Build a PaimonConfig with the given merge engine and needs_merge=true.
  split::PaimonConfig makeConfig(const std::string& engine) {
    split::PaimonConfig config;
    config.merge_engine = engine;
    config.needs_merge = true;
    config.deletion_vectors_enabled = false;
    config.primary_keys = {"key"};
    config.sequence_column = "seq";
    return config;
  }
};

// The official Paimon SDK preserves the physical distinction of two signed
// zero keys across ordinary writes. Exercise the same sorted source rows
// through all Native MOR engines, including a dictionary-encoded key column.
class FloatingKeyFileReader final : public RowReaderWrapper {
 public:
  explicit FloatingKeyFileReader(RowVectorPtr batch) : batch_(std::move(batch)) {}
  RowVectorPtr next(uint64_t, facebook::velox::memory::MemoryPool*) override {
    return std::exchange(batch_, nullptr);
  }
  bool hasNext() const override { return static_cast<bool>(batch_); }
 private:
  RowVectorPtr batch_;
};

template <typename T>
void checkSdkFloatingKeyOrder(const std::string& engine, facebook::velox::memory::MemoryPool* pool,
    const TypePtr& keyType) {
  using Bits = std::conditional_t<std::is_same_v<T, float>, uint32_t, uint64_t>;
  const std::array<T, 4> keys{T{-1}, -T{0}, T{0}, T{1}};
  auto schema = ROW({"key", "seq", "value"}, {keyType, BIGINT(), INTEGER()});
  auto source = [&](int version, bool dictionary) {
    auto key = BaseVector::create(keyType, keys.size(), pool);
    auto seq = BaseVector::create(BIGINT(), keys.size(), pool);
    auto value = BaseVector::create(INTEGER(), keys.size(), pool);
    auto* keyFlat = key->template asFlatVector<T>();
    auto* seqFlat = seq->template asFlatVector<int64_t>();
    auto* valueFlat = value->template asFlatVector<int32_t>();
    for (vector_size_t row = 0; row < static_cast<vector_size_t>(keys.size()); ++row) {
      keyFlat->set(dictionary ? keys.size() - 1 - row : row, keys[row]);
      seqFlat->set(row, version * 100 + row);
      valueFlat->set(row, version * 100 + row);
    }
    if (dictionary) {
      auto indices = AlignedBuffer::allocate<vector_size_t>(keys.size(), pool);
      for (vector_size_t row = 0; row < static_cast<vector_size_t>(keys.size()); ++row) {
        indices->template asMutable<vector_size_t>()[row] = keys.size() - 1 - row;
      }
      key = BaseVector::wrapInDictionary(nullptr, indices, keys.size(), key);
    }
    return std::make_shared<RowVector>(pool, schema, nullptr, keys.size(),
        std::vector<VectorPtr>{key, seq, value});
  };
  split::PaimonConfig config;
  config.merge_engine = engine;
  config.needs_merge = true;
  config.primary_keys = {"key"};
  config.sequence_column = "seq";
  if (engine == "aggregation") config.aggregation_specs = {{"value", "SUM"}};
  auto merger = MergeReaderFactory::create(config, schema);
  ASSERT_NE(merger, nullptr);
  std::vector<std::unique_ptr<RowReaderWrapper>> readers;
  readers.push_back(std::make_unique<FloatingKeyFileReader>(source(0, false)));
  readers.push_back(std::make_unique<FloatingKeyFileReader>(source(1, true)));
  merger->initialize(std::move(readers));
  vector_size_t seen = 0;
  while (auto rows = merger->next(1, pool)) {
    ASSERT_EQ(rows->size(), 1);
    ASSERT_LT(seen, static_cast<vector_size_t>(keys.size()));
    DecodedVector actualKey(*rows->childAt(0));
    DecodedVector actualValue(*rows->childAt(2));
    ASSERT_FALSE(actualKey.isNullAt(0));
    ASSERT_FALSE(actualValue.isNullAt(0));
    EXPECT_EQ(std::bit_cast<Bits>(actualKey.valueAt<T>(0)), std::bit_cast<Bits>(keys[seen]));
    const int expected = engine == "first_row" ? seen
        : engine == "aggregation" ? 100 + 2 * seen : 100 + seen;
    EXPECT_EQ(actualValue.valueAt<int32_t>(0), expected);
    ++seen;
  }
  EXPECT_EQ(seen, static_cast<vector_size_t>(keys.size()));
  EXPECT_EQ(merger->getStats().input_rows, 8);
  EXPECT_EQ(merger->getStats().output_rows, 4);
  EXPECT_EQ(merger->getStats().merged_rows, 4);
}

TEST_F(MergeReaderFactoryTest, PreservesSdkSignedZeroPhysicalPrimaryKeys) {
  auto pool = pangrova::test::testLeafPool("floating_key_merge");
  for (const std::string engine : {"deduplicate", "partial_update", "aggregation", "first_row"}) {
    SCOPED_TRACE(engine);
    checkSdkFloatingKeyOrder<float>(engine, pool.get(), REAL());
    checkSdkFloatingKeyOrder<double>(engine, pool.get(), DOUBLE());
  }
}

// =============================================================================
// Returns nullptr when needs_merge is false (COW / read-optimized).
// =============================================================================

TEST_F(MergeReaderFactoryTest, ReturnsNullptrWhenNeedsMergeFalse) {
  split::PaimonConfig config;
  config.needs_merge = false;
  config.deletion_vectors_enabled = false;
  config.merge_engine = "deduplicate";
  config.primary_keys = {"key"};
  config.sequence_column = "seq";

  auto reader = MergeReaderFactory::create(config, makeSchema());
  EXPECT_EQ(reader, nullptr);
}

// =============================================================================
// A DV-enabled table can produce either raw MOW files or a real MOR group.
// =============================================================================

TEST_F(MergeReaderFactoryTest, UsesSdkMergeDecisionForDeletionVectorTables) {
  split::PaimonConfig config;
  config.needs_merge = false;
  config.deletion_vectors_enabled = true;
  config.merge_engine = "deduplicate";
  config.primary_keys = {"key"};
  config.sequence_column = "seq";

  auto reader = MergeReaderFactory::create(config, makeSchema());
  EXPECT_EQ(reader, nullptr);
  config.needs_merge = true;
  EXPECT_NE(MergeReaderFactory::create(config, makeSchema()), nullptr);
}

// =============================================================================
// Creates DeduplicateMergeReader for "deduplicate" engine.
// =============================================================================

TEST_F(MergeReaderFactoryTest, CreatesDeduplicateReader) {
  auto config = makeConfig("deduplicate");
  auto reader = MergeReaderFactory::create(config, makeSchema());

  ASSERT_NE(reader, nullptr);
  auto* typed = dynamic_cast<DeduplicateMergeReader*>(reader.get());
  EXPECT_NE(typed, nullptr);
}

// =============================================================================
// Creates PartialUpdateMergeReader for "partial_update" engine.
// =============================================================================

TEST_F(MergeReaderFactoryTest, CreatesPartialUpdateReader) {
  auto config = makeConfig("partial_update");
  auto reader = MergeReaderFactory::create(config, makeSchema());

  ASSERT_NE(reader, nullptr);
  auto* typed = dynamic_cast<PartialUpdateMergeReader*>(reader.get());
  EXPECT_NE(typed, nullptr);
}

// =============================================================================
// Creates FirstRowMergeReader for "first_row" engine.
// =============================================================================

TEST_F(MergeReaderFactoryTest, CreatesFirstRowReader) {
  auto config = makeConfig("first_row");
  auto reader = MergeReaderFactory::create(config, makeSchema());

  ASSERT_NE(reader, nullptr);
  auto* typed = dynamic_cast<FirstRowMergeReader*>(reader.get());
  EXPECT_NE(typed, nullptr);
}

// =============================================================================
// Creates AggregationMergeReader for "aggregation" engine.
// =============================================================================

TEST_F(MergeReaderFactoryTest, CreatesAggregationReader) {
  split::PaimonConfig config;
  config.merge_engine = "aggregation";
  config.needs_merge = true;
  config.deletion_vectors_enabled = false;
  config.primary_keys = {"key"};
  config.sequence_column = "seq";
  config.aggregation_specs = {{"value", "SUM"}};

  auto reader = MergeReaderFactory::create(config, makeSchema());

  ASSERT_NE(reader, nullptr);
  auto* typed = dynamic_cast<AggregationMergeReader*>(reader.get());
  EXPECT_NE(typed, nullptr);
}

// =============================================================================
// Throws NativeUnsupportedFeatureException for unknown merge engine.
// =============================================================================

TEST_F(MergeReaderFactoryTest, ThrowsForUnknownMergeEngine) {
  auto config = makeConfig("unknown_engine");

  EXPECT_THROW(
      MergeReaderFactory::create(config, makeSchema()),
      executor::NativeUnsupportedFeatureException);
}

// =============================================================================
// Throws for unknown merge engine with correct metadata.
// =============================================================================

TEST_F(MergeReaderFactoryTest, UnknownEngineExceptionCarriesMetadata) {
  auto config = makeConfig("bogus");

  try {
    MergeReaderFactory::create(config, makeSchema());
    FAIL() << "Expected NativeUnsupportedFeatureException";
  } catch (const executor::NativeUnsupportedFeatureException& e) {
    EXPECT_EQ(e.connectorType(), "paimon");
    EXPECT_NE(
        std::string(e.featureName()).find("bogus"), std::string::npos);
  }
}

// =============================================================================
// Throws when primary key column not found in output type.
// =============================================================================

TEST_F(MergeReaderFactoryTest, ThrowsForMissingPrimaryKeyColumn) {
  split::PaimonConfig config;
  config.merge_engine = "deduplicate";
  config.needs_merge = true;
  config.deletion_vectors_enabled = false;
  config.primary_keys = {"nonexistent_key"};
  config.sequence_column = "seq";

  EXPECT_THROW(
      MergeReaderFactory::create(config, makeSchema()),
      std::invalid_argument);
}

// =============================================================================
// Throws when sequence column not found in output type.
// =============================================================================

TEST_F(MergeReaderFactoryTest, ThrowsForMissingSequenceColumn) {
  split::PaimonConfig config;
  config.merge_engine = "deduplicate";
  config.needs_merge = true;
  config.deletion_vectors_enabled = false;
  config.primary_keys = {"key"};
  config.sequence_column = "nonexistent_seq";

  EXPECT_THROW(
      MergeReaderFactory::create(config, makeSchema()),
      std::invalid_argument);
}

// =============================================================================
// Composite primary key resolution works correctly.
// =============================================================================

TEST_F(MergeReaderFactoryTest, CompositeKeyResolution) {
  auto type = ROW(
      {"pk1", "pk2", "seq", "value"},
      {BIGINT(), BIGINT(), BIGINT(), BIGINT()});

  split::PaimonConfig config;
  config.merge_engine = "deduplicate";
  config.needs_merge = true;
  config.deletion_vectors_enabled = false;
  config.primary_keys = {"pk1", "pk2"};
  config.sequence_column = "seq";

  auto reader = MergeReaderFactory::create(config, type);
  ASSERT_NE(reader, nullptr);
  auto* typed = dynamic_cast<DeduplicateMergeReader*>(reader.get());
  EXPECT_NE(typed, nullptr);
}

// =============================================================================
// Aggregation spec with invalid column name throws.
// =============================================================================

TEST_F(MergeReaderFactoryTest, AggSpecInvalidColumnThrows) {
  split::PaimonConfig config;
  config.merge_engine = "aggregation";
  config.needs_merge = true;
  config.deletion_vectors_enabled = false;
  config.primary_keys = {"key"};
  config.sequence_column = "seq";
  config.aggregation_specs = {{"nonexistent_col", "SUM"}};

  EXPECT_THROW(
      MergeReaderFactory::create(config, makeSchema()),
      std::invalid_argument);
}

// =============================================================================
// Aggregation spec with invalid function name throws.
// =============================================================================

TEST_F(MergeReaderFactoryTest, AggSpecInvalidFunctionThrows) {
  split::PaimonConfig config;
  config.merge_engine = "aggregation";
  config.needs_merge = true;
  config.deletion_vectors_enabled = false;
  config.primary_keys = {"key"};
  config.sequence_column = "seq";
  config.aggregation_specs = {{"value", "INVALID_FUNC"}};

  EXPECT_THROW(
      MergeReaderFactory::create(config, makeSchema()),
      std::invalid_argument);
}

}  // namespace
}  // namespace pangrova::merge::test
