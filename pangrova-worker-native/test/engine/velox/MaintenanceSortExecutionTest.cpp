#include <arrow/api.h>
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "TestMemoryHelper.h"
#include "engine/velox/runner/MaintenanceSortExecution.h"
#include "engine/velox/runner/TaskSpillDirectory.h"
#include "velox/expression/FunctionRegistrySnapshot.h"
#include "velox/vector/DecodedVector.h"

namespace pangrova::velox::test {
namespace {

TEST(MaintenanceSortExecutionTest, ActualNativeRunnerOrdersBoundedArrowInputWithExactStableOrdinals) {
  using namespace facebook::velox;
  pangrova::test::testMemoryManager();
  auto spill = (std::filesystem::temp_directory_path() / "maintenance-sort-XXXXXX").string();
  ASSERT_NE(::mkdtemp(spill.data()), nullptr);
  auto directory = folly::makeGuard([&] {
    std::error_code error;
    std::filesystem::remove_all(spill, error);
    EXPECT_FALSE(error) << error.message();
  });
  const std::vector<std::optional<int64_t>> values{2, std::nullopt, 1, 2, 1, std::nullopt, 2};
  size_t position = 0;
  int batches = 0;
  auto schema = arrow::schema({arrow::field("key", arrow::int64()),
      arrow::field("ordinal", arrow::int64(), false)});
  MaintenanceSortInputSpec input;
  input.schema = schema;
  input.row_type = ROW({"key", "ordinal"}, {BIGINT(), BIGINT()});
  input.expected_rows = values.size();
  input.max_batch_rows = 2;
  input.max_batch_bytes = 4096;
  input.stable_ordinal = 1;
  input.require_active = [] {};
  input.next = [&](arrow::MemoryPool* pool) -> std::shared_ptr<arrow::RecordBatch> {
    if (position == values.size()) return nullptr;
    ++batches;
    const auto count = std::min<size_t>(2, values.size() - position);
    arrow::Int64Builder keys(pool), ordinals(pool);
    for (size_t i = 0; i < count; ++i, ++position) {
      auto status = values[position] ? keys.Append(*values[position]) : keys.AppendNull();
      if (!status.ok() || !ordinals.Append(position).ok()) throw std::runtime_error("Arrow fixture failed");
    }
    std::shared_ptr<arrow::Array> key_array, ordinal_array;
    if (!keys.Finish(&key_array).ok() || !ordinals.Finish(&ordinal_array).ok()) {
      throw std::runtime_error("Arrow fixture failed");
    }
    return arrow::RecordBatch::Make(schema, count, {key_array, ordinal_array});
  };
  VeloxTaskRunnerConfig config;
  config.function_registry = facebook::velox::exec::FunctionRegistrySnapshot::capture();
  config.task_id = "maintenance-original-sort";
  config.query_id = "maintenance-original-run";
  config.deadline_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60'000;
  config.max_memory_bytes = 64LL * 1024 * 1024;
  config.max_drivers = 1;
  config.spill_enabled = true;
  config.max_spill_bytes = 64LL * 1024 * 1024;
  config.spill_directory = spill;
  MaintenanceSortExecution execution(std::move(config), std::move(input), {{0, true, false}});
  auto join = folly::makeGuard([&] { execution.close(); });
  std::vector<int64_t> observed;
  execution.run([&](const RowVectorPtr& result) {
    DecodedVector ordinals(*result->childAt(1));
    for (vector_size_t i = 0; i < result->size(); ++i) {
      observed.push_back(ordinals.valueAt<int64_t>(i));
    }
  });
  execution.close();
  EXPECT_EQ(position, values.size());
  EXPECT_EQ(batches, 4);
  EXPECT_EQ(observed, (std::vector<int64_t>{2, 4, 0, 3, 6, 1, 5}));
}

std::string spillPayload(int64_t ordinal) {
  uint64_t state = static_cast<uint64_t>(ordinal) + 1;
  std::string result(1024, ' ');
  for (auto& value : result) {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    value = static_cast<char>(' ' + state % 95);
  }
  return result;
}

TEST(MaintenanceSortExecutionTest, NativeTaskSpillsBeyondItsOwnFiniteMemoryAndReturnsExactRows) {
  using namespace facebook::velox;
  pangrova::test::testMemoryManager();
  constexpr int64_t mib = 1024 * 1024;
  constexpr int64_t memory = 64 * mib;
  constexpr int64_t rowCount = 98'304;
  ASSERT_GT(rowCount * 1024, memory);
  auto spill = (std::filesystem::temp_directory_path() / "maintenance-spill-XXXXXX").string();
  ASSERT_NE(::mkdtemp(spill.data()), nullptr);
  auto directory = folly::makeGuard([&] {
    std::error_code error;
    std::filesystem::remove_all(spill, error);
    EXPECT_FALSE(error) << error.message();
  });

  TaskSpillDirectory unrelated;
  unrelated.open(spill);
  const auto unrelatedPath = std::filesystem::path(unrelated.path());
  int64_t position = 0;
  auto schema = arrow::schema({arrow::field("key", arrow::int64(), false),
      arrow::field("ordinal", arrow::int64(), false), arrow::field("payload", arrow::utf8(), false)});
  MaintenanceSortInputSpec input;
  input.schema = schema;
  input.row_type = ROW({"key", "ordinal", "payload"}, {BIGINT(), BIGINT(), VARCHAR()});
  input.expected_rows = rowCount;
  input.max_batch_rows = 128;
  input.max_batch_bytes = 256 * 1024;
  input.stable_ordinal = 1;
  input.require_active = [] {};
  input.next = [&](arrow::MemoryPool* pool) -> std::shared_ptr<arrow::RecordBatch> {
    if (position == rowCount) return nullptr;
    auto count = std::min<int64_t>(128, rowCount - position);
    arrow::Int64Builder keys(pool), ordinals(pool);
    arrow::StringBuilder payload(pool);
    for (int64_t i = 0; i < count; ++i, ++position) {
      if (!keys.Append(position % 47).ok() || !ordinals.Append(position).ok()
          || !payload.Append(spillPayload(position)).ok()) {
        throw std::runtime_error("Arrow spill fixture failed");
      }
    }
    std::shared_ptr<arrow::Array> keyArray, ordinalArray, dataArray;
    if (!keys.Finish(&keyArray).ok() || !ordinals.Finish(&ordinalArray).ok()
        || !payload.Finish(&dataArray).ok()) {
      throw std::runtime_error("Arrow spill fixture failed");
    }
    return arrow::RecordBatch::Make(schema, count, {keyArray, ordinalArray, dataArray});
  };
  VeloxTaskRunnerConfig config;
  config.function_registry = exec::FunctionRegistrySnapshot::capture();
  config.task_id = "maintenance-original-spill";
  config.query_id = "maintenance-original-run";
  config.deadline_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 180'000;
  config.max_memory_bytes = memory;
  config.max_drivers = 1;
  config.spill_enabled = true;
  config.max_spill_bytes = 384 * mib;
  config.spill_directory = spill;
  MaintenanceSortExecution execution(std::move(config), std::move(input), {{0, true, false}});
  auto join = folly::makeGuard([&] { execution.close(); });
  int64_t observed = 0;
  int64_t expectedKey = 0;
  int64_t expectedOrdinal = 0;
  execution.run([&](const RowVectorPtr& result) {
    DecodedVector keys(*result->childAt(0)), ordinals(*result->childAt(1)), payloads(*result->childAt(2));
    for (vector_size_t i = 0; i < result->size(); ++i) {
      EXPECT_EQ(keys.valueAt<int64_t>(i), expectedKey);
      EXPECT_EQ(ordinals.valueAt<int64_t>(i), expectedOrdinal);
      EXPECT_EQ(payloads.valueAt<StringView>(i).str(), spillPayload(expectedOrdinal));
      ++observed;
      expectedOrdinal += 47;
      if (expectedOrdinal >= rowCount) expectedOrdinal = ++expectedKey;
    }
  });
  auto counters = execution.statistics();
  EXPECT_EQ(position, rowCount);
  EXPECT_EQ(observed, rowCount);
  EXPECT_GT(counters.native.spill_bytes(), 0);
  EXPECT_LE(counters.native.spill_bytes(), 384 * mib);
  EXPECT_GT(counters.spill_runs, 0);
  EXPECT_GT(counters.task_peak_bytes, 0);
  EXPECT_LE(counters.task_peak_bytes, memory);
  std::vector<std::filesystem::path> taskScratch;
  for (const auto& entry : std::filesystem::directory_iterator(spill)) {
    if (entry.path() != unrelatedPath) taskScratch.push_back(entry.path());
  }
  ASSERT_EQ(taskScratch.size(), 1);
  EXPECT_TRUE(std::filesystem::is_directory(taskScratch.front()));
  execution.close();
  EXPECT_FALSE(std::filesystem::exists(taskScratch.front()));
  EXPECT_TRUE(std::filesystem::is_directory(unrelatedPath));
}
}  // namespace
}  // namespace pangrova::velox::test
