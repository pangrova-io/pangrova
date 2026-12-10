#include <arrow/api.h>
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <vector>

#include "TestMemoryHelper.h"
#include "engine/velox/runner/MaintenanceSortExecution.h"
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
}  // namespace
}  // namespace pangrova::velox::test
