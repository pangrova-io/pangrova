#include "engine/executor/driver/PlanExecutionConfiguration.h"

#include <gtest/gtest.h>
#include <folly/ScopeGuard.h>
#include <chrono>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "CanonicalTestPlan.h"
#include "engine/velox/CanonicalPublishedTaskTest.h"
#include "TestMemoryHelper.h"

#include "engine/executor/driver/DriverCountPolicy.h"
#include "engine/executor/driver/PlanExecutionDriver.h"
#include "engine/executor/queue/OutputQueue.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/Task.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"
#include "engine/executor/driver/TaskExecutor.h"
#include "engine/velox/plan/VeloxPlanConverter.h"
#include "velox/expression/FunctionRegistrySnapshot.h"

namespace pangrova::executor {

TEST(PlanExecutionConfigurationTest, SessionDriverOverrideIsAppliedBeforeDriverSelection) {
  TaskExecutorConfig task;
  task.function_registry = facebook::velox::exec::FunctionRegistrySnapshot::capture();
  task.resource_limit.max_threads = 3;
  task.session_properties["velox.max_drivers"] = "7";
  velox::VeloxPlanConverter converter(task.function_registry);
  const auto runner = makeRunnerConfig(task, converter, {});
  EXPECT_EQ(runner.max_drivers, 7);
  task.session_properties["velox.max_drivers"] = "1";
  EXPECT_EQ(makeRunnerConfig(task, converter, {}).max_drivers, 1);
  for (const auto* invalid : {"0", "-1", "4rows", "", " 2", "2147483648"}) {
    task.session_properties["velox.max_drivers"] = invalid;
    EXPECT_EQ(makeRunnerConfig(task, converter, {}).max_drivers, 3);
  }
  task.session_properties.erase("velox.max_drivers");
  EXPECT_EQ(makeRunnerConfig(task, converter, {}).max_drivers, 3);
}

TEST(DriverCountPolicyTest, FullDecimalParseAndExistingDefaults) {
  EXPECT_EQ(parseDriverCount("0"), 0);
  EXPECT_EQ(parseDriverCount("1"), 1);
  EXPECT_EQ(parseDriverCount("42"), 42);
  EXPECT_EQ(parseDriverCount("2147483647"), std::numeric_limits<int32_t>::max());
  for (const auto* invalid : {"", "-1", "+2", " 1", "1 ", "2rows", "2147483648"}) {
    EXPECT_FALSE(parseDriverCount(invalid).has_value()) << invalid;
  }
  EXPECT_EQ(resolveDriverCount(1), 2);
  EXPECT_EQ(resolveDriverCount(3, parseDriverCount("0")), 3);
  EXPECT_EQ(resolveDriverCount(3, parseDriverCount("1")), 1);
  EXPECT_EQ(resolveDriverCount(3, parseDriverCount("7")), 7);
}

class ResolvedDriverExecutionTest : public velox::test::CanonicalPublishedTaskTest {};

TEST_F(ResolvedDriverExecutionTest, RealTaskStartsWithResolvedDriverCount) {
  namespace sdk = facebook::velox;
  auto pool = pangrova::test::testLeafPool("resolved-driver-values");
  sdk::test::VectorMaker maker(pool.get());
  const auto values = maker.rowVector({"id"}, {maker.flatVector<int64_t>({42})});
  const std::vector<std::pair<std::string, int32_t>> cases{
      {"1", 1}, {"3", 3}, {"2rows", 2}, {"0", 2}};
  for (const auto& [value, expected] : cases) {
    SCOPED_TRACE(value);
    TaskExecutorConfig task;
    task.function_registry = registry_;
    task.task_id = "resolved-driver-values-" + value;
    task.query_id = task.task_id;
    task.resource_limit.max_threads = 2;
    task.session_properties["velox.max_drivers"] = value;
    velox::VeloxPlanConverter converter(registry_);
    auto config = makeRunnerConfig(task, converter, {});
    ASSERT_EQ(config.max_drivers, expected);
    auto plan = std::make_shared<sdk::core::ValuesNode>(
        "values", std::vector<sdk::RowVectorPtr>{values}, true);
    OutputQueue queue(16);
    auto runner = std::make_shared<velox::VeloxTaskRunner>(config, plan, &queue);
    auto release = folly::makeGuard([&] {
      queue.close();
      queue.drain();
      runner->releaseTaskAndWaitForDeletion();
    });
    runner->start({});
    auto completion = runner->startAsync().via(pangrova::jni::globalExecutor().get());
    completion.wait(std::chrono::seconds(10));
    ASSERT_TRUE(completion.isReady()) << runner->veloxTask()->toString();
    ASSERT_TRUE(std::move(completion).get()) << runner->errorMessage();
    ASSERT_EQ(runner->veloxTask()->state(), sdk::exec::TaskState::kFinished);
    EXPECT_EQ(runner->veloxTask()->taskStats().numTotalDrivers, static_cast<uint32_t>(expected));
    EXPECT_EQ(runner->veloxTask()->numRunningDrivers(), 0);
  }
}

TEST_F(ResolvedDriverExecutionTest, ExplicitOneDriverCompletesParallelJoinPipelines) {
  namespace sdk = facebook::velox;
  auto pool = pangrova::test::testLeafPool("resolved-driver-join");
  sdk::test::VectorMaker maker(pool.get());
  const auto probeRows = maker.rowVector({"probe"}, {maker.flatVector<int64_t>({1, 2, 3})});
  const auto buildRows = maker.rowVector({"build"}, {maker.flatVector<int64_t>({2})});
  auto probe = std::make_shared<sdk::core::ValuesNode>(
      "probe-values", std::vector<sdk::RowVectorPtr>{probeRows});
  auto build = std::make_shared<sdk::core::ValuesNode>(
      "build-values", std::vector<sdk::RowVectorPtr>{buildRows});
  using Field = sdk::core::FieldAccessTypedExpr;
  std::vector<sdk::core::FieldAccessTypedExprPtr> left{
      std::make_shared<Field>(sdk::BIGINT(), "probe")};
  std::vector<sdk::core::FieldAccessTypedExprPtr> right{
      std::make_shared<Field>(sdk::BIGINT(), "build")};
  auto plan = std::make_shared<sdk::core::HashJoinNode>(
      "join", sdk::core::JoinType::kInner, false,
      left, right, nullptr, probe, build, probe->outputType());
  TaskExecutorConfig task;
  task.function_registry = registry_;
  task.task_id = "resolved-driver-join";
  task.query_id = task.task_id;
  task.resource_limit.max_threads = 1;
  task.session_properties["velox.max_drivers"] = "1";
  velox::VeloxPlanConverter converter(registry_);
  auto config = makeRunnerConfig(task, converter, {});
  ASSERT_EQ(config.max_drivers, 1);
  OutputQueue queue(8);
  auto runner = std::make_shared<velox::VeloxTaskRunner>(config, plan, &queue);
  auto release = folly::makeGuard([&] {
    queue.close();
    queue.drain();
    runner->releaseTaskAndWaitForDeletion();
  });
  runner->start({});
  auto completion = runner->startAsync().via(pangrova::jni::globalExecutor().get());
  completion.wait(std::chrono::seconds(10));
  ASSERT_TRUE(completion.isReady()) << runner->veloxTask()->toString();
  ASSERT_TRUE(std::move(completion).get()) << runner->errorMessage();
  ASSERT_EQ(runner->veloxTask()->state(), sdk::exec::TaskState::kFinished);
  EXPECT_GE(runner->veloxTask()->taskStats().numTotalDrivers, 2);
  EXPECT_EQ(runner->veloxTask()->numRunningDrivers(), 0);
  sdk::RowVectorPtr output;
  ASSERT_EQ(queue.pop(output, std::chrono::seconds(1)), PopResult::DATA);
  ASSERT_NE(output, nullptr);
  ASSERT_EQ(output->size(), 1);
  sdk::DecodedVector key(*output->childAt(0));
  EXPECT_FALSE(key.isNullAt(0));
  EXPECT_EQ(key.valueAt<int64_t>(0), 2);
  EXPECT_EQ(queue.size(), 0);
}

TEST(PlanExecutionConfigurationTest, ActualLimitsAuthorityAndTuningValuesArePreserved) {
  TaskExecutorConfig task;
  task.function_registry = facebook::velox::exec::FunctionRegistrySnapshot::capture();
  task.task_id = "runner-config";
  task.query_id = "runner-query";
  task.tenant_id = "runner-tenant";
  task.resource_limit.max_provider_items = 7;
  task.resource_limit.max_provider_attempts = 11;
  task.resource_limit.max_provider_request_bytes = 31;
  task.resource_limit.max_provider_response_bytes = 37;
  task.resource_limit.max_memory_bytes = 64 * 1024 * 1024;
  task.session_properties = {{"velox.adaptive_filter_reordering", "false"},
      {"velox.spill_num_partition_bits", "5"},
      {"velox.max_partial_agg_memory", "67108864"},
      {"velox.shuffle_compression_codec", "none"},
      {"velox.preserve_dictionary_encoding", "false"}};
  task.shuffle_compression_codec = "zstd";
  task.shuffle_batch_size = 3;
  velox::VeloxPlanConverter converter(task.function_registry);
  WorkerLocalSpillPolicy spill{true, "/task-local-spill", 4096};
  const auto runner = makeRunnerConfig(task, converter, spill);
  EXPECT_EQ(runner.function_registry, task.function_registry);
  EXPECT_EQ(runner.task_id, task.task_id);
  EXPECT_EQ(runner.query_id, task.query_id);
  EXPECT_EQ(runner.tenant_id, task.tenant_id);
  EXPECT_EQ(runner.max_provider_items, 7);
  EXPECT_EQ(runner.max_provider_attempts, 11);
  EXPECT_EQ(runner.max_provider_request_bytes, 31);
  EXPECT_EQ(runner.max_provider_response_bytes, 37);
  EXPECT_EQ(runner.max_memory_bytes, task.resource_limit.max_memory_bytes);
  EXPECT_TRUE(runner.spill_enabled);
  EXPECT_EQ(runner.spill_directory, spill.directory);
  EXPECT_EQ(runner.max_spill_bytes, spill.max_bytes);
  EXPECT_FALSE(runner.adaptive_filter_reordering);
  EXPECT_FALSE(runner.preserve_dictionary_encoding);
  EXPECT_EQ(runner.spill_num_partition_bits, 5);
  EXPECT_EQ(runner.max_partial_agg_memory, 67108864);
  EXPECT_EQ(runner.shuffle_compression_codec, "zstd");
  EXPECT_EQ(runner.preferred_output_batch_rows, 3);
}

TEST(PlanExecutionConfigurationTest, SerializedOutputThresholdUsesExactGrantNotSessionOverride) {
  TaskExecutorConfig task;
  task.function_registry = facebook::velox::exec::FunctionRegistrySnapshot::capture();
  task.is_result_task = true;
  task.resource_limit.max_shuffle_buffer_bytes = 1'048'576;
  task.session_properties["velox.max_output_buffer_size"] = "1073741824";
  task.session_properties["max_output_buffer_size"] = "1073741824";
  velox::VeloxPlanConverter converter(task.function_registry);
  EXPECT_EQ(makeRunnerConfig(task, converter, {}).serialized_output_buffer_threshold_bytes, 1'048'576);
  task.resource_limit.max_shuffle_buffer_bytes = 0;
  EXPECT_THROW(makeRunnerConfig(task, converter, {}), std::runtime_error);
  task.is_result_task = false;
  EXPECT_EQ(makeRunnerConfig(task, converter, {}).serialized_output_buffer_threshold_bytes, 0);
}

TEST(PlanExecutionConfigurationTest, ConvertedWireBindingsRemainOwnedAfterConverterReuse) {
  const auto bytes = [](const std::string& logicalName) {
    substrait::Plan plan;
    auto* root = plan.add_relations()->mutable_root();
    root->add_names("client_presentation");
    auto* read = root->mutable_input()->mutable_read();
    read->mutable_base_schema()->add_names(logicalName);
    read->mutable_base_schema()->mutable_struct_()->add_types()->mutable_i64()->set_nullability(
        substrait::Type::NULLABILITY_REQUIRED);
    read->mutable_virtual_table()->add_expressions()->add_fields()->mutable_literal()->set_i64(42);
    std::string wire;
    pangrova::test::canonicalTestPlan(plan).SerializeToString(&wire);
    return std::vector<uint8_t>(wire.begin(), wire.end());
  };
  TaskExecutorConfig task;
  task.function_registry = facebook::velox::exec::FunctionRegistrySnapshot::capture();
  task.is_result_task = true;
  task.resource_limit.max_shuffle_buffer_bytes = 1'048'576;
  velox::VeloxPlanConverter converter(task.function_registry);
  converter.convert(bytes("first_logical"), {});
  const auto first = makeRunnerConfig(task, converter, {});
  EXPECT_TRUE(first.serde_schema_bindings.empty());
  ASSERT_NE(first.canonical_output_schema, nullptr);
  EXPECT_EQ(first.canonical_output_schema->names(0), "first_logical");
  EXPECT_EQ(first.result_column_labels, (std::vector<std::string>{"client_presentation"}));
  converter.convert(bytes("second_logical"), {});
  const auto second = makeRunnerConfig(task, converter, {});
  EXPECT_EQ(second.canonical_output_schema->names(0), "second_logical");
  EXPECT_EQ(first.canonical_output_schema->names(0), "first_logical");
  EXPECT_EQ(first.function_registry, task.function_registry);
  EXPECT_EQ(first.serialized_output_buffer_threshold_bytes, 1'048'576);
}

}  // namespace pangrova::executor
