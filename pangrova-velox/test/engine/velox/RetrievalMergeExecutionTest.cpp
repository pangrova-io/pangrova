#include <gtest/gtest.h>
#include "velox/expression/FunctionRegistrySnapshot.h"

#include <cmath>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <set>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "TestMemoryHelper.h"
#include "jni/RuntimeInitializer.h"
#include "indexing/retrieval/RetrievalFusion.h"
#include "engine/velox/plan/RetrievalMergeOperator.h"
#include "engine/velox/connector/PangrovaTableHandle.h"
#include "velox/vector/DecodedVector.h"

#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/core/QueryCtx.h"
#include "velox/exec/Task.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"

namespace pangrova::velox::test {
namespace {

using facebook::velox::RowVectorPtr;

struct OutputRow {
  std::string key;
  double score;
  std::string source;
  std::string payload;
  std::string snapshot;
  std::string object;
  int64_t position = -1;
};

class RetrievalMergeExecutionTest : public ::testing::Test {
 protected:
  static void TearDownTestSuite() { pool_.reset(); }

  static void SetUpTestSuite() {
    pool_ = pangrova::test::testLeafPool("RetrievalMergeExecutionTest");
  }

  RowVectorPtr candidates() const {
    facebook::velox::test::VectorMaker maker(pool_.get());
    return maker.rowVector(
        {"stable_key", "score", "source_id", "payload"},
        {maker.flatVector<std::string>({"a", "b", "b", "c"}),
         maker.flatVector<double>({0.1, 0.2, 12.0, 11.0}),
         maker.flatVector<std::string>({"vector", "vector", "text", "text"}),
         maker.flatVector<std::string>(
             {"vector-a", "vector-b", "text-b", "text-c"})});
  }

  std::vector<OutputRow> execute(
      const std::shared_ptr<const RetrievalMergeNode>& merge) const {
    std::mutex mutex;
    std::vector<OutputRow> rows;
    auto consumer = [&mutex, &rows](
                        RowVectorPtr vector,
                        bool /*drained*/,
                        facebook::velox::ContinueFuture* /*future*/) {
      if (!vector) {
        return facebook::velox::exec::BlockingReason::kNotBlocked;
      }
      auto* keys = vector->childAt(0)->asFlatVector<facebook::velox::StringView>();
      auto* scores = vector->childAt(1)->asFlatVector<double>();
      auto* sources =
          vector->childAt(2)->asFlatVector<facebook::velox::StringView>();
      auto* payloads =
          vector->childAt(3)->asFlatVector<facebook::velox::StringView>();
      std::lock_guard<std::mutex> guard(mutex);
      for (facebook::velox::vector_size_t row = 0; row < vector->size(); ++row) {
        OutputRow output{
            keys->valueAt(row).str(),
            scores->valueAt(row),
            sources->valueAt(row).str(),
            payloads->valueAt(row).str(), "", "", -1};
        if (vector->childrenSize() == 8) {
          facebook::velox::DecodedVector snapshot(*vector->childAt(5));
          facebook::velox::DecodedVector object(*vector->childAt(6));
          facebook::velox::DecodedVector position(*vector->childAt(7));
          output.snapshot = snapshot.valueAt<facebook::velox::StringView>(row).str();
          output.object = object.valueAt<facebook::velox::StringView>(row).str();
          output.position = position.valueAt<int64_t>(row);
        }
        rows.push_back(std::move(output));
      }
      return facebook::velox::exec::BlockingReason::kNotBlocked;
    };

    auto query_context = facebook::velox::core::QueryCtx::create(
        pangrova::jni::globalExecutor().get(),
        facebook::velox::core::QueryConfig({{"require_function_registry_snapshot", "true"}},
            facebook::velox::exec::FunctionRegistrySnapshot::capture()));
    auto task = facebook::velox::exec::Task::create(
        "retrieval-merge-execution-test",
        facebook::velox::core::PlanFragment{merge},
        0,
        std::move(query_context),
        facebook::velox::exec::Task::ExecutionMode::kParallel,
        std::move(consumer));
    task->start(2);
    task->taskCompletionFuture().wait();
    EXPECT_FALSE(task->error()) << task->errorMessage();
    // Task completion state can become visible just before the last Driver
    // releases its operator.  Keep the plan's Values buffers and the fixture
    // pool alive until all Drivers have actually exited.
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (task->numRunningDrivers() != 0 &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::yield();
    }
    EXPECT_EQ(task->numRunningDrivers(), 0);
    return rows;
  }

  static std::shared_ptr<facebook::velox::exec::Task> componentTask(
      const std::shared_ptr<const RetrievalMergeNode>& node) {
    namespace fv = facebook::velox;
    auto query = fv::core::QueryCtx::create(pangrova::jni::globalExecutor().get(),
        fv::core::QueryConfig({{"require_function_registry_snapshot", "true"}, {"preferred_output_batch_rows", "1"}},
            fv::exec::FunctionRegistrySnapshot::capture()));
    return fv::exec::Task::create(node->id(), fv::core::PlanFragment{node}, 0,
        std::move(query), fv::exec::Task::ExecutionMode::kParallel, fv::exec::Consumer{});
  }

  static std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
};

std::shared_ptr<facebook::velox::memory::MemoryPool>
    RetrievalMergeExecutionTest::pool_;

TEST_F(RetrievalMergeExecutionTest, LosingBatchesDrainAtFusionAndCancellationReleasesPendingWinners) {
  namespace fv = facebook::velox;
  fv::test::VectorMaker maker(pool_.get());
  auto one = [&](std::string key, double score) {
    return maker.rowVector({"stable_key", "score", "source_id"},
        {maker.flatVector<std::string>({key}), maker.flatVector<double>({score}),
         maker.flatVector<std::string>({"text"})});
  };
  auto values = std::make_shared<fv::core::ValuesNode>(
      "input-schema", std::vector<RowVectorPtr>{one("schema", 0)}, false);
  RetrievalMergeConfig config{RetrievalMergeKind::kRrf, 1, 2, {0},
      {{"text", retrieval::ScoreDirection::kHigherIsBetter}}, 2, 100, 1024 * 1024, 1, 60};
  config.task_candidate_grant = std::make_shared<RetrievalCandidateGrant>(config.max_candidate_bytes);
  auto node = std::make_shared<RetrievalMergeNode>("retained-batches", config, values);
  auto task = componentTask(node);
  fv::exec::DriverCtx context(task, 0, 0, 0, 0);
  RetrievalMergeOperator op(0, &context, node);
  auto add = [&](std::string key, double score) {
    auto batch = one(std::move(key), score);
    std::weak_ptr<fv::RowVector> ref(batch);
    op.addInput(std::move(batch));
    return ref;
  };
  auto loser = add("loser", 1);
  auto first = add("first", 3);
  auto second = add("second", 2);
  ASSERT_FALSE(loser.expired());
  EXPECT_GT(config.task_candidate_grant->usedBytes(), op.pool()->usedBytes());
  op.noMoreInput();
  EXPECT_TRUE(loser.expired());
  ASSERT_FALSE(first.expired());
  ASSERT_FALSE(second.expired());
  {
    auto output = op.getOutput();
    ASSERT_NE(output, nullptr);
    ASSERT_EQ(output->size(), 1);
    EXPECT_EQ(output->childAt(0)->asFlatVector<fv::StringView>()->valueAt(0).str(), "first");
    EXPECT_TRUE(first.expired());
  }
  EXPECT_FALSE(second.expired());
  task->requestCancel().wait();
  EXPECT_THROW(op.getOutput(), std::runtime_error);
  op.close();
  EXPECT_TRUE(second.expired());
  EXPECT_EQ(op.pool()->usedBytes(), 0);
  EXPECT_EQ(config.task_candidate_grant->usedBytes(), 0);
}

TEST_F(RetrievalMergeExecutionTest, RejectsSmallDictionaryRetainingAnOversizePayload) {
  namespace fv = facebook::velox;
  fv::test::VectorMaker maker(pool_.get());
  auto backing = maker.flatVector<int64_t>(std::vector<int64_t>(8192, 123));
  auto indices = fv::allocateIndices(1, pool_.get());
  indices->asMutable<fv::vector_size_t>()[0] = 4096;
  auto batch = maker.rowVector({"stable_key", "score", "source_id", "payload"},
      {maker.flatVector<std::string>({"key"}), maker.flatVector<double>({1}),
       maker.flatVector<std::string>({"text"}), fv::BaseVector::wrapInDictionary(nullptr, indices, 1, backing)});
  const auto byteLimit = batch->estimateFlatSize();
  ASSERT_GT(batch->retainedSize(), byteLimit);
  auto values = std::make_shared<fv::core::ValuesNode>(
      "input", std::vector<RowVectorPtr>{batch}, false);
  RetrievalMergeConfig config{RetrievalMergeKind::kRrf, 1, 2, {0},
      {{"text", retrieval::ScoreDirection::kHigherIsBetter}}, 1, 100, byteLimit, 1, 60};
  auto node = std::make_shared<RetrievalMergeNode>("dictionary-budget", config, values);
  auto task = componentTask(node);
  fv::exec::DriverCtx context(task, 0, 0, 0, 0);
  RetrievalMergeOperator op(0, &context, node);
  EXPECT_THROW(op.addInput(batch), fv::VeloxUserError);
  op.close();
  EXPECT_EQ(op.pool()->usedBytes(), 0);
}

TEST_F(RetrievalMergeExecutionTest, OperatorsShareOneTaskLimitAcrossPoolsAndReleaseTheirCredit) {
  const auto leaf = pangrova::test::testLeafPool("siblingMerge");
  const auto alignment = pool_->alignment();
  auto taskGrant = std::make_shared<RetrievalCandidateGrant>(2 * alignment);
  RetrievalCandidateMemory left(pool_.get(), 2 * alignment, taskGrant);
  RetrievalCandidateMemory right(leaf.get(), 2 * alignment, taskGrant);
  resource::OwnerVector<char> rightRows(&right);
  {
    resource::OwnerVector<char> leftRows(&left);
    leftRows.reserve(1);
    rightRows.reserve(1);
    EXPECT_EQ(taskGrant->usedBytes(), 2 * alignment);
    EXPECT_THROW(rightRows.reserve(alignment + 1), facebook::velox::VeloxUserError);
    EXPECT_EQ(rightRows.capacity(), 1);
  }
  EXPECT_EQ(taskGrant->usedBytes(), alignment);
  resource::OwnerVector<char> next(&left);
  next.reserve(alignment);
  EXPECT_EQ(taskGrant->peakBytes(), 2 * alignment);
}

TEST_F(RetrievalMergeExecutionTest, ConcurrentTasksKeepFusionScratchAndCancellationIsolated) {
  namespace fv = facebook::velox;
  auto batch = candidates();
  auto values = std::make_shared<fv::core::ValuesNode>("input", std::vector<RowVectorPtr>{batch}, false);
  RetrievalMergeConfig config{RetrievalMergeKind::kRrf, 1, 2, {0},
      {{"text", retrieval::ScoreDirection::kHigherIsBetter},
       {"vector", retrieval::ScoreDirection::kLowerIsBetter}}, 2, 4, 1 << 20, 2, 60};
  // Measure the exact footprint of the accepted input on this Velox build.
  config.task_candidate_grant = std::make_shared<RetrievalCandidateGrant>(config.max_candidate_bytes);
  auto goodNode = std::make_shared<RetrievalMergeNode>("within-grant", config, values);
  auto goodTask = componentTask(goodNode);
  fv::exec::DriverCtx goodCtx(goodTask, 0, 0, 0, 0);
  RetrievalMergeOperator good(0, &goodCtx, goodNode);
  good.addInput(batch);
  const auto inputBytes = config.task_candidate_grant->usedBytes();
  EXPECT_EQ(inputBytes, std::max(batch->estimateFlatSize(), batch->retainedSize()) + good.pool()->usedBytes());

  config.task_candidate_grant = std::make_shared<RetrievalCandidateGrant>(config.task_candidate_grant->peakBytes());
  auto tightNode = std::make_shared<RetrievalMergeNode>("exhausted-grant", config, values);
  auto tightTask = componentTask(tightNode);
  fv::exec::DriverCtx tightCtx(tightTask, 0, 0, 0, 0);
  RetrievalMergeOperator tight(0, &tightCtx, tightNode);
  tight.addInput(batch);
  ASSERT_EQ(config.task_candidate_grant->usedBytes(), inputBytes);
  auto healthy = std::async(std::launch::async, [&] {
    good.noMoreInput();
    size_t rows = 0;
    while (auto output = good.getOutput()) rows += output->size();
    return rows;
  });
  EXPECT_THROW(tight.noMoreInput(), fv::VeloxUserError);
  tightTask->requestCancel().wait();
  tight.close();
  EXPECT_EQ(healthy.get(), 2);
  good.close();
  EXPECT_EQ(config.task_candidate_grant->usedBytes(), 0);
  EXPECT_EQ(goodNode->config().task_candidate_grant->usedBytes(), 0);
  EXPECT_EQ(good.pool()->usedBytes(), 0);
  EXPECT_EQ(tight.pool()->usedBytes(), 0);
}

TEST_F(RetrievalMergeExecutionTest, ValueIdentityFusesFlatAndDictionaryKeysWithEmbeddedNul) {
  namespace fv = facebook::velox;
  fv::test::VectorMaker maker(pool_.get());
  auto one = [&](fv::VectorPtr key, std::string source) {
    return maker.rowVector({"stable_key", "score", "source_id", "payload"},
        {std::move(key), maker.flatVector<double>({1}),
         maker.flatVector<std::string>({source}), maker.flatVector<std::string>({"payload"})});
  };
  const std::string key("foo\0bar", 7);
  auto indices = fv::allocateIndices(1, pool_.get());
  indices->asMutable<fv::vector_size_t>()[0] = 1;
  auto dictionary = fv::BaseVector::wrapInDictionary(nullptr, indices, 1,
      maker.flatVector<std::string>({"foo", key}));
  auto values = std::make_shared<fv::core::ValuesNode>("inputs",
      std::vector<RowVectorPtr>{one(maker.flatVector<std::string>({key}), "text"),
          one(dictionary, "vector"), one(maker.flatVector<std::string>({"foo"}), "third")}, false);
  RetrievalMergeConfig config{RetrievalMergeKind::kRrf, 1, 2, {0},
      {{"text", retrieval::ScoreDirection::kHigherIsBetter},
       {"vector", retrieval::ScoreDirection::kHigherIsBetter},
       {"third", retrieval::ScoreDirection::kHigherIsBetter}}, 3, 3, 1 << 20, 3, 60};
  const auto rows = execute(std::make_shared<RetrievalMergeNode>("mixed-encodings", config, values));
  ASSERT_EQ(rows.size(), 2);
  EXPECT_EQ(rows[0].key, key);
  EXPECT_DOUBLE_EQ(rows[0].score, 2.0 / 61);
  EXPECT_EQ(rows[1].key, "foo");
}

TEST_F(RetrievalMergeExecutionTest, RrfRunsAsARealVeloxOperator) {
  auto values = std::make_shared<facebook::velox::core::ValuesNode>(
      "candidate-values", std::vector<RowVectorPtr>{candidates()}, true);
  RetrievalMergeConfig config{
      RetrievalMergeKind::kRrf,
      1,
      2,
      {0},
      {{"vector", pangrova::retrieval::ScoreDirection::kLowerIsBetter, 1.0},
       {"text", pangrova::retrieval::ScoreDirection::kHigherIsBetter, 1.0}},
      2,
      100,
      1024 * 1024,
      2,
      60};
  auto merge = std::make_shared<RetrievalMergeNode>(
      "native-rrf", std::move(config), values);

  auto rows = execute(merge);

  ASSERT_EQ(rows.size(), 2);
  EXPECT_EQ(rows[0].key, "b");
  EXPECT_EQ(rows[0].source, "text");
  EXPECT_EQ(rows[0].payload, "text-b");
  EXPECT_NEAR(rows[0].score, 1.0 / 61.0 + 1.0 / 62.0, 1e-12);
  EXPECT_EQ(rows[1].key, "a");
  EXPECT_NEAR(rows[1].score, 1.0 / 61.0, 1e-12);
}

TEST_F(RetrievalMergeExecutionTest, LinearRunsAsARealVeloxOperator) {
  auto values = std::make_shared<facebook::velox::core::ValuesNode>(
      "candidate-values", std::vector<RowVectorPtr>{candidates()}, true);
  RetrievalMergeConfig config{
      RetrievalMergeKind::kLinear,
      1,
      2,
      {0},
      {{"vector", pangrova::retrieval::ScoreDirection::kLowerIsBetter, 0.7},
       {"text", pangrova::retrieval::ScoreDirection::kHigherIsBetter, 0.3}},
      3,
      100,
      1024 * 1024,
      2,
      0};
  auto merge = std::make_shared<RetrievalMergeNode>(
      "native-linear", std::move(config), values);

  auto rows = execute(merge);

  ASSERT_EQ(rows.size(), 3);
  EXPECT_EQ(rows[0].key, "a");
  EXPECT_NEAR(rows[0].score, 0.7, 1e-12);
  EXPECT_EQ(rows[1].key, "b");
  EXPECT_NEAR(rows[1].score, 0.3, 1e-12);
  EXPECT_EQ(rows[2].key, "c");
  EXPECT_NEAR(rows[2].score, 0.0, 1e-12);
}

TEST_F(RetrievalMergeExecutionTest, PhysicalIdentityPreservesDomainsAndFusesOnlyTheSameSourceRow) {
  facebook::velox::test::VectorMaker maker(pool_.get());
  auto batch = maker.rowVector(
      {"stable_key", "score", "source_id", "payload", std::string(kSourceIdColumnName),
       std::string(kSourceSnapshotColumnName), std::string(kSourceObjectIdColumnName),
       std::string(kPhysicalRowPositionColumnName)},
      {maker.flatVector<std::string>({"same", "same", "same", "same"}),
       maker.flatVector<double>({0.1, 0.2, 12.0, 11.0}),
       maker.flatVector<std::string>({"vector", "vector", "text", "text"}),
       maker.flatVector<std::string>({"same", "same", "same", "same"}),
       maker.flatVector<std::string>({"table", "table", "table", "table"}),
       maker.flatVector<std::string>({"snapshot-a", "snapshot-b", "snapshot-a", "snapshot-a"}),
       maker.flatVector<std::string>({"object-a", "object-a", "object-a", "object-b"}),
       maker.flatVector<int64_t>({7, 7, 7, 7})});
  auto values = std::make_shared<facebook::velox::core::ValuesNode>(
      "physical-candidates", std::vector<RowVectorPtr>{batch}, true);
  RetrievalMergeConfig config{RetrievalMergeKind::kRrf, 1, 2, {4, 5, 6, 7},
      {{"vector", pangrova::retrieval::ScoreDirection::kLowerIsBetter, 1.0},
       {"text", pangrova::retrieval::ScoreDirection::kHigherIsBetter, 1.0}},
      4, 100, 1024 * 1024, 2, 60, true};
  auto merge = std::make_shared<RetrievalMergeNode>("physical-merge", std::move(config), values);
  auto rows = execute(merge);
  ASSERT_EQ(rows.size(), 3);
  EXPECT_EQ(rows[0].snapshot, "snapshot-a");
  EXPECT_EQ(rows[0].object, "object-a");
  EXPECT_EQ(rows[0].position, 7);
  EXPECT_NEAR(rows[0].score, 2.0 / 61.0, 1e-12);
  std::set<std::pair<std::string, std::string>> identities;
  for (const auto& row : rows) {
    EXPECT_EQ(row.key, "same");
    EXPECT_EQ(row.payload, "same");
    EXPECT_EQ(row.position, 7);
    identities.emplace(row.snapshot, row.object);
  }
  EXPECT_EQ(identities, (std::set<std::pair<std::string, std::string>>{
      {"snapshot-a", "object-a"}, {"snapshot-a", "object-b"}, {"snapshot-b", "object-a"}}));
}

TEST_F(RetrievalMergeExecutionTest, NestedDictionaryPhysicalKeysMatchFlatBatches) {
  namespace fv = facebook::velox;
  fv::test::VectorMaker maker(pool_.get());
  constexpr fv::vector_size_t kRows = 512;
  constexpr fv::vector_size_t kShift = 13;
  auto reverse = fv::allocateIndices(kRows, pool_.get());
  auto rotate = fv::allocateIndices(kRows, pool_.get());
  for (fv::vector_size_t row = 0; row < kRows; ++row) {
    reverse->asMutable<fv::vector_size_t>()[row] = kRows - 1 - row;
    rotate->asMutable<fv::vector_size_t>()[row] = (row + kShift) % kRows;
  }
  auto encode = [&](fv::VectorPtr flat, bool dictionary) -> fv::VectorPtr {
    if (!dictionary) return flat;
    // Two dictionary levels compose into a nonidentity mapping. The flat
    // counterpart below generates the same logical order independently.
    auto inner = fv::BaseVector::wrapInDictionary(nullptr, reverse, kRows, std::move(flat));
    auto outer = fv::BaseVector::wrapInDictionary(nullptr, rotate, kRows, std::move(inner));
    EXPECT_EQ(outer->encoding(), fv::VectorEncoding::Simple::DICTIONARY);
    EXPECT_TRUE(outer->valueVector());
    if (outer->valueVector()) {
      EXPECT_EQ(outer->valueVector()->encoding(), fv::VectorEncoding::Simple::DICTIONARY);
    }
    return outer;
  };
  auto batch = [&](std::string source, bool dictionary) {
    std::vector<double> scores;
    std::vector<std::string> payloads, tables, snapshots, objects;
    std::vector<int64_t> positions;
    for (fv::vector_size_t row = 0; row < kRows; ++row) {
      scores.push_back(source == "vector" ? 0.1 + row / 1000.0 : 1.0 + row);
      payloads.push_back("payload-" + std::to_string(row));
      const auto physical = dictionary ? row : kRows - 1 - (row + kShift) % kRows;
      tables.push_back("table-" + std::to_string(physical / 256));
      snapshots.push_back("snapshot-" + std::to_string((physical / 128) % 2));
      objects.push_back("object-" + std::to_string((physical / 32) % 4));
      positions.push_back(physical % 32);
    }
    return maker.rowVector(
        {"stable_key", "score", "source_id", "payload", std::string(kSourceIdColumnName),
         std::string(kSourceSnapshotColumnName), std::string(kSourceObjectIdColumnName),
         std::string(kPhysicalRowPositionColumnName)},
        {maker.flatVector<std::string>(std::vector<std::string>(kRows, "same")),
         maker.flatVector<double>(scores),
         maker.flatVector<std::string>(std::vector<std::string>(kRows, source)),
         maker.flatVector<std::string>(payloads),
         encode(maker.flatVector<std::string>(tables), dictionary),
         encode(maker.flatVector<std::string>(snapshots), dictionary),
         encode(maker.flatVector<std::string>(objects), dictionary),
         encode(maker.flatVector<int64_t>(positions), dictionary)});
  };
  auto run = [&](RetrievalMergeKind kind, bool dictionary) {
    auto values = std::make_shared<fv::core::ValuesNode>("physical-key-inputs",
        std::vector<RowVectorPtr>{batch("vector", dictionary), batch("text", dictionary)}, false);
    RetrievalMergeConfig config{kind, 1, 2, {4, 5, 6, 7},
        {{"vector", retrieval::ScoreDirection::kLowerIsBetter, 1.0},
         {"text", retrieval::ScoreDirection::kHigherIsBetter, 1.0}},
        kRows, 2 * kRows, 16 * 1024 * 1024, 2, 60, true};
    return execute(std::make_shared<RetrievalMergeNode>("physical-key-merge", config, values));
  };
  for (auto kind : {RetrievalMergeKind::kRrf, RetrievalMergeKind::kLinear}) {
    const auto flat = run(kind, false);
    const auto encoded = run(kind, true);
    // The two sources overlap on all physical rows; the other identity
    // domains remain distinct even though every visible stable key is equal.
    ASSERT_EQ(flat.size(), kRows);
    ASSERT_EQ(encoded.size(), flat.size());
    for (size_t row = 0; row < flat.size(); ++row) {
      EXPECT_EQ(encoded[row].key, flat[row].key);
      EXPECT_EQ(encoded[row].snapshot, flat[row].snapshot);
      EXPECT_EQ(encoded[row].object, flat[row].object);
      EXPECT_EQ(encoded[row].position, flat[row].position);
      EXPECT_EQ(encoded[row].source, flat[row].source);
      EXPECT_EQ(encoded[row].payload, flat[row].payload);
      EXPECT_DOUBLE_EQ(encoded[row].score, flat[row].score);
    }
  }
}

TEST_F(RetrievalMergeExecutionTest, PhysicalRankTiesUseTopNLexicalObjectOrder) {
  facebook::velox::test::VectorMaker maker(pool_.get());
  auto batch = maker.rowVector(
      {"stable_key", "score", "source_id", "payload", std::string(kSourceIdColumnName),
       std::string(kSourceSnapshotColumnName), std::string(kSourceObjectIdColumnName),
       std::string(kPhysicalRowPositionColumnName)},
      {maker.flatVector<std::string>({"same", "same", "same", "same", "same", "same"}),
       maker.flatVector<double>({0.25, 0.25, 0.25, 5.0, 5.0, 5.0}),
       maker.flatVector<std::string>({"vector", "vector", "vector", "text", "text", "text"}),
       maker.flatVector<std::string>({"same", "same", "same", "same", "same", "same"}),
       maker.flatVector<std::string>({"table", "table", "table", "table", "table", "table"}),
       maker.flatVector<std::string>({"snap", "snap", "snap", "snap", "snap", "snap"}),
       maker.flatVector<std::string>({"z", "aa", "a", "a", "z", "aa"}),
       maker.flatVector<int64_t>({0, 0, 0, 0, 0, 0})});
  auto values = std::make_shared<facebook::velox::core::ValuesNode>(
      "physical-tie-candidates", std::vector<RowVectorPtr>{batch}, true);
  RetrievalMergeConfig config{RetrievalMergeKind::kRrf, 1, 2, {4, 5, 6, 7},
      {{"vector", pangrova::retrieval::ScoreDirection::kLowerIsBetter, 1.0},
       {"text", pangrova::retrieval::ScoreDirection::kHigherIsBetter, 1.0}},
      2, 100, 1024 * 1024, 2, 60, true};
  auto merge = std::make_shared<RetrievalMergeNode>("physical-tie-merge", std::move(config), values);
  auto rows = execute(merge);
  ASSERT_EQ(rows.size(), 2);
  EXPECT_EQ(rows[0].object, "a");
  EXPECT_EQ(rows[1].object, "aa");
  EXPECT_NEAR(rows[0].score, 2.0 / 61.0, 1e-12);
  EXPECT_NEAR(rows[1].score, 2.0 / 62.0, 1e-12);
}

}  // namespace
}  // namespace pangrova::velox::test
