#include <arrow/io/file.h>
#include <arrow/array/array_nested.h>
#include <arrow/io/memory.h>
#include <arrow/util/key_value_metadata.h>
#include "TestTempDirectory.h"
#include "velox/expression/FunctionRegistrySnapshot.h"
#include <arrow/ipc/reader.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <openssl/evp.h>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "TestMemoryHelper.h"
#include "capabilities/artifact/ArtifactWorkReportState.h"
#include "capabilities/artifact/GeneratedValueSegment.h"
#include "engine/resource/artifact/cache/ImmutableArtifactCache.h"
#include "engine/resource/ExactObjectRoute.h"
#include "capabilities/artifact/ImmutableArtifactWriter.h"
#include "capabilities/artifact/RowLocatorSidecar.h"
#include "capabilities/artifact/TabularExportWriter.h"
#include "capabilities/artifact/TrainingReadOperator.h"
#include "engine/observability/ColumnarReadMetrics.h"
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "capabilities/capability/FunctionContractEncoding.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/columnar/StorageLogicalTypeContract.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "jni/RuntimeInitializer.h"
#include "indexing/text/bm25/Bm25Analyzer.h"
#include "indexing/text/bm25/Bm25CorpusStats.h"
#include "indexing/text/bm25/Bm25Segment.h"
#include "vector/hnsw/HnswIndex.h"
#include "vector/ivfpq/IvfPqIndex.h"
#include "engine/velox/connector/PangrovaTableHandle.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/QueryCtx.h"
#include "velox/exec/Task.h"
#include "engine/velox/plan/ArtifactBuildOperator.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"

namespace pangrova::velox::test {
namespace {

class ArtifactCacheGuard final {
 public:
  explicit ArtifactCacheGuard(const std::filesystem::path& root) {
    if (!resource::ImmutableArtifactCache::instance().enabled()) {
      resource::ImmutableArtifactCache::instance().configure(root.string(),
                                                             8 * 1024 * 1024);
      owns_cache_ = true;
    }
  }

  ~ArtifactCacheGuard() {
    if (owns_cache_) {
      resource::ImmutableArtifactCache::instance().shutdown();
    }
  }

 private:
  bool owns_cache_{false};
};

class ArtifactBuildExecutionTest : public ::testing::Test {
 protected:
  static void TearDownTestSuite() { pool_.reset(); }

  static void SetUpTestSuite() {
    pool_ = pangrova::test::testLeafPool("ArtifactBuildExecutionTest");
  }

  static std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
};

std::shared_ptr<facebook::velox::memory::MemoryPool>
    ArtifactBuildExecutionTest::pool_;

constexpr uint64_t kArtifactObjectBudget = 8U * 1024U * 1024U;

void bindVersionedTestArtifact(ArtifactBuildConfig& config, const std::filesystem::path& root) {
  const auto* endpoint = std::getenv("PANGROVA_NATIVE_TEST_ARTIFACT_S3");
  if (!endpoint || !std::string_view(endpoint).starts_with("https://127.0.0.1:")) {
    throw std::runtime_error("Artifact tests require bin/run-native-tests.py and its private versioned S3 fixture");
  }
  const std::string prefix = "warehouse/" + root.filename().string();
  const std::string warehouse = "s3://fixture-bucket/warehouse";
  config.output.set_staging_uri("s3://fixture-bucket/" + prefix);
  auto* authority = config.output.mutable_storage_authority();
  authority->set_root_uri(config.output.staging_uri());
  authority->set_require_s3_version(true);
  auto* catalog = authority->mutable_catalog();
  catalog->set_catalog_name("fixture");
  catalog->set_connector_provider("iceberg");
  catalog->set_catalog_revision(1);
  catalog->set_catalog_incarnation_id("fixture");
  catalog->mutable_configuration_fingerprint()->set_algorithm(protocol::v2::Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(std::string(32, 'a'));
  std::string framed;
  const std::array<std::string_view, 11> fields{
      "pangrova-object-route-v1", "artifact-generation-v2", "S3", "fixture-bucket", prefix,
      endpoint, "us-east-1", prefix, "true", "", ""};
  for (auto field : fields) {
    const auto length = static_cast<uint32_t>(field.size());
    for (int shift : {24, 16, 8, 0}) framed.push_back(static_cast<char>((length >> shift) & 0xff));
    framed.append(field);
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> scope{};
  unsigned int scopeSize = 0;
  if (EVP_Digest(framed.data(), framed.size(), scope.data(), &scopeSize, EVP_sha256(), nullptr) != 1
      || scopeSize != 32) {
    throw std::runtime_error("Failed recording fixture's exact S3 object route scope");
  }
  authority->set_exact_revision_scope_sha256(std::string(reinterpret_cast<const char*>(scope.data()), scopeSize));
  protocol::v2::ObjectStoreExecutionBinding storage;
  *storage.mutable_catalog() = *catalog;
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri(warehouse);
  auto* settings = storage.mutable_s3();
  settings->set_endpoint(endpoint);
  settings->set_region("us-east-1");
  settings->set_path_style_access(true);
  settings->set_tls_enabled(true);
  settings->set_access_key("fixture-only");
  settings->set_secret_key("fixture-only");
  config.task.tenant_id = storage.tenant_id();
  config.task.storage_binding = storage.SerializeAsString();
  config.task.max_object_store_read_bytes = kArtifactObjectBudget;
  config.task.read_budget = std::make_shared<resource::TaskObjectReadBudget>(
      kArtifactObjectBudget, config.task.tenant_id);
}

resource::MaterializedArtifact reopenVersionedTestArtifact(
    const ArtifactBuildConfig& config, const protocol::v2::ArtifactObject& output,
    const std::shared_ptr<resource::TaskObjectReadBudget>& reader) {
  return resource::ImmutableArtifactCache::instance().materialize(output, kArtifactObjectBudget, reader,
      config.task.storage_binding, config.output.storage_authority().SerializeAsString());
}

TEST(ImmutableArtifactObjectTest, RetainsTheActualOriginalStorageReceipt) {
  const std::string digest(32, 'a');
  const std::string local_uri = "/warehouse/generation/output.bin";
  const artifact::ImmutableArtifactObject local(local_uri, digest, 128);
  EXPECT_EQ(local.uri(), local_uri);
  EXPECT_EQ(local.sha256(), digest);
  EXPECT_EQ(local.sizeBytes(), 128);
  EXPECT_EQ(local.revision(), nullptr);
  for (const auto provider : {resource::ArtifactObjectProvider::S3, resource::ArtifactObjectProvider::OSS}) {
    const auto uri = (provider == resource::ArtifactObjectProvider::S3 ? "s3://bucket" : "oss://bucket")
        + local_uri;
    const resource::ArtifactObjectRevision original(provider, uri, "recorded-original", 128, digest);
    const artifact::ImmutableArtifactObject stored(original);
    ASSERT_NE(stored.revision(), nullptr);
    EXPECT_EQ(stored.revision()->provider(), provider);
    EXPECT_EQ(stored.revision()->version(), original.version());
    EXPECT_EQ(stored.uri(), original.uri());
    EXPECT_EQ(stored.sha256(), original.sha256());
    EXPECT_EQ(stored.sizeBytes(), original.size());
  }
}

TEST_F(ArtifactBuildExecutionTest, BuildsImmutableDiskAnnWorkPageAndReport) {
  pangrova::test::TestTempDirectory directory;
  facebook::velox::test::VectorMaker maker(pool_.get());
  auto input = maker.rowVector(
      {std::string(kPhysicalRowPositionColumnName), "embedding"},
      {maker.flatVector<int64_t>({0, 1, 2, 3}),
       maker.arrayVector<float>({{1.0F, 0.0F, 0.0F, 0.0F},
                                 {0.0F, 1.0F, 0.0F, 0.0F},
                                 {0.0F, 0.0F, 1.0F, 0.0F},
                                 {0.0F, 0.0F, 0.0F, 1.0F}})});
  auto values = std::make_shared<facebook::velox::core::ValuesNode>(
      "artifact-values", std::vector<facebook::velox::RowVectorPtr>{input},
      true);

  ArtifactBuildConfig config;
  config.output.set_artifact_id("index-1");
  config.output.set_artifact_type("VECTOR_INDEX");
  config.output.set_generation("7");
  config.output.set_source_id("catalog.schema.items");
  config.output.set_source_snapshot("snapshot-7");
  *config.output.mutable_format() = capability::diskAnnArtifactFormat();
  *config.output.mutable_row_locator() =
      capability::physicalRowLocatorContract();
  config.output.add_expected_source_object_ids("source-file-1");
  config.output.set_publication_fencing_token(13);
  config.output.set_work_unit_id("page-1");
  config.output.set_idempotency_key("job-1:page-1:generation-7");
  config.task.job_id = "job-1";
  config.task.page_id = "page-1";
  config.task.fencing_token = 13;
  config.task.scratch_directory = (directory.path() / "scratch").string();
  config.task.max_input_bytes = 8 * 1024 * 1024;
  config.task.max_spill_bytes = 8 * 1024 * 1024;
  config.task.max_object_store_write_bytes = 8 * 1024 * 1024;
  config.task.report_state =
      std::make_shared<artifact::ArtifactWorkReportState>();
  config.row_position_channel = 0;
  config.vector_channel = 1;
  config.max_rows = 100;
  config.diskann.dimension = 4;
  config.diskann.maxDegree = 2;
  config.diskann.searchListSize = 4;
  config.diskann.pqSubvectors = 1;
  config.diskann.pqBitsPerCode = 2;
  config.diskann.beamWidth = 2;
  bindVersionedTestArtifact(config, directory.path());
  ArtifactCacheGuard cache(directory.path() / "index-cache");

  auto sink =
      std::make_shared<ArtifactBuildNode>("artifact-build-1", config, values);
  auto query_context = facebook::velox::core::QueryCtx::create(
      pangrova::jni::globalExecutor().get(),
      facebook::velox::core::QueryConfig({{"require_function_registry_snapshot", "true"}},
          facebook::velox::exec::FunctionRegistrySnapshot::capture()));
  auto task = facebook::velox::exec::Task::create(
      "artifact-build-execution-test",
      facebook::velox::core::PlanFragment{sink}, 0, std::move(query_context),
      facebook::velox::exec::Task::ExecutionMode::kParallel,
      [](facebook::velox::RowVectorPtr, bool,
         facebook::velox::ContinueFuture*) {
        return facebook::velox::exec::BlockingReason::kNotBlocked;
      });
  task->start(2);
  task->taskCompletionFuture().wait();
  ASSERT_FALSE(task->error()) << task->errorMessage();
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (task->numRunningDrivers() != 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  ASSERT_EQ(task->numRunningDrivers(), 0);

  auto report = config.task.report_state->snapshot();
  ASSERT_TRUE(report.has_value());
  EXPECT_EQ(report->job_id(), "job-1");
  EXPECT_EQ(report->page_id(), "page-1");
  EXPECT_EQ(report->fencing_token(), 13);
  ASSERT_EQ(report->outputs_size(), 3);
  EXPECT_EQ(report->outputs(0).object_role(), "DISKANN_GRAPH");
  EXPECT_EQ(report->outputs(1).object_role(), "RAW_VECTORS");
  EXPECT_EQ(report->outputs(2).object_role(), "ROW_LOCATORS");
  auto reader = std::make_shared<resource::TaskObjectReadBudget>(kArtifactObjectBudget, config.task.tenant_id);
  for (const auto& output : report->outputs()) {
    EXPECT_EQ(output.checksum().digest().size(), 32);
    ASSERT_TRUE(output.has_exact_revision());
    EXPECT_EQ(output.exact_revision().provider(), protocol::v2::ExactObjectRevisionRef::PROVIDER_S3);
    EXPECT_FALSE(output.s3_version_id().empty());
    EXPECT_EQ(output.exact_revision().version_id(), output.s3_version_id());
    EXPECT_EQ(output.row_count(), 4);
    auto physical = reopenVersionedTestArtifact(config, output, reader);
    EXPECT_EQ(std::filesystem::file_size(physical.local_path), output.size_bytes());
    if (output.object_role() == "ROW_LOCATORS") {
      EXPECT_EQ(artifact::RowLocatorSidecar::readPhysicalRowPositions(physical.local_path, 4),
                (std::vector<uint64_t>{0, 1, 2, 3}));
    }
  }
  EXPECT_GT(reader->snapshot().requested_bytes, 0);
  auto missingVersion = report->outputs(0);
  missingVersion.clear_exact_revision();
  missingVersion.clear_s3_version_id();
  EXPECT_THROW((void)reopenVersionedTestArtifact(config, missingVersion, reader), std::invalid_argument);
  EXPECT_EQ(report->report_checksum().digest().size(), 32);
  EXPECT_GT(report->usage().object_store_write_bytes(), 0);
}

TEST_F(ArtifactBuildExecutionTest, BuildsImmutableHnswAndIvfPqWorkPages) {
  for (const bool hnsw : {true, false}) {
    for (const auto metric :
         {vector::DistanceMetric::L2, vector::DistanceMetric::COSINE,
          vector::DistanceMetric::INNER_PRODUCT}) {
      pangrova::test::TestTempDirectory directory;
      facebook::velox::test::VectorMaker maker(pool_.get());
      auto first = maker.rowVector(
          {std::string(kPhysicalRowPositionColumnName), "embedding"},
          {maker.flatVector<int64_t>({10}),
           maker.arrayVector<float>({{1.0F, 0.0F, 0.0F, 0.0F}})});
      auto second = maker.rowVector(
          {std::string(kPhysicalRowPositionColumnName), "embedding"},
          {maker.flatVector<int64_t>({20, 30}),
           maker.arrayVector<float>({{0.0F, 1.0F, 0.0F, 0.0F},
                                     {0.0F, 0.0F, 1.0F, 0.0F}})});
      auto third = maker.rowVector(
          {std::string(kPhysicalRowPositionColumnName), "embedding"},
          {maker.flatVector<int64_t>({40}),
           maker.arrayVector<float>({{0.0F, 0.0F, 0.0F, 1.0F}})});
      auto values = std::make_shared<facebook::velox::core::ValuesNode>(
          "artifact-values", std::vector<facebook::velox::RowVectorPtr>{first, second, third},
          true);

      ArtifactBuildConfig config;
      config.kind = hnsw ? ArtifactBuildKind::HNSW : ArtifactBuildKind::IVF_PQ;
      config.output.set_artifact_id("index-1");
      config.output.set_artifact_type("VECTOR_INDEX");
      config.output.set_generation("7");
      config.output.set_source_id("catalog.schema.items");
      config.output.set_source_snapshot("snapshot-7");
      *config.output.mutable_format() = hnsw
                                            ? capability::hnswArtifactFormat()
                                            : capability::ivfPqArtifactFormat();
      *config.output.mutable_row_locator() =
          capability::physicalRowLocatorContract();
      config.output.add_expected_source_object_ids("source-file-1");
      config.output.set_publication_fencing_token(13);
      config.output.set_work_unit_id("page-1");
      config.output.set_idempotency_key("job-1:page-1:generation-7");
      config.task.job_id = "job-1";
      config.task.page_id = "page-1";
      config.task.fencing_token = 13;
      config.task.scratch_directory = (directory.path() / "scratch").string();
      config.task.max_input_bytes = 8 * 1024 * 1024;
      config.task.max_spill_bytes = 8 * 1024 * 1024;
      config.task.max_object_store_write_bytes = 8 * 1024 * 1024;
      config.task.report_state =
          std::make_shared<artifact::ArtifactWorkReportState>();
      config.row_position_channel = 0;
      config.vector_channel = 1;
      config.max_rows = 100;
      config.hnsw = {4, 2, 4, metric};
      config.ivf_pq = {4, 4, 1, 2, 4, 4, metric};

      bindVersionedTestArtifact(config, directory.path());
      ArtifactCacheGuard cache(directory.path() / "index-cache");
      auto sink = std::make_shared<ArtifactBuildNode>(
          hnsw ? "artifact-build-hnsw" : "artifact-build-ivfpq", config,
          values);
      auto query_context = facebook::velox::core::QueryCtx::create(
          pangrova::jni::globalExecutor().get(),
          facebook::velox::core::QueryConfig({{"require_function_registry_snapshot", "true"}},
              facebook::velox::exec::FunctionRegistrySnapshot::capture()));
      auto task = facebook::velox::exec::Task::create(
          hnsw ? "artifact-build-hnsw-test" : "artifact-build-ivfpq-test",
          facebook::velox::core::PlanFragment{sink}, 0,
          std::move(query_context),
          facebook::velox::exec::Task::ExecutionMode::kParallel,
          [](facebook::velox::RowVectorPtr, bool,
             facebook::velox::ContinueFuture*) {
            return facebook::velox::exec::BlockingReason::kNotBlocked;
          });
      task->start(2);
      task->taskCompletionFuture().wait();
      ASSERT_FALSE(task->error()) << task->errorMessage();

      auto report = config.task.report_state->snapshot();
      ASSERT_TRUE(report.has_value());
      ASSERT_EQ(report->outputs_size(), 3);
      EXPECT_EQ(report->outputs(0).object_role(),
                hnsw ? "HNSW_GRAPH" : "IVF_PQ_INDEX");
      EXPECT_EQ(report->outputs(1).object_role(), "RAW_VECTORS");
      EXPECT_EQ(report->outputs(2).object_role(), "ROW_LOCATORS");
      EXPECT_GE(report->usage().peak_native_memory_bytes(), 4 * 4 * sizeof(float));
      EXPECT_LE(report->usage().peak_native_memory_bytes(), config.task.max_input_bytes);
      auto reader = std::make_shared<resource::TaskObjectReadBudget>(
          kArtifactObjectBudget, config.task.tenant_id);
      const auto index = reopenVersionedTestArtifact(config, report->outputs(0), reader);
      const auto vectors = reopenVersionedTestArtifact(config, report->outputs(1), reader);
      const auto locators = reopenVersionedTestArtifact(config, report->outputs(2), reader);
      EXPECT_EQ(std::filesystem::file_size(vectors.local_path), report->outputs(1).size_bytes());
      EXPECT_GT(reader->snapshot().requested_bytes, 0);
      EXPECT_EQ(artifact::RowLocatorSidecar::readPhysicalRowPositions(
                    locators.local_path, 4),
                (std::vector<uint64_t>{10, 20, 30, 40}));
      if (hnsw) {
        vector::hnsw::HnswIndex loaded({4, 2, 2});
        ASSERT_TRUE(loaded.load(index.local_path, 1024 * 1024));
        EXPECT_EQ(loaded.size(), 4);
        EXPECT_EQ(loaded.metric(), metric);
      } else {
        vector::ivfpq::IvfPqIndex loaded({4, 1, 1, 1, 1, 1});
        ASSERT_TRUE(loaded.load(index.local_path, 1024 * 1024));
        EXPECT_EQ(loaded.size(), 4);
        EXPECT_EQ(loaded.metric(), metric);
      }
    }
  }
}

TEST_F(ArtifactBuildExecutionTest, BuildsImmutableGeneratedValuesAndLocators) {
  unsigned scenario = 0;
  for (const auto& validity :
       {std::vector<uint8_t>{1, 1}, std::vector<uint8_t>{0, 1},
        std::vector<uint8_t>{0, 0}, std::vector<uint8_t>{0, 0}, std::vector<uint8_t>{1, 1}}) {
    const auto current = scenario++;
    const bool denied = current == 3;
    const bool wrong_format = current == 4;
    const std::string source_object = scenario == 1
        ? std::string(300, 's')
        : "source-file-9";
    pangrova::test::TestTempDirectory directory;
    facebook::velox::test::VectorMaker maker(pool_.get());
    auto first = maker.rowVector(
        {std::string(kPhysicalRowPositionColumnName), "generated_value", "model_input"},
        {maker.flatVector<int64_t>({3}),
         maker.arrayVector<float>({{1.0F, 2.0F}}), maker.flatVector<std::string>({"alpha"})});
    auto second = maker.rowVector(
        {std::string(kPhysicalRowPositionColumnName), "generated_value", "model_input"},
        {maker.flatVector<int64_t>({8}),
         maker.arrayVector<float>({{3.0F, 4.0F}}), maker.flatVector<std::string>({"beta"})});
    first->childAt(1)->setNull(0, validity[0] == 0);
    second->childAt(1)->setNull(0, validity[1] == 0);
    first->childAt(2)->setNull(0, validity[0] == 0);
    second->childAt(2)->setNull(0, validity[1] == 0);
    auto values = std::make_shared<facebook::velox::core::ValuesNode>(
        "generated-values", std::vector<facebook::velox::RowVectorPtr>{first, second},
        true);

    ArtifactBuildConfig config;
    config.kind = ArtifactBuildKind::GENERATED_VALUES;
    config.output.set_artifact_id("generated-column-1");
    config.output.set_artifact_type("GENERATED_COLUMN_VALUES");
    config.output.set_generation("9");
    config.output.set_source_id("catalog.schema.items");
    config.output.set_source_snapshot("snapshot-9");
    config.output.set_staging_uri((directory.path() / "objects").string());
    *config.output.mutable_format() =
        wrong_format ? capability::historicalGeneratedValuesArtifactFormat() : capability::generatedValuesArtifactFormat();
    *config.output.mutable_row_locator() =
        capability::physicalRowLocatorContract();
    config.output.add_expected_source_object_ids(source_object);
    config.output.set_publication_fencing_token(23);
    config.output.set_work_unit_id("page-9");
    config.output.set_idempotency_key("job-9:page-9:generation-9");
    config.task.job_id = "job-9";
    config.task.page_id = "page-9";
    config.task.fencing_token = 23;
    config.task.scratch_directory = (directory.path() / "scratch").string();
    config.task.max_input_bytes = denied ? 1024 : 8 * 1024 * 1024;
    config.task.max_spill_bytes = 8 * 1024 * 1024;
    config.task.max_object_store_write_bytes = 8 * 1024 * 1024;
    config.task.report_state =
        std::make_shared<artifact::ArtifactWorkReportState>();
    config.row_position_channel = 0;
    config.generated_value_channel = 1;
    config.generated_input_channel = 2;
    config.generated_value_dimension = denied ? 2048 : 2;
    config.max_rows = 100;

    auto sink = std::make_shared<ArtifactBuildNode>(
        "artifact-build-generated-values", config, values);
    auto query_context = facebook::velox::core::QueryCtx::create(
        pangrova::jni::globalExecutor().get(),
        facebook::velox::core::QueryConfig({{"require_function_registry_snapshot", "true"}},
            facebook::velox::exec::FunctionRegistrySnapshot::capture()));
    auto task = facebook::velox::exec::Task::create(
        "artifact-build-generated-values-test",
        facebook::velox::core::PlanFragment{sink}, 0, std::move(query_context),
        facebook::velox::exec::Task::ExecutionMode::kParallel,
        [](facebook::velox::RowVectorPtr, bool,
           facebook::velox::ContinueFuture*) {
          return facebook::velox::exec::BlockingReason::kNotBlocked;
        });
    task->start(1);
    task->taskCompletionFuture().wait();
    if (denied || wrong_format) {
      ASSERT_TRUE(task->error());
      EXPECT_NE(task->errorMessage().find(
                    wrong_format ? "requires current witnessed artifact format"
                                 : "dense materialization exceeds memory grant"),
                std::string::npos);
      EXPECT_FALSE(config.task.report_state->snapshot().has_value());
      continue;
    }
    ASSERT_FALSE(task->error()) << task->errorMessage();

    auto report = config.task.report_state->snapshot();
    ASSERT_TRUE(report.has_value());
    ASSERT_EQ(report->outputs_size(), 2);
    EXPECT_EQ(report->outputs(0).object_role(), "GENERATED_VALUES");
    EXPECT_EQ(report->outputs(0).ordinal(), 0);
    EXPECT_EQ(report->outputs(1).object_role(), "ROW_LOCATORS");
    EXPECT_EQ(report->outputs(1).ordinal(), 1);
    for (const auto& output : report->outputs()) {
      EXPECT_EQ(output.source_object_id(), source_object);
      EXPECT_EQ(output.object_id().size(), 87);
      EXPECT_EQ(output.object_id().substr(0, 23), "artifact-object-sha256:");
      EXPECT_EQ(output.row_count(), 2);
      EXPECT_EQ(output.checksum().digest().size(), 32);
      EXPECT_EQ(std::filesystem::file_size(output.opaque_uri()),
                output.size_bytes());
    }
    EXPECT_NE(report->outputs(0).object_id(), report->outputs(1).object_id());
    artifact::GeneratedValueSegmentReader restored(report->outputs(0).opaque_uri(), 2, 2,
        report->outputs(0).size_bytes(), artifact::GeneratedValueSegment::kInputWitnessSchemaVersion);
    restored.validateAll();
    for (size_t row = 0; row < 2; ++row) {
      std::array<float, 2> actual{};
      EXPECT_EQ(restored.readRow(row, actual), validity[row] != 0);
      EXPECT_EQ(actual[0], validity[row] ? static_cast<float>(row * 2 + 1) : 0.0F);
      EXPECT_EQ(actual[1], validity[row] ? static_cast<float>(row * 2 + 2) : 0.0F);
      const auto witness = restored.readInputWitness(row);
      EXPECT_EQ(witness.present, validity[row]);
      // Independent known SHA-256 values of the actual source-map input.
      const auto expected = row == 0 ? std::string("\x8e\xd3\xf6\xad\x68\x5b\x95\x9e"
          "\xad\x70\x22\x51\x8e\x1a\xf7\x6c\xd8\x16\xf8\xe8\xec\x7c\xcd\xda"
          "\x1e\xd4\x01\x8e\x8f\x22\x23\xf8", 32)
          : std::string("\xf4\x4e\x64\xe7\x5f\x39\x48\xe9\xf7\x3f\x8d\xfa\x94\x72\x1c\x4c"
                        "\xe8\xcb\xb4\xf2\x65\xc4\x79\x0c\x70\x2b\x2d\x41\xcf\xbf\x27\x53", 32);
      EXPECT_EQ(std::string(reinterpret_cast<const char*>(witness.sha256.data()), witness.sha256.size()),
          validity[row] ? expected : std::string(32, '\0'));
    }
    EXPECT_EQ(artifact::RowLocatorSidecar::readPhysicalRowPositions(
                  report->outputs(1).opaque_uri(), 2),
              (std::vector<uint64_t>{3, 8}));
    EXPECT_EQ(report->report_checksum().digest().size(), 32);
    EXPECT_GE(report->usage().peak_native_memory_bytes(), 2 * 2 * sizeof(float));
    EXPECT_LE(report->usage().peak_native_memory_bytes(), config.task.max_input_bytes);
  }
}

TEST_F(ArtifactBuildExecutionTest, StreamsImmutableTabularExportAndReport) {
  pangrova::test::TestTempDirectory directory;
  facebook::velox::test::VectorMaker maker(pool_.get());
  auto first = maker.rowVector({"customer_id", "country"},
                               {maker.flatVector<int64_t>({1, 2}),
                                maker.flatVector<std::string>({"CN", "US"})});
  auto second = maker.rowVector(
      {"customer_id", "country"},
      {maker.flatVector<int64_t>({3}), maker.flatVector<std::string>({"SG"})});
  auto values = std::make_shared<facebook::velox::core::ValuesNode>(
      "tabular-export-values",
      std::vector<facebook::velox::RowVectorPtr>{first, second}, true);

  ArtifactBuildConfig config;
  config.kind = ArtifactBuildKind::TABULAR_EXPORT;
  config.output.set_artifact_id("feature-view-export-1");
  config.output.set_artifact_type("TABULAR_EXPORT");
  config.output.set_generation("11");
  config.output.set_source_id("lake.raw.customers");
  config.output.set_source_snapshot("41");
  config.output.set_staging_uri((directory.path() / "objects").string());
  *config.output.mutable_format() = capability::tabularExportFormat();
  config.output.set_work_kind(
      protocol::v2::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION);
  config.output.set_output_scope_id("page-11");
  config.output.set_publication_fencing_token(31);
  config.output.set_work_unit_id("page-11");
  config.output.set_idempotency_key("job-11:page-11:generation-11");
  config.task.job_id = "job-11";
  config.task.page_id = "page-11";
  config.task.fencing_token = 31;
  config.task.scratch_directory = (directory.path() / "scratch").string();
  config.task.max_input_bytes = 8 * 1024 * 1024;
  config.task.max_spill_bytes = 8 * 1024 * 1024;
  config.task.max_object_store_write_bytes = 8 * 1024 * 1024;
  config.task.report_state =
      std::make_shared<artifact::ArtifactWorkReportState>();
  config.max_rows = 100;

  auto sink = std::make_shared<ArtifactBuildNode>(
      "artifact-build-tabular-export", config, values);
  auto query_context = facebook::velox::core::QueryCtx::create(
      pangrova::jni::globalExecutor().get(),
      facebook::velox::core::QueryConfig({{"require_function_registry_snapshot", "true"}},
          facebook::velox::exec::FunctionRegistrySnapshot::capture()));
  auto task = facebook::velox::exec::Task::create(
      "artifact-build-tabular-export-test",
      facebook::velox::core::PlanFragment{sink}, 0, std::move(query_context),
      facebook::velox::exec::Task::ExecutionMode::kParallel,
      [](facebook::velox::RowVectorPtr, bool,
         facebook::velox::ContinueFuture*) {
        return facebook::velox::exec::BlockingReason::kNotBlocked;
      });
  task->start(1);
  task->taskCompletionFuture().wait();
  ASSERT_FALSE(task->error()) << task->errorMessage();

  auto report = config.task.report_state->snapshot();
  ASSERT_TRUE(report.has_value());
  ASSERT_EQ(report->outputs_size(), 1);
  EXPECT_TRUE(report->tabular_output_schema_sha256().empty());
  const auto& output = report->outputs(0);
  EXPECT_EQ(output.object_role(), "TABULAR_DATA");
  EXPECT_EQ(output.source_object_id(), "page-11");
  EXPECT_EQ(output.row_count(), 3);
  EXPECT_EQ(output.scope(), protocol::v2::ARTIFACT_OBJECT_SCOPE_WORK_UNIT);
  EXPECT_EQ(output.checksum().digest().size(), 32);
  EXPECT_EQ(std::filesystem::file_size(output.opaque_uri()),
            output.size_bytes());
  EXPECT_GT(report->usage().object_store_write_bytes(), 0);

  auto file = arrow::io::ReadableFile::Open(output.opaque_uri());
  ASSERT_TRUE(file.ok()) << file.status().ToString();
  auto reader = arrow::ipc::RecordBatchStreamReader::Open(*file);
  ASSERT_TRUE(reader.ok()) << reader.status().ToString();
  int64_t rows = 0;
  while (true) {
    auto batch = (*reader)->Next();
    ASSERT_TRUE(batch.ok()) << batch.status().ToString();
    if (!*batch) {
      break;
    }
    rows += (*batch)->num_rows();
  }
  EXPECT_EQ(rows, 3);
}

TEST_F(ArtifactBuildExecutionTest, ReadsNonzeroProjectedImmutableTabularRange) {
  pangrova::test::TestTempDirectory directory;
  ArtifactCacheGuard cache(directory.path() / "cache");
  namespace fv = facebook::velox;
  facebook::velox::test::VectorMaker maker(pool_.get());
  auto input = maker.rowVector({"customer_id", "country"},
      {maker.flatVector<int64_t>({10, 20, 30, 40, 50, 60}),
       maker.flatVectorNullable<std::string>({"CN", "SG", std::nullopt, "DE", "FR", "US"})});
  auto source_type = std::dynamic_pointer_cast<const fv::RowType>(input->type());
  auto output_type = fv::ROW({"country", "customer_id"}, {fv::VARCHAR(), fv::BIGINT()});
  const auto path = (directory.path() / "range.arrow").string();
  constexpr uint64_t budget = 8 * 1024 * 1024;
  {
    artifact::TabularExportWriter writer(path, pool_.get(), source_type, budget);
    writer.write(input);
    writer.finish();
  }
  const auto stored = artifact::ImmutableArtifactWriter::putFile(
      path, (directory.path() / "objects").string(), "TABULAR_DATA");

  protocol::v2::TrainingReadDetail detail;
  detail.set_plan_node_id("training-range");
  detail.set_read_id("read-immutable-range");
  detail.set_generation("11");
  detail.set_manifest_sha256(stored.sha256());
  auto* source_schema = detail.mutable_source_schema();
  source_schema->add_names("customer_id");
  source_schema->add_names("country");
  auto* fields = source_schema->mutable_struct_();
  fields->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
  fields->add_types()->mutable_i64()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
  fields->add_types()->mutable_string()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
  auto* output_schema = detail.mutable_output_schema();
  output_schema->add_names("country");
  output_schema->add_names("customer_id");
  output_schema->mutable_struct_()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
  *output_schema->mutable_struct_()->add_types() = fields->types(1);
  *output_schema->mutable_struct_()->add_types() = fields->types(0);
  detail.set_schema_sha256(capability::functionContractDigest(detail.source_schema()));
  *detail.mutable_format() = capability::tabularExportFormat();
  detail.add_projection("country");
  detail.add_projection("customer_id");
  detail.set_split_row_count(input->size());
  detail.set_range_start(1);
  detail.set_range_stop(5);
  auto* range = detail.add_object_ranges();
  range->set_start_row(1);
  range->set_stop_row(5);
  auto* object = range->mutable_object();
  object->set_object_id("immutable-range-object");
  object->set_source_object_id("page-11");
  object->set_object_role("TABULAR_DATA");
  object->set_scope(protocol::v2::ARTIFACT_OBJECT_SCOPE_WORK_UNIT);
  object->set_opaque_uri(stored.uri());
  object->set_size_bytes(stored.sizeBytes());
  object->set_row_count(input->size());
  object->mutable_checksum()->set_algorithm(protocol::v2::Checksum::ALGORITHM_SHA256);
  object->mutable_checksum()->set_digest(stored.sha256());

  const auto deadline_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      (std::chrono::system_clock::now() + std::chrono::minutes(1)).time_since_epoch()).count();
  auto context = std::make_shared<TrainingReadTaskContext>(TrainingReadTaskContext{
      detail.read_id(), deadline_ms, budget, budget,
      std::make_shared<resource::TaskObjectReadBudget>(budget)});
  auto node = std::make_shared<artifact::TrainingReadNode>(
      std::move(detail), source_type, output_type, context);
  auto query = fv::core::QueryCtx::create(pangrova::jni::globalExecutor().get(),
      fv::core::QueryConfig({{"require_function_registry_snapshot", "true"},
                            {"preferred_output_batch_rows", "2"}},
          fv::exec::FunctionRegistrySnapshot::capture()));
  std::vector<int64_t> ids;
  std::vector<std::optional<std::string>> countries;
  auto task = fv::exec::Task::create("training-range-execution-test",
      fv::core::PlanFragment{node}, 0, std::move(query),
      fv::exec::Task::ExecutionMode::kParallel,
      [&](fv::RowVectorPtr batch, bool, fv::ContinueFuture*) {
        if (batch) {
          auto* text = batch->childAt(0)->asFlatVector<fv::StringView>();
          auto* values = batch->childAt(1)->asFlatVector<int64_t>();
          for (fv::vector_size_t row = 0; row < batch->size(); ++row) {
            countries.push_back(text->isNullAt(row) ? std::nullopt :
                std::optional<std::string>(text->valueAt(row).str()));
            ids.push_back(values->valueAt(row));
          }
        }
        return fv::exec::BlockingReason::kNotBlocked;
      });
  task->start(1);
  task->taskCompletionFuture().wait();
  ASSERT_FALSE(task->error()) << task->errorMessage();
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (task->numRunningDrivers() != 0 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  ASSERT_EQ(task->numRunningDrivers(), 0);
  EXPECT_EQ(countries, (std::vector<std::optional<std::string>>{"SG", std::nullopt, "DE", "FR"}));
  EXPECT_EQ(ids, (std::vector<int64_t>{20, 30, 40, 50}));
  uint64_t copiedBytes = 0, offsetBytes = 0;
  const auto stats = task->taskStats();
  for (const auto& pipeline : stats.pipelineStats) {
    for (const auto& op : pipeline.operatorStats) {
      const auto copied = op.runtimeStats.find(std::string(observability::kColumnarReadCopiedBytes));
      if (copied != op.runtimeStats.end()) {
        EXPECT_EQ(copied->second.unit, fv::RuntimeCounter::Unit::kBytes);
        copiedBytes += copied->second.sum;
      }
      const auto offsets = op.runtimeStats.find(std::string(observability::kColumnarReadOffsetBytes));
      if (offsets != op.runtimeStats.end()) {
        EXPECT_EQ(offsets->second.unit, fv::RuntimeCounter::Unit::kBytes);
        offsetBytes += offsets->second.sum;
      }
    }
  }
  EXPECT_EQ(copiedBytes, 2);
  EXPECT_GT(offsetBytes, 0);
}

TEST_F(ArtifactBuildExecutionTest, PublishesSchemaBearingZeroRowTabularExport) {
  pangrova::test::TestTempDirectory directory;
  facebook::velox::test::VectorMaker maker(pool_.get());
  auto empty = maker.rowVector(
      {"customer_id", "country"},
      {maker.flatVector<int64_t>(std::vector<int64_t>{}),
       maker.flatVector<std::string>(std::vector<std::string>{})});
  auto values = std::make_shared<facebook::velox::core::ValuesNode>(
      "empty-tabular-export-values",
      std::vector<facebook::velox::RowVectorPtr>{empty}, true);

  ArtifactBuildConfig config;
  config.kind = ArtifactBuildKind::TABULAR_EXPORT;
  config.output.set_artifact_id("feature-view-export-empty");
  config.output.set_artifact_type("TABULAR_EXPORT");
  config.output.set_generation("12");
  config.output.set_source_id("lake.raw.customers");
  config.output.set_source_snapshot("42");
  config.output.set_staging_uri((directory.path() / "objects").string());
  *config.output.mutable_format() = capability::tabularExportFormat();
  config.output.set_work_kind(
      protocol::v2::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION);
  config.output.set_output_scope_id("page-empty");
  config.output.set_publication_fencing_token(32);
  config.output.set_work_unit_id("page-empty");
  config.output.set_idempotency_key("job-empty:page-empty:generation-12");
  config.output.set_empty_partition_policy(
      protocol::v2::ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS);
  config.task.job_id = "job-empty";
  config.task.page_id = "page-empty";
  config.task.fencing_token = 32;
  config.task.scratch_directory = (directory.path() / "scratch").string();
  config.task.max_input_bytes = 8 * 1024 * 1024;
  config.task.max_spill_bytes = 8 * 1024 * 1024;
  config.task.max_object_store_write_bytes = 8 * 1024 * 1024;
  config.task.report_state =
      std::make_shared<artifact::ArtifactWorkReportState>();
  config.max_rows = 100;

  auto sink = std::make_shared<ArtifactBuildNode>(
      "artifact-build-empty-tabular-export", config, values);
  auto query_context = facebook::velox::core::QueryCtx::create(
      pangrova::jni::globalExecutor().get(),
      facebook::velox::core::QueryConfig({{"require_function_registry_snapshot", "true"}},
          facebook::velox::exec::FunctionRegistrySnapshot::capture()));
  auto task = facebook::velox::exec::Task::create(
      "artifact-build-empty-tabular-export-test",
      facebook::velox::core::PlanFragment{sink}, 0, std::move(query_context),
      facebook::velox::exec::Task::ExecutionMode::kParallel,
      [](facebook::velox::RowVectorPtr, bool,
         facebook::velox::ContinueFuture*) {
        return facebook::velox::exec::BlockingReason::kNotBlocked;
      });
  task->start(1);
  task->taskCompletionFuture().wait();
  ASSERT_FALSE(task->error()) << task->errorMessage();

  auto report = config.task.report_state->snapshot();
  ASSERT_TRUE(report.has_value());
  ASSERT_EQ(report->outputs_size(), 1);
  EXPECT_TRUE(report->tabular_output_schema_sha256().empty());
  const auto& output = report->outputs(0);
  EXPECT_EQ(output.object_role(), "TABULAR_DATA");
  EXPECT_EQ(output.source_object_id(), "page-empty");
  EXPECT_EQ(output.scope(), protocol::v2::ARTIFACT_OBJECT_SCOPE_WORK_UNIT);
  EXPECT_EQ(output.row_count(), 0);
  EXPECT_GT(output.size_bytes(), 0);
  EXPECT_EQ(output.checksum().digest().size(), 32);

  auto file = arrow::io::ReadableFile::Open(output.opaque_uri());
  ASSERT_TRUE(file.ok()) << file.status().ToString();
  auto reader = arrow::ipc::RecordBatchStreamReader::Open(*file);
  ASSERT_TRUE(reader.ok()) << reader.status().ToString();
  EXPECT_EQ((*reader)->schema()->field_names(),
            (std::vector<std::string>{"customer_id", "country"}));
  auto batch = (*reader)->Next();
  ASSERT_TRUE(batch.ok()) << batch.status().ToString();
  EXPECT_EQ(*batch, nullptr);
}

TEST_F(ArtifactBuildExecutionTest, OrderedTabularSchemaProofRequiresExactPhysicalRows) {
  for (const auto& scenario : {"valid", "empty", "wrong-name", "required-null", "bad-revision-scope",
                               "missing-multipart-owner", "typed-valid", "typed-empty", "typed-wrong-dimension"}) {
    SCOPED_TRACE(scenario);
    pangrova::test::TestTempDirectory directory;
    facebook::velox::test::VectorMaker maker(pool_.get());
    const std::string kind = scenario;
    const bool typed = kind.rfind("typed-", 0) == 0;
    std::vector<std::optional<int64_t>> ids;
    if (kind != "empty") ids = {kind == "required-null" ? std::nullopt : std::optional<int64_t>(17)};
    facebook::velox::RowVectorPtr input;
    if (typed) {
      std::vector<std::vector<float>> rows;
      if (kind == "typed-valid") rows.push_back({1.0F, 2.0F, 3.0F});
      if (kind == "typed-wrong-dimension") rows.push_back({1.0F, 2.0F});
      if (rows.empty()) {
        input = maker.rowVector({"embedding"}, {facebook::velox::BaseVector::create(
            facebook::velox::ARRAY(facebook::velox::REAL()), 0, pool_.get())});
      } else {
        input = maker.rowVector({"embedding"}, {maker.arrayVector<float>(rows)});
      }
    } else {
      input = maker.rowVector({"customer_id"}, {maker.flatVectorNullable<int64_t>(ids)});
    }
    auto values = std::make_shared<facebook::velox::core::ValuesNode>(
        "training-export-values", std::vector<facebook::velox::RowVectorPtr>{input}, true);

    ArtifactBuildConfig config;
    config.kind = ArtifactBuildKind::TABULAR_EXPORT;
    config.output.set_artifact_id(typed ? "training-dataset/" + std::string(64, 'a') : "training-export");
    config.output.set_artifact_type("TABULAR_EXPORT");
    config.output.set_generation("13");
    config.output.set_source_id("lake.raw.customers");
    config.output.set_source_snapshot("43");
    config.output.set_staging_uri((directory.path() / "objects").string());
    *config.output.mutable_format() = capability::tabularExportFormat();
    config.output.set_work_kind(protocol::v2::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION);
    config.output.set_output_scope_id("page-training");
    config.output.set_publication_fencing_token(33);
    config.output.set_work_unit_id("page-training");
    config.output.set_idempotency_key("job-training:page-training:generation-13");
    config.output.set_tabular_output_cohort(protocol::v2::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1);
    auto* frozen = config.output.mutable_tabular_output_schema();
    frozen->add_names(typed ? "embedding" : kind == "wrong-name" ? "another_id" : "customer_id");
    frozen->mutable_struct_()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    if (typed) {
      auto* column = config.output.add_tabular_output_logical_types();
      column->set_column_index(0);
      auto* logical = column->mutable_logical_type();
      logical->set_canonical_sql("VECTOR(3)");
      auto* list = logical->mutable_substrait_type()->mutable_list();
      list->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
      list->mutable_type()->mutable_fp32()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
      auto* dimension = logical->add_constraints();
      dimension->set_name("dimension");
      dimension->set_integer_value(3);
      auto* element = logical->add_constraints();
      element->set_name("element_type");
      element->set_string_value("FLOAT32");
      *frozen->mutable_struct_()->add_types() = logical->substrait_type();
      config.output.set_include_tabular_arrow_schema_ipc(true);
    } else {
      frozen->mutable_struct_()->add_types()->mutable_i64()->set_nullability(
          substrait::Type::NULLABILITY_REQUIRED);
    }
    auto* authority = config.output.mutable_storage_authority();
    authority->set_root_uri(config.output.staging_uri());
    authority->mutable_catalog()->set_catalog_name("lake");
    if (kind == "missing-multipart-owner") {
      config.output.mutable_verified_multipart()->set_encryption("AES256");
    }
    if (kind == "bad-revision-scope") {
      // A local export must not claim a qualified versioned provider receipt.
      authority->set_exact_revision_scope_sha256(std::string(32, 'r'));
    }
    protocol::v2::ObjectStoreExecutionBinding scoped;
    *scoped.mutable_catalog() = authority->catalog();
    scoped.set_tenant_id("tenant");
    scoped.set_warehouse_uri(directory.path().string());
    config.task.storage_binding = scoped.SerializeAsString();
    config.task.job_id = "job-training";
    config.task.page_id = "page-training";
    config.task.fencing_token = 33;
    config.task.scratch_directory = (directory.path() / "scratch").string();
    config.task.max_input_bytes = 8 * 1024 * 1024;
    config.task.max_spill_bytes = 8 * 1024 * 1024;
    config.task.max_object_store_write_bytes = 8 * 1024 * 1024;
    config.task.read_budget = std::make_shared<resource::TaskObjectReadBudget>(8 * 1024 * 1024);
    config.task.deadline_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count() + 60'000;
    config.task.report_state = std::make_shared<artifact::ArtifactWorkReportState>();
    config.max_rows = 100;

    auto sink = std::make_shared<ArtifactBuildNode>("training-export", config, values);
    auto query_context = facebook::velox::core::QueryCtx::create(
        pangrova::jni::globalExecutor().get(),
        facebook::velox::core::QueryConfig({{"require_function_registry_snapshot", "true"}},
            facebook::velox::exec::FunctionRegistrySnapshot::capture()));
    auto task = facebook::velox::exec::Task::create(
        "training-export-schema-proof-test",
        facebook::velox::core::PlanFragment{sink}, 0, std::move(query_context),
        facebook::velox::exec::Task::ExecutionMode::kParallel,
        [](facebook::velox::RowVectorPtr, bool, facebook::velox::ContinueFuture*) {
          return facebook::velox::exec::BlockingReason::kNotBlocked;
        });
    task->start(1);
    task->taskCompletionFuture().wait();
    auto report = config.task.report_state->snapshot();
    if (kind == "missing-multipart-owner") {
      ASSERT_TRUE(task->error());
      EXPECT_NE(task->errorMessage().find("original multipart journal"), std::string::npos);
      EXPECT_FALSE(report.has_value());
      EXPECT_FALSE(std::filesystem::exists(directory.path() / "objects"));
      continue;
    }
    if (kind == "wrong-name" || kind == "required-null" || kind == "bad-revision-scope" ||
        kind == "typed-wrong-dimension") {
      EXPECT_TRUE(task->error());
      EXPECT_FALSE(report.has_value());
      continue;
    }
    ASSERT_FALSE(task->error()) << task->errorMessage();
    ASSERT_TRUE(report.has_value());
    ASSERT_EQ(report->outputs_size(), 1);
    EXPECT_EQ(report->outputs(0).row_count(), input->size());
    if (typed) {
      EXPECT_EQ(report->tabular_output_logical_types_sha256(),
          capability::tabularVectorSchemaCommitment(*frozen, config.output.tabular_output_logical_types()));
      ASSERT_FALSE(report->tabular_arrow_schema_ipc().empty());
      auto bytes = arrow::Buffer::FromString(report->tabular_arrow_schema_ipc());
      auto reader = arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(bytes));
      ASSERT_TRUE(reader.ok()) << reader.status().ToString();
      const auto& field = (*reader)->schema()->field(0);
      ASSERT_NE(field->metadata(), nullptr);
      EXPECT_EQ(field->metadata()->Get("ARROW:extension:name").ValueOrDie(), "pangrova.vector");
      EXPECT_EQ(field->metadata()->Get("ARROW:extension:metadata").ValueOrDie(), "3");
      EXPECT_TRUE(field->nullable());
      const auto child = std::static_pointer_cast<arrow::ListType>(field->type())->value_field();
      EXPECT_FALSE(child->nullable());
      EXPECT_EQ(child->type()->id(), arrow::Type::FLOAT);
      auto next = (*reader)->Next();
      ASSERT_TRUE(next.ok());
      EXPECT_EQ(*next, nullptr);
      // Readback uses the existing physical chunk, not the representative typed schema bytes.
      auto physical = arrow::io::ReadableFile::Open(report->outputs(0).opaque_uri());
      ASSERT_TRUE(physical.ok()) << physical.status().ToString();
      auto chunk = arrow::ipc::RecordBatchStreamReader::Open(*physical);
      ASSERT_TRUE(chunk.ok()) << chunk.status().ToString();
      auto batch = (*chunk)->Next();
      ASSERT_TRUE(batch.ok()) << batch.status().ToString();
      if (kind == "typed-empty") {
        EXPECT_EQ(*batch, nullptr);
      } else {
        ASSERT_NE(*batch, nullptr);
        EXPECT_EQ((*batch)->num_rows(), 1);
        const auto list = std::static_pointer_cast<arrow::ListArray>((*batch)->column(0));
        EXPECT_EQ(list->value_length(0), 3);
      }
    } else {
      EXPECT_TRUE(report->tabular_output_logical_types_sha256().empty());
    }
    EXPECT_EQ(report->tabular_output_schema_sha256(), capability::functionContractDigest(*frozen));
    EXPECT_NE(report->tabular_output_schema_sha256(), config.output.format().schema_sha256());
  }
}

TEST_F(ArtifactBuildExecutionTest, BuildsImmutableBm25WorkPageAndReport) {
  pangrova::test::TestTempDirectory directory;
  facebook::velox::test::VectorMaker maker(pool_.get());
  auto input = maker.rowVector(
      {std::string(kPhysicalRowPositionColumnName), "description"},
      {maker.flatVector<int64_t>({2, 5, 9}),
       maker.flatVector<std::string>(
           {"distributed search search", "query engine", "search engine"})});
  auto values = std::make_shared<facebook::velox::core::ValuesNode>(
      "artifact-values", std::vector<facebook::velox::RowVectorPtr>{input},
      true);

  ArtifactBuildConfig config;
  config.kind = ArtifactBuildKind::BM25;
  config.output.set_artifact_id("text-index-1");
  config.output.set_artifact_type("TEXT_INDEX");
  config.output.set_generation("3");
  config.output.set_source_id("catalog.schema.items");
  config.output.set_source_snapshot("snapshot-3");
  *config.output.mutable_format() = capability::bm25ArtifactFormat();
  *config.output.mutable_row_locator() =
      capability::physicalRowLocatorContract();
  config.output.add_expected_source_object_ids("source-file-1");
  config.output.set_publication_fencing_token(17);
  config.output.set_work_unit_id("page-3");
  config.output.set_idempotency_key("job-3:page-3:generation-3");
  config.task.job_id = "job-3";
  config.task.page_id = "page-3";
  config.task.fencing_token = 17;
  config.task.scratch_directory = (directory.path() / "scratch").string();
  config.task.max_input_bytes = 8 * 1024 * 1024;
  config.task.max_spill_bytes = 8 * 1024 * 1024;
  config.task.max_object_store_write_bytes = 8 * 1024 * 1024;
  config.task.report_state =
      std::make_shared<artifact::ArtifactWorkReportState>();
  config.row_position_channel = 0;
  config.text_channel = 1;
  config.max_rows = 100;

  bindVersionedTestArtifact(config, directory.path());
  ArtifactCacheGuard cache(directory.path() / "text-cache");
  auto sink = std::make_shared<ArtifactBuildNode>("artifact-build-bm25", config,
                                                  values);
  auto query_context = facebook::velox::core::QueryCtx::create(
      pangrova::jni::globalExecutor().get(),
      facebook::velox::core::QueryConfig({{"require_function_registry_snapshot", "true"}},
          facebook::velox::exec::FunctionRegistrySnapshot::capture()));
  auto task = facebook::velox::exec::Task::create(
      "artifact-build-bm25-execution-test",
      facebook::velox::core::PlanFragment{sink}, 0, std::move(query_context),
      facebook::velox::exec::Task::ExecutionMode::kParallel,
      [](facebook::velox::RowVectorPtr, bool,
         facebook::velox::ContinueFuture*) {
        return facebook::velox::exec::BlockingReason::kNotBlocked;
      });
  task->start(2);
  task->taskCompletionFuture().wait();
  ASSERT_FALSE(task->error()) << task->errorMessage();

  auto report = config.task.report_state->snapshot();
  ASSERT_TRUE(report.has_value());
  ASSERT_EQ(report->outputs_size(), 3);
  EXPECT_EQ(report->outputs(0).object_role(), "BM25_POSTINGS");
  EXPECT_EQ(report->outputs(1).object_role(), "ROW_LOCATORS");
  EXPECT_EQ(report->outputs(2).object_role(), "BM25_STATS_SHARD");
  auto reader = std::make_shared<resource::TaskObjectReadBudget>(kArtifactObjectBudget, config.task.tenant_id);
  const auto postings = reopenVersionedTestArtifact(config, report->outputs(0), reader);
  const auto locators = reopenVersionedTestArtifact(config, report->outputs(1), reader);
  const auto shard = reopenVersionedTestArtifact(config, report->outputs(2), reader);
  EXPECT_GT(reader->snapshot().requested_bytes, 0);
  auto segment = text::bm25::Bm25Segment::load(postings.local_path, kArtifactObjectBudget);
  auto corpus_stats = text::bm25::Bm25CorpusStats::load(shard.local_path, kArtifactObjectBudget);
  auto matches = segment.search(text::bm25::Bm25Analyzer::tokenize("search"), 2,
                                1.2, 0.75, corpus_stats);
  ASSERT_EQ(matches.size(), 2);
  EXPECT_EQ(matches[0].document, 0);
  EXPECT_EQ(artifact::RowLocatorSidecar::readPhysicalRowPositions(
                locators.local_path, 3),
            (std::vector<uint64_t>{2, 5, 9}));
}

TEST_F(ArtifactBuildExecutionTest, ImmutableLocalArtifactsCheckTaskLivenessAcrossWriteAndReopen) {
  pangrova::test::TestTempDirectory directory;
  const auto path = (directory.path() / "prepared.bin").string();
  const auto staging = (directory.path() / "objects").string();
  constexpr uint64_t kWindow = 8U * 1024U * 1024U;
  constexpr uint64_t kBytes = 3 * kWindow + 17;
  const std::string block(64 * 1024, 'q');
  {
    std::ofstream output(path, std::ios::binary);
    for (uint64_t written = 0; written < kBytes;) {
      const auto count = std::min<uint64_t>(block.size(), kBytes - written);
      output.write(block.data(), static_cast<std::streamsize>(count));
      written += count;
    }
    output.close();
    ASSERT_TRUE(output);
  }
  auto root = pangrova::test::testRootPool("immutable_file_task");
  auto task_pool = root->addLeafChild("writer");
  uint64_t checks = 0;
  const auto baseline = task_pool->usedBytes();
  uint64_t peakScratch = 0;
  const auto observe = [&] {
    ++checks;
    peakScratch = std::max<uint64_t>(peakScratch, task_pool->usedBytes() - baseline);
  };
  const auto stored = artifact::ImmutableArtifactWriter::putFile(path, staging, "RAW_VECTORS", {}, task_pool.get(),
      observe);
  EXPECT_EQ(peakScratch, kWindow);
  EXPECT_EQ(task_pool->usedBytes(), baseline);
  EXPECT_GE(checks, 20U);
  EXPECT_EQ(stored.sizeBytes(), kBytes);
  EXPECT_EQ(std::filesystem::file_size(stored.uri()), kBytes);

  checks = 0;
  peakScratch = 0;
  const auto reopened = artifact::ImmutableArtifactWriter::putFile(path, staging, "RAW_VECTORS", {}, task_pool.get(),
      observe);
  EXPECT_EQ(peakScratch, kWindow);
  EXPECT_EQ(task_pool->usedBytes(), baseline);
  EXPECT_GE(checks, 20U);
  EXPECT_EQ(reopened.uri(), stored.uri());
  EXPECT_EQ(reopened.sha256(), stored.sha256());

  // A normal stopped reader must not claim a successful existing-object
  // observation, and a stopped new write must not use provider-race recovery.
  struct OrdinaryTaskStop : std::runtime_error {
    OrdinaryTaskStop() : std::runtime_error("ordinary task stopped") {}
  };
  for (const auto& target : {staging, (directory.path() / "stopped-objects").string()}) {
    checks = 0;
    EXPECT_THROW((void)artifact::ImmutableArtifactWriter::putFile(path, target, "RAW_VECTORS", {}, task_pool.get(),
        [&] {
          if (++checks == 13) throw OrdinaryTaskStop{};
        }), OrdinaryTaskStop);
    EXPECT_EQ(checks, 13U);
  }
  EXPECT_EQ(std::filesystem::file_size(stored.uri()), kBytes);
  const auto stopped_staging = directory.path() / "stopped-objects";
  ASSERT_TRUE(std::filesystem::is_directory(stopped_staging));
  EXPECT_TRUE(std::filesystem::is_empty(stopped_staging));
  const auto recovered = artifact::ImmutableArtifactWriter::putFile(
      path, stopped_staging.string(), "RAW_VECTORS");
  EXPECT_EQ(recovered.sha256(), stored.sha256());
  EXPECT_EQ(std::filesystem::file_size(recovered.uri()), kBytes);
  // The registered SDK local provider resolves ordinary file: aliases to
  // the same physical immutable winner.
  const auto alias = artifact::ImmutableArtifactWriter::putFile(
      path, "file:" + stopped_staging.string(), "RAW_VECTORS");
  EXPECT_EQ(alias.sha256(), stored.sha256());
  EXPECT_EQ(alias.sizeBytes(), kBytes);
  EXPECT_EQ(std::filesystem::file_size(recovered.uri()), kBytes);
  EXPECT_EQ(artifact::ImmutableArtifactWriter::putFile(path, staging, "RAW_VECTORS").sha256(),
            stored.sha256());
}

TEST_F(ArtifactBuildExecutionTest, FinalizesGlobalBm25StatisticsInNative) {
  pangrova::test::TestTempDirectory directory;
  ArtifactCacheGuard cache(directory.path() / "cache");
  const auto first_path = (directory.path() / "first.stats").string();
  const auto second_path = (directory.path() / "second.stats").string();
  text::bm25::Bm25CorpusStats::writeShard(first_path, 2, 6,
                                          {{"alpha", 2}, {"beta", 1}});
  text::bm25::Bm25CorpusStats::writeShard(second_path, 3, 9,
                                          {{"alpha", 1}, {"gamma", 3}});
  facebook::velox::test::VectorMaker maker(pool_.get());
  auto empty = maker.rowVector(
      {std::string(kPhysicalRowPositionColumnName), "description"},
      {maker.flatVector<int64_t>({}), maker.flatVector<std::string>({})});
  auto values = std::make_shared<facebook::velox::core::ValuesNode>(
      "artifact-values", std::vector<facebook::velox::RowVectorPtr>{empty},
      true);

  ArtifactBuildConfig config;
  config.kind = ArtifactBuildKind::BM25_FINALIZE;
  config.output.set_artifact_id("text-index-1");
  config.output.set_artifact_type("TEXT_INDEX");
  config.output.set_generation("3");
  config.output.set_source_id("catalog.schema.items");
  config.output.set_source_snapshot("snapshot-3");
  *config.output.mutable_format() = capability::bm25ArtifactFormat();
  *config.output.mutable_row_locator() =
      capability::physicalRowLocatorContract();
  config.output.set_publication_fencing_token(19);
  config.output.set_work_unit_id("page-final");
  config.output.set_idempotency_key("job-4:page-final:generation-3");
  config.output.set_work_kind(
      protocol::v2::ARTIFACT_WORK_KIND_GENERATION_FINALIZE);
  config.output.set_output_scope_id("3");
  auto* analyzer = config.output.add_properties();
  analyzer->set_name("analyzer");
  analyzer->mutable_value()->set_string_value("standard-v1");
  bindVersionedTestArtifact(config, directory.path());
  const auto& authority = config.output.storage_authority();
  const auto first = artifact::ImmutableArtifactWriter::putFile(first_path,
      authority.root_uri() + "/page-a", "BM25_STATS_SHARD", config.task.storage_binding, pool_.get());
  const auto second = artifact::ImmutableArtifactWriter::putFile(second_path,
      authority.root_uri() + "/page-b", "BM25_STATS_SHARD", config.task.storage_binding, pool_.get());
  for (const auto& [id, object] :
       std::vector<std::pair<std::string, artifact::ImmutableArtifactObject>>{
           {"page-a", first}, {"page-b", second}}) {
    auto* input = &config.input_objects.emplace_back();
    input->set_object_id(id);
    input->set_opaque_uri(object.uri());
    input->set_size_bytes(object.sizeBytes());
    input->mutable_checksum()->set_algorithm(
        protocol::v2::Checksum::ALGORITHM_SHA256);
    input->mutable_checksum()->set_digest(object.sha256());
    input->set_object_role("BM25_STATS_SHARD");
    input->set_source_object_id(id);
    input->set_row_count(id == "page-a" ? 2 : 3);
    input->set_ordinal(0);
    input->set_scope(protocol::v2::ARTIFACT_OBJECT_SCOPE_WORK_UNIT);
    ASSERT_NE(object.revision(), nullptr);
    resource::projectArtifactOriginalRevision(authority, *object.revision(), true, *input);
    ASSERT_TRUE(input->has_exact_revision());
    EXPECT_EQ(input->exact_revision().version_id(), object.revision()->version());
  }
  config.task.job_id = "job-4";
  config.task.page_id = "page-final";
  config.task.fencing_token = 19;
  config.task.scratch_directory = (directory.path() / "scratch").string();
  config.task.max_input_bytes = 8 * 1024 * 1024;
  config.task.max_spill_bytes = 8 * 1024 * 1024;
  config.task.max_object_store_read_bytes = 8 * 1024 * 1024;
  config.task.max_object_store_write_bytes = 8 * 1024 * 1024;
  config.task.report_state =
      std::make_shared<artifact::ArtifactWorkReportState>();

  auto execute = [&](const std::string& task_name) {
    auto sink = std::make_shared<ArtifactBuildNode>("artifact-build-final",
                                                    config, values);
    auto query_context = facebook::velox::core::QueryCtx::create(
        pangrova::jni::globalExecutor().get(),
        facebook::velox::core::QueryConfig({{"require_function_registry_snapshot", "true"}},
            facebook::velox::exec::FunctionRegistrySnapshot::capture()));
    auto task = facebook::velox::exec::Task::create(
        task_name,
        facebook::velox::core::PlanFragment{sink}, 0, std::move(query_context),
        facebook::velox::exec::Task::ExecutionMode::kParallel,
        [](facebook::velox::RowVectorPtr, bool,
           facebook::velox::ContinueFuture*) {
          return facebook::velox::exec::BlockingReason::kNotBlocked;
        });
    task->start(1);
    task->taskCompletionFuture().wait();
    return task;
  };
  auto task = execute("artifact-build-final-execution-test");
  ASSERT_FALSE(task->error()) << task->errorMessage();

  auto report = config.task.report_state->snapshot();
  ASSERT_TRUE(report.has_value());
  ASSERT_EQ(report->outputs_size(), 1);
  EXPECT_EQ(report->outputs(0).object_role(), "BM25_CORPUS_STATS");
  EXPECT_EQ(report->outputs(0).source_object_id(), "3");
  EXPECT_EQ(report->outputs(0).row_count(), 5);
  EXPECT_EQ(report->outputs(0).scope(),
            protocol::v2::ARTIFACT_OBJECT_SCOPE_GENERATION);
  EXPECT_GT(config.task.read_budget->snapshot().requested_bytes, 0);
  auto reader = std::make_shared<resource::TaskObjectReadBudget>(kArtifactObjectBudget, config.task.tenant_id);
  const auto corpus = reopenVersionedTestArtifact(config, report->outputs(0), reader);
  auto statistics = text::bm25::Bm25CorpusStats::load(corpus.local_path, kArtifactObjectBudget);
  EXPECT_EQ(statistics.documentCount(), 5);
  EXPECT_EQ(statistics.documentFrequency("alpha"), 3);
  EXPECT_EQ(statistics.documentFrequency("gamma"), 3);
  // Even warm-cache reductions allocate a bounded reader per shard and a replay buffer.
  const auto peak = report->usage().peak_native_memory_bytes();
  EXPECT_GT(peak, config.input_objects.size() * sizeof(protocol::v2::ArtifactObject));
  EXPECT_LE(peak, config.task.max_input_bytes);
  EXPECT_EQ(report->usage().spill_bytes(), report->outputs(0).size_bytes());

  // An otherwise identical finalization with its own operation has to obey its own grant.
  // Warming the cache must not let the merge use a standalone/unaccounted allocation.
  config.task.max_input_bytes = 1;
  config.task.page_id = "page-final-too-small";
  config.output.set_work_unit_id(config.task.page_id);
  config.output.set_idempotency_key("job-4:page-final-too-small:generation-3");
  config.task.report_state = std::make_shared<artifact::ArtifactWorkReportState>();
  auto denied = execute("artifact-build-final-underfunded-execution-test");
  ASSERT_TRUE(denied->error());
  EXPECT_NE(denied->errorMessage().find("memory grant"), std::string::npos);
  EXPECT_FALSE(config.task.report_state->snapshot().has_value());
}

}  // namespace
}  // namespace pangrova::velox::test
