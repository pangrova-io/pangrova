#include "LanceDatasetTestFixture.h"
#include "lance/LanceSelectedPartitionReader.h"
#include "lance/SelectedLanceTaskFactory.h"
#include "CanonicalTestPlan.h"
#include "CanonicalTestAttempt.h"
#include "engine/executor/driver/TaskExecutor.h"
#include "engine/executor/queue/OutputQueue.h"
#include "command/resource/HandleRegistry.h"
#include "command/StatusSerializer.h"
#include "engine/velox/plan/ArtifactBuildOperator.h"
#include "engine/velox/plan/VeloxPlanConverter.h"
#include "engine/velox/runner/VeloxTaskRunner.h"
#include "engine/resource/VerifiedTabularRangeReader.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "capabilities/artifact/TabularExportWriter.h"
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "capabilities/capability/FunctionContractEncoding.h"
#include "engine/result/FlightResultServer.h"
#include "engine/shuffle/ShuffleTicketKeys.h"
#include "engine/shuffle/TicketSigner.h"
#include "velox/expression/FunctionRegistrySnapshot.h"
#include <arrow/array.h>
#include <arrow/flight/client.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/reader.h>
#include <arrow/util/align_util.h>

#include <atomic>
#include <cstdint>
#include <map>
#include <span>
#include <thread>
#include <string_view>

namespace pangrova::lance::test {
namespace {

using namespace protocol::v2;
using namespace resource;
using namespace std::chrono_literals;

// Genuine SDK-written bytes from the current local PostgreSQL-managed test
// publication, with an explicit in-memory test transport. This is not a new
// S3 catalog acceptance or a production capability assertion.
TEST(SelectedLanceOriginalWireTest, DistinguishesOriginalPartitionAndScalarOccurrence) {
  ScanPartitionDetail partition;
  auto* accepted = partition.mutable_accepted_snapshot();
  accepted->set_table_id("original-table");
  accepted->set_version(7);
  partition.set_partition_id(2);
  partition.mutable_exact_read_receipts()->add_physical_projection("key");
  auto unit = SelectedLanceReadUnit{partition, nullptr, {}};
  FileSplitDetail original;
  *original.mutable_scan_partition() = partition;
  EXPECT_TRUE(unit.hasOriginalReceipts());
  EXPECT_FALSE(unit.isScalar());
  EXPECT_EQ(unit.dataObjectId(), "original-table:7:2");
  EXPECT_TRUE(unit.matches(original));

  LanceScalarIndexReadSelection scalar;
  *scalar.mutable_accepted_snapshot() = *accepted;
  scalar.set_field_id(9);
  scalar.set_field_name("key");
  scalar.set_equals_i64(-42);
  scalar.set_physical_rows(514);
  scalar.set_segment_uuid(std::string(16, 's'));
  scalar.mutable_exact_read_receipts()->add_physical_projection("key");
  auto scalarUnit = SelectedLanceReadUnit{scalar, nullptr, {}};
  *original.mutable_lance_scalar_index() = scalar;
  EXPECT_TRUE(scalarUnit.isScalar());
  EXPECT_TRUE(scalarUnit.hasOriginalReceipts());
  EXPECT_TRUE(scalarUnit.matches(original));
  EXPECT_EQ(scalarUnit.accepted().SerializeAsString(), accepted->SerializeAsString());
  EXPECT_EQ(scalarUnit.receipts().physical_projection(0), "key");
  const auto id = scalarUnit.dataObjectId();
  EXPECT_EQ(id.size(), std::string("original-table:7:scalar:").size() + 64);
  EXPECT_EQ(id.find("original-table:7:scalar:"), 0);
  EXPECT_NE(id, unit.dataObjectId());
  scalar.set_equals_i64(0);
  EXPECT_NE((SelectedLanceReadUnit{scalar, nullptr, {}}).dataObjectId(), id);
}

struct FixtureMember {
  LanceReadObjectReceipt receipt;
  std::shared_ptr<const std::string> bytes;
};
using FixtureInventory = std::map<std::string, FixtureMember>;
constexpr std::string_view kFixtureRoot = "s3://bucket/warehouse/table.lance";
constexpr std::string_view kFixtureVersion = "local-fixture-1";
constexpr std::array<uint8_t, 32> kFixtureScope = {0x56, 0xaa, 0xf9, 0x5b, 0x68, 0x11, 0xe8, 0x3b,
    0x88, 0xdb, 0xb1, 0xda, 0xd2, 0x73, 0xdc, 0xa2, 0x9b, 0x8f, 0x86, 0x58, 0x25, 0xea, 0x43, 0x3b,
    0xe3, 0x04, 0x9c, 0x6b, 0x9a, 0x46, 0x80, 0x4c};

Checksum checksum(std::string_view bytes) {
  std::array<unsigned char, 32> digest{};
  unsigned length = 0;
  if (EVP_Digest(bytes.data(), bytes.size(), digest.data(), &length, EVP_sha256(), nullptr) != 1 ||
      length != digest.size()) throw std::runtime_error("SDK fixture checksum unsuccessful");
  Checksum result;
  result.set_algorithm(Checksum::ALGORITHM_SHA256);
  result.set_digest(digest.data(), digest.size());
  return result;
}
std::string scope() {
  return {reinterpret_cast<const char*>(kFixtureScope.data()), kFixtureScope.size()};
}
std::shared_ptr<const std::string> capture(const std::filesystem::path& path) {
  std::ifstream source(path, std::ios::binary);
  if (!source) throw std::runtime_error("Original local fixture bytes unavailable");
  auto bytes = std::make_shared<const std::string>(
      std::istreambuf_iterator<char>(source), std::istreambuf_iterator<char>());
  if (bytes->empty() || bytes->size() > 64 * 1024) {
    throw std::runtime_error("Unexpected simple local fixture extent");
  }
  return bytes;
}
FixtureMember member(const std::filesystem::path& root, const std::string& relative) {
  FixtureMember value;
  value.bytes = capture(root / relative);
  value.receipt.set_relative_path(relative);
  *value.receipt.mutable_content_sha256() = checksum(*value.bytes);
  auto* revision = value.receipt.mutable_revision();
  revision->set_provider(ExactObjectRevisionRef::PROVIDER_S3);
  revision->set_scope_sha256(scope());
  revision->set_object_key("warehouse/table.lance/" + relative);
  revision->set_version_id(std::string(kFixtureVersion));
  revision->set_size_bytes(value.bytes->size());
  return value;
}
void appendWord(std::string& bytes, uint64_t value, int width) {
  for (int shift = (width - 1) * 8; shift >= 0; shift -= 8) {
    bytes.push_back(static_cast<char>((value >> shift) & 0xff));
  }
}
void frame(std::string& bytes, std::string_view value) {
  appendWord(bytes, value.size(), 4);
  bytes.append(value);
}
Checksum sealedMember(const LanceReadObjectReceipt& receipt) {
  constexpr std::string_view hex = "0123456789abcdef";
  std::string namespaceHex;
  for (uint8_t byte : kFixtureScope) {
    namespaceHex.push_back(hex[byte >> 4]);
    namespaceHex.push_back(hex[byte & 0x0f]);
  }
  std::string framed;
  frame(framed, "pangrova-catalog-object-members-v1");
  frame(framed, namespaceHex);
  frame(framed, kFixtureRoot);
  frame(framed, std::string(kFixtureRoot) + "/" + receipt.relative_path());
  frame(framed, receipt.revision().version_id());
  appendWord(framed, receipt.revision().size_bytes(), 8);
  framed.append(receipt.content_sha256().digest());
  return checksum(framed);
}

class CapturedFixtureReader final : public ScopedObjectVersionReader {
 public:
  CapturedFixtureReader(FixtureMember member, std::shared_ptr<std::atomic_uint64_t> closed)
      : member_(std::move(member)), closed_(std::move(closed)) {}
  ~CapturedFixtureReader() override { ++*closed_; }
  void readRange(uint64_t offset, uint64_t count, char* output,
      const ScopedRangeReadContext& context) const override {
    if (offset > member_.bytes->size() || count > member_.bytes->size() - offset) {
      throw ScopedRangeReadError(RangeStatus::INVALID_RANGE);
    }
    context.beforeCall();
    std::copy_n(member_.bytes->data() + offset, count, output);
  }
  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    context.beforeCall();
    return {member_.receipt.revision().version_id(), member_.bytes->size(),
        std::chrono::sys_seconds{std::chrono::seconds{1700000000}}, std::nullopt};
  }

 private:
  const FixtureMember member_;
  const std::shared_ptr<std::atomic_uint64_t> closed_;
};

// Same actual selected reader, Native converter, worker task and ordered
// artifact sink. The positive local output receipt is intentionally not a
// synthetic PG generation publication or a client authorization.
void verifyOrderedMaterializationReceipt(const std::vector<split::SplitConfig>& originalSplits,
    const substrait::ReadRel& originalRead, const std::filesystem::path& directory,
    const std::string& tenant, const std::shared_ptr<facebook::velox::memory::MemoryPool>& pool) {
  using namespace pangrova::velox;
  ASSERT_EQ(originalSplits.size(), 1);
  constexpr uint64_t budget = 8 * 1024 * 1024;
  const std::string page = "selected-materialization-" + std::to_string(::getpid());
  const auto objectRoot = (directory / "materialized-objects").string();
  const auto scratch = (directory / "materialized-scratch").string();

  auto context = std::make_shared<ArtifactBuildTaskContext>();
  context->job_id = "selected-materialization-job";
  context->page_id = page;
  context->fencing_token = 23;
  context->scratch_directory = scratch;
  context->max_input_bytes = 256 * 1024 * 1024;
  context->max_object_store_read_bytes = budget;
  context->max_object_store_write_bytes = budget;
  context->max_spill_bytes = budget;
  context->report_state = std::make_shared<artifact::ArtifactWorkReportState>();
  context->read_budget = std::make_shared<TaskObjectReadBudget>(budget);
  context->deadline_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60'000;

  substrait::Plan plan;
  auto* relation = plan.add_relations()->mutable_root()->mutable_input()->mutable_extension_single();
  auto* read = relation->mutable_input()->mutable_read();
  *read = originalRead;
  read->mutable_base_schema()->mutable_struct_()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
  RelationDetailEnvelope envelope;
  envelope.set_schema_version(1);
  auto* build = envelope.mutable_artifact_build();
  build->set_plan_node_id("selected-materialization");
  build->set_report_schema_version(2);
  *build->mutable_invocation()->mutable_capability() = capability::tabularExportDescriptor().ref();
  for (const auto& name : {"name", "id", "position"}) build->add_input_fields(name);
  relation->mutable_detail()->PackFrom(envelope);

  OperatorBinding binding;
  binding.set_plan_node_id(build->plan_node_id());
  *binding.mutable_capability() = capability::tabularExportDescriptor().ref();
  auto* policy = binding.mutable_execution_policy();
  policy->set_coverage_policy(COVERAGE_POLICY_REQUIRE_COMPLETE);
  policy->set_fallback_policy(FALLBACK_POLICY_FORBID);
  policy->set_retry_class(RETRY_CLASS_IDEMPOTENT);
  policy->set_idempotency_key(context->job_id + ":" + page + ":generation-1");
  auto* output = binding.mutable_output_artifact();
  output->set_artifact_id("selected-dataset-fixture");
  output->set_artifact_type("TABULAR_EXPORT");
  output->set_generation("1");
  output->set_source_id(originalSplits.front().table_name);
  output->set_source_snapshot(originalSplits.front().source_snapshot);
  output->set_staging_uri(objectRoot);
  *output->mutable_format() = capability::tabularExportFormat();
  output->set_work_kind(ARTIFACT_WORK_KIND_RELATIONAL_PARTITION);
  output->set_work_unit_id(page);
  output->set_output_scope_id(page);
  output->set_idempotency_key(policy->idempotency_key());
  output->set_publication_fencing_token(context->fencing_token);
  output->set_empty_partition_policy(ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS);
  output->set_tabular_output_cohort(TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1);
  output->set_include_tabular_arrow_schema_ipc(true);
  auto* frozen = output->mutable_tabular_output_schema();
  *frozen = read->base_schema();
  frozen->set_names(2, "position");
  auto* authority = output->mutable_storage_authority();
  authority->set_root_uri(objectRoot);
  authority->mutable_catalog()->set_catalog_name("local-materialization-fixture");
  ObjectStoreExecutionBinding localStorage;
  *localStorage.mutable_catalog() = authority->catalog();
  localStorage.set_tenant_id(tenant);
  localStorage.set_warehouse_uri(directory.string());
  context->storage_binding = localStorage.SerializeAsString();

  const auto wire = pangrova::test::canonicalTestPlan(plan).SerializeAsString();
  auto registry = exec::FunctionRegistrySnapshot::capture();
  VeloxPlanConverter converter(registry);
  auto converted = converter.convert({wire.begin(), wire.end()}, originalSplits,
      {{binding.plan_node_id(), binding}}, context);
  ASSERT_TRUE(converted);
  ASSERT_EQ(converter.scanNodeSplitOverrides().size(), 1);
  VeloxTaskRunnerConfig runnerConfig;
  runnerConfig.function_registry = registry;
  runnerConfig.canonical_output_schema =
      std::make_shared<const substrait::NamedStruct>(converter.canonicalOutputSchema());
  runnerConfig.serde_schema_bindings = converter.serdeSchemaBindings();
  runnerConfig.query_id = context->job_id;
  runnerConfig.task_id = page;
  runnerConfig.max_drivers = 1;
  runnerConfig.max_split_preload_per_driver = 0;
  runnerConfig.max_memory_bytes = static_cast<int64_t>(context->max_input_bytes);
  runnerConfig.deadline_epoch_ms = context->deadline_epoch_ms;
  runnerConfig.tenant_id = tenant;
  runnerConfig.selected_lance_task = std::make_shared<SelectedLanceTaskFactory>(
      context->read_budget, tenant, static_cast<uint64_t>(context->deadline_epoch_ms),
      runnerConfig.max_memory_bytes, 1);
  pangrova::executor::OutputQueue outputQueue(2);
  auto runner = std::make_shared<VeloxTaskRunner>(runnerConfig, converted, &outputQueue, nullptr,
      converter.scanNodeSplitOverrides());
  runner->start(originalSplits);
  auto completed = runner->startAsync();
  const auto successful = std::move(completed).get();
  const auto receipt = context->report_state->snapshot();
  const auto actualRead = context->read_budget->snapshot();
  context->read_budget->stopAndDrain();
  runner->releaseTaskAndWaitForDeletion();
  EXPECT_TRUE(successful);
  ASSERT_TRUE(receipt.has_value());
  EXPECT_GT(actualRead.metadata_calls, 0);
  EXPECT_GT(actualRead.payload_calls, 0);
  EXPECT_EQ(actualRead.requested_bytes, actualRead.returned_bytes);
  EXPECT_EQ(receipt->job_id(), context->job_id);
  EXPECT_EQ(receipt->page_id(), page);
  EXPECT_EQ(receipt->fencing_token(), context->fencing_token);
  EXPECT_EQ(receipt->source_id(), output->source_id());
  EXPECT_EQ(receipt->source_snapshot(), output->source_snapshot());
  EXPECT_EQ(receipt->tabular_output_schema_sha256(), capability::functionContractDigest(*frozen));
  EXPECT_EQ(receipt->tabular_arrow_schema_ipc_sha256(), checksum(receipt->tabular_arrow_schema_ipc()).digest());
  auto unsignedReport = *receipt;
  unsignedReport.clear_report_checksum();
  EXPECT_EQ(receipt->report_checksum().SerializeAsString(),
      checksum(unsignedReport.SerializeAsString()).SerializeAsString());

  auto schemaInput = std::make_shared<arrow::io::BufferReader>(
      arrow::Buffer::FromString(receipt->tabular_arrow_schema_ipc()));
  auto schemaReader = arrow::ipc::RecordBatchStreamReader::Open(schemaInput);
  ASSERT_TRUE(schemaReader.ok()) << schemaReader.status();
  EXPECT_EQ((*schemaReader)->schema()->field_names(),
      (std::vector<std::string>{"name", "id", "position"}));
  auto schemaEof = (*schemaReader)->Next();
  ASSERT_TRUE(schemaEof.ok());
  EXPECT_FALSE(*schemaEof);

  ASSERT_EQ(receipt->outputs_size(), 1);
  const auto& stored = receipt->outputs(0);
  EXPECT_EQ(stored.source_object_id(), page);
  EXPECT_EQ(stored.scope(), ARTIFACT_OBJECT_SCOPE_WORK_UNIT);
  EXPECT_EQ(stored.object_role(), "TABULAR_DATA");
  EXPECT_EQ(stored.ordinal(), 0);
  ASSERT_EQ(stored.row_count(), 3);
  ASSERT_EQ(std::filesystem::file_size(stored.opaque_uri()), stored.size_bytes());
  EXPECT_EQ(receipt->usage().object_store_write_bytes(), stored.size_bytes());
  EXPECT_EQ(stored.checksum().SerializeAsString(), checksum(*capture(stored.opaque_uri())).SerializeAsString());

  // Actual Native training-range reader used by the client supply operator.
  // Reopen the returned immutable ordered object, not the original source,
  // select the exact nonzero range and reorder columns.
  auto allocator = std::make_shared<pangrova::memory::ColumnarMemoryPool>(pool);
  const auto physical = artifact::tabularExportPhysicalSchema(
      ROW({"name", "id", "position"}, {VARCHAR(), BIGINT(), BIGINT()}), pool.get());
  auto reopened = VerifiedTabularRangeReader::open(
      {{stored.opaque_uri(), stored.size_bytes(), stored.checksum().digest(), stored.row_count(), 1, 3}},
      physical, {"id", "position", "name"}, 2, budget, budget, allocator.get(), [] { return false; });
  ASSERT_TRUE(reopened.ok()) << reopened.status();
  int64_t expected = 2;
  for (;;) {
    auto batch = (*reopened)->next(1);
    ASSERT_TRUE(batch.ok()) << batch.status();
    if (!*batch) break;
    ASSERT_EQ((*batch)->num_rows(), 1);
    ASSERT_EQ((*batch)->schema()->field_names(), (std::vector<std::string>{"id", "position", "name"}));
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>((*batch)->column(0))->Value(0), expected);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>((*batch)->column(1))->Value(0), expected - 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::StringArray>((*batch)->column(2))->GetString(0),
        "row_" + std::to_string(expected));
    ++expected;
  }
  EXPECT_EQ(expected, 4);
}

class LanceSelectedBatchReaderTest : public LanceDatasetTestFixture {
 protected:
  void verifySelectedDelivery(bool projectOutput);
};

TEST_F(LanceSelectedBatchReaderTest, OnlyPrivateDirectStructConsumersNarrowSelectedScans) {
  namespace vx = facebook::velox;
  split::SplitConfig unit;
  unit.table_name = "lake.fixture.records";
  unit.file_format = split::FileFormatType::LANCE;
  unit.selected_lance = std::make_shared<const SelectedLanceReadUnit>(
      SelectedLanceReadUnit{ScanPartitionDetail{}, nullptr, {}});
  substrait::Plan plan;
  auto* root = plan.add_relations()->mutable_root();
  auto* project = root->mutable_input()->mutable_project();
  auto* read = project->mutable_input()->mutable_read();
  for (const auto* part : {"lake", "fixture", "records"}) read->mutable_named_table()->add_names(part);
  auto* schema = read->mutable_base_schema();
  for (const auto* name : {"payload", "first", "unused", "last"}) schema->add_names(name);
  auto* payload = schema->mutable_struct_()->add_types()->mutable_struct_();
  payload->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
  for (int i = 0; i < 3; ++i) {
    payload->add_types()->mutable_i32()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
  }
  auto* emit = project->mutable_common()->mutable_emit();
  auto addField = [&] {
    auto* reference = project->add_expressions()->mutable_selection();
    reference->mutable_root_reference();
    auto* field = reference->mutable_direct_reference()->mutable_struct_field();
    field->set_field(0);
    emit->add_output_mapping(project->expressions_size());
    return field;
  };
  for (int ordinal : {2, 0, 2}) {
    addField()->mutable_child()->mutable_struct_field()->set_field(ordinal);
    root->add_names("value_" + std::to_string(project->expressions_size()));
  }
  pangrova::velox::VeloxPlanConverter converter(vx::exec::FunctionRegistrySnapshot::capture());
  auto convert = [&] {
    const auto wire = pangrova::test::canonicalTestPlan(plan).SerializeAsString();
    return converter.convert({wire.begin(), wire.end()}, {unit});
  };
  const auto narrowed = convert();
  ASSERT_EQ(converter.scanNodeOutputTypes().size(), 1);
  const auto& type = converter.scanNodeOutputTypes().begin()->second->childAt(0)->asRow();
  EXPECT_EQ(type.names(), (std::vector<std::string>{"first", "last"}));
  auto direct = std::dynamic_pointer_cast<const vx::core::ProjectNode>(narrowed->sources().front());
  ASSERT_NE(direct, nullptr);
  for (size_t i = 1; i <= 3; ++i) {
    auto field = std::dynamic_pointer_cast<const vx::core::DereferenceTypedExpr>(direct->projections().at(i));
    ASSERT_NE(field, nullptr);
    EXPECT_EQ(field->index(), i % 2);
  }
  auto* child = project->mutable_expressions(0)->mutable_selection()->mutable_direct_reference()
      ->mutable_struct_field()->mutable_child()->mutable_struct_field();
  child->set_field(3);
  EXPECT_THROW(convert(), std::runtime_error);
  child->set_field(2);
  emit->add_output_mapping(0);
  for (const auto* name : {"payload", "first", "unused", "last"}) root->add_names(name);
  EXPECT_TRUE(convert());
  EXPECT_EQ(converter.scanNodeOutputTypes().begin()->second->childAt(0)->size(), 3);
  emit->mutable_output_mapping()->RemoveLast();
  addField();
  EXPECT_TRUE(convert());
  EXPECT_EQ(converter.scanNodeOutputTypes().begin()->second->childAt(0)->size(), 3);
}

TEST_F(LanceSelectedBatchReaderTest, ImportsOriginalRowsInFrozenOrderAndOwnsBuffersAcrossCursorClose) {
  verifySelectedDelivery(false);
}

TEST_F(LanceSelectedBatchReaderTest, EmitsReorderedSubsetThroughFlightWithOriginalPhysicalReceipts) {
  verifySelectedDelivery(true);
}

void LanceSelectedBatchReaderTest::verifySelectedDelivery(bool projectOutput) {
  const auto root = writeSimpleDataset(3);
  const auto original = pangrova::test::LanceManagedSourceTestAuthority::reference(root, 1);
  const auto page = pangrova::test::testScanPage(root, 1, pangrova::test::testStorageBinding(root));
  ASSERT_EQ(page.partitions_size(), 1);
  auto partition = page.partitions(0);
  ASSERT_EQ(partition.physical_rows(), 3);
  const auto manifest = member(root, original.manifest_relative_path());
  ASSERT_EQ(manifest.receipt.content_sha256().SerializeAsString(), original.manifest_sha256().SerializeAsString());
  // This fixture wrote precisely one small, ordinary real SDK data file. No
  // production object discovery: enumerate only this test's own fresh local
  // directory to capture the original transport bytes.
  std::vector<std::string> actualFiles;
  for (const auto& file : std::filesystem::directory_iterator(std::filesystem::path(root) / "data")) {
    if (file.is_regular_file() && file.path().extension() == ".lance") {
      actualFiles.push_back("data/" + file.path().filename().string());
    }
  }
  ASSERT_EQ(actualFiles.size(), 1);
  const auto data = member(root, actualFiles.front());
  auto* accepted = partition.mutable_accepted_snapshot();
  *accepted = original;
  accepted->set_dataset_uri(std::string(kFixtureRoot));
  accepted->set_exact_revision_scope_sha256(scope());
  auto* receipts = partition.mutable_exact_read_receipts();
  *receipts->mutable_manifest() = manifest.receipt;
  *receipts->add_objects() = data.receipt;
  receipts->set_complete_data_objects(1);
  *receipts->mutable_selected_membership_sha256() = sealedMember(data.receipt);
  *receipts->mutable_complete_membership_sha256() = receipts->selected_membership_sha256();
  const std::string position("$pangrova$row_position");
  receipts->add_physical_projection("name");
  receipts->add_physical_projection("id");
  receipts->add_physical_projection(position);
  const auto projected = ROW({"name", "id", position}, {VARCHAR(), BIGINT(), BIGINT()});

  ObjectStoreExecutionBinding storage;
  *storage.mutable_catalog() = accepted->catalog();
  storage.set_tenant_id(accepted->tenant_id());
  storage.set_warehouse_uri("s3://bucket/warehouse");
  auto* s3 = storage.mutable_s3();
  s3->set_endpoint("https://localhost:9000");
  s3->set_region("us-east-1");
  s3->set_tls_enabled(true);
  s3->set_path_style_access(true);
  const auto inventory = std::make_shared<const FixtureInventory>(FixtureInventory{
      {manifest.receipt.relative_path(), manifest}, {data.receipt.relative_path(), data}});
  const auto closed = std::make_shared<std::atomic_uint64_t>(0);
  const auto factory = [inventory, closed](const LanceReadObjectReceipt& receipt) {
    const auto& originalMember = inventory->at(receipt.relative_path());
    if (originalMember.receipt.SerializeAsString() != receipt.SerializeAsString()) {
      throw std::invalid_argument("Fixture receipt differs from the original SDK bytes");
    }
    return std::make_unique<CapturedFixtureReader>(originalMember, closed);
  };
  auto budget = std::make_shared<TaskObjectReadBudget>(2 * 1024 * 1024);
  const auto until = StorageReadLease::Clock::now() + 60s;
  const auto epoch = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60'000;
  auto lease = std::make_shared<StorageReadLease>(budget, until, 1, kExactReadRangeBytes);
  auto task = std::make_shared<LanceSelectedReadTask>(lease, static_cast<uint64_t>(epoch), until,
      1'048'576, 8 * 1024 * 1024, 64 * 1024 * 1024);
  auto open = [&] {
    return std::make_unique<LanceBatchReader>(pool_.get(), projected,
        std::make_unique<LanceSelectedPartitionReader>(task, partition, storage, storage.tenant_id(), factory));
  };
  auto first = open();
  auto second = open();
  ASSERT_EQ(first->outputType()->names(), projected->names());
  auto retained = first->next(1);
  ASSERT_NE(retained, nullptr);
  first.reset();
  EXPECT_EQ(closed->load(), 2);
  EXPECT_FALSE(budget->stopped());
  task.reset();  // Second cursor owns the original SDK task until it closes.
  for (int64_t id = 1; id <= 3; ++id) {
    auto rows = second->next(1);
    ASSERT_NE(rows, nullptr);
    ASSERT_EQ(rows->size(), 1);
    ASSERT_EQ(rows->childrenSize(), 3);
    auto names = rows->childAt(0)->asFlatVector<StringView>();
    auto ids = rows->childAt(1)->asFlatVector<int64_t>();
    auto positions = rows->childAt(2)->asFlatVector<int64_t>();
    ASSERT_NE(names, nullptr);
    ASSERT_NE(ids, nullptr);
    ASSERT_NE(positions, nullptr);
    EXPECT_EQ(names->valueAt(0).str(), "row_" + std::to_string(id));
    EXPECT_EQ(ids->valueAt(0), id);
    EXPECT_EQ(positions->valueAt(0), id - 1);
  }
  EXPECT_EQ(second->next(1), nullptr);
  second.reset();
  EXPECT_EQ(closed->load(), 4);
  EXPECT_FALSE(budget->stopped());
  EXPECT_EQ(budget->activeReads(), 0);
  const auto facts = budget->snapshot();
  EXPECT_GT(facts.metadata_calls, 0);
  EXPECT_GT(facts.payload_calls, 0);
  EXPECT_EQ(facts.requested_bytes, facts.returned_bytes);
  budget->requestCancel();
  lease->revokeAndDrain();
  budget->stopAndDrain();
  auto retainedNames = retained->childAt(0)->asFlatVector<StringView>();
  ASSERT_NE(retainedNames, nullptr);
  EXPECT_EQ(retainedNames->valueAt(0).str(), "row_1");
  // Now use the actual TaskExecutor→converter→VeloxTaskRunner→DataSource
  // path, retaining independent fixture-only source transport. No ordinary
  // wire reader gate is opened merely by running this Native qualification.
  pangrova::executor::TaskExecutorConfig config;
  config.query_id = "qualified-selected-fixture-query";
  config.task_id = "qualified-selected-fixture-" + std::to_string(::getpid());
  config.function_registry = exec::FunctionRegistrySnapshot::capture();
  config.tenant_id = accepted->tenant_id();
  config.principal = "qualified-selected-fixture-reader";
  config.owner_id = "coordinator";
  config.owner_incarnation = "selected-fixture";
  config.owner_fencing_token = 1;
  config.plan_epoch = 1;
  config.attempt_id = 1;
  config.fencing_token = 1;
  config.control_epoch = 1;
  config.deadline_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60'000;
  config.resource_limit.max_threads = 1;
  config.resource_limit.max_memory_bytes = 256 * 1024 * 1024;
  config.resource_limit.max_object_store_read_bytes = 2 * 1024 * 1024;
  config.resource_limit.max_shuffle_buffer_bytes = 1024 * 1024;
  config.queue_poll_timeout = 10ms;
  config.task_type = static_cast<int32_t>(TASK_KIND_READ);
  config.is_result_task = true;
  pangrova::test::bindTestAttempt(config);
  ExecutionCallbackContext admitted;
  ASSERT_TRUE(admitted.ParseFromString(config.callback_context));
  admitted.mutable_security()->set_tenant_id(config.tenant_id);
  admitted.mutable_security()->set_principal(config.principal);
  admitted.set_deadline_epoch_ms(config.deadline_epoch_ms);
  config.callback_context = admitted.SerializeAsString();
  substrait::Plan plan;
  auto* planRoot = plan.add_relations()->mutable_root();
  auto* read = planRoot->mutable_input()->mutable_read();
  const std::string catalog = accepted->catalog().catalog_name();
  read->mutable_named_table()->add_names(catalog);
  read->mutable_named_table()->add_names("fixture_schema");
  read->mutable_named_table()->add_names("fixture_table");
  auto* schema = read->mutable_base_schema();
  schema->add_names("name");
  schema->add_names("id");
  schema->add_names(position);
  schema->mutable_struct_()->add_types()->mutable_string()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
  for (int i = 0; i < 2; ++i) {
    schema->mutable_struct_()->add_types()->mutable_i64()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
  }
  if (projectOutput) {
    auto* emit = read->mutable_common()->mutable_emit();
    emit->add_output_mapping(1);
    emit->add_output_mapping(0);
    planRoot->add_names("id");
    planRoot->add_names("name");
  } else {
    planRoot->add_names("name");
    planRoot->add_names("id");
    planRoot->add_names("position");
  }
  const auto planBytes = pangrova::test::canonicalTestPlan(plan).SerializeAsString();
  config.substrait_plan.assign(planBytes.begin(), planBytes.end());
  split::SplitConfig selected;
  selected.split_id = "original-selected-fixture-split";
  selected.connector_id = "lance";
  selected.table_name = catalog + ".fixture_schema.fixture_table";
  selected.file_path = accepted->dataset_uri();
  selected.source_snapshot = std::to_string(accepted->version());
  selected.data_object_id = accepted->table_id() + ":" + selected.source_snapshot + ":" +
      std::to_string(partition.partition_id());
  selected.file_format = split::FileFormatType::LANCE;
  selected.storage_binding = storage.SerializeAsString();
  selected.lance_read_unit = pangrova::test::testReadDetail(partition);
  selected.selected_lance = std::make_shared<const SelectedLanceReadUnit>(
      SelectedLanceReadUnit{partition, std::make_shared<const ObjectStoreExecutionBinding>(storage), factory});
  config.splits.push_back(std::move(selected));

  // Reuse the real local Flight result server and ordinary signed-read
  // registration fixture. No external service or production credential.
  pangrova::result::FlightResultServerConfig serverConfig;
  serverConfig.bind_host = "127.0.0.1";
  serverConfig.result_fetch_timeout_seconds = 20;
  auto server = std::make_unique<pangrova::result::FlightResultServer>(serverConfig);
  auto& keys = pangrova::shuffle::ShuffleTicketKeys::instance();
  const auto previous = keys.currentKey(), previousOld = keys.previousKey();
  const std::string key = "selected-reader-local-fixture-key-0123456789";
  keys.set(key, "");
  server->start();
  auto cleanup = folly::makeGuard([&] { server->stop(); keys.set(previous, previousOld); });
  auto executor = std::make_shared<pangrova::executor::TaskExecutor>(config);
  // The actual Worker registry reports transport success only for the original
  // executor. A direct unregistered runner would not exercise that receipt.
  auto& handles = pangrova::jni::HandleRegistry::instance();
  int64_t handle = handles.create(executor);
  auto releaseOwnedHandle = folly::makeGuard([&] {
    if (!handle) return;
    try { handles.release(handle); }
    catch (const std::exception& failure) { ADD_FAILURE() << failure.what(); }
  });
  auto ready = std::make_shared<std::promise<void>>();
  auto readiness = ready->get_future();
  executor->start([ready] { ready->set_value(); });
  ASSERT_EQ(readiness.wait_for(20s), std::future_status::ready) << executor->errorMessage();
  auto location = arrow::flight::Location::ForGrpcTcp("127.0.0.1", server->boundPort());
  ASSERT_TRUE(location.ok()) << location.status().ToString();
  auto client = arrow::flight::FlightClient::Connect(*location);
  ASSERT_TRUE(client.ok()) << client.status().ToString();
  ResultReadGrant grant;
  *grant.mutable_attempt() = admitted.attempt();
  *grant.mutable_security() = admitted.security();
  grant.set_expires_at_epoch_ms(admitted.deadline_epoch_ms());
  grant.set_scope(RESULT_READ_SCOPE_RESULT_STREAM);
  const auto bytes = grant.SerializeAsString();
  std::string encoded(4 * ((bytes.size() + 2) / 3) + 1, '\0');
  const int length = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(encoded.data()),
      reinterpret_cast<const unsigned char*>(bytes.data()), static_cast<int>(bytes.size()));
  ASSERT_GT(length, 0);
  encoded.resize(static_cast<size_t>(length));
  const auto ticket = pangrova::shuffle::TicketSigner(key).signWithExpiry(
      "pangrova.result.read.v1:" + encoded, grant.expires_at_epoch_ms());
  auto stream = (*client)->DoGet(arrow::flight::Ticket{ticket.ticket});
  ASSERT_TRUE(stream.ok()) << stream.status().ToString();
  auto reader = std::move(*stream);
  int64_t expected = 1;
  uint64_t clientBatches = 0;
  while (true) {
    auto chunk = reader->Next();
    ASSERT_TRUE(chunk.ok()) << chunk.status().ToString();
    if (!chunk->data) break;
    ++clientBatches;
    // The direct C++ Flight client can reuse unaligned gRPC slices. Normalize
    // the received batch before using typed Arrow offsets, as the exchange receiver does.
    auto aligned = arrow::util::EnsureAlignment(
        std::move(chunk->data), arrow::util::kValueAlignment, arrow::default_memory_pool());
    ASSERT_TRUE(aligned.ok()) << aligned.status().ToString();
    const auto& batch = *aligned;
    ASSERT_EQ(batch->num_columns(), projectOutput ? 2 : 3);
    const int idIndex = projectOutput ? 0 : 1;
    const int nameIndex = projectOutput ? 1 : 0;
    EXPECT_EQ(batch->schema()->field(idIndex)->name(), "id");
    EXPECT_EQ(batch->schema()->field(nameIndex)->name(), "name");
    ASSERT_EQ(batch->column(idIndex)->type_id(), arrow::Type::INT64);
    ASSERT_EQ(batch->column(nameIndex)->type_id(), arrow::Type::STRING);
    auto ids = std::static_pointer_cast<arrow::Int64Array>(batch->column(idIndex));
    auto name = std::static_pointer_cast<arrow::StringArray>(batch->column(nameIndex));
    const auto requireAlignment = [](const std::shared_ptr<arrow::Array>& array, size_t elementAlignment) {
      const auto& values = array->data()->buffers.at(1);
      ASSERT_NE(values, nullptr);
      ASSERT_EQ(reinterpret_cast<uintptr_t>(values->data()) % elementAlignment, 0);
    };
    ASSERT_NO_FATAL_FAILURE(requireAlignment(name, alignof(int32_t)));
    ASSERT_NO_FATAL_FAILURE(requireAlignment(ids, alignof(int64_t)));
    std::shared_ptr<arrow::Int64Array> offsets;
    if (!projectOutput) {
      EXPECT_EQ(batch->schema()->field(2)->name(), "position");
      ASSERT_EQ(batch->column(2)->type_id(), arrow::Type::INT64);
      offsets = std::static_pointer_cast<arrow::Int64Array>(batch->column(2));
      ASSERT_NO_FATAL_FAILURE(requireAlignment(offsets, alignof(int64_t)));
    }
    for (int64_t i = 0; i < batch->num_rows(); ++i, ++expected) {
      EXPECT_EQ(name->GetString(i), "row_" + std::to_string(expected));
      EXPECT_EQ(ids->Value(i), expected);
      if (offsets) EXPECT_EQ(offsets->Value(i), expected - 1);
    }
  }
  EXPECT_EQ(expected, 4);
  reader.reset();
  client->reset();
  // The stream's true server-side Close publishes the native delivery
  // receipt after committed producer EOF and transport completion. Wait for
  // that real callback and drain, then serialize through the original registry
  // release receipt path while the exact executor is still owned.
  const auto deliveryDeadline = std::chrono::steady_clock::now() + 5s;
  while (std::chrono::steady_clock::now() < deliveryDeadline) {
    auto* runner = executor->veloxTaskRunner();
    if (executor->state() == pangrova::executor::ExecutorState::FINISHED &&
        runner && runner->resultDrainEvidence().drained()) break;
    if (executor->state() == pangrova::executor::ExecutorState::FAILED) break;
    std::this_thread::sleep_for(1ms);
  }
  ASSERT_EQ(executor->state(), pangrova::executor::ExecutorState::FINISHED) << executor->errorMessage();
  ASSERT_NE(executor->veloxTaskRunner(), nullptr);
  ASSERT_TRUE(executor->veloxTaskRunner()->resultDrainEvidence().drained());
  TaskReport terminalReceipt;
  handles.release(handle, [&](pangrova::executor::TaskExecutor& drained) {
    EXPECT_EQ(&drained, executor.get());
    EXPECT_TRUE(drained.isExecutionReleased());
    const auto wire = pangrova::jni::serializeTaskStatus(drained);
    ASSERT_TRUE(terminalReceipt.ParseFromArray(wire.data(), static_cast<int>(wire.size())));
  });
  handle = 0;
  EXPECT_EQ(terminalReceipt.state(), TASK_STATE_FINISHED);
  EXPECT_EQ(terminalReceipt.report_origin(), TASK_REPORT_ORIGIN_NATIVE);
  EXPECT_EQ(terminalReceipt.execution_drain_state(), EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED);
  EXPECT_EQ(terminalReceipt.attempt().SerializeAsString(), admitted.attempt().SerializeAsString());
  ASSERT_TRUE(terminalReceipt.has_native_result_delivery());
  const auto& delivery = terminalReceipt.native_result_delivery();
  ASSERT_GT(clientBatches, 0);
  EXPECT_EQ(delivery.payload_batches(), clientBatches);
  ASSERT_TRUE(delivery.has_first_payload_nanos());
  EXPECT_LE(delivery.first_payload_nanos(), delivery.producer_eof_nanos());
  EXPECT_LE(delivery.producer_eof_nanos(), delivery.transport_complete_nanos());
  EXPECT_EQ(closed->load(), 6);
  const auto stats = executor->objectReadStats();
  ASSERT_TRUE(stats.has_value());
  EXPECT_GT(stats->metadata_calls(), 0);
  EXPECT_GT(stats->payload_calls(), 0);
  EXPECT_EQ(stats->requested_bytes(), stats->returned_bytes());
  if (!projectOutput) {
    verifyOrderedMaterializationReceipt(config.splits, *read, tmpDir_, config.tenant_id, pool_);
    EXPECT_EQ(closed->load(), 8);
  }
}

}  // namespace
}  // namespace pangrova::lance::test
