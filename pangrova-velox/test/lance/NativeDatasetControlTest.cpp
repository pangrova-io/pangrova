#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include <arrow/array/builder_nested.h>
#include <arrow/buffer.h>
#include <arrow/memory_pool.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/ipc/writer.h>
#include <openssl/evp.h>

#include "TestTempDirectory.h"
#include "TestMemoryHelper.h"
#include "command/NativeCommandDispatcher.h"
#include "lance/LanceBlobInputSchema.h"
#include "lance/LanceClosureProfile.h"
#include "lance/LanceDatasetPublication.h"
#include "lance/LanceOrdinaryVectorProjection.h"
#include "lance/LanceTestDataset.h"
#include "engine/write/WriteArrowExport.h"
#include "engine/columnar/ArrowCData.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "lance_c_ffi.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "velox/vector/arrow/Bridge.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::jni::test {
namespace {
namespace proto = protocol::v2;
using namespace facebook::velox;

uint64_t deadline() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count()) + 60'000;
}

std::string digest(const std::string& bytes) {
  std::array<uint8_t, 32> output{};
  unsigned int size = 0;
  EXPECT_EQ(EVP_Digest(bytes.data(), bytes.size(), output.data(), &size, EVP_sha256(), nullptr), 1);
  EXPECT_EQ(size, 32u);
  return {reinterpret_cast<const char*>(output.data()), output.size()};
}

template <typename Request>
proto::RuntimeCommandResponse dispatch(proto::RuntimeCommandType type, const Request& request) {
  proto::RuntimeCommand command;
  command.mutable_protocol()->set_major(2);
  command.set_command_type(type);
  command.mutable_payload()->PackFrom(request);
  proto::ObjectStoreExecutionBinding binding;
  *binding.mutable_catalog() = request.catalog();
  binding.set_tenant_id(request.security().tenant_id());
  *command.add_worker_local_storage_bindings() = binding;
  const auto serialized = command.SerializeAsString();
  const auto bytes = dispatchCommand({serialized.begin(), serialized.end()});
  proto::RuntimeCommandResponse response;
  EXPECT_TRUE(response.ParseFromArray(bytes.data(), bytes.size()));
  return response;
}

void catalog(proto::CatalogExecutionBinding* value) {
  *value = pangrova::test::testDatasetCatalog();
}

proto::DatasetSchemaFingerprintRequest schemaRequest() {
  proto::DatasetSchemaFingerprintRequest request;
  catalog(request.mutable_catalog());
  request.mutable_security()->set_tenant_id("tenant-a");
  request.mutable_security()->set_principal("test-principal");
  request.set_deadline_epoch_ms(deadline());
  request.mutable_schema()->add_names("id");
  auto* type = request.mutable_schema()->mutable_struct_()->add_types();
  type->mutable_i64()->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
  auto* logical = request.add_column_types();
  logical->set_canonical_sql("BIGINT");
  *logical->mutable_substrait_type() = *type;
  return request;
}

class NativeDatasetControlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    pool_ = pangrova::test::testLeafPool("NativeDatasetControlTest");
  }

  void TearDown() override {
    pool_.reset();
  }

  std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  pangrova::test::TestTempDirectory directory_;
};

TEST_F(NativeDatasetControlTest, SchemaMetadataObservationRetainsTheSameNativePhysicalFence) {
  auto request = schemaRequest();
  auto ordinary = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
  ASSERT_TRUE(ordinary.success()) << ordinary.error().message();
  proto::DatasetSchemaFingerprintResult baseline;
  ASSERT_TRUE(ordinary.payload().UnpackTo(&baseline));
  EXPECT_TRUE(baseline.input_arrow_schema_ipc().empty());

  request.set_include_input_arrow_schema(true);
  auto response = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
  ASSERT_TRUE(response.success()) << response.error().message();
  proto::DatasetSchemaFingerprintResult result;
  ASSERT_TRUE(response.payload().UnpackTo(&result));
  EXPECT_EQ(result.physical_schema_sha256().SerializeAsString(),
            baseline.physical_schema_sha256().SerializeAsString());
  EXPECT_EQ(result.input_arrow_schema_sha256().algorithm(), proto::Checksum::ALGORITHM_SHA256);
  EXPECT_EQ(result.input_arrow_schema_sha256().digest(), digest(result.input_arrow_schema_ipc()));
  auto observed = pangrova::lance::LanceBlobInputSchema::fromAllocation(result.input_arrow_schema_ipc(),
      result.input_arrow_schema_sha256().digest(), arrow::default_memory_pool());
  ASSERT_EQ(observed.schema()->num_fields(), request.schema().struct_().types_size());
  EXPECT_EQ(observed.schema()->field(0)->name(), request.schema().names(0));
  EXPECT_EQ(observed.schema()->field(0)->type()->id(), arrow::Type::INT64);
}


TEST_F(NativeDatasetControlTest, EventGenesisIsBoundToNormalizedSchemaAndOneCombinedMetadataGrant) {
  auto request = schemaRequest();
  request.clear_schema();
  request.clear_column_types();
  request.set_schema_profile(proto::LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT);
  for (const std::string_view name : {"event_id", "source_provider", "source_incarnation", "topic",
           "partition", "offset", "decode_ordinal", "operation", "before_image", "after_image",
           "source_table", "source_schema_sha256", "source_record_sha256"}) {
    request.mutable_schema()->add_names(std::string(name));
    auto* physical = request.mutable_schema()->mutable_struct_()->add_types();
    auto* logical = request.add_column_types();
    if (name == "partition" || name == "decode_ordinal") {
      physical->mutable_i32()->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
      logical->set_canonical_sql("INTEGER");
    } else if (name == "offset") {
      physical->mutable_i64()->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
      logical->set_canonical_sql("BIGINT");
    } else if (name == "before_image" || name == "after_image") {
      physical->mutable_binary()->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
      logical->set_canonical_sql("VARBINARY");
    } else {
      physical->mutable_string()->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
      logical->set_canonical_sql("VARCHAR");
    }
    *logical->mutable_substrait_type() = *physical;
  }
  constexpr auto type = proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT;
  const auto observed = dispatch(type, request);
  ASSERT_TRUE(observed.success()) << observed.error().message();
  proto::DatasetSchemaFingerprintResult baseline;
  ASSERT_TRUE(observed.payload().UnpackTo(&baseline));
  ASSERT_FALSE(baseline.has_event_genesis());

  auto* genesis = request.mutable_event_genesis();
  genesis->set_schema_sha256(baseline.physical_schema_sha256().digest());
  genesis->set_intent_sha256(digest("original event publication"));
  genesis->set_transaction_uuid("2eabbcb1-c4b8-4ea2-8c64-3f3126dd619a");
  genesis->set_timestamp_millis(1'700'000'000'000ULL);
  genesis->set_metadata_budget_bytes(8 * 1024 * 1024);
  genesis->set_execution_id("create-event-table");
  genesis->mutable_execution_owner()->set_owner_id("coordinator");
  genesis->mutable_execution_owner()->set_owner_incarnation("coordinator-one");
  genesis->mutable_execution_owner()->set_fencing_token(3);
  genesis->set_control_epoch(2);
  genesis->set_target_worker_id("worker");
  genesis->mutable_target_worker()->set_admission_domain_id("domain");
  genesis->mutable_target_worker()->set_incarnation_id("worker-one");
  const auto prepared = dispatch(type, request);
  ASSERT_TRUE(prepared.success()) << prepared.error().message();
  proto::DatasetSchemaFingerprintResult result;
  ASSERT_TRUE(prepared.payload().UnpackTo(&result));
  ASSERT_TRUE(result.has_event_genesis());
  EXPECT_EQ(result.physical_schema_sha256().digest(), baseline.physical_schema_sha256().digest());
  EXPECT_TRUE(result.input_arrow_schema_ipc().empty());
  const auto& candidate = result.event_genesis();
  ASSERT_FALSE(candidate.transaction_bytes().empty());
  ASSERT_FALSE(candidate.manifest_bytes().empty());
  const auto bytes = candidate.transaction_bytes().size() + candidate.manifest_bytes().size();
  ASSERT_LE(bytes, genesis->metadata_budget_bytes());

  const std::vector<std::function<void(proto::DatasetSchemaFingerprintRequest&)>> mutations{
      [](auto& r) { r.set_schema_profile(proto::LANCE_DATASET_SCHEMA_PROFILE_STANDARD); },
      [](auto& r) { r.set_schema_profile(proto::LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR); },
      [](auto& r) { r.set_include_input_arrow_schema(true); },
      [](auto& r) { r.add_managed_blob_columns("before_image"); },
      [](auto& r) { r.mutable_schema()->set_names(0, "wrong_event_key"); },
      [](auto& r) { r.mutable_event_genesis()->set_schema_sha256(digest("different schema")); },
      [](auto& r) { r.mutable_event_genesis()->set_intent_sha256(std::string(32, '\0')); },
      [](auto& r) { r.mutable_event_genesis()->set_transaction_uuid("2Eabbcb1-c4b8-4ea2-8c64-3f3126dd619a"); },
      [](auto& r) { r.mutable_event_genesis()->set_transaction_uuid("00000000-0000-0000-0000-000000000000"); },
      [](auto& r) { r.mutable_event_genesis()->clear_execution_id(); },
      [](auto& r) { r.mutable_event_genesis()->mutable_execution_owner()->clear_fencing_token(); },
      [](auto& r) { r.mutable_event_genesis()->clear_control_epoch(); },
      [](auto& r) { r.mutable_event_genesis()->clear_target_worker_id(); },
      [](auto& r) { r.mutable_event_genesis()->mutable_target_worker()->clear_incarnation_id(); },
      [](auto& r) { r.mutable_event_genesis()->set_timestamp_millis(0); },
      [](auto& r) { r.mutable_event_genesis()->set_timestamp_millis(r.deadline_epoch_ms()); },
      [](auto& r) { r.mutable_event_genesis()->set_metadata_budget_bytes(0); },
      [](auto& r) { r.mutable_event_genesis()->set_metadata_budget_bytes(8 * 1024 * 1024 + 1); },
      [bytes](auto& r) { r.mutable_event_genesis()->set_metadata_budget_bytes(bytes - 1); }};
  for (size_t index = 0; index < mutations.size(); ++index) {
    SCOPED_TRACE(index);
    auto invalid = request;
    mutations[index](invalid);
    const auto rejected = dispatch(type, invalid);
    EXPECT_FALSE(rejected.success());
    EXPECT_EQ(rejected.error().error_class(), proto::ERROR_CLASS_INVALID_REQUEST);
    EXPECT_FALSE(rejected.has_payload());
  }
}

TEST_F(NativeDatasetControlTest, ManagedBlobInputObservationSeparatesOfficialTargetFromSqlRow) {
  auto request = schemaRequest();
  for (const auto* name : {"camera", "ordinary", "audio"}) {
    request.mutable_schema()->add_names(name);
    request.mutable_schema()->add_names("data");
    request.mutable_schema()->add_names("uri");
    auto* field = request.mutable_schema()->mutable_struct_()->add_types();
    auto* row = field->mutable_struct_();
    row->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
    row->add_types()->mutable_binary()->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
    row->add_types()->mutable_string()->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
    auto* logical = request.add_column_types();
    logical->set_canonical_sql("ROW(data VARBINARY, uri VARCHAR)");
    *logical->mutable_substrait_type() = *field;
  }
  auto baseline = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
  ASSERT_TRUE(baseline.success()) << baseline.error().message();
  proto::DatasetSchemaFingerprintResult ordinary;
  ASSERT_TRUE(baseline.payload().UnpackTo(&ordinary));
  request.set_include_input_arrow_schema(true);
  request.add_managed_blob_columns("camera");
  request.add_managed_blob_columns("audio");
  auto response = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
  ASSERT_TRUE(response.success()) << response.error().message();
  proto::DatasetSchemaFingerprintResult result;
  ASSERT_TRUE(response.payload().UnpackTo(&result));
  EXPECT_EQ(result.physical_schema_sha256().SerializeAsString(),
            ordinary.physical_schema_sha256().SerializeAsString());
  EXPECT_EQ(result.managed_blob_target_schema_sha256().digest().size(), 32);
  EXPECT_NE(result.physical_schema_sha256().digest(), result.managed_blob_target_schema_sha256().digest());
  auto schema = pangrova::lance::LanceBlobInputSchema::fromAllocation(result.input_arrow_schema_ipc(),
      result.input_arrow_schema_sha256().digest(), arrow::default_memory_pool());
  for (const auto* name : {"camera", "audio"}) {
    auto payload = schema.schema()->GetFieldByName(name);
    ASSERT_TRUE(payload);
    ASSERT_TRUE(payload->metadata());
    EXPECT_EQ(payload->metadata()->Get("ARROW:extension:name").ValueOrDie(), "lance.blob.v2");
    EXPECT_EQ(payload->type()->field(0)->type()->id(), arrow::Type::LARGE_BINARY);
  }
  auto unselected = schema.schema()->GetFieldByName("ordinary");
  ASSERT_TRUE(unselected);
  EXPECT_EQ(unselected->type()->field(0)->type()->id(), arrow::Type::BINARY);
}


TEST_F(NativeDatasetControlTest, DeclaredOrdinaryVectorSchemaAndActualBatchShareTheSamePhysicalFence) {
  auto request = schemaRequest();
  request.mutable_schema()->add_names("embedding");
  auto* vector = request.add_column_types();
  vector->set_canonical_sql("VECTOR(4)");
  auto* list = vector->mutable_substrait_type()->mutable_list();
  list->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
  list->mutable_type()->mutable_fp32()->set_nullability(substrait::Type_Nullability_NULLABILITY_REQUIRED);
  vector->add_constraints()->set_name("dimension");
  vector->mutable_constraints(0)->set_integer_value(4);
  vector->add_constraints()->set_name("element_type");
  vector->mutable_constraints(1)->set_string_value("FLOAT32");
  *request.mutable_schema()->mutable_struct_()->add_types() = vector->substrait_type();
  const auto standard = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
  ASSERT_TRUE(standard.success()) << standard.error().message();
  proto::DatasetSchemaFingerprintResult legacy;
  ASSERT_TRUE(standard.payload().UnpackTo(&legacy));
  request.set_schema_profile(proto::LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR);
  request.set_include_input_arrow_schema(true);
  const auto response = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
  ASSERT_TRUE(response.success()) << response.error().message();
  proto::DatasetSchemaFingerprintResult observed;
  ASSERT_TRUE(response.payload().UnpackTo(&observed));
  EXPECT_NE(observed.physical_schema_sha256().digest(), legacy.physical_schema_sha256().digest());
  const auto exact = pangrova::lance::LanceBlobInputSchema::fromAllocation(observed.input_arrow_schema_ipc(),
      observed.input_arrow_schema_sha256().digest(), arrow::default_memory_pool());
  ASSERT_EQ(exact.schema()->field(1)->type()->id(), arrow::Type::FIXED_SIZE_LIST);
  const auto& fixed = static_cast<const arrow::FixedSizeListType&>(*exact.schema()->field(1)->type());
  EXPECT_EQ(fixed.list_size(), 4);
  EXPECT_EQ(fixed.value_type()->id(), arrow::Type::FLOAT);
  EXPECT_FALSE(fixed.value_field()->nullable());

  const auto type = ROW({"id", "embedding"}, {BIGINT(), ARRAY(REAL())});
  auto empty = std::dynamic_pointer_cast<RowVector>(BaseVector::create(type, 0, pool_.get()));
  columnar::ArrowCData physical;
  write::exportWriteArrowCData(empty, pool_.get(), physical);
  const auto schema = arrow::ImportSchema(&physical.schema);
  ASSERT_TRUE(schema.ok()) << schema.status().ToString();
  proto::OrdinaryDatasetVectorColumn column;
  column.set_column_ordinal(1);
  *column.mutable_type() = request.column_types(1);
  pangrova::lance::LanceOrdinaryVectorProjection projection(*schema, {column});
  EXPECT_TRUE(projection.schema()->Equals(*exact.schema(), true));

  arrow::Int64Builder ids;
  auto values = std::make_shared<arrow::FloatBuilder>();
  arrow::ListBuilder vectors(arrow::default_memory_pool(), values, (*schema)->field(1)->type());
  for (int row : {17, 24, 31}) {
    ASSERT_TRUE(ids.Append(row).ok());
    if (row == 24) {
      // A nullable Velox parent can have no physical child slots.
      ASSERT_TRUE(vectors.AppendNull().ok());
    } else {
      ASSERT_TRUE(vectors.Append().ok());
      for (int i = 0; i < 4; ++i) ASSERT_TRUE(values->Append(static_cast<float>(row + i)).ok());
    }
  }
  auto rawIds = ids.Finish(); auto rawVectors = vectors.Finish();
  ASSERT_TRUE(rawIds.ok()); ASSERT_TRUE(rawVectors.ok());
  auto batch = arrow::RecordBatch::Make(*schema, 3, {*rawIds, *rawVectors});
  ASSERT_EQ(static_cast<const arrow::ListArray&>(*batch->column(1)).value_length(1), 0);
  columnar::ArrowCData output;
  std::weak_ptr<pangrova::memory::ColumnarMemoryPool> allocatorOwner;
  {
    auto vectorPool = std::make_shared<pangrova::memory::ColumnarMemoryPool>(pool_);
    allocatorOwner = vectorPool;
    const auto bound = projection.bind(batch, vectorPool.get(), 1024 * 1024);
    ASSERT_TRUE(bound.ok()) << bound.status().ToString();
    ASSERT_TRUE((*bound)->schema()->Equals(*projection.schema(), true));
    ASSERT_GT(vectorPool->bytes_allocated(), 0);
    const auto stored = projection.bindStorage(batch, vectorPool.get(), 1024 * 1024);
    ASSERT_TRUE(stored.ok()) << stored.status().ToString();
    ASSERT_TRUE((*stored)->schema()->Equals(*projection.storageSchema(), true));
    const auto& sdk = static_cast<const arrow::FixedSizeListType&>(*(*stored)->column(1)->type());
    EXPECT_TRUE(sdk.value_field()->nullable());
    EXPECT_EQ(sdk.value_field()->name(), "item");
    EXPECT_EQ(sdk.value_type()->id(), arrow::Type::FLOAT);
    EXPECT_EQ(sdk.list_size(), 4);
    const auto retained = pangrova::memory::retainColumnarBatch(*stored, vectorPool);
    ASSERT_TRUE(arrow::ExportRecordBatch(*retained, &output.array, &output.schema).ok());
    const auto digest = lance::LanceDatasetPublication::schemaFingerprint(output.schema);
    EXPECT_EQ(observed.physical_schema_sha256().digest(),
        std::string(reinterpret_cast<const char*>(digest.data()), digest.size()));
  }
  // The writer callback has returned, but the actual exported data is live.
  ASSERT_FALSE(allocatorOwner.expired());
  {
    const auto imported = arrow::ImportRecordBatch(&output.array, &output.schema);
    ASSERT_TRUE(imported.ok()) << imported.status().ToString();
    const auto& array = static_cast<const arrow::FixedSizeListArray&>(*(*imported)->column(1));
    const auto& components = static_cast<const arrow::FloatArray&>(*array.values());
    EXPECT_FALSE(array.IsNull(0));
    EXPECT_TRUE(array.IsNull(1));
    EXPECT_FALSE(array.IsNull(2));
    EXPECT_EQ(components.Value(0), 17.0f);
    EXPECT_EQ(components.Value(11), 34.0f);
    EXPECT_FALSE(allocatorOwner.expired());
  }
  EXPECT_TRUE(allocatorOwner.expired());

  // A nullable SDK child must never permit NULL in a required visible component.
  ASSERT_TRUE(ids.Append(1).ok());
  ASSERT_TRUE(vectors.Append().ok());
  ASSERT_TRUE(values->AppendNull().ok());
  for (int i = 0; i < 3; ++i) ASSERT_TRUE(values->Append(2.0f).ok());
  auto badIds = ids.Finish();
  auto badVectors = vectors.Finish();
  ASSERT_TRUE(badIds.ok());
  ASSERT_TRUE(badVectors.ok());
  auto invalid = arrow::RecordBatch::Make(*schema, 1, {*badIds, *badVectors});
  EXPECT_THROW(static_cast<void>(projection.bindStorage(invalid, arrow::default_memory_pool(), 1024 * 1024)),
      std::invalid_argument);
}


TEST_F(NativeDatasetControlTest, SchemaCommandUsesExecutionTypesAndRealPhysicalArrowFingerprint) {
  auto request = schemaRequest();
  request.mutable_schema()->add_names("embedding");
  auto* vector = request.add_column_types();
  vector->set_canonical_sql("VECTOR(4)");
  auto* list = vector->mutable_substrait_type()->mutable_list();
  list->set_nullability(substrait::Type_Nullability_NULLABILITY_NULLABLE);
  list->mutable_type()->mutable_fp32()->set_nullability(substrait::Type_Nullability_NULLABILITY_REQUIRED);
  vector->add_constraints()->set_name("dimension");
  vector->mutable_constraints(0)->set_integer_value(4);
  vector->add_constraints()->set_name("element_type");
  vector->mutable_constraints(1)->set_string_value("FLOAT32");
  *request.mutable_schema()->mutable_struct_()->add_types() = vector->substrait_type();
  auto response = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
  ASSERT_TRUE(response.success()) << response.error().message();
  proto::DatasetSchemaFingerprintResult result;
  ASSERT_TRUE(response.payload().UnpackTo(&result));
  const auto empty = BaseVector::create(ROW({"id", "embedding"}, {BIGINT(), ARRAY(REAL())}), 0, pool_.get());
  ArrowSchema physical{};
  exportToArrow(empty, physical);
  std::array<uint8_t, 32> expected{};
  const int rc = lance_ffi_schema_fingerprint(&physical, expected.data(), expected.size());
  if (physical.release) physical.release(&physical);
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(result.physical_schema_sha256().algorithm(), proto::Checksum::ALGORITHM_SHA256);
  EXPECT_EQ(result.physical_schema_sha256().digest(),
            std::string(reinterpret_cast<const char*>(expected.data()), expected.size()));
  vector->mutable_constraints(0)->set_integer_value(8);
  EXPECT_FALSE(dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request).success());
  vector->mutable_constraints(0)->set_integer_value(4);
  vector->set_canonical_sql("VECTOR(4,DOUBLE)");
  vector->mutable_constraints(1)->set_string_value("FLOAT64");
  vector->mutable_substrait_type()->mutable_list()->mutable_type()->mutable_fp64()
      ->set_nullability(substrait::Type_Nullability_NULLABILITY_REQUIRED);
  *request.mutable_schema()->mutable_struct_()->mutable_types(1) = vector->substrait_type();
  const auto double_response = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
  ASSERT_TRUE(double_response.success()) << double_response.error().message();
  proto::DatasetSchemaFingerprintResult double_result;
  ASSERT_TRUE(double_response.payload().UnpackTo(&double_result));
  EXPECT_NE(double_result.physical_schema_sha256().digest(), result.physical_schema_sha256().digest());
  const auto double_empty = BaseVector::create(
      ROW({"id", "embedding"}, {BIGINT(), ARRAY(DOUBLE())}), 0, pool_.get());
  ArrowSchema double_physical{};
  exportToArrow(double_empty, double_physical);
  const auto double_rc = lance_ffi_schema_fingerprint(&double_physical, expected.data(), expected.size());
  if (double_physical.release) double_physical.release(&double_physical);
  ASSERT_EQ(double_rc, 0);
  EXPECT_EQ(double_result.physical_schema_sha256().digest(),
            std::string(reinterpret_cast<const char*>(expected.data()), expected.size()));
}


TEST_F(NativeDatasetControlTest, NestedNamesFollowStandardDepthFirstOrder) {
  auto request = schemaRequest();
  for (const auto* name : {"items", "quantity", "description"}) request.mutable_schema()->add_names(name);
  auto* nested = request.mutable_schema()->mutable_struct_()->add_types();
  auto* fields = nested->mutable_list()->mutable_type()->mutable_struct_();
  fields->add_types()->mutable_i32();
  fields->add_types()->mutable_string();
  auto* logical = request.add_column_types();
  logical->set_canonical_sql("ARRAY<ROW<quantity INTEGER,description VARCHAR>>");
  *logical->mutable_substrait_type() = *nested;
  const auto response = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
  ASSERT_TRUE(response.success()) << response.error().message();
  proto::DatasetSchemaFingerprintResult result;
  ASSERT_TRUE(response.payload().UnpackTo(&result));
  const auto empty = BaseVector::create(
      ROW({"id", "items"}, {BIGINT(), ARRAY(ROW({"quantity", "description"}, {INTEGER(), VARCHAR()}))}),
      0, pool_.get());
  ArrowSchema physical{};
  exportToArrow(empty, physical);
  std::array<uint8_t, 32> expected{};
  const auto rc = lance_ffi_schema_fingerprint(&physical, expected.data(), expected.size());
  if (physical.release) physical.release(&physical);
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(result.physical_schema_sha256().digest(),
            std::string(reinterpret_cast<const char*>(expected.data()), expected.size()));
  request.mutable_schema()->set_names(3, "quantity");
  EXPECT_FALSE(dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request).success());
}


TEST_F(NativeDatasetControlTest, SchemaCommandRejectsIncompleteTypedMetadata) {
  const std::vector<std::function<void(proto::DatasetSchemaFingerprintRequest&)>> mutations{
      [](auto& r) { r.set_deadline_epoch_ms(0); },
      [](auto& r) { r.mutable_security()->clear_tenant_id(); },
      [](auto& r) { r.mutable_catalog()->set_catalog_revision(0); },
      [](auto& r) { r.mutable_schema()->clear_names(); },
      [](auto& r) { r.mutable_schema()->add_names("unused"); },
      [](auto& r) { r.clear_column_types(); },
      [](auto& r) { r.mutable_column_types(0)->mutable_substrait_type()->mutable_fp64(); }};
  for (const auto& mutate : mutations) {
    auto request = schemaRequest();
    mutate(request);
    const auto response = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
    EXPECT_FALSE(response.success());
    EXPECT_EQ(response.error().error_class(), proto::ERROR_CLASS_INVALID_REQUEST);
    EXPECT_FALSE(response.has_payload());
  }
}


TEST_F(NativeDatasetControlTest, SchemaRequiresOnlyItsExactWorkerLocalIdentity) {
  const auto request = schemaRequest();
  proto::RuntimeCommand command;
  command.mutable_protocol()->set_major(2);
  command.set_command_type(proto::RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT);
  command.mutable_payload()->PackFrom(request);
  auto execute = [&]() {
    const auto serialized = command.SerializeAsString();
    const auto bytes = dispatchCommand({serialized.begin(), serialized.end()});
    proto::RuntimeCommandResponse response;
    EXPECT_TRUE(response.ParseFromArray(bytes.data(), bytes.size()));
    return response;
  };
  EXPECT_FALSE(execute().success());
  auto* binding = command.add_worker_local_storage_bindings();
  *binding->mutable_catalog() = request.catalog();
  binding->set_tenant_id("other-tenant");
  EXPECT_FALSE(execute().success());
  binding->set_tenant_id(request.security().tenant_id());
  binding->mutable_catalog()->set_catalog_revision(request.catalog().catalog_revision() + 1);
  EXPECT_FALSE(execute().success());
  *binding->mutable_catalog() = request.catalog();
  EXPECT_TRUE(execute().success());
  binding->set_warehouse_uri(directory_.path().string());
  EXPECT_FALSE(execute().success());
  binding->clear_warehouse_uri();
  binding->mutable_oss()->set_region("cn-hangzhou");
  EXPECT_FALSE(execute().success());
  binding->clear_oss();
  *command.add_worker_local_storage_bindings() = *binding;
  EXPECT_FALSE(execute().success());
}


TEST_F(NativeDatasetControlTest, ExtentProfileCannotEnterOriginalFlatReaders) {
  using lance::closure_profile::legacy;
  proto::AcceptedSourceSnapshotRef snapshot;
  EXPECT_TRUE(legacy(snapshot));
  snapshot.set_closure_profile(proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
  EXPECT_FALSE(legacy(snapshot));
  proto::LancePartitionReadReceipts receipts;
  EXPECT_TRUE(legacy(receipts));
  receipts.mutable_extent_root();
  EXPECT_FALSE(legacy(receipts));
  receipts.clear_extent_root();
  receipts.mutable_extent_pack();
  EXPECT_FALSE(legacy(receipts));
  receipts.clear_extent_pack();
  receipts.add_member_proofs();
  EXPECT_FALSE(legacy(receipts));
  receipts.clear_member_proofs();
  receipts.set_closure_profile(proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
  EXPECT_FALSE(legacy(receipts));
  proto::LanceBlobStageControlRequest stage;
  EXPECT_TRUE(legacy(stage));
  stage.mutable_input()->set_closure_profile(proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
  EXPECT_FALSE(legacy(stage));
  stage.mutable_input()->set_closure_profile(proto::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY);
  auto* media = stage.mutable_input()->mutable_allocation()->mutable_retained_media()->mutable_selection();
  EXPECT_TRUE(legacy(stage));
  media->set_closure_profile(proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
  EXPECT_FALSE(legacy(stage));
  proto::LanceBlobCandidateObserveRequest candidate;
  EXPECT_TRUE(legacy(candidate));
  *candidate.mutable_selection()->mutable_retained_media()->mutable_selection() = *media;
  EXPECT_FALSE(legacy(candidate));
  candidate.mutable_selection()->clear_retained_media();
  EXPECT_TRUE(legacy(candidate));
  candidate.mutable_selection()->mutable_inventory()->add_members()->set_role(
      proto::LanceBlobStageInventory::Member::EXTENT_PACK);
  EXPECT_FALSE(legacy(candidate));
  proto::DatasetPlanPartitionReadRequest request;
  *request.mutable_manifest_partition()->mutable_accepted_snapshot() = snapshot;
  const auto response = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ, request);
  EXPECT_FALSE(response.success());
  EXPECT_EQ(response.error().error_class(), proto::ERROR_CLASS_INVALID_REQUEST);
  EXPECT_FALSE(response.has_payload());
}


TEST_F(NativeDatasetControlTest, PlanPartitionReadRejectsAnUnboundedRequestBeforeFfi) {
  proto::DatasetPlanPartitionReadRequest request;
  const auto response = dispatch(proto::RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ, request);
  EXPECT_FALSE(response.success());
  EXPECT_EQ(response.error().error_class(), proto::ERROR_CLASS_INVALID_REQUEST);
  EXPECT_FALSE(response.has_payload());
}


}  // namespace
}  // namespace pangrova::jni::test
