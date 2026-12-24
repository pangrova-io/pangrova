#include "PlanConversionTestFixture.h"

#include "capabilities/artifact/TrainingReadOperator.h"
#include "capabilities/capability/FunctionContractEncoding.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/columnar/StorageLogicalTypeContract.h"
#include "engine/velox/plan/TrainingReadTaskContext.h"
#include "pangrova/protocol/v2/task.pb.h"
#include "velox/expression/FunctionRegistrySnapshot.h"

namespace pangrova::velox::test {
namespace {
protocol::v2::RelationDetailEnvelope trainingReadEnvelope() {
  protocol::v2::RelationDetailEnvelope envelope;
  envelope.set_schema_version(1);
  auto* read = envelope.mutable_training_read();
  read->set_plan_node_id("training-root");
  read->set_read_id("read-1");
  read->set_generation("generation-1");
  read->set_manifest_sha256(std::string(32, 'm'));
  addI64Column(read->mutable_source_schema(), "id");
  addStringColumn(read->mutable_source_schema(), "text");
  read->mutable_source_schema()->mutable_struct_()->set_nullability(
      substrait::Type::NULLABILITY_REQUIRED);
  addStringColumn(read->mutable_output_schema(), "text");
  read->mutable_output_schema()->mutable_struct_()->set_nullability(
      substrait::Type::NULLABILITY_REQUIRED);
  read->set_schema_sha256(capability::functionContractDigest(read->source_schema()));
  *read->mutable_format() = capability::tabularExportFormat();
  read->add_projection("text");
  read->set_split_row_count(3);
  read->set_range_start(1);
  read->set_range_stop(3);
  auto* range = read->add_object_ranges();
  range->set_start_row(1);
  range->set_stop_row(3);
  auto* object = range->mutable_object();
  object->set_object_id("object-1");
  object->set_source_object_id("partition-1");
  object->set_object_role("TABULAR_DATA");
  object->set_scope(protocol::v2::ARTIFACT_OBJECT_SCOPE_WORK_UNIT);
  object->set_opaque_uri("s3://internal-artifacts/object-1");
  object->set_row_count(3);
  object->set_size_bytes(1024);
  object->mutable_checksum()->set_algorithm(protocol::v2::Checksum::ALGORITHM_SHA256);
  object->mutable_checksum()->set_digest(std::string(32, 'h'));
  return envelope;
}

substrait::Rel relation(const protocol::v2::RelationDetailEnvelope& envelope) {
  substrait::Rel rel;
  rel.mutable_extension_leaf()->mutable_detail()->PackFrom(envelope);
  return rel;
}

std::shared_ptr<TrainingReadTaskContext> admission() {
  return std::make_shared<TrainingReadTaskContext>(
      TrainingReadTaskContext{"read-1", 9999999999999LL, 1024, 4096,
          std::make_shared<resource::TaskObjectReadBudget>(1024)});
}
}  // namespace

TEST_F(VeloxPlanConverterTest, TrainingReadRequiresExactDirectTaskAndProjection) {
  VeloxPlanConverter converter(facebook::velox::exec::FunctionRegistrySnapshot::capture());
  auto envelope = trainingReadEnvelope();
  const auto rel = relation(envelope);
  const auto bytes = serializePlan(rel, {"text"});
  auto node = converter.convert(bytes, {}, {}, nullptr, {}, 0, admission());
  const auto read = std::dynamic_pointer_cast<const artifact::TrainingReadNode>(node);
  ASSERT_NE(read, nullptr);
  EXPECT_TRUE(read->requiresSingleThread());
  EXPECT_TRUE(read->sources().empty());
  expectCanonicalOutputField(converter, read->outputType(), 0, "text");
  EXPECT_THROW(converter.convert(bytes, {}), std::runtime_error);
  EXPECT_THROW(converter.convert(serializePlan(rel, {"wrong"}), {}, {}, nullptr, {}, 0, admission()),
      std::runtime_error);
  auto differentRead = admission();
  differentRead->read_id = "different";
  EXPECT_THROW(converter.convert(bytes, {}, {}, nullptr, {}, 0, differentRead),
      std::invalid_argument);
  auto smallGrant = admission();
  smallGrant->max_object_bytes = 1023;
  EXPECT_THROW(converter.convert(bytes, {}, {}, nullptr, {}, 0, smallGrant),
      std::invalid_argument);

  envelope.mutable_training_read()->set_range_stop(2);
  EXPECT_THROW(converter.convert(serializePlan(relation(envelope), {"text"}), {}, {}, nullptr, {}, 0,
      admission()), std::invalid_argument);

  auto emitted = rel;
  emitted.mutable_extension_leaf()->mutable_common()->mutable_emit()->add_output_mapping(0);
  EXPECT_THROW(converter.convert(serializePlan(emitted, {"text"}), {}, {}, nullptr, {}, 0, admission()),
      std::exception);
}
TEST_F(VeloxPlanConverterTest, TrainingReadRequiresOriginalTypedSchemaDigestAndProjection) {
  VeloxPlanConverter converter(facebook::velox::exec::FunctionRegistrySnapshot::capture());
  auto envelope = trainingReadEnvelope();
  auto* read = envelope.mutable_training_read();
  auto* column = read->add_source_logical_types();
  column->set_column_index(1);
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
  *read->mutable_source_schema()->mutable_struct_()->mutable_types(1) = logical->substrait_type();
  *read->mutable_output_schema()->mutable_struct_()->mutable_types(0) = logical->substrait_type();
  read->set_schema_sha256(capability::functionContractDigest(read->source_schema()));
  read->set_source_logical_types_sha256(
      capability::tabularVectorSchemaCommitment(read->source_schema(), read->source_logical_types()));
  auto node = converter.convert(serializePlan(relation(envelope), {"text"}), {}, {}, nullptr, {}, 0, admission());
  ASSERT_NE(std::dynamic_pointer_cast<const artifact::TrainingReadNode>(node), nullptr);
  read->clear_source_logical_types_sha256();
  EXPECT_THROW(converter.convert(serializePlan(relation(envelope), {"text"}), {}, {}, nullptr, {}, 0, admission()),
      std::invalid_argument);
  read->set_source_logical_types_sha256(std::string(32, 'x'));
  EXPECT_THROW(converter.convert(serializePlan(relation(envelope), {"text"}), {}, {}, nullptr, {}, 0, admission()),
      std::invalid_argument);
}

TEST_F(VeloxPlanConverterTest, TrainingReadRevisionScopeRequiresQualifiedExactProvider) {
  VeloxPlanConverter converter(facebook::velox::exec::FunctionRegistrySnapshot::capture());
  auto envelope = trainingReadEnvelope();
  auto* read = envelope.mutable_training_read();
  auto* authority = read->mutable_storage_authority();
  authority->mutable_catalog()->set_catalog_name("lake");
  authority->set_root_uri("s3://internal-artifacts/export");
  authority->set_require_s3_version(true);
  authority->set_exact_revision_scope_sha256(std::string(32, 'r'));
  auto* object = read->mutable_object_ranges(0)->mutable_object();
  object->set_opaque_uri("s3://internal-artifacts/export/object-1");
  object->set_s3_version_id("immutable-version");
  auto context = admission();
  protocol::v2::ObjectStoreExecutionBinding scoped;
  *scoped.mutable_catalog() = authority->catalog();
  scoped.set_tenant_id("tenant");
  scoped.set_warehouse_uri("s3://internal-artifacts");
  auto* settings = scoped.mutable_s3();
  settings->set_endpoint("https://localhost:9000");
  settings->set_region("us-east-1");
  settings->set_path_style_access(true);
  settings->set_tls_enabled(true);
  context->storage_binding = scoped.SerializeAsString();
  EXPECT_NO_THROW(converter.convert(serializePlan(relation(envelope), {"text"}), {}, {}, nullptr, {}, 0, context));
  authority->set_exact_revision_scope_sha256("partial");
  EXPECT_THROW(converter.convert(serializePlan(relation(envelope), {"text"}), {}, {}, nullptr, {}, 0, context),
      std::invalid_argument);
  authority->clear_exact_revision_scope_sha256();
  EXPECT_NO_THROW(converter.convert(serializePlan(relation(envelope), {"text"}), {}, {}, nullptr, {}, 0, context));
}
// The private Native candidate preserves exact ordered object identity and
// projection; public Worker/Coordinator admission and official OSS execution
// are independent qualification gates.
TEST_F(VeloxPlanConverterTest, TrainingReadPreservesExplicitOssCandidateProjection) {
  using namespace protocol::v2;
  VeloxPlanConverter converter(facebook::velox::exec::FunctionRegistrySnapshot::capture());
  auto envelope = trainingReadEnvelope();
  auto* read = envelope.mutable_training_read();
  auto* authority = read->mutable_storage_authority();
  authority->mutable_catalog()->set_catalog_name("lake");
  authority->set_root_uri("oss://internal-artifacts/export");
  authority->set_exact_revision_provider(ExactObjectRevisionRef::PROVIDER_OSS);
  authority->set_exact_revision_scope_sha256(std::string(32, 'r'));
  auto* object = read->mutable_object_ranges(0)->mutable_object();
  object->set_opaque_uri("oss://internal-artifacts/export/object-1");
  auto* original = object->mutable_exact_revision();
  original->set_provider(ExactObjectRevisionRef::PROVIDER_OSS);
  original->set_scope_sha256(authority->exact_revision_scope_sha256());
  original->set_object_key("export/object-1");
  original->set_version_id("original-version");
  original->set_size_bytes(object->size_bytes());
  auto context = admission();
  ObjectStoreExecutionBinding scoped;
  *scoped.mutable_catalog() = authority->catalog();
  scoped.set_tenant_id("tenant");
  scoped.set_warehouse_uri("oss://internal-artifacts");
  auto* settings = scoped.mutable_oss();
  settings->set_endpoint("https://localhost:9000");
  settings->set_region("cn-hangzhou");
  settings->set_path_style_access(true);
  settings->set_tls_enabled(true);
  context->storage_binding = scoped.SerializeAsString();
  auto node = converter.convert(serializePlan(relation(envelope), {"text"}), {}, {}, nullptr, {}, 0, context);
  const auto native = std::dynamic_pointer_cast<const artifact::TrainingReadNode>(node);
  ASSERT_NE(native, nullptr);
  EXPECT_TRUE(native->requiresSingleThread());
  expectCanonicalOutputField(converter, native->outputType(), 0, "text");
}
}  // namespace pangrova::velox::test
