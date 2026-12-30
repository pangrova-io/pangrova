// Canonical v2 TaskRequest -> TaskExecutorConfig contract tests.
#include <gtest/gtest.h>

#include <openssl/evp.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <array>
#include <limits>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include <google/protobuf/descriptor.pb.h>

#include "engine/executor/driver/TaskExecutor.h"
#include "capabilities/artifact/GeneratedInputWitnessReadOperator.h"
#include "capabilities/artifact/GeneratedValueSegment.h"
#include "capabilities/artifact/RowLocatorSidecar.h"
#include "TestTempDirectory.h"
#include "substrait/plan.pb.h"
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "capabilities/capability/EmbeddingVectorContract.h"
#include "command/task/TaskRequestParser.h"
#include "command/task/RetainedTerminalExportContract.h"
#include "engine/split/CopyFileCache.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "engine/resource/ExactSourceIdentityFixture.h"
#include "engine/resource/ScopedObjectVersionReader.h"
#include "engine/resource/ScopedSourceReaderFactory.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/split/ExactSourceIdentity.h"
#include "indexing/index/IndexHintFilter.h"
#include "command/task/WorkerLocalCopyInput.h"
#include "lance/LanceDatasetTestFixture.h"

#include "pangrova/protocol/v2/connector.pb.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::jni::test {
namespace {

using executor::TaskExecutorConfig;

TEST(ParseTaskConfigTest, ArtifactStorageIsBoundToExactGenerationCatalogAndTenant) {
  using namespace pangrova::protocol::v2;
  google::protobuf::RepeatedPtrField<ObjectStoreExecutionBinding> bindings;
  auto* binding = bindings.Add();
  binding->mutable_catalog()->set_catalog_name("lake");
  binding->mutable_catalog()->set_catalog_revision(2);
  binding->mutable_catalog()->set_catalog_incarnation_id("deployment");
  binding->mutable_catalog()->set_connector_provider("lance");
  binding->mutable_catalog()->mutable_configuration_fingerprint()->set_algorithm(Checksum::ALGORITHM_SHA256);
  binding->mutable_catalog()->mutable_configuration_fingerprint()->set_digest(std::string(32, 'h'));
  binding->set_tenant_id("tenant");
  binding->set_warehouse_uri("s3://bucket/warehouse");
  ArtifactStorageAuthority authority;
  *authority.mutable_catalog() = binding->catalog();
  authority.set_root_uri("s3://bucket/warehouse/generation");
  authority.set_require_s3_version(true);
  const auto resolve = [&](const std::string& uri, bool root = false) {
    return pangrova::resource::resolveArtifactStorage(bindings, authority, "tenant", uri, root);
  };
  EXPECT_EQ(resolve("s3://bucket/warehouse/generation/object"), binding->SerializeAsString());
  EXPECT_EQ(resolve(authority.root_uri(), true), binding->SerializeAsString());
  EXPECT_THROW(resolve(authority.root_uri()), std::invalid_argument);
  EXPECT_THROW(resolve("s3://bucket/warehouse/generation-other/object"), std::invalid_argument);
  EXPECT_THROW(resolve("s3://bucket/warehouse/generation/../other"), std::invalid_argument);
  EXPECT_THROW(pangrova::resource::resolveArtifactStorage(bindings, authority,
      "other-tenant", "s3://bucket/warehouse/generation/object", false), std::invalid_argument);
  authority.mutable_catalog()->set_catalog_revision(3);
  EXPECT_THROW(resolve("s3://bucket/warehouse/generation/object"), std::invalid_argument);
  authority.mutable_catalog()->set_catalog_revision(2);
  authority.set_require_s3_version(false);
  EXPECT_THROW(resolve("s3://bucket/warehouse/generation/object"), std::invalid_argument);
}

TEST(ParseTaskConfigTest, EmptyDataFailsClosed) {
  EXPECT_THROW(parseTaskConfig({}), std::runtime_error);
}

TEST(ParseTaskConfigTest, GarbageDataThrowsRuntimeError) {
  EXPECT_THROW(
      parseTaskConfig(std::vector<uint8_t>{0xFF, 0xFE, 0xFD}),
      std::runtime_error);
}

namespace proto = pangrova::protocol::v2;

void collectDescriptorFiles(
    const google::protobuf::FileDescriptor* descriptor,
    std::map<std::string, const google::protobuf::FileDescriptor*>& files) {
  if (!files.emplace(descriptor->name(), descriptor).second) {
    return;
  }
  for (int i = 0; i < descriptor->dependency_count(); ++i) {
    collectDescriptorFiles(descriptor->dependency(i), files);
  }
}

void clearDerivedFields(google::protobuf::DescriptorProto* message) {
  for (auto& field : *message->mutable_field()) {
    field.clear_json_name();
  }
  for (auto& extension : *message->mutable_extension()) {
    extension.clear_json_name();
  }
  for (auto& nested : *message->mutable_nested_type()) {
    clearDerivedFields(&nested);
  }
}

std::string descriptorHash() {
  std::map<std::string, const google::protobuf::FileDescriptor*> files;
  collectDescriptorFiles(proto::RuntimeCommand::descriptor()->file(), files);
  google::protobuf::FileDescriptorSet set;
  for (const auto& [name, descriptor] : files) {
    (void)name;
    auto* output = set.add_file();
    descriptor->CopyTo(output);
    for (auto& message : *output->mutable_message_type()) {
      clearDerivedFields(&message);
    }
    for (auto& extension : *output->mutable_extension()) {
      extension.clear_json_name();
    }
  }
  const auto bytes = set.SerializeAsString();
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  EXPECT_EQ(EVP_Digest(
      bytes.data(), bytes.size(), digest.data(), &size,
      EVP_sha256(), nullptr), 1);
  return std::string(reinterpret_cast<const char*>(digest.data()), size);
}

std::string sha256(const std::string& bytes) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  EXPECT_EQ(EVP_Digest(
      bytes.data(), bytes.size(), digest.data(), &size,
      EVP_sha256(), nullptr), 1);
  return std::string(reinterpret_cast<const char*>(digest.data()), size);
}

void appendLengthPrefixed(std::string& output, const std::string& value) {
  const auto size = static_cast<uint32_t>(value.size());
  output.push_back(static_cast<char>((size >> 24) & 0xffU));
  output.push_back(static_cast<char>((size >> 16) & 0xffU));
  output.push_back(static_cast<char>((size >> 8) & 0xffU));
  output.push_back(static_cast<char>(size & 0xffU));
  output.append(value);
}

std::string toHex(const std::string& bytes) {
  constexpr char kHex[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (unsigned char byte : bytes) {
    result.push_back(kHex[byte >> 4]);
    result.push_back(kHex[byte & 0x0F]);
  }
  return result;
}

template <typename Artifact>
void signDependencySet(Artifact* artifact) {
  std::string canonical;
  for (const auto& dependency : artifact->dependencies()) {
    appendLengthPrefixed(canonical, dependency.kind());
    appendLengthPrefixed(canonical, dependency.id());
    appendLengthPrefixed(canonical, dependency.version());
  }
  artifact->mutable_dependency_set_checksum()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  artifact->mutable_dependency_set_checksum()->set_digest(sha256(canonical));
}

template <typename Artifact>
void addArtifactProvenance(
    Artifact* artifact,
    proto::ArtifactExecutionKind execution_kind =
        proto::ARTIFACT_EXECUTION_KIND_BUILD) {
  artifact->set_execution_kind(execution_kind);
  artifact->set_empty_partition_policy(
      proto::ARTIFACT_EMPTY_PARTITION_POLICY_FORBID);
  auto* dependency = artifact->add_dependencies();
  dependency->set_kind("SOURCE_SNAPSHOT");
  dependency->set_id("catalog.schema.items");
  dependency->set_version("123");
  signDependencySet(artifact);
}

std::vector<uint8_t> serializeRaw(const google::protobuf::MessageLite& message) {
  std::vector<uint8_t> bytes(message.ByteSizeLong());
  EXPECT_TRUE(message.SerializeToArray(
      bytes.data(), static_cast<int>(bytes.size())));
  return bytes;
}

proto::TaskRequest validRequest() {
  proto::TaskRequest request;
  auto* protocol = request.mutable_protocol();
  protocol->set_major(2);
  protocol->set_minor(0);
  protocol->set_descriptor_set_sha256(descriptorHash());
  protocol->set_rollout_epoch("ai-native-function-resource-r3");
  auto* attempt = request.mutable_attempt();
  attempt->set_query_or_job_id("query-7");
  attempt->set_stage_id(3);
  attempt->set_partition_id(5);
  attempt->set_plan_epoch(11);
  attempt->set_attempt_id(2);
  attempt->set_fencing_token((uint64_t{11} << 32) + 3);
  attempt->set_task_id("task-42");
  attempt->set_control_epoch(9);
  auto* owner = attempt->mutable_execution_owner();
  owner->set_owner_id("coordinator-a");
  owner->set_owner_incarnation("process-a");
  owner->set_fencing_token(17);
  request.set_task_kind(proto::TASK_KIND_READ);
  request.mutable_security()->set_tenant_id("tenant-a");
  request.mutable_security()->set_principal("alice");
  request.set_substrait_plan("plan-bytes");
  request.mutable_substrait_plan_checksum()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  request.mutable_substrait_plan_checksum()->set_digest(
      sha256(request.substrait_plan()));
  request.set_deadline_epoch_ms(4102444800000ULL);
  request.mutable_resource_grant()->set_grant_id("test-task-grant");
  request.mutable_resource_grant()->set_cpu_slots(2);
  request.mutable_resource_grant()->set_native_memory_bytes(1024 * 1024);
  return request;
}

TEST(ParseTaskConfigTest, GeneratedWitnessReadRequiresExactOriginalMarkerAndLocalObjects) {
  pangrova::test::TestTempDirectory directory;
  const auto base = std::filesystem::canonical(directory.path());
  const std::string artifactId = "generated-values-" + std::string(64, '1');
  const std::string generation(64, '2');
  const auto tenant = "tenant-a";
  const auto root = base / "v2" / "tenants" / toHex(sha256(tenant)).substr(0, 32) /
      "artifacts" / artifactId / ("generation-" + generation);
  std::filesystem::create_directories(root);
  const auto valuesPath = root / "temporary-values";
  const auto locatorPath = root / "temporary-locators";
  std::array<float, 2> values{1.0f, 2.0f};
  std::array<uint8_t, 1> validity{1};
  artifact::GeneratedValueInputWitness witness{};
  witness.present = 1;
  const auto inputDigest = sha256("alpha");
  std::copy(inputDigest.begin(), inputDigest.end(), witness.sha256.begin());
  std::array<artifact::GeneratedValueInputWitness, 1> witnesses{witness};
  artifact::GeneratedValueSegment::writeWithInputWitnesses(valuesPath.string(), values, validity, 1, 2, witnesses);
  std::array<uint64_t, 1> positions{7};
  artifact::RowLocatorSidecar::writePhysicalRowPositions(locatorPath.string(), positions);
  proto::RelationDetailEnvelope envelope;
  envelope.set_schema_version(1);
  auto* read = envelope.mutable_generated_input_witness_read();
  read->set_plan_node_id("generated-witness");
  read->set_row_count(1);
  *read->mutable_output_schema() = artifact::generatedInputWitnessReadSchema();
  auto* original = read->mutable_artifact();
  original->set_artifact_id(artifactId);
  original->set_artifact_type("GENERATED_COLUMN_VALUES");
  original->set_generation(generation);
  original->set_source_id("source-table");
  original->set_source_snapshot("snapshot");
  original->set_read_epoch(std::string(64, '0'));
  original->mutable_manifest_checksum()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  original->mutable_manifest_checksum()->set_digest(std::string(32, '\0'));
  *original->mutable_format() = capability::generatedValuesArtifactFormat();
  *original->mutable_row_locator() = capability::physicalRowLocatorContract();
  auto* dim = original->add_properties();
  dim->set_name("vector_dimension");
  dim->mutable_value()->set_int64_value(2);
  auto addObject = [&](const std::filesystem::path& path, std::string role, uint32_t ordinal) {
    std::ifstream input(path, std::ios::binary);
    std::string content((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
    input.close();
    const auto digest = sha256(content);
    const auto finalPath = root / (role + "-" + toHex(digest) + ".bin");
    std::filesystem::rename(path, finalPath);
    auto* object = original->add_split_objects();
    object->set_object_id(role);
    object->set_scope(proto::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT);
    object->set_source_object_id("physical-source");
    object->set_object_role(role);
    object->set_ordinal(ordinal);
    object->set_row_count(1);
    object->set_size_bytes(content.size());
    object->set_opaque_uri(finalPath.string());
    object->mutable_checksum()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
    object->mutable_checksum()->set_digest(digest);
    read->set_object_read_bytes(read->object_read_bytes() + content.size());
  };
  addObject(valuesPath, "GENERATED_VALUES", 0);
  addObject(locatorPath, "ROW_LOCATORS", 1);
  const auto bindingDigest = sha256(original->SerializeAsString());
  original->mutable_binding_checksum()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  original->mutable_binding_checksum()->set_digest(bindingDigest);
  EXPECT_NO_THROW(artifact::requireGeneratedInputWitnessRead(*read, root.string(), tenant));

  substrait::Plan plan;
  plan.mutable_version()->set_producer("Pangrova/0.1.0");
  plan.mutable_version()->set_minor_number(51);
  auto* planRoot = plan.add_relations()->mutable_root();
  for (const auto& name : read->output_schema().names()) planRoot->add_names(name);
  planRoot->mutable_input()->mutable_extension_leaf()->mutable_detail()->PackFrom(envelope);

  auto task = validRequest();
  task.mutable_attempt()->set_stage_id(0);
  task.mutable_attempt()->set_partition_id(0);
  auto* worker = task.mutable_attempt()->mutable_worker_execution_identity();
  worker->set_admission_domain_id("00000000-0000-0000-0000-000000000001");
  worker->set_incarnation_id("00000000-0000-0000-0000-000000000002");
  task.mutable_execution_options()->set_direct_result_output(true);
  task.set_substrait_plan(plan.SerializeAsString());
  task.mutable_substrait_plan_checksum()->set_digest(sha256(task.substrait_plan()));
  task.mutable_resource_grant()->set_shuffle_buffer_bytes(1024 * 1024);
  task.mutable_resource_grant()->set_fill_keys(1);
  task.mutable_resource_grant()->set_object_store_read_bytes(read->object_read_bytes());
  auto identity = creationIdentity(task);
  const auto taskDigest = identity.admission_seal().canonical_request_checksum().digest();
  EXPECT_THROW(taskConfigFromRequest(task, taskDigest), std::exception);
  auto* marker = task.mutable_worker_local_generated_input_witness_read();
  marker->set_task_sha256(taskDigest);
  marker->set_detail_sha256(sha256(read->SerializeAsString()));
  marker->set_original_generation_root(root.string());
  marker->set_object_read_bytes(read->object_read_bytes());
  marker->set_row_count(1);
  EXPECT_EQ(creationIdentity(task).SerializeAsString(), identity.SerializeAsString());
  EXPECT_EQ(taskConfigFromRequest(task, taskDigest).generated_input_witness_root, root.string());
  EXPECT_THROW(taskConfigFromRequest(task, std::string(32, 'x')), std::exception);
  auto substituted = task;
  substituted.mutable_worker_local_generated_input_witness_read()->set_original_generation_root(base.string());
  EXPECT_THROW(taskConfigFromRequest(substituted, taskDigest), std::exception);
  auto over = task;
  over.mutable_resource_grant()->set_object_store_read_bytes(read->object_read_bytes() + 1);
  EXPECT_THROW(taskConfigFromRequest(over, taskDigest), std::exception);
  // Remote private read still uses the same direct leaf and current held marker.
  // This metadata fixture exercises parser admission, not real provider access.
  auto remote = task;
  remote.clear_worker_local_generated_input_witness_read();
  auto remoteEnvelope = envelope;
  auto* remoteRead = remoteEnvelope.mutable_generated_input_witness_read();
  auto* remoteArtifact = remoteRead->mutable_artifact();
  auto* authority = remoteArtifact->mutable_original_generated_values_storage();
  const std::string remoteWarehouse = "s3://bucket/generated";
  const std::string remoteRoot = remoteWarehouse + "/v2/tenants/" + toHex(sha256(tenant)).substr(0, 32) +
      "/artifacts/" + artifactId + "/generation-" + generation;
  authority->set_root_uri(remoteRoot);
  authority->set_require_s3_version(true);
  authority->set_exact_revision_scope_sha256(std::string(32, 's'));
  auto* catalog = authority->mutable_catalog();
  catalog->set_catalog_name("generated");
  catalog->set_connector_provider("lance");
  catalog->set_catalog_incarnation_id("fixture");
  catalog->set_catalog_revision(1);
  catalog->mutable_configuration_fingerprint()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(std::string(32, 'f'));
  for (auto& object : *remoteArtifact->mutable_split_objects()) {
    const auto uri = remoteRoot + "/attempt-" + std::string(64, '4') + "/" +
        object.object_role() + "-" + toHex(object.checksum().digest()) + ".bin";
    object.set_opaque_uri(uri);
    object.set_s3_version_id("retained");
    auto* receipt = object.mutable_exact_revision();
    receipt->set_provider(proto::ExactObjectRevisionRef::PROVIDER_S3);
    receipt->set_scope_sha256(authority->exact_revision_scope_sha256());
    receipt->set_object_key(uri.substr(std::string("s3://bucket/").size()));
    receipt->set_version_id("retained");
    receipt->set_size_bytes(object.size_bytes());
  }
  remoteArtifact->clear_binding_checksum();
  const auto remoteBindingDigest = sha256(remoteArtifact->SerializeAsString());
  remoteArtifact->mutable_binding_checksum()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  remoteArtifact->mutable_binding_checksum()->set_digest(remoteBindingDigest);
  EXPECT_NO_THROW(artifact::requireGeneratedInputWitnessRead(*remoteRead, remoteRoot, tenant));
  auto remotePlan = plan;
  remotePlan.mutable_relations(0)->mutable_root()->mutable_input()->mutable_extension_leaf()
      ->mutable_detail()->PackFrom(remoteEnvelope);
  remote.set_substrait_plan(remotePlan.SerializeAsString());
  remote.mutable_substrait_plan_checksum()->set_digest(sha256(remote.substrait_plan()));
  auto remoteIdentity = creationIdentity(remote);
  auto remoteDigest = remoteIdentity.admission_seal().canonical_request_checksum().digest();
  EXPECT_THROW(taskConfigFromRequest(remote, remoteDigest), std::exception);
  auto* remoteMarker = remote.mutable_worker_local_generated_input_witness_read();
  remoteMarker->set_task_sha256(remoteDigest);
  remoteMarker->set_detail_sha256(sha256(remoteRead->SerializeAsString()));
  remoteMarker->set_original_generation_root(remoteRoot);
  remoteMarker->set_original_remote_scope_sha256(authority->exact_revision_scope_sha256());
  remoteMarker->set_object_read_bytes(remoteRead->object_read_bytes());
  remoteMarker->set_row_count(1);
  auto* storage = remote.add_worker_local_storage_bindings();
  *storage->mutable_catalog() = *catalog;
  storage->set_tenant_id(tenant);
  storage->set_warehouse_uri(remoteWarehouse);
  storage->mutable_s3()->set_endpoint("https://object.example.com");
  storage->mutable_s3()->set_region("us-east-1");
  storage->mutable_s3()->set_tls_enabled(true);
  storage->mutable_s3()->set_access_key("fixture-only");
  storage->mutable_s3()->set_secret_key("fixture-only");
  EXPECT_EQ(taskConfigFromRequest(remote, remoteDigest).generated_input_witness_root, remoteRoot);
  EXPECT_EQ(taskConfigFromRequest(remote, remoteDigest).generated_input_witness_storage, storage->SerializeAsString());
  auto wrongRemote = remote;
  wrongRemote.mutable_worker_local_generated_input_witness_read()->clear_original_remote_scope_sha256();
  EXPECT_THROW(taskConfigFromRequest(wrongRemote, remoteDigest), std::exception);
  wrongRemote = remote;
  wrongRemote.mutable_worker_local_storage_bindings(0)->mutable_qualified_generated_value_output();
  EXPECT_THROW(taskConfigFromRequest(wrongRemote, remoteDigest), std::exception);
  auto invalidRead = *remoteRead;
  invalidRead.mutable_artifact()->mutable_split_objects(0)->clear_exact_revision();
  invalidRead.mutable_artifact()->clear_binding_checksum();
  const auto invalidDigest = sha256(invalidRead.artifact().SerializeAsString());
  invalidRead.mutable_artifact()->mutable_binding_checksum()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  invalidRead.mutable_artifact()->mutable_binding_checksum()->set_digest(invalidDigest);
  EXPECT_THROW(artifact::requireGeneratedInputWitnessRead(invalidRead, remoteRoot, tenant), std::exception);
  const auto oldPath = std::filesystem::path(original->split_objects(0).opaque_uri());
  const auto moved = oldPath.parent_path() / "displaced";
  std::filesystem::rename(oldPath, moved);
  std::filesystem::create_symlink(moved, oldPath);
  EXPECT_THROW(taskConfigFromRequest(task, taskDigest), std::exception);
}

TEST(ParseTaskConfigTest, CopyStagingDigestCannotBypassWorkerStaging) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_WRITE);
  auto* checksum = request.mutable_copy_source_staging_command_sha256();
  checksum->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  checksum->set_digest(std::string(32, '\x5a'));
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  EXPECT_THROW(taskConfigFromRequest(request), std::runtime_error);
}

TEST(ParseTaskConfigTest, DirectResultRequiresPositiveExactSerializedBufferGrant) {
  auto request = validRequest();
  request.mutable_execution_options()->set_direct_result_output(true);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request.mutable_resource_grant()->set_shuffle_buffer_bytes(1'048'576);
  const auto config = parseTaskConfig(serializeRaw(request));
  EXPECT_TRUE(config.is_result_task);
  EXPECT_EQ(config.resource_limit.max_shuffle_buffer_bytes, 1'048'576);
  request.mutable_execution_options()->set_direct_result_output(false);
  request.mutable_resource_grant()->set_shuffle_buffer_bytes(0);
  EXPECT_FALSE(parseTaskConfig(serializeRaw(request)).is_result_task);
}

TEST(ParseTaskConfigTest, OssTensorWholeTaskPreflightRejectsOrphanMarkerAndMixedRoster) {
  auto request = validRequest();
  request.mutable_execution_options()->set_direct_result_output(true);
  request.mutable_resource_grant()->set_shuffle_buffer_bytes(1024);
  const auto empty = taskConfigFromRequest(request);
  EXPECT_TRUE(empty.is_result_task);
  EXPECT_TRUE(empty.splits.empty());
  auto* admission = request.mutable_lance_oss_tensor_snapshot();
  admission->set_dataset_manifest_sha256(std::string(32, 'm'));
  admission->set_tensor_acceptance_sha256(std::string(32, 'a'));
  admission->set_selected_split_roster_sha256(std::string(32, 'r'));
  admission->set_read_lease_id(request.attempt().query_or_job_id());
  admission->set_dataset_pin_owner("original-owner");
  admission->set_source_id("lake.db.table");
  request.mutable_resource_grant()->set_object_store_read_bytes(9);
  const std::string digest(32, 'd');
  auto* local = request.add_worker_local_storage_bindings()->mutable_qualified_lance_oss_selected_read();
  local->set_tensor_acceptance_sha256(admission->tensor_acceptance_sha256());
  local->set_task_sha256(digest);
  EXPECT_THROW(taskConfigFromRequest(request, digest), std::runtime_error); // no fake selected split
  auto* split = request.add_splits();
  split->set_split_id("ordinary");
  split->set_source_id(admission->source_id());
  EXPECT_THROW(taskConfigFromRequest(request, digest), std::runtime_error); // ordinary first split
  split->set_split_id("selected");
  auto* detail = split->mutable_file_detail();
  detail->set_file_format(proto::FILE_FORMAT_LANCE);
  auto* partition = detail->mutable_scan_partition();
  partition->set_partition_id(7);
  partition->mutable_accepted_snapshot()->set_dataset_uri("oss://bucket/table");
  auto* revision = partition->mutable_exact_read_receipts()->mutable_manifest()->mutable_revision();
  revision->set_provider(proto::ExactObjectRevisionRef::PROVIDER_OSS);
  revision->set_size_bytes(9);
  // Even the same selected source and valid summed bytes cannot borrow another roster digest.
  try {
    (void)taskConfigFromRequest(request, digest);
    FAIL() << "Stale original roster digest was accepted";
  } catch (const std::runtime_error& failure) {
    EXPECT_NE(std::string(failure.what()).find("split roster digest"), std::string::npos);
  }
  revision->set_size_bytes(10);
  EXPECT_THROW(taskConfigFromRequest(request, digest), std::runtime_error); // aggregate cap
  request.clear_lance_oss_tensor_snapshot();
  request.clear_splits();
  EXPECT_THROW(taskConfigFromRequest(request, digest), std::runtime_error); // unused marker
}

TEST(ParseTaskConfigTest, AcceptsOnlyBoundedSortedBuildKeyOrdinalsForLeafShuffle) {
  auto request = validRequest();
  request.mutable_resource_grant()->set_shuffle_buffer_bytes(16ULL * 1024 * 1024);
  auto* shuffle = request.mutable_execution_options()->mutable_shuffle();
  shuffle->set_serde(proto::BATCH_SERDE_ARROW_BATCH);
  shuffle->set_compression_codec("none");
  shuffle->set_batch_size(1024);
  shuffle->set_persistence_mode(proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_ONLY);
  shuffle->set_partition_count(2);
  request.add_build_key_ordinals(0);
  request.add_build_key_ordinals(3);

  EXPECT_EQ(parseTaskConfig(serializeRaw(request)).build_key_ordinals,
            (std::vector<uint32_t>{0, 3}));

  for (const auto& rejected : std::vector<std::vector<uint32_t>>{
           {0, 0}, {1, 0}, {0, 1, 2, 3, 4}, {0, std::numeric_limits<uint32_t>::max()}}) {
    auto malformed = request;
    malformed.mutable_build_key_ordinals()->Assign(rejected.begin(), rejected.end());
    EXPECT_THROW(parseTaskConfig(serializeRaw(malformed)), std::invalid_argument);
  }

  request.mutable_execution_options()->set_direct_result_output(true);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
}

proto::TaskRequest remoteShuffleRequest() {
  auto request = validRequest();
  request.mutable_resource_grant()->set_grant_id("remote-shuffle-grant");
  request.mutable_resource_grant()->set_native_memory_bytes(64ULL * 1024 * 1024);
  request.mutable_resource_grant()->set_shuffle_buffer_bytes(16ULL * 1024 * 1024);
  auto* shuffle = request.mutable_execution_options()->mutable_shuffle();
  shuffle->set_serde(proto::BATCH_SERDE_ARROW_BATCH);
  shuffle->set_compression_codec("none");
  shuffle->set_batch_size(1024);
  shuffle->set_persistence_mode(
      proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_REMOTE);
  shuffle->set_partition_count(8);
  auto* binding = shuffle->mutable_execution_binding();
  binding->set_shuffle_id("shuffle-1");
  binding->set_plan_epoch(request.attempt().plan_epoch());
  *binding->mutable_execution_owner() = request.attempt().execution_owner();
  auto* endpoint = binding->add_endpoints();
  endpoint->set_host("shuffle-a.internal");
  endpoint->set_port(9400);
  endpoint->set_partition_start(0);
  endpoint->set_partition_end(8);
  binding->mutable_write_capability()->set_token("signed-write-token");
  binding->mutable_write_capability()->set_expires_at_epoch_ms(
      4102444800000ULL);
  return request;
}

proto::DataSplit* addFileSplit(
    proto::TaskRequest& request,
    proto::FileFormat format = proto::FILE_FORMAT_PARQUET) {
  auto* split = request.add_splits();
  split->set_split_id("split-1");
  split->set_connector_id("iceberg");
  split->set_source_id("catalog.schema.items");
  split->set_source_snapshot("123");
  split->set_data_object_id("object-1");
  split->set_opaque_location("/data/part-0.parquet");
  split->set_start_offset(100);
  split->set_length(5000);
  proto::FileSplitDetail detail;
  detail.set_file_format(format);
  if (format == proto::FILE_FORMAT_LANCE) {
    split->set_connector_id("lance");
    split->set_start_offset(0);
    split->set_length(0);
    auto* catalog = split->mutable_catalog();
    catalog->set_catalog_name("lakehouse");
    catalog->set_connector_provider("lance");
    catalog->set_catalog_incarnation_id("catalog-incarnation-1");
    catalog->set_catalog_revision(7);
    catalog->mutable_configuration_fingerprint()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
    catalog->mutable_configuration_fingerprint()->set_digest(std::string(32, 'c'));
    auto* partition = detail.mutable_scan_partition();
    partition->set_partition_id(42);
    partition->set_physical_rows(100);
    partition->mutable_manifest_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
    partition->mutable_manifest_sha256()->set_digest(std::string(32, 'm'));
    partition->mutable_physical_schema_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
    partition->mutable_physical_schema_sha256()->set_digest(std::string(32, 's'));
    auto* storage = request.add_worker_local_storage_bindings();
    *storage->mutable_catalog() = *catalog;
    storage->set_tenant_id(request.security().tenant_id());
    storage->set_warehouse_uri("/data");
  }
  *split->mutable_file_detail() = detail;
  return split;
}

proto::OperatorBinding* addExactBinding(
    proto::TaskRequest& request,
    const std::string& plan_node_id = "topk-1",
    uint64_t candidate_limit = 25) {
  auto* binding = request.add_operator_bindings();
  binding->set_plan_node_id(plan_node_id);
  *binding->mutable_capability() =
      pangrova::capability::exactTopKRetrievalDescriptor().ref();
  auto* policy = binding->mutable_execution_policy();
  policy->set_coverage_policy(proto::COVERAGE_POLICY_REQUIRE_COMPLETE);
  policy->set_fallback_policy(proto::FALLBACK_POLICY_FORBID);
  policy->set_retry_class(proto::RETRY_CLASS_IDEMPOTENT);
  policy->set_deadline_epoch_ms(request.deadline_epoch_ms());
  auto* approximation = policy->mutable_approximation();
  approximation->set_profile_id("exact");
  approximation->set_candidate_limit(candidate_limit);
  approximation->set_exact_rescore_limit(candidate_limit);
  approximation->set_required_recall_at_k(1.0);
  approximation->set_recall_k(static_cast<uint32_t>(candidate_limit));
  binding->mutable_resources()->set_candidate_rows(candidate_limit);
  auto* grant = request.mutable_resource_grant();
  grant->set_grant_id("grant-1");
  grant->set_native_memory_bytes(1024 * 1024);
  grant->set_candidate_rows(candidate_limit);
  grant->set_candidate_bytes(1024 * 1024);
  return binding;
}

proto::OperatorBinding* addAiBinding(proto::TaskRequest& request) {
  auto* binding = request.add_operator_bindings();
  binding->set_plan_node_id("ai-invoke-1");
  *binding->mutable_capability() =
      pangrova::capability::aiTextGenerationDescriptor().ref();
  binding->mutable_capability()->clear_implementation_build_id();
  auto* model = binding->mutable_model()->mutable_model();
  model->set_id("catalog.llm");
  model->set_version("2026-09-12");
  model->set_signature_sha256(std::string(32, 'm'));
  auto* request_limits = binding->mutable_model()->mutable_request_limits();
  request_limits->set_max_input_tokens(1000);
  request_limits->set_max_output_tokens(500);
  request_limits->set_max_request_bytes(1000);
  request_limits->set_max_response_bytes(500);
  auto* output = binding->mutable_model()->mutable_output_type();
  output->set_canonical_sql("VARCHAR");
  output->mutable_substrait_type()->mutable_string()->set_nullability(
      substrait::Type_Nullability_NULLABILITY_NULLABLE);
  auto* policy = binding->mutable_execution_policy();
  policy->set_coverage_policy(proto::COVERAGE_POLICY_REQUIRE_COMPLETE);
  policy->set_fallback_policy(proto::FALLBACK_POLICY_FORBID);
  policy->set_retry_class(proto::RETRY_CLASS_PROVIDER_IDEMPOTENCY_KEY);
  policy->set_idempotency_key("query:stage:partition:ai-invoke-1");
  policy->set_deadline_epoch_ms(request.deadline_epoch_ms());
  auto* resources = binding->mutable_resources();
  resources->set_provider_concurrency(2);
  resources->set_provider_items(64);
  resources->set_provider_attempts(70);
  resources->set_provider_request_bytes(64'000);
  resources->set_provider_response_bytes(32'000);
  auto* grant = request.mutable_resource_grant();
  grant->set_grant_id("grant-ai-1");
  grant->set_cpu_slots(2);
  grant->set_native_memory_bytes(1024 * 1024);
  grant->set_provider_concurrency(2);
  grant->set_provider_items(64);
  grant->set_provider_attempts(70);
  grant->set_provider_request_bytes(64'000);
  grant->set_provider_response_bytes(32'000);
  return binding;
}

void addConnectorWriteBinding(proto::WriteTaskOptions* write) {
  auto* connector = write->mutable_output_binding()->mutable_connector();
  auto* catalog = connector->mutable_catalog();
  catalog->set_catalog_name("lakehouse");
  catalog->set_connector_provider("iceberg");
  catalog->set_catalog_incarnation_id("catalog-incarnation-1");
  catalog->set_catalog_revision(7);
  catalog->mutable_configuration_fingerprint()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(
      std::string(32, '\x2a'));
  auto* handle = connector->mutable_output_handle();
  handle->set_type_url("type.pangrova.io/iceberg.OutputTableHandle");
  handle->set_codec_version(1);
  handle->set_payload("connector-owned-output-handle");
  handle->mutable_payload_checksum()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  handle->mutable_payload_checksum()->set_digest(sha256(handle->payload()));
}

void addLanceCatalogFence(proto::TaskRequest& request) {
  auto* write = request.mutable_execution_options()->mutable_write();
  auto lance = write->output_binding().lance();
  addConnectorWriteBinding(write);
  auto connector = write->output_binding().connector();
  *lance.mutable_catalog() = connector.catalog();
  *lance.mutable_output_handle() = connector.output_handle();
  lance.add_write_column_names("id");
  lance.mutable_output_handle()->add_write_column_names("id");
  lance.set_allocation_staging_prefix("_pangrova/write-staging/write-intent-123");
  lance.set_transaction_staging_prefix(lance.allocation_staging_prefix() +
      "/attempt-" + toHex(sha256(request.attempt().SerializeAsString())));
  *write->mutable_output_binding()->mutable_lance() = lance;
  auto* storage = request.add_worker_local_storage_bindings();
  *storage->mutable_catalog() = lance.catalog();
  storage->set_tenant_id(request.security().tenant_id());
  storage->set_warehouse_uri("s3://warehouse");
  auto* s3 = storage->mutable_s3();
  s3->set_endpoint("https://storage.example.invalid");
  s3->set_region("test-region");
  s3->set_tls_enabled(true);
  s3->set_path_style_access(true);
  s3->set_access_key("fixture-access");
  s3->set_secret_key("fixture-secret");
}

void setEmbeddingOutputType(proto::OperatorBinding* binding,
                            uint32_t dimension) {
  auto* output = binding->mutable_model()->mutable_output_type();
  output->Clear();
  output->set_canonical_sql("VECTOR(" + std::to_string(dimension) + ")");
  auto* list = output->mutable_substrait_type()->mutable_list();
  list->set_nullability(
      substrait::Type_Nullability_NULLABILITY_NULLABLE);
  list->mutable_type()->mutable_fp32()->set_nullability(
      substrait::Type_Nullability_NULLABILITY_REQUIRED);
  auto* dimension_constraint = output->add_constraints();
  dimension_constraint->set_name("dimension");
  dimension_constraint->set_integer_value(dimension);
  auto* element_constraint = output->add_constraints();
  element_constraint->set_name("element_type");
  element_constraint->set_string_value("FLOAT32");
}

void signArtifact(proto::ArtifactBinding* artifact) {
  artifact->clear_binding_checksum();
  const auto digest = sha256(artifact->SerializeAsString());
  artifact->mutable_binding_checksum()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  artifact->mutable_binding_checksum()->set_digest(
      digest);
}

void addArtifactObject(
    proto::ArtifactBinding* artifact,
    const std::string& role,
    uint32_t ordinal) {
  auto* object = artifact->add_split_objects();
  object->set_object_id("index-1:object-1:" + std::to_string(ordinal));
  object->set_opaque_uri(
      "s3://bucket/index-1/7/object-1/" + std::to_string(ordinal));
  object->set_size_bytes(4096);
  object->mutable_checksum()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  object->mutable_checksum()->set_digest(std::string(32, '\0'));
  object->set_object_role(role);
  object->set_source_object_id("object-1");
  object->set_row_count(10);
  object->set_ordinal(ordinal);
  object->set_scope(proto::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT);
}

void addValidArtifact(proto::OperatorBinding* binding) {
  auto* artifact = binding->add_artifacts();
  artifact->set_artifact_id("index-1");
  artifact->set_artifact_type("VECTOR_INDEX");
  artifact->set_generation("7");
  artifact->set_source_id("catalog.schema.items");
  artifact->set_source_snapshot("123");
  artifact->set_source_data_timestamp_ms(4102444700000ULL);
  artifact->set_artifact_created_at_epoch_ms(4102444750000ULL);
  artifact->set_manifest_uri("s3://bucket/index-1/7/manifest.pb");
  artifact->mutable_manifest_checksum()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  artifact->mutable_manifest_checksum()->set_digest(std::string(32, '\0'));
  *artifact->mutable_format() = pangrova::capability::diskAnnArtifactFormat();
  *artifact->mutable_row_locator() =
      pangrova::capability::physicalRowLocatorContract();
  addArtifactProvenance(artifact);
  addArtifactObject(artifact, "DISKANN_GRAPH", 0);
  addArtifactObject(artifact, "RAW_VECTORS", 1);
  addArtifactObject(artifact, "ROW_LOCATORS", 2);
  signArtifact(artifact);
}

const std::string kIndexAdmissionDigest(32, 'a');

void addNativeIndexRoute(proto::TaskRequest& request,
    proto::ArtifactStorageAuthority& authority, const std::string& root) {
  authority.set_root_uri(root);
  authority.set_require_s3_version(true);
  authority.set_exact_revision_scope_sha256(std::string(32, 'b'));
  auto* catalog = authority.mutable_catalog();
  catalog->set_catalog_name("artifact-catalog");
  catalog->set_connector_provider("iceberg");
  catalog->set_catalog_incarnation_id("artifact-catalog-original");
  catalog->set_catalog_revision(1);
  auto* fingerprint = catalog->mutable_configuration_fingerprint();
  fingerprint->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  fingerprint->set_digest(std::string(32, 'c'));
  auto* local = request.add_worker_local_storage_bindings();
  *local->mutable_catalog() = *catalog;
  local->set_tenant_id(request.security().tenant_id());
  local->set_warehouse_uri("s3://bucket/index-1");
  local->mutable_s3()->set_endpoint("https://object.example.com");
  local->mutable_s3()->set_region("us-east-1");
  local->mutable_s3()->set_tls_enabled(true);
  local->mutable_s3()->set_access_key("fixture-only");
  local->mutable_s3()->set_secret_key("fixture-only");
}

void addVersionedIndexWrite(proto::TaskRequest& request, proto::ArtifactWriteBinding& output) {
  auto& authority = *output.mutable_storage_authority();
  addNativeIndexRoute(request, authority, output.staging_uri());
  auto* local = request.mutable_worker_local_storage_bindings(request.worker_local_storage_bindings_size() - 1);
  auto* proof = local->mutable_qualified_native_index_output();
  proof->set_task_sha256(kIndexAdmissionDigest);
  proof->set_scope_sha256(authority.exact_revision_scope_sha256());
  proof->set_object_store_read_bytes(request.resource_grant().object_store_read_bytes());
  proof->set_object_store_write_bytes(request.resource_grant().object_store_write_bytes());
}

void addVersionedIndexRead(proto::TaskRequest& request) {
  auto* binding = request.mutable_operator_bindings(0);
  auto* artifact = binding->mutable_artifacts(0);
  auto* authority = artifact->mutable_original_index_storage();
  addNativeIndexRoute(request, *authority, "s3://bucket/index-1/7");
  for (auto& object : *artifact->mutable_split_objects()) {
    object.set_s3_version_id("fixture-original-version");
    auto* revision = object.mutable_exact_revision();
    revision->set_provider(proto::ExactObjectRevisionRef::PROVIDER_S3);
    revision->set_version_id(object.s3_version_id());
    revision->set_size_bytes(object.size_bytes());
    revision->set_scope_sha256(authority->exact_revision_scope_sha256());
    revision->set_object_key(object.opaque_uri().substr(std::string("s3://bucket/").size()));
  }
  signArtifact(artifact);
  constexpr int kReadBytes = 64 * 1024;
  binding->mutable_resources()->set_object_store_read_bytes(kReadBytes);
  request.mutable_resource_grant()->set_object_store_read_bytes(kReadBytes);
  auto* local = request.mutable_worker_local_storage_bindings(request.worker_local_storage_bindings_size() - 1);
  auto* proof = local->add_qualified_native_index_reads();
  proof->set_plan_node_id(binding->plan_node_id());
  proof->set_task_sha256(kIndexAdmissionDigest);
  proof->set_scope_sha256(authority->exact_revision_scope_sha256());
  proof->set_object_store_read_bytes(kReadBytes);
}

void addGeneratedValueProperties(
    google::protobuf::RepeatedPtrField<proto::NamedValue>* properties) {
  const auto add_string = [properties](
                              const std::string& name,
                              const std::string& value) {
    auto* property = properties->Add();
    property->set_name(name);
    property->mutable_value()->set_string_value(value);
  };
  add_string("target_column", "embedding");
  add_string("output_type", "VECTOR(2)");
  auto* dimension = properties->Add();
  dimension->set_name("vector_dimension");
  dimension->mutable_value()->set_int64_value(2);
  add_string("source_encoding", "ordered-unit-separator-v1");
  add_string("execution_mode", "EXECUTION_MODE_ASYNC");
  add_string("source_column.0", "description");
}

void addGeneratedValuesArtifact(proto::OperatorBinding* binding) {
  auto* artifact = binding->add_artifacts();
  artifact->set_artifact_id("generated-column-1");
  artifact->set_artifact_type("GENERATED_COLUMN_VALUES");
  artifact->set_generation("9");
  artifact->set_source_id("catalog.schema.items");
  artifact->set_source_snapshot("123");
  artifact->set_source_data_timestamp_ms(4102444700000ULL);
  artifact->set_artifact_created_at_epoch_ms(4102444750000ULL);
  artifact->set_manifest_uri(
      "s3://bucket/generated-column-1/9/manifest.pb");
  artifact->mutable_manifest_checksum()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  artifact->mutable_manifest_checksum()->set_digest(std::string(32, '\0'));
  *artifact->mutable_format() =
      pangrova::capability::generatedValuesArtifactFormat();
  *artifact->mutable_row_locator() =
      pangrova::capability::physicalRowLocatorContract();
  addArtifactProvenance(artifact);
  addGeneratedValueProperties(artifact->mutable_properties());
  addArtifactObject(artifact, "GENERATED_VALUES", 0);
  addArtifactObject(artifact, "ROW_LOCATORS", 1);
  signArtifact(artifact);
}

TEST(ParseTaskConfigTest, ParsesCanonicalIdentityGovernanceAndPlan) {
  auto request = validRequest();
  auto config = parseTaskConfig(serializeRaw(request));
  EXPECT_EQ(config.task_id, "task-42");
  EXPECT_EQ(config.query_id, "query-7");
  EXPECT_EQ(config.stage_id, 3);
  EXPECT_EQ(config.partition_id, 5);
  EXPECT_EQ(config.plan_epoch, 11);
  EXPECT_EQ(config.attempt_id, 2);
  EXPECT_EQ(config.fencing_token, (uint64_t{11} << 32) + 3);
  EXPECT_EQ(config.control_epoch, 9);
  EXPECT_EQ(config.owner_id, "coordinator-a");
  EXPECT_EQ(config.owner_incarnation, "process-a");
  EXPECT_EQ(config.owner_fencing_token, 17);
  EXPECT_EQ(config.tenant_id, "tenant-a");
  EXPECT_EQ(config.principal, "alice");
  EXPECT_EQ(config.deadline_epoch_ms, 4102444800000LL);
  EXPECT_EQ(
      std::string(config.substrait_plan.begin(), config.substrait_plan.end()),
      "plan-bytes");
  proto::ExecutionCallbackContext callback;
  ASSERT_TRUE(callback.ParseFromString(config.callback_context));
  EXPECT_EQ(callback.protocol().SerializeAsString(), request.protocol().SerializeAsString());
  EXPECT_EQ(callback.attempt().SerializeAsString(), request.attempt().SerializeAsString());
  EXPECT_EQ(callback.security().SerializeAsString(), request.security().SerializeAsString());
  EXPECT_EQ(callback.resource_grant().SerializeAsString(), request.resource_grant().SerializeAsString());
  EXPECT_EQ(callback.deadline_epoch_ms(), request.deadline_epoch_ms());
  EXPECT_FALSE(callback.has_trace_context());
}

TEST(ParseTaskConfigTest, RejectsCallbackAuthorityOutsideTheJavaAccountingDomain) {
  auto request = validRequest();
  request.mutable_attempt()->set_plan_epoch(uint64_t{1} << 63);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request = validRequest();
  request.mutable_attempt()->set_stage_id(-1);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request = validRequest();
  request.mutable_attempt()->set_attempt_id(uint32_t{1} << 31);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request = validRequest();
  request.mutable_attempt()->mutable_execution_owner()->set_fencing_token(uint64_t{1} << 63);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request = validRequest();
  request.mutable_security()->set_principal("   ");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request = validRequest();
  request.mutable_trace_context()->GetReflection()->MutableUnknownFields(request.mutable_trace_context())
      ->AddVarint(999, 1);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, OrdinaryReadRequiresAnExplicitCpuAndNativeGrantWithoutProviderBudget) {
  auto request = validRequest();
  const auto config = parseTaskConfig(serializeRaw(request));
  EXPECT_EQ(config.resource_limit.max_provider_items, 0);
  EXPECT_EQ(config.resource_limit.max_provider_attempts, 0);
  EXPECT_EQ(config.resource_limit.max_provider_request_bytes, 0);
  EXPECT_EQ(config.resource_limit.max_provider_response_bytes, 0);
  request.clear_resource_grant();
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  request = validRequest();
  request.mutable_resource_grant()->clear_cpu_slots();
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
}

TEST(ParseTaskConfigTest, ParsesIndexedResultVectorDimensions) {
  auto request = validRequest();
  request.mutable_execution_options()->set_direct_result_output(true);
  request.mutable_resource_grant()->set_shuffle_buffer_bytes(8 * 1024 * 1024);
  proto::OperatorBinding first;
  proto::OperatorBinding second;
  setEmbeddingOutputType(&first, 3);
  setEmbeddingOutputType(&second, 5);
  auto* first_column = request.add_result_column_types();
  first_column->set_column_index(0);
  *first_column->mutable_logical_type() = first.model().output_type();
  auto* second_column = request.add_result_column_types();
  second_column->set_column_index(2);
  *second_column->mutable_logical_type() = second.model().output_type();

  auto config = parseTaskConfig(serializeRaw(request));

  ASSERT_EQ(config.result_column_types.size(), 2U);
  EXPECT_EQ(config.result_column_types[0].column_index, 0U);
  EXPECT_EQ(config.result_column_types[0].dimension, 3U);
  EXPECT_EQ(config.result_column_types[1].column_index, 2U);
  EXPECT_EQ(config.result_column_types[1].dimension, 5U);
}

TEST(ParseTaskConfigTest, RetainsCompleteDoubleStorageVectorDeclarationWithoutWeakeningAiContract) {
  auto request = validRequest();
  request.mutable_execution_options()->set_direct_result_output(true);
  request.mutable_resource_grant()->set_shuffle_buffer_bytes(8 * 1024 * 1024);
  proto::OperatorBinding embedding;
  setEmbeddingOutputType(&embedding, 3);
  auto* column = request.add_result_column_types();
  column->set_column_index(0);
  auto* logical = column->mutable_logical_type();
  *logical = embedding.model().output_type();
  logical->set_canonical_sql("VECTOR(3,DOUBLE)");
  logical->mutable_substrait_type()->mutable_list()->mutable_type()->mutable_fp64()
      ->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
  logical->mutable_constraints(1)->set_string_value("FLOAT64");
  const auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(config.result_column_types.size(), 1U);
  EXPECT_EQ(config.result_column_types[0].dimension, 3U);
  EXPECT_EQ(config.result_column_types[0].logical_type.SerializeAsString(), logical->SerializeAsString());
  EXPECT_THROW(pangrova::capability::requireFloatVectorDimension(*logical), std::invalid_argument);
  logical->set_canonical_sql("VECTOR(3)");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
}

TEST(ParseTaskConfigTest, RejectsResultTypesWithoutDirectOutputOrUniqueIndex) {
  auto request = validRequest();
  proto::OperatorBinding embedding;
  setEmbeddingOutputType(&embedding, 3);
  auto* column = request.add_result_column_types();
  column->set_column_index(0);
  *column->mutable_logical_type() = embedding.model().output_type();

  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request.mutable_execution_options()->set_direct_result_output(true);
  request.mutable_resource_grant()->set_shuffle_buffer_bytes(8 * 1024 * 1024);
  auto duplicate = *column;
  *request.add_result_column_types() = duplicate;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesCanonicalInitialRuntimeFilters) {
  auto request = validRequest();
  auto* binding = request.add_initial_runtime_filters();
  binding->set_plan_node_id("scan-1");
  auto* filter = binding->add_filters();
  filter->set_column_name("id");
  filter->set_scope(proto::RUNTIME_FILTER_SCOPE_ROW_FILTER);
  filter->mutable_in_list()->add_values()->set_int64_value(7);

  auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(config.initial_runtime_filters.size(), 1U);
  EXPECT_EQ(config.initial_runtime_filters.front().plan_node_id(), "scan-1");
  ASSERT_EQ(config.initial_runtime_filters.front().filters_size(), 1);
  EXPECT_EQ(
      config.initial_runtime_filters.front().filters(0).column_name(), "id");
}

TEST(ParseTaskConfigTest, RejectsIncompleteOrDuplicateInitialRuntimeFilters) {
  auto incomplete = validRequest();
  incomplete.add_initial_runtime_filters()->set_plan_node_id("scan-1");
  EXPECT_THROW(parseTaskConfig(serializeRaw(incomplete)), std::runtime_error);

  auto duplicate = validRequest();
  for (int i = 0; i < 2; ++i) {
    auto* binding = duplicate.add_initial_runtime_filters();
    binding->set_plan_node_id("scan-1");
    auto* filter = binding->add_filters();
    filter->set_column_name("id");
    filter->set_scope(proto::RUNTIME_FILTER_SCOPE_ROW_FILTER);
    filter->mutable_in_list()->add_values()->set_int64_value(7);
  }
  EXPECT_THROW(parseTaskConfig(serializeRaw(duplicate)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsProtocolAndPlanIntegrityDrift) {
  auto wrong_version = validRequest();
  wrong_version.mutable_protocol()->set_major(1);
  EXPECT_THROW(parseTaskConfig(serializeRaw(wrong_version)), std::runtime_error);

  auto wrong_descriptor = validRequest();
  wrong_descriptor.mutable_protocol()->set_descriptor_set_sha256("wrong");
  EXPECT_THROW(parseTaskConfig(serializeRaw(wrong_descriptor)), std::runtime_error);

  auto wrong_plan = validRequest();
  wrong_plan.set_substrait_plan("mutated-after-checksum");
  EXPECT_THROW(parseTaskConfig(serializeRaw(wrong_plan)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsMissingAttemptFenceAndDeadline) {
  auto missing_attempt = validRequest();
  missing_attempt.clear_attempt();
  EXPECT_THROW(parseTaskConfig(serializeRaw(missing_attempt)), std::runtime_error);

  auto missing_fence = validRequest();
  missing_fence.mutable_attempt()->set_fencing_token(0);
  EXPECT_THROW(parseTaskConfig(serializeRaw(missing_fence)), std::runtime_error);

  auto missing_deadline = validRequest();
  missing_deadline.set_deadline_epoch_ms(0);
  EXPECT_THROW(parseTaskConfig(serializeRaw(missing_deadline)), std::runtime_error);
}

TEST(ParseTaskConfigTest, NamedSchemaPromotionUsesExactTargetIdentity) {
  auto request = validRequest();
  auto* split = addFileSplit(request);
  auto* evolution = split->mutable_file_detail()->mutable_schema_evolution();
  auto* mapping = evolution->add_column_mappings();
  mapping->set_source_field_id(3);
  mapping->set_target_field_id(29);
  mapping->set_source_name("old_col");
  mapping->set_target_name("new_col");
  auto* promotion = evolution->add_type_promotions();
  promotion->set_field_id(29);
  promotion->set_source_type("INTEGER");
  promotion->set_target_type("BIGINT");
  promotion->set_column_name("new_col");

  auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(config.splits.front().type_promotions.size(), 1);
  EXPECT_EQ(config.splits.front().type_promotions.front().field_id, 29);
  EXPECT_EQ(config.splits.front().type_promotions.front().column_name, "new_col");
  auto unnamed = request;
  unnamed.mutable_splits(0)->mutable_file_detail()->mutable_schema_evolution()
      ->mutable_type_promotions(0)->clear_column_name();
  EXPECT_THROW(parseTaskConfig(serializeRaw(unnamed)), std::invalid_argument);
  auto mismatched = request;
  mismatched.mutable_splits(0)->mutable_file_detail()->mutable_schema_evolution()
      ->mutable_type_promotions(0)->set_field_id(3);
  EXPECT_THROW(parseTaskConfig(serializeRaw(mismatched)), std::invalid_argument);
  auto duplicate = request;
  auto* dupe = duplicate.mutable_splits(0)->mutable_file_detail()->mutable_schema_evolution();
  *dupe->add_type_promotions() = dupe->type_promotions(0);
  EXPECT_THROW(parseTaskConfig(serializeRaw(duplicate)), std::invalid_argument);
}

TEST(ParseTaskConfigTest, ParsesGenericDataSplitAndTypedFileDetail) {
  auto request = validRequest();
  auto* split = addFileSplit(request);
  auto* partition = split->add_partition_values();
  partition->set_column_name("region");
  partition->mutable_value()->set_string_value("apac");

  ASSERT_TRUE(split->has_file_detail());
  auto detail = split->file_detail();
  auto* mapping = detail.mutable_schema_evolution()->add_column_mappings();
  mapping->set_source_field_id(1);
  mapping->set_target_field_id(2);
  mapping->set_source_name("old_col");
  mapping->set_target_name("new_col");
  (*detail.mutable_required_subfields())["payload"].add_paths("nested.value");
  auto* iceberg = detail.mutable_iceberg();
  iceberg->set_read_mode(proto::ICEBERG_READ_MODE_SNAPSHOT);
  iceberg->set_snapshot_id(12345);
  iceberg->set_data_file_size_bytes(8192);
  auto* delete_file = iceberg->add_delete_files();
  delete_file->set_opaque_location("/delete/positions.parquet");
  delete_file->set_delete_type(proto::DELETE_FILE_TYPE_POSITION);
  *split->mutable_file_detail() = detail;

  auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(config.splits.size(), 1U);
  const auto& parsed = config.splits.front();
  EXPECT_EQ(parsed.split_id, "split-1");
  EXPECT_EQ(parsed.connector_id, "iceberg");
  EXPECT_EQ(parsed.table_name, "catalog.schema.items");
  EXPECT_EQ(parsed.file_path, "/data/part-0.parquet");
  EXPECT_EQ(parsed.file_format, split::FileFormatType::PARQUET);
  EXPECT_EQ(parsed.start_offset, 100);
  EXPECT_EQ(parsed.length, 5000);
  EXPECT_TRUE(parsed.lance_read_unit.empty());
  EXPECT_EQ(parsed.partition_values.at("region"), "apac");
  ASSERT_EQ(parsed.column_mappings.size(), 1U);
  EXPECT_EQ(parsed.column_mappings.front().target_name, "new_col");
  EXPECT_EQ(parsed.required_subfields.at("payload").front(), "nested.value");
  ASSERT_TRUE(parsed.iceberg.has_value());
  EXPECT_EQ(parsed.iceberg->snapshot_id, 12345);
  EXPECT_EQ(parsed.iceberg->data_file_size_bytes, 8192);
  EXPECT_EQ(
      parsed.iceberg->delete_files.front().file_path,
      "/delete/positions.parquet");

  split->mutable_file_detail()->add_index_eval_hints()->set_data_file_path(split->opaque_location());
  auto with_index = parseTaskConfig(serializeRaw(request));
  const auto& indexed = with_index.splits.front();
  EXPECT_TRUE(indexed.lance_read_unit.empty());
  ASSERT_TRUE(indexed.index_hints);
  ASSERT_EQ(indexed.index_hints->size(), 1U);
  EXPECT_EQ(indexed.index_hints->front().data_file_path(), split->opaque_location());
}

TEST(ParseTaskConfigTest, ExactSourceReceiptAndStrippedMarkerCannotEnterOrdinaryReader) {
  auto request = validRequest();
  auto* split = addFileSplit(request);
  auto* iceberg = split->mutable_file_detail()->mutable_iceberg();
  iceberg->set_read_mode(proto::ICEBERG_READ_MODE_SNAPSHOT);
  iceberg->set_snapshot_id(123);
  iceberg->set_data_file_size_bytes(8192);
  EXPECT_NO_THROW(parseTaskConfig(serializeRaw(request)));

  const auto reject = [&]() {
    try {
      parseTaskConfig(serializeRaw(request));
      FAIL() << "Exact source input entered an ordinary path-only reader";
    } catch (const std::runtime_error& error) {
      EXPECT_NE(std::string(error.what()).find("qualified version-aware Native reader"), std::string::npos);
    }
  };
  split->mutable_exact_source_revision()->set_version_id("original");
  reject();
  split->clear_exact_source_revision();
  split->set_split_id("exact-source-v1:" + std::string(64, 'a'));
  reject();
}

void addRetainedIcebergInput(proto::TaskRequest& request) {
  auto* input = request.add_splits();
  *input = resource::test::fixture::qualified();
  // Java ObjectLocation.forRoot and ExactSourceReadContract.attachIceberg golden.
  input->set_iceberg_exact_table_root("s3://bucket/warehouse");
  input->set_split_id("exact-source-v1:6b85cd292e83ab10ead2758f0d1daad24c30c7c4fd2a1e4f0a8d085fccea4bbf");
  input->mutable_exact_source_revision()->set_scope_sha256(resource::test::fixture::unhex(
      "c4fccf4bff3a6ff46b85dd5f3c38b288b35ac1eba3174b44a6ed4eb50338f069"));
  auto* binding = request.add_worker_local_storage_bindings();
  binding->set_tenant_id(request.security().tenant_id());
  binding->set_warehouse_uri("s3://bucket/");
  *binding->mutable_catalog() = input->catalog();
  auto* settings = binding->mutable_s3();
  settings->set_endpoint("http://127.0.0.1:9000");
  settings->set_region("test-region");
  settings->set_path_style_access(true);
  settings->set_access_key("fixture");
  settings->set_secret_key("fixture-secret");
}

TEST(ParseTaskConfigTest, MaterializationRequiresOriginalSourceAndBoundPrivateSink) {
  auto request = validRequest();
  addRetainedIcebergInput(request);
  request.set_task_kind(proto::TASK_KIND_WRITE);
  request.mutable_attempt()->set_stage_id(0);
  request.mutable_attempt()->set_partition_id(0);
  request.mutable_resource_grant()->set_object_store_read_bytes(resource::test::fixture::kSize);
  request.mutable_resource_grant()->set_object_store_write_bytes(4096);
  auto* write = request.mutable_execution_options()->mutable_write();
  write->set_target_table("lake.__pangrova_materializations.__pangrova_mat_" +
      toHex(sha256(request.attempt().query_or_job_id())).substr(0, 32));
  write->set_write_mode("INSERT");
  write->set_file_format(proto::FILE_FORMAT_PARQUET);
  addConnectorWriteBinding(write);
  auto* connector = write->mutable_output_binding()->mutable_connector();
  *connector->mutable_catalog() = request.splits(0).catalog();
  connector->mutable_output_handle()->set_type_url("pangrova.io/connector/iceberg/output-handle");
  connector->mutable_output_handle()->add_write_column_names("id");
  const auto admission = sha256("original-admission");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::runtime_error);

  auto* storage = request.mutable_worker_local_storage_bindings(0);
  auto* proof = storage->mutable_qualified_materialization_read();
  proof->set_task_sha256(admission);
  proof->set_approval_sha256(sha256("original-approval"));
  proof->set_target_metadata_sha256(sha256("target-metadata"));
  proof->set_source_scope_sha256(request.splits(0).exact_source_revision().scope_sha256());
  proof->set_source_snapshot_id(1);
  proof->set_output_binding_sha256(sha256(write->output_binding().SerializeAsString()));
  const auto config = taskConfigFromRequest(request, admission);
  ASSERT_EQ(config.splits.size(), 1U);
  ASSERT_TRUE(config.splits.front().exact_source);
  EXPECT_EQ(config.splits.front().exact_source->split.SerializeAsString(), request.splits(0).SerializeAsString());

  auto empty = request;
  empty.clear_splits();
  auto* emptyProof = empty.mutable_worker_local_storage_bindings(0)->mutable_qualified_materialization_read();
  emptyProof->clear_source_snapshot_id();
  emptyProof->clear_source_scope_sha256();
  emptyProof->set_empty_source_declaration_sha256(sha256("original-empty-declaration"));
  EXPECT_TRUE(taskConfigFromRequest(empty, admission).splits.empty());
  emptyProof->set_source_snapshot_id(1);
  EXPECT_THROW(taskConfigFromRequest(empty, admission), std::invalid_argument);

  auto native = request;
  auto rosterDigest = [](const proto::TaskRequest& task) {
    std::string roster("PANGROVA-MATERIALIZATION-NATIVE-ROSTER-V17");
    roster.push_back('\0');
    auto append32=[&](uint32_t value) {
      for(int shift=24;shift>=0;shift-=8) roster.push_back(static_cast<char>((value>>shift)&0xff));
    };
    append32(static_cast<uint32_t>(task.splits_size()));
    for(const auto& split:task.splits()){
      auto bytes=split.SerializeAsString();
      append32(static_cast<uint32_t>(bytes.size()));
      roster.append(bytes);
    }
    return sha256(roster);
  };
  auto* nativeProof = native.mutable_worker_local_storage_bindings(0)->mutable_qualified_materialization_read();
  nativeProof->set_native_input_roster_sha256(rosterDigest(native));
  ASSERT_EQ(taskConfigFromRequest(native,admission).splits.size(),1U);
  nativeProof->set_native_input_roster_sha256(sha256("different-roster"));
  EXPECT_THROW(taskConfigFromRequest(native,admission),std::invalid_argument);
  *native.add_splits()=native.splits(0);
  nativeProof->set_native_input_roster_sha256(rosterDigest(native));
  EXPECT_THROW(taskConfigFromRequest(native,admission),std::invalid_argument);

  // A private interval cannot reuse the original single-source marker or
  // infer a second source from a duplicated exact file.
  auto interval = request;
  auto* intervalProof = interval.mutable_worker_local_storage_bindings(0)->mutable_qualified_materialization_read();
  intervalProof->set_interval_input_roster_sha256(sha256("original-interval-roster"));
  EXPECT_THROW(taskConfigFromRequest(interval, admission), std::invalid_argument);
  intervalProof->clear_source_snapshot_id();
  intervalProof->clear_source_scope_sha256();
  EXPECT_THROW(taskConfigFromRequest(interval, admission), std::invalid_argument);
  *interval.add_splits() = interval.splits(0);
  EXPECT_THROW(taskConfigFromRequest(interval, admission), std::invalid_argument);
  intervalProof->set_native_input_roster_sha256(rosterDigest(interval));
  EXPECT_THROW(taskConfigFromRequest(interval, admission), std::invalid_argument);

  EXPECT_THROW(taskConfigFromRequest(request, sha256("other-admission")), std::invalid_argument);
  proof->set_source_snapshot_id(2);
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  proof->set_source_snapshot_id(1);
  proof->clear_target_metadata_sha256();
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  proof->set_target_metadata_sha256(sha256("target-metadata"));
  storage->mutable_qualified_lance_scalar_read();
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  storage->clear_qualified_lance_scalar_read();
  connector->mutable_output_handle()->add_write_column_names("extra");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  proof->set_output_binding_sha256(sha256(write->output_binding().SerializeAsString()));
  write->set_target_table("lake.db.another");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
}

TEST(ParseTaskConfigTest, RetainedIcebergS3ReadPreservesTheTableMemberAndTaskBindingForDwio) {
  auto request = validRequest();
  addRetainedIcebergInput(request);
  auto* input = request.mutable_splits(0);
  auto* binding = request.mutable_worker_local_storage_bindings(0);
  auto* settings = binding->mutable_s3();

  const auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(config.splits.size(), 1U);
  const auto& parsed = config.splits.front();
  ASSERT_TRUE(parsed.exact_source);
  ASSERT_TRUE(parsed.exact_source->storage);
  EXPECT_EQ(parsed.exact_source->split.SerializeAsString(), input->SerializeAsString());
  EXPECT_EQ(parsed.exact_source->storage->SerializeAsString(), binding->SerializeAsString());
  EXPECT_EQ(parsed.exact_source->deadline_epoch_ms, request.deadline_epoch_ms());
  EXPECT_FALSE(parsed.file_system_config);
  settings->set_region("different-region");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  settings->set_region("test-region");
  input->mutable_file_detail()->mutable_iceberg()->set_spec_id(2);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
}

void addRetainedScalarIndex(proto::DataSplit* input,
    const std::string& id = "159c876a-84c8-4049-b506-82f38ded608a") {
  const bool oss = input->exact_source_revision().provider() == proto::ExactObjectRevisionRef::PROVIDER_OSS;
  const std::string bucket = oss ? "oss://bucket/" : "s3://bucket/";
  auto* hint = input->mutable_file_detail()->add_index_eval_hints();
  // Retained g1 bytes may still be selected by the published g2 mapping.
  const auto key = "indexes/v3/lake/db/records/" + id +
      "/g1/0b6e6808-2b24-49db-9080-07b1b5458990/" +
      (oss ? "e0c4037cccddc4b836a71799b31fff3d.idx" : "44f5ae6a42d64681a5132d17cead8ecc.idx");
  hint->set_index_id(id);
  hint->set_generation(2);
  hint->set_index_type("HASH");
  hint->set_data_file_path(input->opaque_location());
  hint->set_index_root_uri(bucket + "indexes");
  hint->set_index_file_path(bucket + key);
  hint->set_index_size_bytes(128);
  hint->set_index_sha256(std::string(32, 'i'));
  hint->mutable_predicate()->set_column("id");
  hint->mutable_predicate()->mutable_equal_to()->mutable_value()->set_int64_value(17);
  auto* revision = hint->mutable_original_revision();
  revision->set_provider(input->exact_source_revision().provider());
  revision->set_scope_sha256(resource::test::fixture::unhex(oss
      ? "4d3a7f04c5e465bc2791151b5bcfdd98eb2cf6cb33275a5b7eb091ca54bf35fd"
      : "00bb54c2b744eb44eb75b565cf53168a2f060172ccc6c7e91c83f42113a3d336"));
  revision->set_object_key(key);
  revision->set_size_bytes(128);
  revision->set_version_id("index-original+1/=");
}

TEST(ParseTaskConfigTest, ManagedOssParquetReadRequiresOneSealedSourceAndIndependentScalarPolicy) {
  auto request = validRequest();
  auto* input = request.add_splits();
  *input = resource::test::fixture::qualifiedOss();
  input->set_iceberg_exact_table_root("oss://bucket/warehouse");
  input->set_split_id("exact-source-v1:67fbf509f55f7ae94eeb5c47cd259f6d522d150d09956e167b476570c0e170fa");
  input->mutable_exact_source_revision()->set_scope_sha256(resource::test::fixture::unhex(
      "0ab65243d28388f2f9dc73912be1c2b956ab30838792df0178b3dd6340e90f0b"));
  const auto admission = std::string(32, 'a');
  auto* binding = request.add_worker_local_storage_bindings();
  binding->set_tenant_id(request.security().tenant_id());
  binding->set_warehouse_uri("oss://bucket/");
  *binding->mutable_catalog() = input->catalog();
  auto* settings = binding->mutable_oss();
  settings->set_endpoint("https://127.0.0.1:9000");
  settings->set_region("cn-hangzhou");
  settings->set_path_style_access(true);
  settings->set_tls_enabled(true);
  settings->set_access_key("fixture");
  settings->set_secret_key("fixture-secret");
  auto* marker = binding->mutable_qualified_managed_oss_parquet_read();
  marker->set_task_sha256(admission);
  marker->set_scope_sha256(input->exact_source_revision().scope_sha256());
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  request.mutable_resource_grant()->set_object_store_read_bytes(128);
  EXPECT_THROW(taskConfigFromRequest(request), std::invalid_argument);
  EXPECT_THROW(taskConfigFromRequest(request, std::string(32, 'b')), std::invalid_argument);
  auto other = request;
  other.set_source_manifest_sha256(std::string(32, 'm'));
  EXPECT_THROW(taskConfigFromRequest(other, admission), std::invalid_argument);
  other = request;
  *other.add_splits() = *input;
  other.mutable_splits(1)->mutable_exact_source_revision()->set_version_id("another-version");
  EXPECT_THROW(taskConfigFromRequest(other, admission), std::invalid_argument);
  other.mutable_splits(1)->set_source_snapshot("2");
  EXPECT_THROW(taskConfigFromRequest(other, admission), std::invalid_argument);
#ifdef PANGROVA_LINK_OSS_READER
  const auto plain = taskConfigFromRequest(request, admission);
  ASSERT_TRUE(plain.splits.at(0).exact_source);
  EXPECT_FALSE(plain.splits.at(0).file_system_config);
  marker->set_server_side_encryption(proto::OrdinaryOssWritePolicy::AES256);
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  marker->clear_server_side_encryption();
  addRetainedScalarIndex(input);
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  marker->set_server_side_encryption(proto::OrdinaryOssWritePolicy::AES256);
  const auto indexed = taskConfigFromRequest(request, admission);
  const auto& scan = indexed.splits.at(0);
  ASSERT_TRUE(scan.exact_source);
  ASSERT_TRUE(scan.index_hints);
  ASSERT_EQ(scan.index_hints->size(), 1U);
  // Opening the linked session does not issue a GET. Transport starts inside the caller's read lease.
  resource::ScopedScalarIndexReaders readers(*scan.exact_source, request.security().tenant_id());
  EXPECT_TRUE(readers.open(0));
  binding->mutable_ordinary_oss_write_policy();
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  binding->clear_ordinary_oss_write_policy();
  marker->set_server_side_encryption(proto::OrdinaryOssWritePolicy::KMS);
  marker->set_kms_key_id("fixture-key");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  auto* revision = input->mutable_file_detail()->mutable_index_eval_hints(0)->mutable_original_revision();
  revision->set_scope_sha256(resource::test::fixture::unhex(
      "ed3d7c0d102342fdd125b63f25dcac614cb69dab1f6a500ca2b2af877d94a7a0"));
  EXPECT_NO_THROW(taskConfigFromRequest(request, admission));
  marker->set_kms_key_id("other");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
#else
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
#endif
}

TEST(ParseTaskConfigTest, RetainedSpatialHintUsesOnlyExactClosedBoxAndOriginalReceipt) {
  auto request = validRequest();
  addRetainedIcebergInput(request);
  auto* input = request.mutable_splits(0);
  addRetainedScalarIndex(input);
  auto* hint = input->mutable_file_detail()->mutable_index_eval_hints(0);
  hint->set_index_type("R_TREE");
  hint->mutable_predicate()->set_column("x");
  auto* box = hint->mutable_predicate()->mutable_spatial_query();
  box->set_op("INTERSECTS");
  box->set_min_x(-1); box->set_min_y(0); box->set_max_x(0); box->set_max_y(1);
  request.mutable_resource_grant()->set_object_store_read_bytes(resource::test::fixture::kSize + 128);
  const auto admission = std::string(32, 'a');
  const auto parsed = taskConfigFromRequest(request, admission);
  ASSERT_EQ(parsed.splits.size(), 1U);
  const auto& scan = parsed.splits.front();
  ASSERT_TRUE(scan.exact_source);
  ASSERT_TRUE(scan.index_hints);
  EXPECT_EQ(scan.index_hints->front().original_revision().version_id(), "index-original+1/=");
  EXPECT_EQ(scan.exact_source->split.exact_source_revision().version_id(), "old+version/=");
  box->set_op("CONTAINS");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  box->set_op("INTERSECTS");
  box->set_min_x(std::numeric_limits<double>::quiet_NaN());
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  box->set_min_x(2);
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  box->set_min_x(-1);
  hint->set_generation(0); // physical g1 cannot be selected by stale g0
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  hint->set_generation(2);
  input->mutable_exact_source_revision()->set_version_id("replacement-data");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
}

TEST(ParseTaskConfigTest, ScalarIndexReadersStayWithOneSplitAndOriginalStorageBinding) {
  auto request = validRequest();
  addRetainedIcebergInput(request);
  auto* input = request.mutable_splits(0);
  addRetainedScalarIndex(input);
  addRetainedScalarIndex(input, "39f1a370-6f23-40cb-8612-eccc23d891a2");
  auto* second = input->mutable_file_detail()->mutable_index_eval_hints(1);
  second->mutable_original_revision()->set_version_id("other-index-version");
  request.mutable_resource_grant()->set_object_store_read_bytes(resource::test::fixture::kSize + 256);
  const auto parsed = taskConfigFromRequest(request, std::string(32, 'a'));
  const auto& scan = parsed.splits.at(0);
  ASSERT_TRUE(scan.exact_source);
  ASSERT_TRUE(scan.index_hints);
  ASSERT_EQ(scan.index_hints->size(), 2U);
  auto context = *scan.exact_source;

  // Opening a version reader binds the original key but performs no object GET.
  resource::ScopedScalarIndexReaders readers(context, request.security().tenant_id());
  EXPECT_TRUE(readers.open(0));
  EXPECT_TRUE(readers.open(1));
  EXPECT_THROW(readers.open(2), std::invalid_argument);
  resource::ScopedScalarIndexReaders wrongTenant(context, "other");
  EXPECT_THROW(wrongTenant.open(0), std::invalid_argument);

  auto replacement = std::make_shared<proto::ObjectStoreExecutionBinding>(*context.storage);
  replacement->mutable_s3()->set_security_token("other-task");
  context.storage = replacement;
  EXPECT_THROW(readers.open(1), std::invalid_argument);
}

TEST(ParseTaskConfigTest, RetainedScalarIndexBindsIndependentScopeAndOriginalTaskReadGrant) {
  auto request = validRequest();
  addRetainedIcebergInput(request);
  auto* input = request.mutable_splits(0);
  addRetainedScalarIndex(input);
  auto* hint = input->mutable_file_detail()->mutable_index_eval_hints(0);
  auto* revision = hint->mutable_original_revision();

  const auto admission = std::string(32, 'a');
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  request.mutable_resource_grant()->set_object_store_read_bytes(resource::test::fixture::kSize + 128);
  EXPECT_THROW(taskConfigFromRequest(request), std::invalid_argument);
  const auto parsed = taskConfigFromRequest(request, admission);
  ASSERT_EQ(parsed.splits.size(), 1U);
  const auto& scan = parsed.splits.front();
  ASSERT_TRUE(scan.exact_source);
  ASSERT_TRUE(scan.index_hints);
  ASSERT_EQ(scan.index_hints->size(), 1U);
  EXPECT_EQ(scan.index_hints->front().original_revision().version_id(), revision->version_id());
  EXPECT_EQ(scan.exact_source->split.exact_source_revision().version_id(), "old+version/=");

  // None of these refusals may open transport or charge another byte.
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(128, request.security().tenant_id());
  auto context = *scan.exact_source;
  bool evaluated = false;
  auto keep = [&] {
    return index::IndexHintFilter::shouldKeepTypedSplit(scan.index_hints.get(), scan.file_path, &evaluated,
        {&context, budget, 1024});
  };
  { auto earlier = budget->begin(1); }
  EXPECT_TRUE(keep());
  EXPECT_FALSE(evaluated);
  EXPECT_EQ(budget->requestedBytes(), 1U);
  budget = std::make_shared<resource::TaskObjectReadBudget>(128, request.security().tenant_id());
  budget->requestCancel();
  EXPECT_THROW(keep(), resource::ScopedRangeReadError);
  EXPECT_EQ(budget->requestedBytes(), 0U);
  EXPECT_EQ(budget->activeReads(), 0U);
  budget = std::make_shared<resource::TaskObjectReadBudget>(128, request.security().tenant_id());
  context.deadline_epoch_ms = 1;
  EXPECT_THROW(keep(), resource::ScopedRangeReadError);
  EXPECT_EQ(budget->requestedBytes(), 0U);
  EXPECT_EQ(budget->activeReads(), 0U);

  const auto original = *revision;
  revision->set_scope_sha256(std::string(32, 'x'));
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  *revision = original;
  revision->set_provider(proto::ExactObjectRevisionRef::PROVIDER_OSS);
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  *revision = original;
  hint->set_generation(0);
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  hint->set_generation(2);
  request.mutable_worker_local_storage_bindings(0)->set_tenant_id("other");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
}

TEST(ParseTaskConfigTest, RetainedIcebergEqualityEvidenceDoesNotAdmitTheOrdinaryReader) {
  auto qualified = validRequest();
  addRetainedIcebergInput(qualified);
  auto* input = qualified.mutable_splits(0);
  auto* deletion = input->mutable_file_detail()->mutable_iceberg()->add_delete_files();
  deletion->set_opaque_location("s3://bucket/warehouse/delete.parquet");
  deletion->set_delete_type(proto::DELETE_FILE_TYPE_EQUALITY);
  deletion->set_file_size(1024);
  deletion->set_data_sequence_number(1);
  deletion->add_equality_fields("historical_id");
  deletion->add_equality_field_ids(7);
  auto* evidence = deletion->mutable_equality_dependency();
  evidence->set_content_sha256(std::string(32, 'x'));
  auto* revision = evidence->mutable_original_revision();
  *revision = input->exact_source_revision();
  revision->set_object_key("warehouse/delete.parquet");
  revision->set_version_id("delete-original");
  revision->set_size_bytes(1024);
  auto* field = evidence->add_fields();
  field->set_field_id(7);
  field->set_data_column("historical_id");
  field->set_delete_column("current_id");

  const auto reject = [&](const char* reason) {
    try {
      (void)parseTaskConfig(serializeRaw(qualified));
      FAIL() << "Retained equality evidence entered the ordinary reader";
    } catch (const std::invalid_argument& error) {
      EXPECT_NE(std::string(error.what()).find(reason), std::string::npos);
    }
  };

  reject("no dependent files");
  revision->set_scope_sha256(std::string(32, 'y'));
  reject("dependency descriptor");
  revision->set_scope_sha256(input->exact_source_revision().scope_sha256());
  field->set_field_id(8);
  reject("ordered physical keys");
  field->set_field_id(7);
  deletion->set_opaque_location("s3://bucket/warehouse-other/delete.parquet");
  revision->set_object_key("warehouse-other/delete.parquet");
  reject("original table root");
  deletion->set_opaque_location("s3://bucket/warehouse/delete.parquet");
  revision->set_object_key("warehouse/delete.parquet");
  deletion->set_data_sequence_number(0);
  reject("dependency descriptor");
}

TEST(ParseTaskConfigTest, OfficialPaimonS3PrimaryKeyReadsPreserveOneTaskAndEveryExactMember) {
  size_t admitted = 0;
  for (const auto& original : resource::test::fixture::actualPaimonMorGroups()) {
    if (original.expected_provider != "s3") continue;
    ++admitted;
    SCOPED_TRACE(original.capture);
    auto request = validRequest();
    request.mutable_security()->set_tenant_id(original.binding.tenant_id());
    *request.add_splits() = original.source;
    *request.add_worker_local_storage_bindings() = original.binding;
    const auto config = parseTaskConfig(serializeRaw(request));
    ASSERT_EQ(config.splits.size(), 1U);
    const auto& parsed = config.splits.front();
    EXPECT_EQ(parsed.split_id, original.expected_id);
    EXPECT_FALSE(parsed.exact_source);
    EXPECT_FALSE(parsed.file_system_config);
    ASSERT_TRUE(parsed.exact_paimon_mor);
    EXPECT_FALSE(parsed.exact_paimon_member);
    EXPECT_EQ(parsed.exact_paimon_mor->size(), original.expected_members);
    EXPECT_EQ(parsed.exact_paimon_mor->deadlineEpochMs(), request.deadline_epoch_ms());
    EXPECT_EQ(parsed.exact_paimon_mor->storage().SerializeAsString(), original.binding.SerializeAsString());
    ASSERT_TRUE(parsed.paimon);
    EXPECT_TRUE(parsed.paimon->needs_merge);
    size_t ordinal = 0;
    for (const auto& level : parsed.paimon->lsm_levels) {
      for (const auto& file : level.files) {
        ASSERT_LT(ordinal, parsed.exact_paimon_mor->size());
        const auto& member = parsed.exact_paimon_mor->member(ordinal++);
        EXPECT_EQ(member.uri, file.file_path);
        EXPECT_EQ(member.size, file.file_size);
      }
    }
    EXPECT_EQ(ordinal, original.expected_members);
  }
  EXPECT_EQ(admitted, 6U);
}

TEST(ParseTaskConfigTest, RejectsDataSplitWithoutTypedFileDetail) {
  auto request = validRequest();
  addFileSplit(request)->clear_file_detail();
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsInvalidParquetByteIntervals) {
  auto request = validRequest();
  auto* file = addFileSplit(request);
  file->set_length(0);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  file->set_start_offset(0);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  file->set_start_offset(100);
  file->set_length(std::numeric_limits<int64_t>::max());
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  file->set_length(5000);
  file->mutable_file_detail()->set_file_format(proto::FILE_FORMAT_ORC);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesCompleteOrderedIcebergEqualityFieldIds) {
  auto request = validRequest();
  auto* split = addFileSplit(request);
  auto* iceberg = split->mutable_file_detail()->mutable_iceberg();
  iceberg->set_read_mode(proto::ICEBERG_READ_MODE_SNAPSHOT);
  iceberg->set_snapshot_id(12345);
  iceberg->set_data_file_size_bytes(8192);
  auto* deletion = iceberg->add_delete_files();
  deletion->set_opaque_location("/delete/equality.parquet");
  deletion->set_delete_type(proto::DELETE_FILE_TYPE_EQUALITY);
  deletion->add_equality_fields("second");
  deletion->add_equality_fields("id");
  deletion->add_equality_field_ids(11);
  deletion->add_equality_field_ids(7);
  const auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(config.splits.size(), 1U);
  ASSERT_TRUE(config.splits.front().iceberg);
  const auto& files = config.splits.front().iceberg->delete_files;
  ASSERT_EQ(files.size(), 1U);
  EXPECT_EQ(files.front().equality_field_ids, (std::vector<int32_t>{11, 7}));
  deletion->set_equality_field_ids(1, 11);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  deletion->clear_equality_field_ids();
  deletion->add_equality_field_ids(11);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
}

TEST(ParseTaskConfigTest, RejectsRangeLargerThanSnapshotDataObject) {
  auto request = validRequest();
  auto* split = addFileSplit(request);
  auto* iceberg = split->mutable_file_detail()->mutable_iceberg();
  iceberg->set_read_mode(proto::ICEBERG_READ_MODE_SNAPSHOT);
  iceberg->set_snapshot_id(12345);
  iceberg->set_data_file_size_bytes(split->start_offset() + split->length() - 1);

  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
}

TEST(ParseTaskConfigTest, ParsesPinnedIcebergMetadataSplitAndRejectsIdentityDrift) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request, proto::FILE_FORMAT_METADATA_JSON);
  const std::string location = "s3://warehouse/db/orders/metadata/v1.metadata.json";
  data_split->set_source_id("db.orders$snapshots");
  data_split->set_source_snapshot(location);
  data_split->set_data_object_id(location);
  data_split->set_opaque_location(location);
  data_split->set_start_offset(0);
  data_split->set_length(4096);
  ASSERT_TRUE(data_split->has_file_detail());
  auto detail = data_split->file_detail();
  detail.mutable_system_table()->set_kind(
      proto::SystemTableSplitDetail::ICEBERG_SNAPSHOTS);
  *data_split->mutable_file_detail() = detail;

  auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(parsed.splits.size(), 1U);
  EXPECT_EQ(parsed.splits.front().file_format,
      split::FileFormatType::METADATA_JSON);
  ASSERT_TRUE(parsed.splits.front().system_table.has_value());
  EXPECT_EQ(*parsed.splits.front().system_table,
      split::SystemTableKind::ICEBERG_SNAPSHOTS);

  data_split->set_source_id("db.orders$history");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  data_split->set_source_id("db.orders$snapshots");
  data_split->set_data_object_id("different-object");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  data_split->set_data_object_id(location);
  data_split->set_source_snapshot("latest");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesPinnedIcebergRefsAndRejectsIdentityDrift) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request, proto::FILE_FORMAT_METADATA_JSON);
  const std::string location = "s3://warehouse/db/orders/metadata/v1.metadata.json";
  data_split->set_source_id("db.orders$refs");
  data_split->set_source_snapshot(location);
  data_split->set_data_object_id(location);
  data_split->set_opaque_location(location);
  data_split->set_start_offset(0);
  data_split->set_length(4096);
  ASSERT_TRUE(data_split->has_file_detail());
  auto detail = data_split->file_detail();
  detail.mutable_system_table()->set_kind(
      proto::SystemTableSplitDetail::ICEBERG_REFS);
  *data_split->mutable_file_detail() = detail;

  auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(parsed.splits.size(), 1U);
  EXPECT_EQ(parsed.splits.front().file_format,
      split::FileFormatType::METADATA_JSON);
  ASSERT_TRUE(parsed.splits.front().system_table.has_value());
  EXPECT_EQ(*parsed.splits.front().system_table,
      split::SystemTableKind::ICEBERG_REFS);

  data_split->set_source_id("db.orders$history");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  data_split->set_source_id("db.orders$refs");
  data_split->set_data_object_id("different-object");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  data_split->set_data_object_id(location);
  data_split->set_source_snapshot("latest");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, PinsIcebergPartitionFieldIdsAndRejectsUnboundOrDuplicateFields) {
  auto request = validRequest();
  auto* data = addFileSplit(request, proto::FILE_FORMAT_METADATA_AVRO);
  data->set_source_id("db.orders$files");
  data->set_source_snapshot("s3://warehouse/list.avro");
  data->set_data_object_id("s3://warehouse/manifest.avro");
  data->set_opaque_location(data->data_object_id());
  data->set_start_offset(0);
  ASSERT_TRUE(data->has_file_detail());
  auto detail = data->file_detail();
  auto* system = detail.mutable_system_table();
  system->set_kind(proto::SystemTableSplitDetail::ICEBERG_FILES);
  system->set_snapshot_id(7);
  system->set_object_sha256(std::string(32, 'a'));
  system->set_iceberg_format_version(2);
  system->set_iceberg_snapshot_sequence_number(1);
  system->set_iceberg_manifest_list_uri(data->source_snapshot());
  system->set_iceberg_manifest_list_length(1000);
  system->set_iceberg_manifest_list_sha256(std::string(32, 'b'));
  system->set_iceberg_child_spec_id(0);
  system->set_iceberg_child_content(0);
  auto* spec = system->add_iceberg_partition_specs();
  spec->set_spec_id(0);
  auto* field = spec->add_fields();
  field->set_transform("identity");
  field->set_result_type("long");
  field->set_field_id(1000);
  field->set_name("renamed_id");
  auto* metric = system->add_iceberg_readable_metric_fields();
  metric->set_source_field_id(11);
  metric->set_name("renamed_id");
  metric->set_iceberg_type("long");
  *data->mutable_file_detail() = detail;
  const auto parsed = parseTaskConfig(serializeRaw(request));
  const auto& fields = parsed.splits.at(0).system_table_iceberg_partition_specs.at(0).fields;
  ASSERT_EQ(fields.size(), 1);
  EXPECT_EQ(fields[0].field_id, 1000);
  EXPECT_EQ(fields[0].name, "renamed_id");

  const auto& metrics = parsed.splits.front().system_table_iceberg_metric_fields;
  ASSERT_EQ(metrics.size(), 1);
  EXPECT_EQ(metrics.front().id, 11);
  EXPECT_EQ(metrics.front().name, "renamed_id");
  auto* duplicate = system->add_iceberg_readable_metric_fields();
  *duplicate = *metric;
  duplicate->set_source_field_id(12);
  *data->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  system->mutable_iceberg_readable_metric_fields()->RemoveLast();
  field->set_field_id(0);
  *data->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  field->set_field_id(1000);
  *spec->add_fields() = *field;
  *data->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  spec->mutable_fields()->RemoveLast();
  system->set_iceberg_child_spec_id(1);
  *data->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesPinnedPaimonFileManifestAndRejectsMixedSourceKinds) {
  auto request = validRequest();
  auto* data = addFileSplit(request, proto::FILE_FORMAT_METADATA_AVRO);
  const std::string manifest = "s3://warehouse/db/orders/manifest/manifest-a";
  const std::string snapshot = "s3://warehouse/db/orders/snapshot/snapshot-7";
  data->set_connector_id("paimon");
  data->set_source_id("db.orders$files");
  data->set_source_snapshot(snapshot);
  data->set_data_object_id(manifest);
  data->set_opaque_location(manifest);
  data->set_start_offset(0);
  data->set_length(256);
  ASSERT_TRUE(data->has_file_detail());
  auto detail = data->file_detail();
  auto* system = detail.mutable_system_table();
  system->set_kind(proto::SystemTableSplitDetail::PAIMON_FILES);
  system->set_snapshot_id(7);
  system->set_object_sha256(std::string(32, 'b'));
  auto* context = system->mutable_paimon_files();
  context->mutable_snapshot()->set_uri(snapshot);
  context->mutable_snapshot()->set_length(128);
  context->mutable_snapshot()->set_sha256(std::string(32, 'c'));
  context->add_schemas()->set_schema_json("{}");
  auto* selected = context->add_files();
  selected->set_identifier_sha256(std::string(32, 'd'));
  selected->set_file_uri("s3://warehouse/db/orders/bucket-0/a.parquet");
  *data->mutable_file_detail() = detail;
  auto parsed = parseTaskConfig(serializeRaw(request));
  data->set_source_id("db.orders$partitions");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  context->mutable_schemas(0)->set_schema_json(R"({"partitionDefaultName":"missing"})");
  *data->mutable_file_detail() = detail;
  EXPECT_EQ(parseTaskConfig(serializeRaw(request)).splits[0].system_table, split::SystemTableKind::PAIMON_FILES);
  data->set_source_id("db.orders$files");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  context->mutable_schemas(0)->set_schema_json("{}");
  *data->mutable_file_detail() = detail;
  ASSERT_EQ(parsed.splits.size(), 1);
  EXPECT_EQ(parsed.splits[0].system_table, split::SystemTableKind::PAIMON_FILES);
  EXPECT_EQ(parsed.splits[0].system_table_paimon_files_context, context->SerializeAsString());

  system->set_iceberg_format_version(2);
  *data->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  system->clear_iceberg_format_version();
  context->mutable_snapshot()->set_sha256("short");
  *data->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  context->mutable_snapshot()->set_sha256(std::string(32, 'c'));
  *data->mutable_file_detail() = detail;
  data->set_source_snapshot("different-snapshot");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  data->set_source_snapshot(snapshot);
  system->set_kind(proto::SystemTableSplitDetail::ICEBERG_FILES);
  *data->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RequiresTheOriginalIndexReceiptExclusivelyForPaimonPartitions) {
  auto request = validRequest();
  auto* data = addFileSplit(request, proto::FILE_FORMAT_METADATA_AVRO);
  const std::string manifest = "s3://warehouse/db/orders/manifest/index-manifest-a";
  const std::string snapshot = "s3://warehouse/db/orders/snapshot/snapshot-7";
  data->set_connector_id("paimon");
  data->set_source_id("db.orders$partitions");
  data->set_source_snapshot(snapshot);
  data->set_data_object_id(manifest);
  data->set_opaque_location(manifest);
  data->set_start_offset(0);
  data->set_length(256);
  auto* system = data->mutable_file_detail()->mutable_system_table();
  system->set_kind(proto::SystemTableSplitDetail::PAIMON_FILES);
  system->set_snapshot_id(7);
  system->set_object_sha256(std::string(32, 'b'));
  auto* context = system->mutable_paimon_files();
  context->mutable_snapshot()->set_uri(snapshot);
  context->mutable_snapshot()->set_length(128);
  context->mutable_snapshot()->set_sha256(std::string(32, 'c'));
  context->add_schemas()->set_schema_json(R"({"id":0,"fields":[],"partitionDefaultName":"missing"})");
  auto* index = context->mutable_partition_index();
  index->mutable_manifest()->set_uri(manifest);
  index->mutable_manifest()->set_length(256);
  index->mutable_manifest()->set_sha256(std::string(32, 'b'));
  index->set_entry_count(1);
  index->set_range_count(2);
  auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(parsed.splits.size(), 1);
  EXPECT_EQ(parsed.splits.front().system_table_paimon_files_context, context->SerializeAsString());

  data->set_source_id("db.orders$files");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  data->set_source_id("db.orders$partitions");
  index->mutable_manifest()->set_sha256(std::string(32, 'd'));
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  index->mutable_manifest()->set_sha256(std::string(32, 'b'));
  index->set_range_count(32769);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  index->set_range_count(2);
  index->set_snapshot_schema_id(3);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  index->set_snapshot_schema_id(0);
  system->set_snapshot_id(8);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  system->set_snapshot_id(7);
  context->add_files()->set_identifier_sha256(std::string(32, 'x'));
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesPinnedPaimonSnapshotObjectAndRejectsKindDrift) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request, proto::FILE_FORMAT_METADATA_JSON);
  const std::string location = "s3://warehouse/db/orders/snapshot/snapshot-7";
  data_split->set_connector_id("paimon");
  data_split->set_source_id("db.orders$snapshots");
  data_split->set_source_snapshot(std::string(64, 'a'));
  data_split->set_data_object_id(location);
  data_split->set_opaque_location(location);
  data_split->set_start_offset(0);
  data_split->set_length(256);
  ASSERT_TRUE(data_split->has_file_detail());
  auto detail = data_split->file_detail();
  detail.mutable_system_table()->set_kind(
      proto::SystemTableSplitDetail::PAIMON_SNAPSHOTS);
  detail.mutable_system_table()->set_snapshot_id(7);
  detail.mutable_system_table()->set_object_sha256(std::string(32, 'b'));
  *data_split->mutable_file_detail() = detail;

  auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(parsed.splits.size(), 1U);
  EXPECT_EQ(parsed.splits.front().system_table,
      split::SystemTableKind::PAIMON_SNAPSHOTS);
  EXPECT_EQ(parsed.splits.front().system_table_snapshot_id, 7);
  EXPECT_EQ(parsed.splits.front().system_table_object_sha256, std::string(32, 'b'));

  detail.mutable_system_table()->set_snapshot_id(0);
  *data_split->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  detail.mutable_system_table()->set_snapshot_id(7);
  detail.mutable_system_table()->clear_object_sha256();
  *data_split->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  detail.mutable_system_table()->set_object_sha256(std::string(32, 'b'));
  *data_split->mutable_file_detail() = detail;
  data_split->set_connector_id("iceberg");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, CatalogPaimonSnapshotRequiresOriginalAdmissionAndNoPathFallback) {
  auto request = validRequest();
  auto* data = addFileSplit(request, proto::FILE_FORMAT_METADATA_JSON);
  data->set_connector_id("paimon");
  data->set_source_id("lakehouse.db.orders$snapshots");
  const std::string revision = "adadadad-adad-4dad-8dad-adadadadadad";
  const std::string fingerprint(64, 'a');
  const std::string json = R"({"id":7,"schemaId":2,"commitUser":")" + fingerprint + R"("})";
  const auto digest = sha256(json);
  const auto locator = "paimon-receipt:" + toHex(digest);
  data->set_data_object_id(locator);
  data->set_opaque_location(locator);
  data->set_source_snapshot("paimon-publication-v1:" + revision + ":" + fingerprint);
  data->set_start_offset(0);
  data->set_length(json.size());
  auto* catalog = data->mutable_catalog();
  catalog->set_catalog_name("lakehouse");
  catalog->set_connector_provider("paimon");
  catalog->set_catalog_incarnation_id("catalog-incarnation-1");
  catalog->set_catalog_revision(7);
  catalog->mutable_configuration_fingerprint()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(std::string(32, 'c'));
  auto* binding = request.add_worker_local_storage_bindings();
  *binding->mutable_catalog() = *catalog;
  binding->set_tenant_id(request.security().tenant_id());
  binding->set_warehouse_uri("s3://bucket/warehouse");
  auto* settings = binding->mutable_s3();
  settings->set_endpoint("http://127.0.0.1:9000");
  settings->set_region("test-region");
  settings->set_path_style_access(true);
  settings->set_access_key("fixture");
  settings->set_secret_key("fixture-secret");
  auto* system = data->mutable_file_detail()->mutable_system_table();
  system->set_kind(proto::SystemTableSplitDetail::PAIMON_ACCEPTED_SNAPSHOT);
  system->set_snapshot_id(7);
  system->set_schema_id(2);
  system->set_object_sha256(digest);
  auto* accepted = system->mutable_paimon_accepted_snapshot();
  accepted->set_table_root("s3://bucket/warehouse/orders");
  accepted->set_tenant_id(request.security().tenant_id());
  accepted->set_publication_revision(revision);
  accepted->set_publication_fingerprint(fingerprint);
  accepted->set_snapshot_json(json);

  EXPECT_THROW(taskConfigFromRequest(request), std::runtime_error);
  const auto admission = std::string(32, 'd');
  auto parsed = taskConfigFromRequest(request, admission);
  ASSERT_EQ(parsed.splits.size(), 1U);
  EXPECT_EQ(parsed.splits.front().system_table, split::SystemTableKind::PAIMON_ACCEPTED_SNAPSHOT);
  EXPECT_EQ(parsed.splits.front().system_table_paimon_accepted_json, json);
  EXPECT_EQ(parsed.splits.front().system_table_schema_id, 2);
  EXPECT_FALSE(parsed.splits.front().file_system_config);

  // The manifest lane shares only the accepted snapshot identity. It also needs
  // the exact provider version, a separate relation and the admitted S3 scope.
  auto original = request;
  auto* item = original.mutable_splits(0);
  auto* detail = item->mutable_file_detail();
  detail->set_file_format(proto::FILE_FORMAT_METADATA_AVRO);
  item->set_source_id("lakehouse.db.orders$files");
  item->set_opaque_location("s3://bucket/warehouse/orders/manifest/manifest-a");
  item->set_length(1234);
  auto* source = detail->mutable_system_table();
  source->set_kind(proto::SystemTableSplitDetail::PAIMON_ACCEPTED_FILES);
  source->set_object_sha256(std::string(32, 'm'));
  auto* manifest = source->mutable_paimon_files();
  manifest->set_read_schema_id(2);
  manifest->mutable_snapshot()->set_uri(locator);
  manifest->mutable_snapshot()->set_length(json.size());
  manifest->mutable_snapshot()->set_sha256(digest);
  auto* schema = manifest->add_schemas();
  schema->set_schema_id(2);
  schema->set_schema_json(R"({"id":2,"fields":[]})");
  auto* selected = manifest->add_files();
  selected->set_identifier_sha256(std::string(32, 'x'));
  selected->set_file_uri("s3://bucket/warehouse/orders/bucket-0/file.parquet");
  auto* object = source->mutable_paimon_accepted_snapshot()->mutable_manifest_revision();
  object->set_provider(proto::ExactObjectRevisionRef::PROVIDER_S3);
  object->set_object_key("warehouse/orders/manifest/manifest-a");
  object->set_version_id("original-version");
  object->set_size_bytes(1234);
  std::string framed;
  for (const auto value : std::array<std::string_view, 11>{"pangrova-object-route-v1",
      "paimon-retained-source-v1", "S3", "bucket", "warehouse/orders", "http://127.0.0.1:9000",
      "test-region", "warehouse/orders", "true", "", ""}) {
    for (int shift : {24, 16, 8, 0}) framed.push_back(static_cast<char>((value.size() >> shift) & 0xff));
    framed.append(value);
  }
  object->set_scope_sha256(sha256(framed));
  auto seal = [&]() {
    item->set_data_object_id("paimon-manifest:" + toHex(sha256(source->SerializeAsString())));
    item->set_split_id(toHex(sha256(item->connector_id() + '\0' + item->source_id() + '\0' +
        item->source_snapshot() + '\0' + item->data_object_id() + '\0' + item->opaque_location() + '\0' +
        "0" + '\0' + "1234")));
  };
  seal();
  EXPECT_THROW(taskConfigFromRequest(original), std::runtime_error);
  const auto qualified = taskConfigFromRequest(original, admission);
  ASSERT_EQ(qualified.splits.size(), 1);
  ASSERT_NE(qualified.splits.front().exact_source, nullptr);
  EXPECT_FALSE(qualified.splits.front().file_system_config);
  object->set_version_id("new-version");
  EXPECT_THROW(taskConfigFromRequest(original, admission), std::invalid_argument);
  object->set_version_id("original-version");
  object->set_scope_sha256(std::string(32, 'x'));
  seal();
  EXPECT_THROW(taskConfigFromRequest(original, admission), std::invalid_argument);
  object->set_scope_sha256(sha256(framed));
  item->set_source_id("lakehouse.db.orders$partitions");
  seal();
  EXPECT_THROW(taskConfigFromRequest(original, admission), std::runtime_error);
  schema->set_schema_json(R"({"id":2,"fields":[],"partitionDefaultName":"missing"})");
  seal();
  EXPECT_TRUE(taskConfigFromRequest(original, admission).splits.front().exact_source);
  manifest->mutable_snapshot()->set_sha256(std::string(32, 'z'));
  seal();
  EXPECT_THROW(taskConfigFromRequest(original, admission), std::runtime_error);

  accepted->set_table_root("s3://other/warehouse/orders");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::invalid_argument);
  accepted->set_table_root("s3://bucket/warehouse/orders");
  data->set_opaque_location("s3://bucket/warehouse/orders/snapshot/snapshot-7");
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::runtime_error);
  data->set_opaque_location(locator);
  system->set_kind(proto::SystemTableSplitDetail::PAIMON_SNAPSHOTS);
  EXPECT_THROW(taskConfigFromRequest(request, admission), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesPinnedPaimonTagAndRejectsIdentityDrift) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request, proto::FILE_FORMAT_METADATA_JSON);
  const std::string location = "s3://warehouse/db/orders/tag/tag-v1";
  data_split->set_connector_id("paimon");
  data_split->set_source_id("db.orders$tags");
  data_split->set_source_snapshot(std::string(64, 'a'));
  data_split->set_data_object_id(location);
  data_split->set_opaque_location(location);
  data_split->set_start_offset(0);
  data_split->set_length(256);
  ASSERT_TRUE(data_split->has_file_detail());
  auto detail = data_split->file_detail();
  detail.mutable_system_table()->set_kind(proto::SystemTableSplitDetail::PAIMON_TAGS);
  detail.mutable_system_table()->set_tag_name("v1");
  detail.mutable_system_table()->set_object_sha256(std::string(32, 'b'));
  *data_split->mutable_file_detail() = detail;

  auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(parsed.splits.size(), 1U);
  EXPECT_EQ(parsed.splits.front().system_table, split::SystemTableKind::PAIMON_TAGS);
  EXPECT_EQ(parsed.splits.front().system_table_tag_name, "v1");

  detail.mutable_system_table()->set_tag_name("v2");
  *data_split->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  detail.mutable_system_table()->set_tag_name("v1");
  detail.mutable_system_table()->set_snapshot_id(7);
  *data_split->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesPinnedPaimonOptionsAndRejectsSchemaDrift) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request, proto::FILE_FORMAT_METADATA_JSON);
  const std::string location = "s3://warehouse/db/orders/schema/schema-2";
  data_split->set_connector_id("paimon");
  data_split->set_source_id("db.orders$options");
  data_split->set_source_snapshot(std::string(64, 'a'));
  data_split->set_data_object_id(location);
  data_split->set_opaque_location(location);
  data_split->set_start_offset(0);
  data_split->set_length(256);
  ASSERT_TRUE(data_split->has_file_detail());
  auto detail = data_split->file_detail();
  detail.mutable_system_table()->set_kind(proto::SystemTableSplitDetail::PAIMON_OPTIONS);
  detail.mutable_system_table()->set_schema_id(2);
  detail.mutable_system_table()->set_object_sha256(std::string(32, 'b'));
  *data_split->mutable_file_detail() = detail;

  auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(parsed.splits.size(), 1U);
  EXPECT_EQ(parsed.splits.front().system_table, split::SystemTableKind::PAIMON_OPTIONS);
  ASSERT_TRUE(parsed.splits.front().system_table_schema_id.has_value());
  EXPECT_EQ(parsed.splits.front().system_table_schema_id.value(), 2);

  detail.mutable_system_table()->set_schema_id(3);
  *data_split->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesPinnedPaimonSchemasAndRejectsWrongObject) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request, proto::FILE_FORMAT_METADATA_JSON);
  const std::string location = "s3://warehouse/db/orders/schema/schema-0";
  data_split->set_connector_id("paimon");
  data_split->set_source_id("db.orders$schemas");
  data_split->set_source_snapshot(std::string(64, 'a'));
  data_split->set_data_object_id(location);
  data_split->set_opaque_location(location);
  data_split->set_start_offset(0);
  data_split->set_length(256);
  ASSERT_TRUE(data_split->has_file_detail());
  auto detail = data_split->file_detail();
  detail.mutable_system_table()->set_kind(proto::SystemTableSplitDetail::PAIMON_SCHEMAS);
  detail.mutable_system_table()->set_schema_id(0);
  detail.mutable_system_table()->set_object_sha256(std::string(32, 'b'));
  *data_split->mutable_file_detail() = detail;

  auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(parsed.splits.size(), 1U);
  EXPECT_EQ(parsed.splits.front().system_table, split::SystemTableKind::PAIMON_SCHEMAS);
  EXPECT_EQ(parsed.splits.front().system_table_schema_id.value(), 0);

  detail.mutable_system_table()->set_schema_id(1);
  *data_split->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesLocalPaimonBranchDirectoryAndRejectsWrongIdentity) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request, proto::FILE_FORMAT_METADATA_DIRECTORY);
  const std::string location = "file:/warehouse/db/orders/branch/branch-feature%20beta";
  data_split->set_connector_id("paimon");
  data_split->set_source_id("db.orders$branches");
  data_split->set_source_snapshot(std::string(64, 'a'));
  data_split->set_data_object_id(location);
  data_split->set_opaque_location(location);
  data_split->set_start_offset(0);
  data_split->set_length(0);
  ASSERT_TRUE(data_split->has_file_detail());
  auto detail = data_split->file_detail();
  detail.mutable_system_table()->set_kind(proto::SystemTableSplitDetail::PAIMON_BRANCHES);
  detail.mutable_system_table()->set_branch_name("feature beta");
  detail.mutable_system_table()->set_directory_mtime_ms(1700000000123);
  detail.mutable_system_table()->set_directory_device(2);
  detail.mutable_system_table()->set_directory_inode(42);
  detail.mutable_system_table()->set_directory_zone_offset_seconds(8 * 3600);
  *data_split->mutable_file_detail() = detail;

  auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(parsed.splits.size(), 1U);
  EXPECT_EQ(parsed.splits.front().system_table, split::SystemTableKind::PAIMON_BRANCHES);
  EXPECT_EQ(parsed.splits.front().system_table_branch_name, "feature beta");
  EXPECT_EQ(parsed.splits.front().system_table_directory_mtime_ms, 1700000000123);
  EXPECT_EQ(parsed.splits.front().system_table_directory_device, 2);
  EXPECT_EQ(parsed.splits.front().system_table_directory_inode, 42);
  EXPECT_EQ(parsed.splits.front().system_table_directory_zone_offset_seconds, 8 * 3600);

  detail.mutable_system_table()->set_branch_name("other");
  *data_split->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  detail.mutable_system_table()->set_branch_name("feature beta");
  detail.mutable_system_table()->set_object_sha256(std::string(32, 'x'));
  *data_split->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  detail.mutable_system_table()->clear_object_sha256();
  detail.mutable_system_table()->set_directory_zone_offset_seconds(19 * 3600);
  *data_split->mutable_file_detail() = detail;
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsDuplicateDataSplitIdentity) {
  auto request = validRequest();
  auto* first = addFileSplit(request);
  auto* duplicate = request.add_splits();
  duplicate->CopyFrom(*first);
  duplicate->set_data_object_id("object-2");
  duplicate->set_opaque_location("/data/part-1.parquet");

  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesPaimonAndOrcDetails) {
  auto request = validRequest();
  auto* split = addFileSplit(request, proto::FILE_FORMAT_ORC);
  split->set_connector_id("paimon");
  split->set_opaque_location("/data/l0.orc");
  split->set_start_offset(0);
  split->set_length(4096);
  ASSERT_TRUE(split->has_file_detail());
  auto detail = split->file_detail();
  auto* paimon = detail.mutable_paimon();
  paimon->mutable_merge_policy()->set_remove_record_on_delete(true);
  paimon->set_read_mode(proto::PAIMON_READ_MODE_CHANGELOG);
  paimon->set_merge_engine(proto::PAIMON_MERGE_ENGINE_PARTIAL_UPDATE);
  paimon->set_changelog_producer(proto::PAIMON_CHANGELOG_PRODUCER_INPUT);
  paimon->add_primary_keys("pk");
  paimon->set_needs_merge(true);
  auto* file = paimon->add_lsm_levels()->add_files();
  file->set_opaque_location("/data/l0.orc");
  file->set_file_format(proto::FILE_FORMAT_ORC);
  file->set_file_size(4096);
  file->mutable_scan()->set_physical_rows(100);
  file->mutable_scan()->set_row_end(100);
  file->mutable_scan()->mutable_schema_evolution();
  *split->mutable_file_detail() = detail;

  auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_TRUE(config.splits.front().paimon.has_value());
  EXPECT_EQ(config.splits.front().file_format, split::FileFormatType::ORC);
  EXPECT_EQ(config.splits.front().paimon->merge_engine, "partial_update");
  EXPECT_TRUE(config.splits.front().paimon->changelog_mode);
  EXPECT_TRUE(config.splits.front().paimon->needs_merge);
  EXPECT_TRUE(config.splits.front().paimon->remove_record_on_delete);
  EXPECT_EQ(
      config.splits.front().paimon->lsm_levels.front().files.front().file_path,
      "/data/l0.orc");
  EXPECT_TRUE(config.splits.front().paimon->lsm_levels.front().files.front().lance_read_unit.empty());

  split->set_length(4095);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

void bindPaimonVectorStorage(proto::TaskRequest& request, proto::DataSplit& data) {
  auto* catalog = data.mutable_catalog();
  catalog->set_connector_provider("paimon");
  catalog->set_catalog_name("lakehouse");
  catalog->set_catalog_incarnation_id("catalog-incarnation-1");
  catalog->set_catalog_revision(7);
  catalog->mutable_configuration_fingerprint()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(std::string(32, 'c'));
  auto* storage = request.add_worker_local_storage_bindings();
  *storage->mutable_catalog() = *catalog;
  storage->set_tenant_id(request.security().tenant_id());
  storage->set_warehouse_uri("/data");
}

TEST(ParseTaskConfigTest, RetainsPaimonDeletionReferenceWithoutSerializingParquetSplit) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request);
  data_split->set_connector_id("paimon");
  auto* detail = data_split->mutable_file_detail();
  auto* paimon = detail->mutable_paimon();
  paimon->set_read_mode(proto::PAIMON_READ_MODE_PRIMARY_KEY);
  paimon->set_merge_engine(proto::PAIMON_MERGE_ENGINE_DEDUPLICATE);
  paimon->set_changelog_producer(proto::PAIMON_CHANGELOG_PRODUCER_NONE);
  paimon->set_deletion_vectors_enabled(true);
  paimon->mutable_merge_policy();
  auto* scan = detail->mutable_physical_file_scan();
  scan->set_physical_rows(100);
  auto* deletion = scan->mutable_deletion_vector();
  deletion->set_opaque_location("/data/delete/positions.dv");
  deletion->set_byte_length(512);
  deletion->set_byte_offset(32);
  deletion->set_physical_rows(100);

  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  bindPaimonVectorStorage(request, *data_split);
  const auto config = parseTaskConfig(serializeRaw(request));

  ASSERT_EQ(config.splits.size(), 1U);
  const auto& parsed = config.splits.front();
  ASSERT_TRUE(parsed.paimon);
  ASSERT_TRUE(parsed.deletion_vector);
  EXPECT_EQ(parsed.deletion_vector->SerializeAsString(), deletion->SerializeAsString());
  EXPECT_TRUE(parsed.lance_read_unit.empty());
  EXPECT_FALSE(parsed.index_hints);
  EXPECT_EQ(parsed.paimon_vector_deadline_epoch_ms, request.deadline_epoch_ms());
  EXPECT_EQ(parsed.storage_binding, request.worker_local_storage_bindings(0).SerializeAsString());
  deletion->set_opaque_location("/delete/positions.dv");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
}

TEST(ParseTaskConfigTest, PaimonMergeMemberInheritsOriginalDeadlineWithoutTopLevelVector) {
  auto request = validRequest();
  auto* data = addFileSplit(request);
  data->set_connector_id("paimon");
  data->set_start_offset(0);
  bindPaimonVectorStorage(request, *data);
  auto* paimon = data->mutable_file_detail()->mutable_paimon();
  paimon->mutable_merge_policy();
  paimon->set_read_mode(proto::PAIMON_READ_MODE_PRIMARY_KEY);
  paimon->set_merge_engine(proto::PAIMON_MERGE_ENGINE_DEDUPLICATE);
  paimon->set_changelog_producer(proto::PAIMON_CHANGELOG_PRODUCER_NONE);
  paimon->set_needs_merge(true);
  paimon->add_primary_keys("id");
  auto* level = paimon->add_lsm_levels();
  auto* primary = level->add_files();
  primary->set_opaque_location(data->opaque_location());
  primary->set_file_format(proto::FILE_FORMAT_PARQUET);
  primary->set_file_size(data->length());
  primary->mutable_scan()->set_physical_rows(3);
  primary->mutable_scan()->set_row_end(3);
  primary->mutable_scan()->mutable_schema_evolution();
  auto* other = level->add_files();
  *other = *primary;
  other->set_file_format(proto::FILE_FORMAT_LANCE);
  other->set_opaque_location("/data/l1.lance");
  auto* deletion = other->mutable_scan()->mutable_deletion_vector();
  deletion->set_opaque_location("/data/delete/positions.dv");
  deletion->set_byte_length(24);
  deletion->set_physical_rows(3);
  const auto config = parseTaskConfig(serializeRaw(request));
  const auto& parsed = config.splits.front();
  EXPECT_FALSE(parsed.deletion_vector);
  ASSERT_TRUE(parsed.paimon);
  ASSERT_TRUE(parsed.paimon->lsm_levels.front().files.at(1).deletion_vector);
  EXPECT_EQ(parsed.paimon_vector_deadline_epoch_ms, request.deadline_epoch_ms());
  EXPECT_EQ(parsed.storage_binding, request.worker_local_storage_bindings(0).SerializeAsString());
  other->set_file_format(proto::FILE_FORMAT_PARQUET);
  other->set_opaque_location("/data/l1.parquet");
  const auto parquet = parseTaskConfig(serializeRaw(request));
  const auto& member = parquet.splits.front().paimon->lsm_levels.front().files.at(1);
  ASSERT_TRUE(member.deletion_vector);
  EXPECT_EQ(member.deletion_vector->SerializeAsString(), deletion->SerializeAsString());
  EXPECT_TRUE(member.lance_read_unit.empty());
  other->mutable_scan()->set_row_start(1);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  other->mutable_scan()->set_row_start(0);
  deletion->set_opaque_location("/other/positions.dv");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
}

TEST(ParseTaskConfigTest, ParsesCanonicalLanceSplit) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request, proto::FILE_FORMAT_LANCE);
  data_split->set_opaque_location("/data/items.lance");

  const auto config = parseTaskConfig(serializeRaw(request));

  ASSERT_EQ(config.splits.size(), 1U);
  const auto& parsed = config.splits.front();
  EXPECT_EQ(parsed.file_format, split::FileFormatType::LANCE);
  EXPECT_EQ(parsed.file_path, "/data/items.lance");
  EXPECT_EQ(parsed.table_name, "catalog.schema.items");
  EXPECT_EQ(parsed.source_snapshot, "123");
  EXPECT_EQ(parsed.data_object_id, "object-1");
  EXPECT_FALSE(parsed.storage_binding.empty());
  proto::FileSplitDetail read;
  ASSERT_TRUE(read.ParseFromString(parsed.lance_read_unit));
  const auto& partition = read.scan_partition();
  EXPECT_EQ(partition.partition_id(), 42u);
  EXPECT_EQ(partition.physical_rows(), 100u);
}

TEST(ParseTaskConfigTest, LancePartitionAndWorkerLocalStorageFailClosed) {
  auto request = validRequest();
  auto* split = addFileSplit(request, proto::FILE_FORMAT_LANCE);
  split->set_opaque_location("/data/items.lance");
  const auto valid = request;
  request.clear_worker_local_storage_bindings();
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  request = valid;
  request.mutable_worker_local_storage_bindings(0)->set_tenant_id("tenant-b");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  request = valid;
  request.mutable_splits(0)->set_opaque_location("/data-other/items.lance");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  request = valid;
  request.mutable_splits(0)->set_start_offset(1);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request = valid;
  auto* duplicate = request.add_splits();
  *duplicate = request.splits(0);
  duplicate->set_split_id("different-split-id");
  duplicate->set_data_object_id("different-object-id");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, UnqualifiedOssCannotFallThroughToS3OrLocalStorage) {
  google::protobuf::RepeatedPtrField<proto::ObjectStoreExecutionBinding> bindings;
  auto* binding = bindings.Add();
  binding->mutable_catalog()->set_catalog_name("lake");
  binding->set_tenant_id("tenant");
  for (const std::string root : {"/warehouse", "s3://bucket/warehouse", "oss://bucket/warehouse"}) {
    binding->set_warehouse_uri(root);
    binding->mutable_oss();
    for (const bool mixed : {false, true}) {
      if (mixed) binding->mutable_s3();
      else binding->clear_s3();
      EXPECT_THROW(pangrova::resource::validateStorageLocation(*binding, root + "/object"),
                   std::invalid_argument);
      EXPECT_THROW(pangrova::resource::requireWorkerLocalStorage(bindings, binding->catalog(), "tenant", ""),
                   std::invalid_argument);
    }
  }
  // Even a configured provider cannot be selected against a different or missing warehouse.
  binding->clear_s3();
  auto* settings = binding->mutable_oss();
  settings->set_endpoint("https://localhost:9443");
  settings->set_region("cn-hangzhou");
  settings->set_tls_enabled(true);
  for (const auto* warehouse : {"/warehouse", "s3://bucket/warehouse", "oss://"}) {
    binding->set_warehouse_uri(warehouse);
    EXPECT_THROW(pangrova::resource::requireWorkerLocalStorage(bindings, binding->catalog(), "tenant", ""),
                 std::invalid_argument);
  }
  binding->set_warehouse_uri("oss://bucket/warehouse");
  binding->clear_oss();
  EXPECT_THROW(pangrova::resource::requireWorkerLocalStorage(bindings, binding->catalog(), "tenant", ""),
               std::invalid_argument);
}

TEST(ParseTaskConfigTest, BucketRootWarehouseRetainsExactCatalogContainment) {
  proto::ObjectStoreExecutionBinding binding;
  binding.set_warehouse_uri("s3://warehouse");
  EXPECT_NO_THROW(pangrova::resource::validateStorageLocation(binding, "s3://warehouse/db/items.lance"));
  binding.set_warehouse_uri("s3://warehouse/");
  EXPECT_NO_THROW(pangrova::resource::validateStorageLocation(binding, "s3://warehouse/db/items.lance"));
  for (const auto& invalid : {"s3://warehouse", "s3://warehouse/", "s3://other/db/items.lance",
                             "s3://warehouse/../other/items.lance", "s3://warehouse/%2e%2e/items.lance",
                             "s3://warehouse/db%2fitems.lance", "s3://warehouse/db%00items.lance",
                             "s3:///items.lance", "s3://"}) {
    EXPECT_THROW(pangrova::resource::validateStorageLocation(binding, invalid), std::invalid_argument) << invalid;
  }
  binding.set_warehouse_uri("s3://warehouse/catalog");
  EXPECT_NO_THROW(pangrova::resource::validateStorageLocation(binding, "s3://warehouse/catalog/db/items.lance"));
  EXPECT_THROW(pangrova::resource::validateStorageLocation(binding, "s3://warehouse/catalog-other/items.lance"),
               std::invalid_argument);
}

TEST(ParseTaskConfigTest, RejectsUnpinnedLanceSplit) {
  auto request = validRequest();
  auto* data_split = addFileSplit(request, proto::FILE_FORMAT_LANCE);
  data_split->set_source_snapshot("latest");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  data_split->set_source_snapshot("0");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsUntypedOrMalformedSplitDetail) {
  auto request = validRequest();
  auto* split = request.add_splits();
  split->set_split_id("split-1");
  split->set_connector_id("iceberg");
  split->set_opaque_location("/data/file.parquet");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  auto unspecified = validRequest();
  addFileSplit(unspecified, proto::FILE_FORMAT_UNSPECIFIED);
  EXPECT_THROW(parseTaskConfig(serializeRaw(unspecified)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesResourceWriteShuffleAndResultOptions) {
  auto request = validRequest();
  auto* grant = request.mutable_resource_grant();
  grant->set_grant_id("grant-1");
  grant->set_native_memory_bytes(512ULL * 1024 * 1024);
  grant->set_shuffle_buffer_bytes(16ULL * 1024 * 1024);
  grant->set_cpu_slots(8);
  grant->set_spill_bytes(256ULL * 1024 * 1024);
  auto* options = request.mutable_execution_options();
  (*options->mutable_session_properties())["velox.max_drivers"] = "8";
  auto* write = options->mutable_write();
  write->set_target_table("lakehouse.db.orders");
  write->set_write_mode("OVERWRITE");
  write->set_file_format(proto::FILE_FORMAT_PARQUET);
  write->set_target_file_size(128LL * 1024 * 1024);
  write->add_partition_spec("day=2026-09-19");
  write->add_partition_spec("region=cn");
  addConnectorWriteBinding(write);
  auto* shuffle = options->mutable_shuffle();
  shuffle->set_serde(proto::BATCH_SERDE_ARROW_BATCH);
  shuffle->set_compression_codec("zstd");
  shuffle->set_batch_size(1024);
  shuffle->set_persistence_mode(
      proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_DISK);
  shuffle->set_partition_count(16);
  shuffle->add_partition_key_indices(2);
  options->set_direct_result_output(true);

  auto config = parseTaskConfig(serializeRaw(request));
  EXPECT_EQ(config.resource_limit.max_memory_bytes, 512LL * 1024 * 1024);
  EXPECT_EQ(config.resource_limit.max_shuffle_buffer_bytes, 16LL * 1024 * 1024);
  EXPECT_EQ(config.resource_limit.max_threads, 8);
  EXPECT_EQ(config.resource_limit.max_spill_bytes, 256LL * 1024 * 1024);
  EXPECT_EQ(config.session_properties.at("velox.max_drivers"), "8");
  EXPECT_EQ(config.write_config.target_table, "lakehouse.db.orders");
  EXPECT_EQ(config.write_config.write_mode, "OVERWRITE");
  EXPECT_EQ(config.write_config.partition_spec,
            std::vector<std::string>({"day=2026-09-19", "region=cn"}));
  EXPECT_EQ(config.write_config.file_format,
            split::FileFormatType::PARQUET);
  EXPECT_EQ(config.write_config.target_file_size, 128LL * 1024 * 1024);
  EXPECT_EQ(config.num_shuffle_partitions, 16);
  EXPECT_EQ(config.shuffle_batch_serde, proto::BATCH_SERDE_ARROW_BATCH);
  EXPECT_EQ(config.shuffle_compression_codec, "zstd");
  EXPECT_EQ(config.shuffle_batch_size, 1024);
  EXPECT_EQ(config.shuffle_persistence_mode,
            proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_DISK);
  EXPECT_FALSE(config.shuffle_execution.has_value());
  ASSERT_EQ(config.shuffle_partition_key_indices.size(), 1U);
  EXPECT_EQ(config.shuffle_partition_key_indices.front(), 2);
  EXPECT_TRUE(config.is_result_task);
}

TEST(ParseTaskConfigTest, ParsesAttemptBoundRemoteShuffleExecution) {
  auto request = remoteShuffleRequest();
  auto* shuffle = request.mutable_execution_options()->mutable_shuffle();
  shuffle->set_batch_size(2048);
  shuffle->set_partition_count(32);
  auto* binding = shuffle->mutable_execution_binding();
  binding->set_shuffle_id("shuffle-query-7-stage-3");
  binding->clear_endpoints();
  auto* tls_endpoint = binding->add_endpoints();
  tls_endpoint->set_host("shuffle-a.internal");
  tls_endpoint->set_port(9443);
  tls_endpoint->set_partition_start(0);
  tls_endpoint->set_partition_end(16);
  tls_endpoint->set_tls_identity("shuffle-a.internal");
  auto* plaintext_endpoint = binding->add_endpoints();
  plaintext_endpoint->set_host("10.0.0.12");
  plaintext_endpoint->set_port(9400);
  plaintext_endpoint->set_partition_start(16);
  plaintext_endpoint->set_partition_end(32);

  auto config = parseTaskConfig(serializeRaw(request));

  EXPECT_EQ(config.shuffle_persistence_mode,
            proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_REMOTE);
  ASSERT_TRUE(config.shuffle_execution.has_value());
  const auto& parsed = *config.shuffle_execution;
  EXPECT_EQ(parsed.shuffle_id, "shuffle-query-7-stage-3");
  EXPECT_EQ(parsed.plan_epoch, config.plan_epoch);
  EXPECT_EQ(parsed.owner_id, config.owner_id);
  EXPECT_EQ(parsed.owner_incarnation, config.owner_incarnation);
  EXPECT_EQ(parsed.owner_fencing_token, config.owner_fencing_token);
  ASSERT_EQ(parsed.endpoints.size(), 2U);
  EXPECT_EQ(parsed.endpoints[0].host, "shuffle-a.internal");
  EXPECT_EQ(parsed.endpoints[0].port, 9443);
  EXPECT_EQ(parsed.endpoints[0].partition_start, 0);
  EXPECT_EQ(parsed.endpoints[0].partition_end, 16);
  EXPECT_EQ(parsed.endpoints[0].tls_identity, "shuffle-a.internal");
  EXPECT_EQ(parsed.endpoints[1].host, "10.0.0.12");
  EXPECT_EQ(parsed.endpoints[1].port, 9400);
  EXPECT_TRUE(parsed.endpoints[1].tls_identity.empty());
}

TEST(ParseTaskConfigTest, RejectsShuffleWithoutResidentBufferGrant) {
  auto request = remoteShuffleRequest();
  request.mutable_resource_grant()->clear_shuffle_buffer_bytes();
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ParsesConnectorOwnedLanceWriteBinding) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_WRITE);
  auto* write = request.mutable_execution_options()->mutable_write();
  write->set_target_table("lakehouse.db.vectors");
  write->set_write_mode("INSERT");
  write->set_file_format(proto::FILE_FORMAT_LANCE);
  auto* lance = write->mutable_output_binding()->mutable_lance();
  lance->set_dataset_uri("s3://warehouse/db/vectors.lance");
  lance->set_operation(proto::LANCE_WRITE_OPERATION_APPEND);
  lance->set_expected_read_version(41);
  lance->mutable_schema_fence_sha256()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  lance->mutable_schema_fence_sha256()->set_digest(std::string(32, '\x5a'));
  lance->set_write_id("write-intent-123");
  lance->set_transaction_staging_prefix(
      "_pangrova/write-staging/write-intent-123/task-42-attempt-2");
  lance->set_generation("generation-9");

  addLanceCatalogFence(request);

  // Preserve the former positive-version APPEND as an explicit rejection:
  // a structural fixture cannot manufacture an accepted PostgreSQL base.
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  lance = write->mutable_output_binding()->mutable_lance();
  lance->set_operation(proto::LANCE_WRITE_OPERATION_CREATE);
  lance->set_expected_read_version(0);
  auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_TRUE(config.write_config.lance_output.has_value());
  const auto& binding = *config.write_config.lance_output;
  EXPECT_EQ(binding.dataset_uri, "s3://warehouse/db/vectors.lance");
  EXPECT_EQ(binding.operation, proto::LANCE_WRITE_OPERATION_CREATE);
  EXPECT_EQ(binding.expected_read_version, 0);
  EXPECT_TRUE(binding.accepted_base_snapshot.empty());
  EXPECT_EQ(binding.write_id, "write-intent-123");
  EXPECT_EQ(
      binding.transaction_staging_prefix,
      request.execution_options().write().output_binding().lance().transaction_staging_prefix());
  EXPECT_EQ(binding.write_column_names, std::vector<std::string>({"id"}));
  EXPECT_EQ(binding.generation, "generation-9");
  EXPECT_EQ(binding.schema_fence_sha256.front(), 0x5a);
  EXPECT_FALSE(binding.task_attempt.empty());
  proto::TaskAttemptId decoded;
  ASSERT_TRUE(decoded.ParseFromArray(
      binding.task_attempt.data(),
      static_cast<int>(binding.task_attempt.size())));
  EXPECT_EQ(decoded.SerializeAsString(), request.attempt().SerializeAsString());
}

TEST(ParseTaskConfigTest, ParsesIssuedPrivateOriginalArrowProducerWithExactScope) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_WRITE);
  request.mutable_resource_grant()->set_spill_bytes(8192);
  request.mutable_resource_grant()->set_object_store_write_bytes(8192);
  auto* write = request.mutable_execution_options()->mutable_write();
  write->set_target_table("lakehouse.db.vectors");
  write->set_write_mode("INSERT");
  write->set_file_format(proto::FILE_FORMAT_LANCE);
  auto* output = write->mutable_output_binding()->mutable_lance();
  output->set_dataset_uri("s3://warehouse/db/vectors.lance");
  output->set_operation(proto::LANCE_WRITE_OPERATION_CREATE);
  output->mutable_schema_fence_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  output->mutable_schema_fence_sha256()->set_digest(std::string(32, 'f'));
  output->set_write_id("write-intent-123");
  output->set_generation("generation-9");
  addLanceCatalogFence(request);
  output = write->mutable_output_binding()->mutable_lance();
  output->mutable_catalog()->set_connector_provider("lance");
  *request.mutable_worker_local_storage_bindings(0)->mutable_catalog() = output->catalog();
  auto* input = output->mutable_original_input_allocation();
  input->set_write_id(output->write_id());
  input->set_generation(output->generation());
  *input->mutable_dataset_schema_fence_sha256() = output->schema_fence_sha256();
  input->add_write_column_names("id");
  // Parser qualification checks canonical schema identity; the real Arrow
  // buffer is parsed by the actual writer's frozen-schema admission.
  input->set_logical_schema_ipc("original metadata-only IPC fixture");
  input->mutable_logical_schema_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  input->mutable_logical_schema_sha256()->set_digest(sha256(input->logical_schema_ipc()));
  input->set_maximum_rows(8);
  input->set_maximum_object_bytes(4096);
  input->set_maximum_total_bytes(8192);
  input->set_maximum_objects(2);
  auto* issued = output->mutable_original_input_task();
  *issued->mutable_task_attempt() = request.attempt();
  issued->mutable_logical_allocation_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  issued->mutable_logical_allocation_sha256()->set_digest(sha256(input->SerializeAsString()));
  auto* authority = issued->mutable_storage_authority();
  *authority->mutable_catalog() = output->catalog();
  const auto root = output->dataset_uri() + "/" + output->transaction_staging_prefix() + "/original-arrow";
  authority->set_root_uri(root);
  authority->set_require_s3_version(true);
  const std::string prefix = root.substr(std::string("s3://warehouse/").size());
  std::string framed;
  for (const auto value : std::array<std::string_view, 11>{"pangrova-object-route-v1",
      "artifact-generation-v2", "S3", "warehouse", prefix, "https://storage.example.invalid",
      "test-region", prefix, "true", "", ""}) {
    const auto length = static_cast<uint32_t>(value.size());
    for (int shift : {24, 16, 8, 0}) framed.push_back(static_cast<char>((length >> shift) & 0xff));
    framed.append(value);
  }
  authority->set_exact_revision_scope_sha256(sha256(framed));
  issued->add_object_uris(root + "/segment-0.arrow");
  issued->add_object_uris(root + "/segment-1.arrow");
  auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_TRUE(parsed.write_config.lance_output.has_value());
  ASSERT_TRUE(parsed.write_config.lance_output->original_input.has_value());
  EXPECT_EQ(parsed.write_config.lance_output->original_input->SerializeAsString(), output->SerializeAsString());

  // The eager input producer only writes its original private Arrow slots.
  // An accepted P2 base uses the same producer, while the stage independently
  // proves the actual extent successor. Incomplete retained inputs stay closed.
  output->set_operation(proto::LANCE_WRITE_OPERATION_APPEND);
  output->set_expected_read_version(42);
  auto* base = output->mutable_base_snapshot();
  base->set_closure_profile(proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
  base->set_dataset_uri(output->dataset_uri());
  base->set_version(output->expected_read_version());
  *base->mutable_catalog() = output->catalog();
  *base->mutable_physical_schema_sha256() = output->schema_fence_sha256();
  base->set_exact_revision_scope_sha256(std::string(32, 's'));
  base->set_tenant_id(request.security().tenant_id());
  parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_TRUE(parsed.write_config.lance_output->original_input.has_value());
  EXPECT_EQ(parsed.write_config.lance_output->expected_read_version, 42);
  EXPECT_EQ(parsed.write_config.lance_output->accepted_base_snapshot, base->SerializeAsString());
  EXPECT_EQ(parsed.write_config.lance_output->original_input->SerializeAsString(), output->SerializeAsString());

  // The original retained FILE source is still ordinary and independently
  // held. Only the destination uses the accepted typed APPEND profile.
  auto fileRequest = request;
  auto* fileTarget = fileRequest.mutable_execution_options()->mutable_write()->mutable_output_binding()->mutable_lance();
  auto* allocation = fileTarget->mutable_original_input_allocation();
  allocation->set_maximum_rows(1);
  fileTarget->mutable_base_snapshot()->set_table_id("original-blob-target");
  auto* file = allocation->mutable_retained_file();
  file->mutable_source_snapshot()->set_dataset_uri("s3://warehouse/db/original-file-source.lance");
  file->mutable_source_snapshot()->set_table_id("original-file-source");
  file->mutable_source_snapshot()->set_tenant_id(fileRequest.security().tenant_id());
  file->mutable_source_snapshot()->set_version(1);
  file->mutable_source_snapshot()->set_exact_revision_scope_sha256(std::string(32, 'i'));
  file->set_execution_id(fileRequest.attempt().query_or_job_id());
  file->set_source_hold_id("stage-file-read:" + file->execution_id());
  file->set_file_publication_id("12345678-1234-1234-1234-123456789abc");
  file->set_exact_locator("pangrova-blob://exact/fixture");
  file->set_source_schema("db"); file->set_source_table("original-file-source");
  file->set_source_column("file"); file->set_destination_column("id"); file->set_mime_type("application/octet-stream");
  auto* revision = file->mutable_revision();
  revision->set_provider(proto::ExactObjectRevisionRef::PROVIDER_S3);
  revision->set_scope_sha256(std::string(32, 'v')); revision->set_object_key("fixture/file");
  revision->set_version_id("retained-exact-version"); revision->set_size_bytes(3);
  file->mutable_content_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  file->mutable_content_sha256()->set_digest(sha256("abc"));
  auto* fileIssued = fileTarget->mutable_original_input_task();
  fileIssued->mutable_logical_allocation_sha256()->set_digest(sha256(allocation->SerializeAsString()));
  auto* local = fileRequest.mutable_worker_local_retained_file();
  local->set_local_file_path("/tmp/retained-file-fixture/source.blob");
  local->set_pre_native_read_bytes(3);
  local->mutable_input_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  local->mutable_input_sha256()->set_digest(sha256(file->SerializeAsString()));
  fileRequest.mutable_resource_grant()->set_spill_bytes(16384);
  fileRequest.mutable_resource_grant()->set_object_store_read_bytes(16384);
  auto fileParsed = parseTaskConfig(serializeRaw(fileRequest));
  ASSERT_TRUE(fileParsed.write_config.lance_output.has_value());
  EXPECT_EQ(fileParsed.write_config.lance_output->retained_file_path, local->local_file_path());
  auto wrongFile = fileRequest;
  auto* wrong = wrongFile.mutable_execution_options()->mutable_write()->mutable_output_binding()->mutable_lance();
  wrong->mutable_original_input_allocation()->mutable_retained_file()->mutable_source_snapshot()->set_table_id(
      wrong->base_snapshot().table_id());
  EXPECT_THROW(parseTaskConfig(serializeRaw(wrongFile)), std::invalid_argument);
  wrongFile = fileRequest;
  wrongFile.clear_worker_local_retained_file();
  EXPECT_THROW(parseTaskConfig(serializeRaw(wrongFile)), std::invalid_argument);

  // The Arrow producer admits the exact original retained media envelope;
  // the stage independently verifies actual cryptographic DATA/MEDIA membership.
  auto mediaRequest = request;
  auto* mediaTarget = mediaRequest.mutable_execution_options()->mutable_write()->mutable_output_binding()->mutable_lance();
  auto* mediaAllocation = mediaTarget->mutable_original_input_allocation();
  mediaAllocation->set_maximum_rows(1);
  auto* media = mediaAllocation->mutable_retained_media();
  media->set_execution_id(mediaRequest.attempt().query_or_job_id());
  media->set_source_hold_id("original-blob-write:" + media->execution_id() + ":generation:0:attempt:retained-media");
  media->set_destination_column("id");
  media->set_range_offset(1); media->set_range_length(2);
  media->mutable_range_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  media->mutable_range_sha256()->set_digest(sha256("ab"));
  auto* cell = media->mutable_selection();
  *cell->mutable_accepted_snapshot() = mediaTarget->base_snapshot();
  cell->set_closure_profile(proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
  cell->set_extent_role_sha256(std::string(32, 'r'));
  cell->set_field_name("id"); cell->set_field_id(7);
  cell->mutable_extent_root()->set_version(42);
  cell->mutable_extent_root()->set_blob_field_id(7);
  cell->mutable_extent_pack()->set_relative_path("_pangrova/blob-extents/fixture.bin");
  cell->add_descriptor_objects()->set_relative_path("data/descriptor.lance");
  auto* dataProof = cell->add_member_proofs();
  dataProof->set_role(3); dataProof->set_relative_path("data/descriptor.lance");
  media->mutable_payload()->set_relative_path("_blobs/member.bin");
  media->mutable_payload_member_proof()->set_role(4);
  media->mutable_payload_member_proof()->set_relative_path("_blobs/member.bin");
  auto* plan = media->mutable_original_plan();
  plan->set_sdk_joined(true);
  auto* descriptor = plan->mutable_blob_descriptor();
  descriptor->set_placement(proto::LANCE_BLOB_PLACEMENT_MANAGED);
  descriptor->set_relative_path("_blobs/member.bin"); descriptor->set_length(8);
  const auto refreshMedia = [](auto& value) {
    auto* target = value.mutable_execution_options()->mutable_write()->mutable_output_binding()->mutable_lance();
    target->mutable_original_input_task()->mutable_logical_allocation_sha256()->set_digest(
        sha256(target->original_input_allocation().SerializeAsString()));
  };
  refreshMedia(mediaRequest);
  EXPECT_TRUE(parseTaskConfig(serializeRaw(mediaRequest)).write_config.lance_output->original_input.has_value());
  media->set_external_reference(true);
  refreshMedia(mediaRequest);
  EXPECT_TRUE(parseTaskConfig(serializeRaw(mediaRequest)).write_config.lance_output->original_input.has_value());
  media->set_external_reference(false);
  media->clear_payload_member_proof();
  refreshMedia(mediaRequest);
  EXPECT_THROW(parseTaskConfig(serializeRaw(mediaRequest)), std::invalid_argument);
  *media->mutable_payload() = cell->descriptor_objects(0);
  descriptor->set_placement(proto::LANCE_BLOB_PLACEMENT_INLINE);
  descriptor->set_relative_path(media->payload().relative_path());
  refreshMedia(mediaRequest);
  EXPECT_TRUE(parseTaskConfig(serializeRaw(mediaRequest)).write_config.lance_output->original_input.has_value());
  media->mutable_payload_member_proof()->set_role(3);
  refreshMedia(mediaRequest);
  EXPECT_THROW(parseTaskConfig(serializeRaw(mediaRequest)), std::invalid_argument);

  const auto reject = [&](auto mutate) {
    auto bad = request;
    auto* target = bad.mutable_execution_options()->mutable_write()->mutable_output_binding()->mutable_lance();
    mutate(target);
    EXPECT_THROW(parseTaskConfig(serializeRaw(bad)), std::invalid_argument);
  };
  reject([](auto* target) { target->clear_original_input_allocation(); });
  reject([](auto* target) { target->clear_original_input_task(); });
  reject([](auto* target) {
    target->clear_original_input_allocation();
    target->clear_original_input_task();
  });
  reject([](auto* target) { target->mutable_ordinary_file(); });
  reject([](auto* target) { target->mutable_original_input_allocation()->mutable_retained_media(); });
  reject([](auto* target) { target->mutable_original_input_allocation()->mutable_retained_file(); });
  reject([](auto* target) { target->set_operation(proto::LANCE_WRITE_OPERATION_OVERWRITE); });
  reject([](auto* target) { target->set_expected_read_version(0); });
  reject([](auto* target) { target->mutable_base_snapshot()->set_version(41); });
  reject([](auto* target) { target->mutable_base_snapshot()->set_tenant_id("foreign-tenant"); });
  reject([](auto* target) { target->mutable_base_snapshot()->clear_exact_revision_scope_sha256(); });
  reject([](auto* target) {
    target->mutable_base_snapshot()->set_closure_profile(static_cast<proto::LanceSourceClosureProfile>(1));
  });
}

TEST(ParseTaskConfigTest, LanceWriteBindingFailsClosed) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_WRITE);
  auto* write = request.mutable_execution_options()->mutable_write();
  write->set_target_table("lakehouse.db.vectors");
  write->set_write_mode("INSERT");
  write->set_file_format(proto::FILE_FORMAT_LANCE);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  auto* lance = write->mutable_output_binding()->mutable_lance();
  lance->set_dataset_uri("s3://warehouse/db/vectors.lance");
  lance->set_operation(proto::LANCE_WRITE_OPERATION_APPEND);
  lance->set_expected_read_version(0);
  lance->mutable_schema_fence_sha256()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  lance->mutable_schema_fence_sha256()->set_digest(std::string(32, '\x5a'));
  lance->set_write_id("write-intent-123");
  lance->set_transaction_staging_prefix(
      "_pangrova/write-staging/write-intent-123/task-42-attempt-2");
  lance->set_generation("generation-9");
  addLanceCatalogFence(request);
  lance = write->mutable_output_binding()->mutable_lance();
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  lance->set_expected_read_version(41);
  lance->set_operation(proto::LANCE_WRITE_OPERATION_OVERWRITE);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  write->set_write_mode("OVERWRITE");
  lance->mutable_schema_fence_sha256()->set_digest("short");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  lance->mutable_schema_fence_sha256()->set_digest(std::string(32, '\x5a'));
  lance->set_transaction_staging_prefix("../other-write");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, LanceRejectsCatalogColumnsAndAttemptStagingMutation) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_WRITE);
  auto* write = request.mutable_execution_options()->mutable_write();
  write->set_write_mode("INSERT");
  write->set_file_format(proto::FILE_FORMAT_LANCE);
  auto* lance = write->mutable_output_binding()->mutable_lance();
  lance->set_dataset_uri("s3://warehouse/vectors.lance");
  lance->set_operation(proto::LANCE_WRITE_OPERATION_APPEND);
  lance->set_expected_read_version(1);
  lance->mutable_schema_fence_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  lance->mutable_schema_fence_sha256()->set_digest(std::string(32, 'x'));
  lance->set_write_id("write-intent-123");
  lance->set_generation("generation-9");
  addLanceCatalogFence(request);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::invalid_argument);
  lance = write->mutable_output_binding()->mutable_lance();
  lance->set_operation(proto::LANCE_WRITE_OPERATION_CREATE);
  lance->set_expected_read_version(0);
  auto valid = request;
  EXPECT_NO_THROW(parseTaskConfig(serializeRaw(valid)));
  request.mutable_execution_options()->mutable_write()->mutable_output_binding()
      ->mutable_lance()->mutable_catalog()->set_catalog_revision(0);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request = valid;
  request.mutable_execution_options()->mutable_write()->mutable_output_binding()
      ->mutable_lance()->set_write_column_names(0, "other");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  request = valid;
  request.mutable_attempt()->set_attempt_id(request.attempt().attempt_id() + 1);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

class ParseTaskConfigLanceWriteTest : public lance::test::LanceDatasetTestFixture {
 protected:
  std::vector<uint8_t> writeRows(const lance::LanceWriterConfig& config,
      const facebook::velox::RowTypePtr& type, const std::vector<int64_t>& values) {
    auto ids = facebook::velox::BaseVector::create(facebook::velox::BIGINT(), values.size(), pool_.get());
    for (size_t index = 0; index < values.size(); ++index) {
      ids->asFlatVector<int64_t>()->set(index, values[index]);
    }
    auto rows = std::make_shared<facebook::velox::RowVector>(pool_.get(), type, nullptr,
        values.size(), std::vector<facebook::velox::VectorPtr>{ids});
    lance::LanceBatchWriter writer(pool_, type, config);
    writer.writeBatch(rows);
    return writer.finish();
  }

  proto::TaskRequest requestFor(const lance::LanceWriterConfig& config) {
    auto request = validRequest();
    if (!request.mutable_attempt()->ParseFromArray(config.taskAttempt.data(), config.taskAttempt.size())) {
      throw std::runtime_error("Malformed actual PostgreSQL-issued task attempt");
    }
    request.set_task_kind(proto::TASK_KIND_WRITE);
    request.mutable_security()->set_principal("lance-fixture-writer");
    request.mutable_security()->set_tenant_id(config.tenantId);
    auto* write = request.mutable_execution_options()->mutable_write();
    write->set_write_mode("INSERT");
    write->set_file_format(proto::FILE_FORMAT_LANCE);
    *write->mutable_output_binding() = pangrova::test::LanceManagedSourceTestAuthority::allocationBinding(config);
    // The catalog binding is the immutable template; allocation also returns
    // the exact Java-derived prefix for this already-issued complete attempt.
    write->mutable_output_binding()->mutable_lance()->set_transaction_staging_prefix(config.transactionStagingPrefix);
    if (!request.add_worker_local_storage_bindings()->ParseFromString(config.storageBinding)) {
      throw std::runtime_error("Malformed actual catalog storage binding");
    }
    return request;
  }
};

TEST_F(ParseTaskConfigLanceWriteTest, PgAcceptedAppendBindingRoundTripsAndWritesExactHistoricalBase) {
  const auto type = facebook::velox::ROW({"id"}, {facebook::velox::BIGINT()});
  const auto path = (tmpDir_ / "append.lance").string();
  const auto create = createConfig(path, "parser-create", type);
  ASSERT_EQ(commitFragment(create, writeRows(create, type, {71, 72})), 1);
  const auto accepted = pangrova::test::LanceManagedSourceTestAuthority::reference(path, 1);
  const auto append = createConfig(path, "parser-append", type, lance::LanceWriteOperation::kAppend, 1);
  const auto request = requestFor(append);
  const auto parsed = parseTaskConfig(serializeRaw(request));
  ASSERT_TRUE(parsed.write_config.lance_output.has_value());
  const auto& binding = *parsed.write_config.lance_output;
  EXPECT_EQ(binding.dataset_uri, path);
  EXPECT_EQ(binding.operation, proto::LANCE_WRITE_OPERATION_APPEND);
  EXPECT_EQ(binding.expected_read_version, 1);
  EXPECT_EQ(binding.write_id, append.writeId);
  EXPECT_EQ(binding.transaction_staging_prefix, append.transactionStagingPrefix);
  EXPECT_EQ(binding.write_column_names, std::vector<std::string>({"id"}));
  EXPECT_EQ(binding.generation, append.generation);
  EXPECT_EQ(binding.schema_fence_sha256, append.schemaFenceSha256);
  EXPECT_EQ(binding.task_attempt, append.taskAttempt);
  EXPECT_EQ(binding.storage_binding, append.storageBinding);
  EXPECT_EQ(binding.accepted_base_snapshot, append.acceptedBaseSnapshot);
  proto::AcceptedSourceSnapshotRef base;
  ASSERT_TRUE(base.ParseFromString(binding.accepted_base_snapshot));
  EXPECT_EQ(base.SerializeAsString(), accepted.SerializeAsString());
  EXPECT_EQ(base.catalog().SerializeAsString(), request.execution_options().write().output_binding().lance().catalog().SerializeAsString());
  EXPECT_EQ(base.accepted_origin_catalog_revision(), accepted.accepted_origin_catalog_revision());
  EXPECT_EQ(base.tenant_id(), append.tenantId);
  EXPECT_EQ(base.table_id(), accepted.table_id());
  EXPECT_EQ(base.table_generation(), accepted.table_generation());
  EXPECT_EQ(base.version(), 1);
  EXPECT_EQ(base.manifest_sha256().digest(), accepted.manifest_sha256().digest());
  EXPECT_EQ(base.physical_schema_sha256().digest(), accepted.physical_schema_sha256().digest());
  EXPECT_EQ(base.manifest_relative_path(), accepted.manifest_relative_path());
  EXPECT_EQ(base.membership_id(), accepted.membership_id());
  auto missing = request;
  missing.mutable_execution_options()->mutable_write()->mutable_output_binding()->mutable_lance()->clear_base_snapshot();
  EXPECT_THROW(parseTaskConfig(serializeRaw(missing)), std::invalid_argument);
  auto different = request;
  different.mutable_execution_options()->mutable_write()->mutable_output_binding()->mutable_lance()->mutable_base_snapshot()->set_version(2);
  EXPECT_THROW(parseTaskConfig(serializeRaw(different)), std::invalid_argument);
  auto consumer = append;
  consumer.outputPath = binding.dataset_uri;
  consumer.operation = static_cast<lance::LanceWriteOperation>(binding.operation);
  consumer.expectedReadVersion = binding.expected_read_version;
  consumer.acceptedBaseSnapshot = binding.accepted_base_snapshot;
  consumer.schemaFenceSha256 = binding.schema_fence_sha256;
  consumer.writeId = binding.write_id;
  consumer.generation = binding.generation;
  consumer.transactionStagingPrefix = binding.transaction_staging_prefix;
  consumer.taskAttempt = binding.task_attempt;
  consumer.storageBinding = binding.storage_binding;
  ASSERT_EQ(commitFragment(consumer, writeRows(consumer, type, {73})), 2);
  EXPECT_EQ(pangrova::test::LanceManagedSourceTestAuthority::reference(path, 1).SerializeAsString(), accepted.SerializeAsString());
  std::vector<int64_t> actual;
  pangrova::test::PartitionedTestDatasetReader reader(pool_.get(), type, path, 2, {"id"});
  while (auto rows = reader.next(16)) {
    auto* ids = rows->childAt(0)->asFlatVector<int64_t>();
    for (facebook::velox::vector_size_t index = 0; index < rows->size(); ++index) actual.push_back(ids->valueAt(index));
  }
  std::sort(actual.begin(), actual.end());
  EXPECT_EQ(actual, std::vector<int64_t>({71, 72, 73}));
}

TEST(ParseTaskConfigTest, GenericWriteBindingFailsClosed) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_WRITE);
  auto* write = request.mutable_execution_options()->mutable_write();
  write->set_target_table("lakehouse.db.orders");
  write->set_write_mode("INSERT");
  write->set_file_format(proto::FILE_FORMAT_PARQUET);

  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  addConnectorWriteBinding(write);
  EXPECT_NO_THROW(parseTaskConfig(serializeRaw(request)));

  write->mutable_output_binding()
      ->mutable_connector()
      ->mutable_output_handle()
      ->set_payload("mutated-after-checksum");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  addConnectorWriteBinding(write);
  write->mutable_output_binding()
      ->mutable_connector()
      ->mutable_catalog()
      ->set_catalog_revision(0);
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsRemoteShuffleWithoutCompleteBinding) {
  auto missing_binding = remoteShuffleRequest();
  missing_binding.mutable_execution_options()->mutable_shuffle()
      ->clear_execution_binding();
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(missing_binding)), std::runtime_error);

  auto missing_shuffle_id = remoteShuffleRequest();
  missing_shuffle_id.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->clear_shuffle_id();
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(missing_shuffle_id)), std::runtime_error);

  auto missing_endpoints = remoteShuffleRequest();
  missing_endpoints.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->clear_endpoints();
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(missing_endpoints)), std::runtime_error);

  auto missing_owner = remoteShuffleRequest();
  missing_owner.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->clear_execution_owner();
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(missing_owner)), std::runtime_error);

  auto invalid_endpoint = remoteShuffleRequest();
  invalid_endpoint.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->mutable_endpoints(0)->set_port(0);
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(invalid_endpoint)), std::runtime_error);

  auto missing_capability = remoteShuffleRequest();
  missing_capability.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->clear_write_capability();
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(missing_capability)), std::runtime_error);

  auto expired_capability = remoteShuffleRequest();
  expired_capability.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->mutable_write_capability()
      ->set_expires_at_epoch_ms(1);
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(expired_capability)), std::runtime_error);

  auto coverage_gap = remoteShuffleRequest();
  coverage_gap.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->mutable_endpoints(0)
      ->set_partition_end(7);
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(coverage_gap)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsRemoteShuffleAttemptIdentityDrift) {
  auto epoch_drift = remoteShuffleRequest();
  epoch_drift.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->set_plan_epoch(12);
  EXPECT_THROW(parseTaskConfig(serializeRaw(epoch_drift)), std::runtime_error);

  auto owner_id_drift = remoteShuffleRequest();
  owner_id_drift.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->mutable_execution_owner()
      ->set_owner_id("coordinator-b");
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(owner_id_drift)), std::runtime_error);

  auto incarnation_drift = remoteShuffleRequest();
  incarnation_drift.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->mutable_execution_owner()
      ->set_owner_incarnation("process-b");
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(incarnation_drift)), std::runtime_error);

  auto fence_drift = remoteShuffleRequest();
  fence_drift.mutable_execution_options()->mutable_shuffle()
      ->mutable_execution_binding()->mutable_execution_owner()
      ->set_fencing_token(18);
  EXPECT_THROW(parseTaskConfig(serializeRaw(fence_drift)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsNonRemoteShuffleExecutionBinding) {
  auto request = validRequest();
  auto* shuffle =
      request.mutable_execution_options()->mutable_shuffle();
  shuffle->set_serde(proto::BATCH_SERDE_ARROW_BATCH);
  shuffle->set_compression_codec("zstd");
  shuffle->set_batch_size(1024);
  shuffle->set_persistence_mode(
      proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_DISK);
  shuffle->set_partition_count(8);
  auto* binding = shuffle->mutable_execution_binding();
  binding->set_shuffle_id("unexpected-shuffle");
  binding->set_plan_epoch(request.attempt().plan_epoch());
  *binding->mutable_execution_owner() = request.attempt().execution_owner();
  auto* endpoint = binding->add_endpoints();
  endpoint->set_host("shuffle-a.internal");
  endpoint->set_port(9400);

  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
}

TEST(ParseTaskConfigTest, CanonicalShuffleCodecsAndSignedRowLimitAreAdmittedExactly) {
  for (const auto* codec : {"none", "lz4", "zstd"}) {
    auto request = remoteShuffleRequest();
    request.mutable_execution_options()->mutable_shuffle()->set_compression_codec(codec);
    const auto config = parseTaskConfig(serializeRaw(request));
    EXPECT_EQ(config.shuffle_compression_codec, codec);
    EXPECT_EQ(config.shuffle_batch_serde, proto::BATCH_SERDE_ARROW_BATCH);
    EXPECT_EQ(config.shuffle_batch_size, 1024);
  }
  for (const auto* codec : {"NONE", "LZ4", "ZSTD", "snappy", "", " none"}) {
    auto request = remoteShuffleRequest();
    request.mutable_execution_options()->mutable_shuffle()->set_compression_codec(codec);
    EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  }
  for (const auto rows : {0U, 2147483648U, 4294967295U}) {
    auto request = remoteShuffleRequest();
    request.mutable_execution_options()->mutable_shuffle()->set_batch_size(rows);
    EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  }
  for (const auto serde : {0, 1, 99}) {
    auto request = remoteShuffleRequest();
    request.mutable_execution_options()->mutable_shuffle()->set_serde(static_cast<proto::BatchSerde>(serde));
    EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  }
  auto request = remoteShuffleRequest();
  request.mutable_execution_options()->mutable_shuffle()->set_batch_size(2147483647U);
  EXPECT_EQ(parseTaskConfig(serializeRaw(request)).shuffle_batch_size, 2147483647);
}

TEST(ParseTaskConfigTest, PreservesCanonicalOperatorBindingAndBudgets) {
  auto request = validRequest();
  auto* binding = addExactBinding(request);

  auto config = parseTaskConfig(serializeRaw(request));

  ASSERT_EQ(config.operator_bindings.size(), 1U);
  EXPECT_EQ(config.operator_bindings.at("topk-1").SerializeAsString(),
            binding->SerializeAsString());
  EXPECT_EQ(config.resource_limit.max_candidate_rows, 25);
  EXPECT_EQ(config.resource_limit.max_candidate_bytes, 1024 * 1024);
}

TEST(ParseTaskConfigTest, PreservesGovernedAiInvocationBudget) {
  auto request = validRequest();
  auto* binding = addAiBinding(request);

  auto config = parseTaskConfig(serializeRaw(request));

  ASSERT_EQ(config.operator_bindings.size(), 1U);
  EXPECT_EQ(config.operator_bindings.at("ai-invoke-1").SerializeAsString(),
            binding->SerializeAsString());
  EXPECT_EQ(config.resource_limit.max_provider_concurrency, 2);
  EXPECT_EQ(config.resource_limit.max_provider_items, 64);
  EXPECT_EQ(config.resource_limit.max_provider_request_bytes, 64'000);
  EXPECT_EQ(config.resource_limit.max_provider_response_bytes, 32'000);

  auto missing_operator_budget = request;
  missing_operator_budget.mutable_operator_bindings(0)
      ->mutable_resources()
      ->clear_provider_items();
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(missing_operator_budget)),
      std::runtime_error);

  auto missing_output_contract = request;
  missing_output_contract.mutable_operator_bindings(0)
      ->mutable_model()->clear_output_type();
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(missing_output_contract)),
      std::runtime_error);

  auto insufficient_grant = request;
  insufficient_grant.mutable_resource_grant()->set_provider_items(63);
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(insufficient_grant)),
      std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsReuseOfNonDeterministicModelInvocations) {
  auto request = validRequest();
  request.mutable_security()->set_policy_context_hash("secured-plan-sha256");
  auto* binding = addAiBinding(request);
  auto* reuse = binding->mutable_reuse_policy();
  reuse->set_enabled(true);
  reuse->set_ttl_ms(60'000);
  reuse->set_max_entries(10'000);
  reuse->set_max_bytes(64 * 1024 * 1024);
  reuse->set_similarity_threshold(0.98);
  reuse->set_key_dimension(256);
  reuse->set_require_complete(true);

  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);

  auto exact_threshold = request;
  exact_threshold.mutable_operator_bindings(0)
      ->mutable_reuse_policy()->set_similarity_threshold(1.0);
  EXPECT_THROW(parseTaskConfig(serializeRaw(exact_threshold)), std::runtime_error);

  auto without_reuse = request;
  without_reuse.mutable_operator_bindings(0)->clear_reuse_policy();
  auto config = parseTaskConfig(serializeRaw(without_reuse));
  EXPECT_FALSE(config.operator_bindings.at("ai-invoke-1").has_reuse_policy());
  EXPECT_EQ(config.policy_context_hash, "secured-plan-sha256");
  EXPECT_FALSE(config.dependency_scope_hash.empty());
  EXPECT_FALSE(config.dependency_version_hash.empty());

  auto missing_policy_identity = request;
  missing_policy_identity.mutable_security()->clear_policy_context_hash();
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(missing_policy_identity)),
      std::runtime_error);

  auto unsafe_threshold = request;
  unsafe_threshold.mutable_operator_bindings(0)
      ->mutable_reuse_policy()->set_similarity_threshold(0.5);
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(unsafe_threshold)), std::runtime_error);

  auto incomplete = request;
  incomplete.mutable_operator_bindings(0)
      ->mutable_reuse_policy()->set_require_complete(false);
  EXPECT_THROW(parseTaskConfig(serializeRaw(incomplete)), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsUnsafeOrUnbudgetedOperatorBindings) {
  auto duplicate = validRequest();
  addExactBinding(duplicate);
  addExactBinding(duplicate);
  duplicate.mutable_resource_grant()->set_candidate_rows(50);
  EXPECT_THROW(parseTaskConfig(serializeRaw(duplicate)), std::runtime_error);

  auto deadline_drift = validRequest();
  addExactBinding(deadline_drift)->mutable_execution_policy()
      ->set_deadline_epoch_ms(1);
  EXPECT_THROW(parseTaskConfig(serializeRaw(deadline_drift)), std::runtime_error);

  auto insufficient = validRequest();
  addExactBinding(insufficient, "topk-1", 25);
  insufficient.mutable_resource_grant()->set_candidate_rows(24);
  EXPECT_THROW(parseTaskConfig(serializeRaw(insufficient)), std::runtime_error);

  auto unknown = validRequest();
  addExactBinding(unknown)->mutable_capability()->set_capability_id(
      "pangrova.retrieval.unknown");
  EXPECT_THROW(parseTaskConfig(serializeRaw(unknown)), std::runtime_error);
}

TEST(ParseTaskConfigTest, ValidatesGenericArtifactFormatAndObjectIdentity) {
  auto request = validRequest();
  addFileSplit(request);
  auto* binding = addExactBinding(request);
  *binding->mutable_capability() =
      pangrova::capability::diskAnnRetrievalDescriptor().ref();
  addValidArtifact(binding);
  addVersionedIndexRead(request);
  auto legacy = request;
  auto* legacy_artifact = legacy.mutable_operator_bindings(0)->mutable_artifacts(0);
  legacy_artifact->clear_original_index_storage();
  for (auto& object : *legacy_artifact->mutable_split_objects()) {
    object.clear_exact_revision();
    object.clear_s3_version_id();
  }
  signArtifact(legacy_artifact);
  legacy.clear_worker_local_storage_bindings();
  EXPECT_THROW(taskConfigFromRequest(legacy, kIndexAdmissionDigest), std::runtime_error);
  auto no_local = request;
  no_local.clear_worker_local_storage_bindings();
  EXPECT_ANY_THROW(taskConfigFromRequest(no_local, kIndexAdmissionDigest));

  auto config = taskConfigFromRequest(request, kIndexAdmissionDigest);
  ASSERT_EQ(config.operator_bindings.at("topk-1").artifacts_size(), 1);

  auto missing_format = request;
  missing_format.mutable_operator_bindings(0)->mutable_artifacts(0)->clear_format();
  EXPECT_THROW(taskConfigFromRequest(missing_format, kIndexAdmissionDigest), std::runtime_error);

  auto duplicate_ordinal = request;
  auto* artifact = duplicate_ordinal.mutable_operator_bindings(0)
                       ->mutable_artifacts(0);
  auto first = artifact->split_objects(0);
  auto* duplicate = artifact->add_split_objects();
  duplicate->CopyFrom(first);
  duplicate->set_object_id("index-1:part-1");
  signArtifact(artifact);
  EXPECT_THROW(taskConfigFromRequest(duplicate_ordinal, kIndexAdmissionDigest), std::runtime_error);

  auto tampered = request;
  tampered.mutable_operator_bindings(0)
      ->mutable_artifacts(0)
      ->mutable_split_objects(0)
      ->set_row_count(11);
  EXPECT_THROW(taskConfigFromRequest(tampered, kIndexAdmissionDigest), std::runtime_error);
}

TEST(ParseTaskConfigTest, ValidatesSharedArtifactDependencyCanonicalVector) {
  auto request = validRequest();
  addFileSplit(request);
  auto* binding = addExactBinding(request);
  *binding->mutable_capability() =
      pangrova::capability::diskAnnRetrievalDescriptor().ref();
  addValidArtifact(binding);
  addVersionedIndexRead(request);
  auto* artifact = binding->mutable_artifacts(0);
  artifact->clear_dependencies();
  const std::vector<std::array<std::string, 3>> dependencies = {
      {"A", "id", "v1"},
      {"AA", "id", "v1"},
      {"B", "i", "v2"},
      {"B", "id", "v1"},
      {"\xEE\x80\x80", "prefix", "v1"},       // U+E000
      {"\xF0\x90\x80\x80", "prefix", "v1"},  // U+10000
  };
  for (const auto& [kind, id, version] : dependencies) {
    auto* dependency = artifact->add_dependencies();
    dependency->set_kind(kind);
    dependency->set_id(id);
    dependency->set_version(version);
  }
  signDependencySet(artifact);
  signArtifact(artifact);

  EXPECT_EQ(
      toHex(artifact->dependency_set_checksum().digest()),
      "9e4739f5cda65f336924f1d0fc609b448cb2c5080df0f6c3ab7065d48af5ab79");
  EXPECT_NO_THROW(taskConfigFromRequest(request, kIndexAdmissionDigest));

  auto utf16_order = request;
  auto* reordered = utf16_order.mutable_operator_bindings(0)
                        ->mutable_artifacts(0);
  reordered->mutable_dependencies()->SwapElements(4, 5);
  signDependencySet(reordered);
  signArtifact(reordered);
  EXPECT_THROW(
      taskConfigFromRequest(utf16_order, kIndexAdmissionDigest), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsArtifactDependencyUnicodeControls) {
  auto request = validRequest();
  addFileSplit(request);
  auto* binding = addExactBinding(request);
  *binding->mutable_capability() =
      pangrova::capability::diskAnnRetrievalDescriptor().ref();
  addValidArtifact(binding);
  addVersionedIndexRead(request);
  auto* artifact = binding->mutable_artifacts(0);

  artifact->mutable_dependencies(0)->set_id(std::string("id\0bad", 6));
  signDependencySet(artifact);
  signArtifact(artifact);
  EXPECT_THROW(taskConfigFromRequest(request, kIndexAdmissionDigest), std::runtime_error);

  artifact->mutable_dependencies(0)->set_id("id\xC2\x85");  // U+0085
  signDependencySet(artifact);
  signArtifact(artifact);
  EXPECT_THROW(taskConfigFromRequest(request, kIndexAdmissionDigest), std::runtime_error);
}

TEST(ParseTaskConfigTest, RejectsArtifactWritesOutsideImplementedBackgroundCapability) {
  auto foreground = validRequest();
  auto* foreground_binding = addExactBinding(foreground);
  auto* output = foreground_binding->mutable_output_artifact();
  output->set_artifact_id("index-1");
  output->set_artifact_type("SEARCH_INDEX");
  output->set_generation("7");
  output->set_source_id("catalog.schema.items");
  output->set_source_snapshot("snapshot-7");
  output->set_staging_uri("s3://bucket/index-1/7/staging/page-0");
  output->mutable_format()->set_format_id("pangrova.index.inverted");
  output->mutable_format()->set_major_version(1);
  output->mutable_format()->set_schema_sha256(std::string(32, '\0'));
  output->set_publication_fencing_token(
      foreground.attempt().fencing_token());
  output->set_work_unit_id("page-0");
  output->set_idempotency_key("job-1:page-0");
  output->add_expected_source_object_ids("object-1");
  EXPECT_THROW(parseTaskConfig(serializeRaw(foreground)), std::runtime_error);

  auto background = validRequest();
  background.set_task_kind(proto::TASK_KIND_BACKGROUND_BUILD);
  addFileSplit(background);
  auto* background_binding = addExactBinding(background);
  background_binding->mutable_execution_policy()->clear_approximation();
  background_binding->mutable_execution_policy()->set_idempotency_key(
      "job-1:page-0");
  *background_binding->mutable_output_artifact() = *output;
  EXPECT_THROW(parseTaskConfig(serializeRaw(background)), std::runtime_error);
}

TEST(ParseTaskConfigTest, AcceptsFencedBudgetedDiskAnnBackgroundBuild) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_BACKGROUND_BUILD);
  addFileSplit(request);
  auto* grant = request.mutable_resource_grant();
  grant->set_grant_id("artifact-grant");
  grant->set_cpu_slots(2);
  grant->set_native_memory_bytes(64 * 1024 * 1024);
  grant->set_spill_bytes(64 * 1024 * 1024);
  grant->set_object_store_read_bytes(64 * 1024 * 1024);
  grant->set_object_store_write_bytes(64 * 1024 * 1024);

  auto* binding = request.add_operator_bindings();
  binding->set_plan_node_id("artifact-build-1");
  *binding->mutable_capability() =
      pangrova::capability::diskAnnArtifactBuildDescriptor().ref();
  auto* policy = binding->mutable_execution_policy();
  policy->set_coverage_policy(proto::COVERAGE_POLICY_REQUIRE_COMPLETE);
  policy->set_fallback_policy(proto::FALLBACK_POLICY_FORBID);
  policy->set_retry_class(proto::RETRY_CLASS_IDEMPOTENT);
  policy->set_deadline_epoch_ms(request.deadline_epoch_ms());
  policy->set_idempotency_key("job-1:page-0:generation-7");
  binding->mutable_resources()->set_object_store_read_bytes(
      64 * 1024 * 1024);
  binding->mutable_resources()->set_object_store_write_bytes(
      64 * 1024 * 1024);

  auto* output = binding->mutable_output_artifact();
  output->set_artifact_id("index-1");
  output->set_artifact_type("VECTOR_INDEX");
  output->set_generation("7");
  output->set_source_id("catalog.schema.items");
  output->set_source_snapshot("123");
  output->set_staging_uri("s3://bucket/index-1/7/staging/page-0");
  *output->mutable_format() = pangrova::capability::diskAnnArtifactFormat();
  *output->mutable_row_locator() =
      pangrova::capability::physicalRowLocatorContract();
  output->add_expected_source_object_ids("object-1");
  output->set_publication_fencing_token(request.attempt().fencing_token());
  output->set_work_unit_id("page-0");
  output->set_idempotency_key(policy->idempotency_key());
  output->set_work_kind(proto::ARTIFACT_WORK_KIND_SOURCE_MAP);
  addArtifactProvenance(output);
  auto* dimension = output->add_properties();
  dimension->set_name("dimension");
  dimension->mutable_value()->set_int64_value(768);

  EXPECT_ANY_THROW(taskConfigFromRequest(request, kIndexAdmissionDigest));
  addVersionedIndexWrite(request, *output);
  const auto config = taskConfigFromRequest(request, kIndexAdmissionDigest);
  EXPECT_EQ(config.task_type, proto::TASK_KIND_BACKGROUND_BUILD);
  EXPECT_EQ(config.resource_limit.max_object_store_write_bytes,
            64 * 1024 * 1024);
  ASSERT_EQ(config.operator_bindings.size(), 1);
  EXPECT_TRUE(config.operator_bindings.at("artifact-build-1")
                  .has_output_artifact());

  auto export_request = request;
  export_request.set_task_kind(proto::TASK_KIND_BACKGROUND_EXPORT);
  export_request.mutable_operator_bindings(0)
      ->mutable_output_artifact()
      ->set_execution_kind(proto::ARTIFACT_EXECUTION_KIND_EXPORT);
  export_request.clear_worker_local_storage_bindings();
  export_request.mutable_operator_bindings(0)->mutable_output_artifact()->clear_storage_authority();
  EXPECT_THROW(taskConfigFromRequest(export_request, kIndexAdmissionDigest), std::runtime_error);
}

TEST(ParseTaskConfigTest, TypedRetainedSinkAllowsOnlyOriginalGeneratedOverlaysAndSeparateSourceGrant) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_BACKGROUND_EXPORT);
  auto* sink = request.add_operator_bindings();
  sink->set_plan_node_id("typed-sink");
  *sink->mutable_capability() = pangrova::capability::typedTabularExportDescriptor().ref();
  sink->mutable_output_artifact()->mutable_tabular_output_schema();
  sink->mutable_output_artifact()->add_tabular_output_logical_types();
  sink->mutable_resources()->set_object_store_read_bytes(100);
  auto* overlay = request.add_operator_bindings();
  overlay->set_plan_node_id("generated");
  *overlay->mutable_capability() = pangrova::capability::generatedValuesBackgroundOverlayDescriptor().ref();
  overlay->mutable_resources()->set_object_store_read_bytes(70);
  auto* artifact = overlay->add_artifacts();
  artifact->set_artifact_type("GENERATED_COLUMN_VALUES");
  *artifact->mutable_format() = pangrova::capability::generatedValuesArtifactFormat();
  *artifact->mutable_row_locator() = pangrova::capability::physicalRowLocatorContract();
  request.mutable_resource_grant()->set_object_store_read_bytes(370);
  ASSERT_EQ(pangrova::jni::retained::retainedTerminalSink(request), sink);
  EXPECT_EQ(pangrova::jni::retained::exactSourceReadGrant(request), 200);
  auto insufficient = request;
  insufficient.mutable_resource_grant()->set_object_store_read_bytes(169);
  EXPECT_THROW(pangrova::jni::retained::exactSourceReadGrant(insufficient), std::runtime_error);
  auto unrelated = request;
  *unrelated.mutable_operator_bindings(1)->mutable_capability() =
      pangrova::capability::generatedValuesOverlayDescriptor().ref();
  EXPECT_EQ(pangrova::jni::retained::retainedTerminalSink(unrelated), nullptr);
  auto duplicate = request;
  duplicate.mutable_operator_bindings(1)->set_plan_node_id("typed-sink");
  EXPECT_EQ(pangrova::jni::retained::retainedTerminalSink(duplicate), nullptr);
  auto extra_output = request;
  extra_output.mutable_operator_bindings(1)->mutable_output_artifact();
  EXPECT_EQ(pangrova::jni::retained::retainedTerminalSink(extra_output), nullptr);
}

TEST(ParseTaskConfigTest, AcceptsOnlyRelationalWorkUnitTabularExports) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_BACKGROUND_EXPORT);
  addFileSplit(request);
  auto* grant = request.mutable_resource_grant();
  grant->set_grant_id("tabular-export-grant");
  grant->set_cpu_slots(2);
  grant->set_native_memory_bytes(64 * 1024 * 1024);
  grant->set_spill_bytes(64 * 1024 * 1024);
  grant->set_object_store_read_bytes(64 * 1024 * 1024);
  grant->set_object_store_write_bytes(64 * 1024 * 1024);
  auto* binding = request.add_operator_bindings();
  binding->set_plan_node_id("tabular-export");
  *binding->mutable_capability() =
      pangrova::capability::tabularExportDescriptor().ref();
  auto* policy = binding->mutable_execution_policy();
  policy->set_coverage_policy(proto::COVERAGE_POLICY_REQUIRE_COMPLETE);
  policy->set_fallback_policy(proto::FALLBACK_POLICY_FORBID);
  policy->set_retry_class(proto::RETRY_CLASS_IDEMPOTENT);
  policy->set_deadline_epoch_ms(request.deadline_epoch_ms());
  policy->set_idempotency_key("job:stage:partition:generation");
  binding->mutable_resources()->set_object_store_write_bytes(64 * 1024 * 1024);
  binding->mutable_resources()->set_object_store_read_bytes(64 * 1024 * 1024);
  auto* output = binding->mutable_output_artifact();
  output->set_artifact_id("tabular-result");
  output->set_artifact_type("TABULAR_EXPORT");
  output->set_generation("7");
  output->set_source_id("authorized-relation");
  output->set_source_snapshot("exact-dependency-set");
  output->set_staging_uri("s3://bucket/exports/job/stage/partition");
  *output->mutable_format() = pangrova::capability::tabularExportFormat();
  output->set_publication_fencing_token(request.attempt().fencing_token());
  output->set_work_unit_id("stage-1-partition-0");
  output->set_output_scope_id(output->work_unit_id());
  output->set_idempotency_key(policy->idempotency_key());
  output->set_work_kind(proto::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION);
  addArtifactProvenance(output);
  output->set_execution_kind(proto::ARTIFACT_EXECUTION_KIND_EXPORT);

  const auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(config.operator_bindings.size(), 1);
  EXPECT_EQ(config.operator_bindings.at("tabular-export").output_artifact().work_kind(),
            proto::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION);

  // An actual relational export output can consume immutable sources from
  // more than one table. Its primary source remains the existing job anchor.
  auto vector = request;
  auto* second = addFileSplit(vector);
  second->set_split_id("split-2");
  second->set_data_object_id("object-2");
  second->set_source_id("catalog.schema.other");
  second->set_source_snapshot("456");
  second->set_opaque_location("/data/part-1.parquet");
  auto* ordered = vector.mutable_operator_bindings(0)->mutable_output_artifact();
  ordered->set_artifact_id("training-dataset/vector");
  ordered->set_source_id("catalog.schema.items");
  ordered->set_source_snapshot("123");
  ordered->set_staging_uri("/warehouse/exports/vector");
  ordered->set_empty_partition_policy(proto::ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS);
  ordered->set_tabular_output_cohort(proto::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1);
  auto* frozen = ordered->mutable_tabular_output_schema();
  frozen->add_names("id");
  frozen->mutable_struct_()->add_types()->mutable_i64()->set_nullability(
      substrait::Type::NULLABILITY_REQUIRED);
  auto* storage = vector.add_worker_local_storage_bindings();
  auto* catalog = storage->mutable_catalog();
  catalog->set_catalog_name("catalog");
  catalog->set_catalog_revision(1);
  catalog->set_catalog_incarnation_id("deployment-vector");
  catalog->set_connector_provider("iceberg");
  catalog->mutable_configuration_fingerprint()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(std::string(32, 'c'));
  storage->set_tenant_id(vector.security().tenant_id());
  storage->set_warehouse_uri("/warehouse");
  auto* authority = ordered->mutable_storage_authority();
  *authority->mutable_catalog() = *catalog;
  authority->set_root_uri(ordered->staging_uri());
  ordered->clear_dependencies();
  auto* left = ordered->add_dependencies();
  left->set_kind("SOURCE_SNAPSHOT");
  left->set_id("catalog.schema.items");
  left->set_version("123");
  auto* right = ordered->add_dependencies();
  right->set_kind("SOURCE_SNAPSHOT");
  right->set_id("catalog.schema.other");
  right->set_version("456");
  auto* output_schema = ordered->add_dependencies();
  output_schema->set_kind("TABULAR_OUTPUT_SCHEMA");
  output_schema->set_id("named-struct-v1");
  output_schema->set_version(toHex(sha256(frozen->SerializeAsString())));
  signDependencySet(ordered);

  const auto vector_config = parseTaskConfig(serializeRaw(vector));
  const auto& vector_output = vector_config.operator_bindings.at("tabular-export").output_artifact();
  ASSERT_EQ(vector_output.dependencies_size(), 3);
  EXPECT_EQ(vector_output.dependencies(0).version(), "123");
  EXPECT_EQ(vector_output.dependencies(1).version(), "456");

  // PostgreSQL issues the first leased page at attempt zero with positive owner and task fences.
  auto initial = vector;
  initial.clear_splits();
  addRetainedIcebergInput(initial);
  initial.mutable_attempt()->set_attempt_id(0);
  auto* retained = initial.mutable_operator_bindings(0)->mutable_output_artifact();
  retained->set_source_id(initial.splits(0).source_id());
  retained->set_source_snapshot(initial.splits(0).source_snapshot());
  retained->mutable_dependencies(0)->set_id(retained->source_id());
  retained->mutable_dependencies(0)->set_version(retained->source_snapshot());
  retained->mutable_dependencies(1)->set_id("lake.db.secondary");
  signDependencySet(retained);
  EXPECT_THROW(parseTaskConfig(serializeRaw(initial)), std::runtime_error);
  initial.mutable_resource_grant()->set_object_store_read_bytes(resource::test::fixture::kSize);
  const auto first = parseTaskConfig(serializeRaw(initial));
  ASSERT_EQ(first.splits.size(), 1U);
  EXPECT_TRUE(first.splits.front().exact_source);
  EXPECT_EQ(first.attempt_id, 0);
  initial.mutable_attempt()->clear_fencing_token();
  EXPECT_THROW(parseTaskConfig(serializeRaw(initial)), std::runtime_error);

  auto physical_locator = request;
  *physical_locator.mutable_operator_bindings(0)->mutable_output_artifact()->mutable_row_locator() =
      pangrova::capability::physicalRowLocatorContract();
  EXPECT_THROW(parseTaskConfig(serializeRaw(physical_locator)), std::runtime_error);
  auto unbounded_read = request;
  unbounded_read.mutable_resource_grant()->clear_object_store_read_bytes();
  EXPECT_THROW(parseTaskConfig(serializeRaw(unbounded_read)), std::runtime_error);
  auto fabricated_source = request;
  fabricated_source.mutable_operator_bindings(0)->mutable_output_artifact()
      ->add_expected_source_object_ids("object-1");
  EXPECT_THROW(parseTaskConfig(serializeRaw(fabricated_source)), std::runtime_error);
  auto wrong_scope = request;
  wrong_scope.mutable_operator_bindings(0)->mutable_output_artifact()->set_output_scope_id("other-partition");
  EXPECT_THROW(parseTaskConfig(serializeRaw(wrong_scope)), std::runtime_error);
  auto legacy_source_map = request;
  auto* legacy = legacy_source_map.mutable_operator_bindings(0)->mutable_output_artifact();
  legacy->set_work_kind(proto::ARTIFACT_WORK_KIND_SOURCE_MAP);
  legacy->set_source_id("catalog.schema.items");
  legacy->set_source_snapshot("123");
  legacy->clear_output_scope_id();
  legacy->add_expected_source_object_ids("object-1");
  EXPECT_THROW(parseTaskConfig(serializeRaw(legacy_source_map)), std::runtime_error);
}

TEST(ParseTaskConfigTest, AcceptsGovernedEmbeddingAndOneArtifactSink) {
  auto request = validRequest();
  request.set_task_kind(proto::TASK_KIND_BACKGROUND_BUILD);
  addFileSplit(request);
  auto* grant = request.mutable_resource_grant();
  grant->set_grant_id("embedding-artifact-grant");
  grant->set_cpu_slots(2);
  grant->set_native_memory_bytes(64 * 1024 * 1024);
  grant->set_spill_bytes(64 * 1024 * 1024);
  grant->set_object_store_read_bytes(64 * 1024 * 1024);
  grant->set_object_store_write_bytes(64 * 1024 * 1024);

  auto* invocation = addAiBinding(request);
  *invocation->mutable_capability() =
      pangrova::capability::aiEmbeddingDescriptor().ref();
  invocation->mutable_capability()->clear_implementation_build_id();
  setEmbeddingOutputType(invocation, 768);

  auto* sink = request.add_operator_bindings();
  sink->set_plan_node_id("artifact-build-1");
  *sink->mutable_capability() =
      pangrova::capability::diskAnnArtifactBuildDescriptor().ref();
  auto* policy = sink->mutable_execution_policy();
  policy->set_coverage_policy(proto::COVERAGE_POLICY_REQUIRE_COMPLETE);
  policy->set_fallback_policy(proto::FALLBACK_POLICY_FORBID);
  policy->set_retry_class(proto::RETRY_CLASS_IDEMPOTENT);
  policy->set_deadline_epoch_ms(request.deadline_epoch_ms());
  policy->set_idempotency_key("job-1:page-0:artifact-build-1");
  sink->mutable_resources()->set_object_store_read_bytes(64 * 1024 * 1024);
  sink->mutable_resources()->set_object_store_write_bytes(64 * 1024 * 1024);
  auto* output = sink->mutable_output_artifact();
  output->set_artifact_id("index-1");
  output->set_artifact_type("VECTOR_INDEX");
  output->set_generation("7");
  output->set_source_id("catalog.schema.items");
  output->set_source_snapshot("123");
  output->set_staging_uri("s3://bucket/index-1/7/staging/page-0");
  *output->mutable_format() = pangrova::capability::diskAnnArtifactFormat();
  *output->mutable_row_locator() =
      pangrova::capability::physicalRowLocatorContract();
  output->add_expected_source_object_ids("object-1");
  output->set_publication_fencing_token(request.attempt().fencing_token());
  output->set_work_unit_id("page-0");
  output->set_idempotency_key(policy->idempotency_key());
  output->set_work_kind(proto::ARTIFACT_WORK_KIND_SOURCE_MAP);
  addArtifactProvenance(output);
  auto* dimension = output->add_properties();
  dimension->set_name("dimension");
  dimension->mutable_value()->set_int64_value(768);

  addVersionedIndexWrite(request, *output);
  const auto config = taskConfigFromRequest(request, kIndexAdmissionDigest);
  EXPECT_EQ(config.operator_bindings.size(), 2);
  EXPECT_TRUE(config.operator_bindings.at("ai-invoke-1").has_model());
  EXPECT_TRUE(config.operator_bindings.at("artifact-build-1")
                  .has_output_artifact());

  auto two_outputs = request;
  *two_outputs.mutable_operator_bindings(0)->mutable_output_artifact() =
      *output;
  EXPECT_THROW(
      taskConfigFromRequest(two_outputs, kIndexAdmissionDigest), std::runtime_error);
}

TEST(ParseTaskConfigTest,
     AcceptsGeneratedValueModelBuildAndExactOverlayBindings) {
  auto build = validRequest();
  build.set_task_kind(proto::TASK_KIND_BACKGROUND_BUILD);
  addFileSplit(build);
  auto* grant = build.mutable_resource_grant();
  grant->set_grant_id("generated-values-build-grant");
  grant->set_cpu_slots(2);
  grant->set_native_memory_bytes(64 * 1024 * 1024);
  grant->set_spill_bytes(64 * 1024 * 1024);
  grant->set_object_store_read_bytes(64 * 1024 * 1024);
  grant->set_object_store_write_bytes(64 * 1024 * 1024);

  auto* model = addAiBinding(build);
  model->set_plan_node_id("generated-value-model-invocation");
  *model->mutable_capability() =
      pangrova::capability::aiEmbeddingDescriptor().ref();
  model->mutable_capability()->clear_implementation_build_id();
  setEmbeddingOutputType(model, 768);

  auto* sink = build.add_operator_bindings();
  sink->set_plan_node_id("artifact-build-generated-values");
  *sink->mutable_capability() =
      pangrova::capability::generatedValuesArtifactBuildDescriptor().ref();
  auto* policy = sink->mutable_execution_policy();
  policy->set_coverage_policy(proto::COVERAGE_POLICY_REQUIRE_COMPLETE);
  policy->set_fallback_policy(proto::FALLBACK_POLICY_FORBID);
  policy->set_retry_class(proto::RETRY_CLASS_IDEMPOTENT);
  policy->set_deadline_epoch_ms(build.deadline_epoch_ms());
  policy->set_idempotency_key("job-9:page-9:generation-9");
  sink->mutable_resources()->set_object_store_read_bytes(64 * 1024 * 1024);
  sink->mutable_resources()->set_object_store_write_bytes(64 * 1024 * 1024);
  auto* output = sink->mutable_output_artifact();
  output->set_artifact_id("generated-column-1");
  output->set_artifact_type("GENERATED_COLUMN_VALUES");
  output->set_generation("9");
  output->set_source_id("catalog.schema.items");
  output->set_source_snapshot("123");
  output->set_staging_uri("file:///tmp/generated-column-1/9/staging/page-9");
  *output->mutable_format() =
      pangrova::capability::generatedValuesArtifactFormat();
  *output->mutable_row_locator() =
      pangrova::capability::physicalRowLocatorContract();
  output->add_expected_source_object_ids("object-1");
  output->set_publication_fencing_token(build.attempt().fencing_token());
  output->set_work_unit_id("page-9");
  output->set_idempotency_key(policy->idempotency_key());
  output->set_work_kind(proto::ARTIFACT_WORK_KIND_SOURCE_MAP);
  addArtifactProvenance(output);
  addGeneratedValueProperties(output->mutable_properties());

  auto build_config = parseTaskConfig(serializeRaw(build));
  ASSERT_EQ(build_config.operator_bindings.size(), 2);
  EXPECT_TRUE(build_config.operator_bindings
                  .at("generated-value-model-invocation")
                  .has_model());
  EXPECT_TRUE(build_config.operator_bindings
                  .at("artifact-build-generated-values")
                  .has_output_artifact());

  auto unqualified = build;
  unqualified.mutable_operator_bindings(1)->mutable_output_artifact()->set_staging_uri(
      "s3://bucket/generated-column-1/9/staging/page-9");
  EXPECT_THROW(parseTaskConfig(serializeRaw(unqualified)), std::runtime_error);

  auto remote = build;
  auto* remote_output = remote.mutable_operator_bindings(1)->mutable_output_artifact();
  remote_output->set_artifact_id("generated-values-" + std::string(64, '2'));
  remote_output->set_generation(std::string(64, '1'));
  const auto remote_root = "s3://bucket/generated/v2/tenants/" +
      toHex(sha256(remote.security().tenant_id())).substr(0, 32) + "/artifacts/" +
      remote_output->artifact_id() + "/generation-" + remote_output->generation();
  remote_output->set_staging_uri(remote_root);
  auto& authority = *remote_output->mutable_storage_authority();
  addNativeIndexRoute(remote, authority, remote_root);
  auto* route = remote.mutable_worker_local_storage_bindings(remote.worker_local_storage_bindings_size() - 1);
  route->set_warehouse_uri("s3://bucket/generated");
  EXPECT_THROW(taskConfigFromRequest(remote, kIndexAdmissionDigest), std::exception);
  auto* qualification = route->mutable_qualified_generated_value_output();
  qualification->set_task_sha256(kIndexAdmissionDigest);
  qualification->set_scope_sha256(authority.exact_revision_scope_sha256());
  qualification->set_object_store_write_bytes(remote.resource_grant().object_store_write_bytes());
  EXPECT_NO_THROW(taskConfigFromRequest(remote, kIndexAdmissionDigest));
  route->add_qualified_generated_values_reads();
  EXPECT_THROW(taskConfigFromRequest(remote, kIndexAdmissionDigest), std::exception);
  route->clear_qualified_generated_values_reads();
  EXPECT_NO_THROW(taskConfigFromRequest(remote, kIndexAdmissionDigest));
  qualification->set_object_store_write_bytes(remote.resource_grant().object_store_write_bytes() + 1);
  EXPECT_THROW(taskConfigFromRequest(remote, kIndexAdmissionDigest), std::exception);

  auto overlay = validRequest();
  addFileSplit(overlay);
  auto* overlay_grant = overlay.mutable_resource_grant();
  overlay_grant->set_grant_id("generated-values-overlay-grant");
  overlay_grant->set_native_memory_bytes(64 * 1024 * 1024);
  overlay_grant->set_fill_keys(10);
  overlay_grant->set_object_store_read_bytes(64 * 1024 * 1024);
  auto* overlay_binding = overlay.add_operator_bindings();
  overlay_binding->set_plan_node_id("generated-values-overlay-1");
  *overlay_binding->mutable_capability() =
      pangrova::capability::generatedValuesOverlayDescriptor().ref();
  auto* overlay_policy = overlay_binding->mutable_execution_policy();
  overlay_policy->set_coverage_policy(proto::COVERAGE_POLICY_REQUIRE_COMPLETE);
  overlay_policy->set_fallback_policy(proto::FALLBACK_POLICY_FORBID);
  overlay_policy->set_retry_class(proto::RETRY_CLASS_IDEMPOTENT);
  overlay_policy->set_deadline_epoch_ms(overlay.deadline_epoch_ms());
  overlay_binding->mutable_resources()->set_fill_keys(10);
  overlay_binding->mutable_resources()->set_object_store_read_bytes(
      64 * 1024 * 1024);
  addGeneratedValuesArtifact(overlay_binding);

  auto overlay_config = parseTaskConfig(serializeRaw(overlay));
  ASSERT_EQ(overlay_config.operator_bindings.size(), 1);
  EXPECT_TRUE(pangrova::capability::isGeneratedValuesOverlay(
      overlay_config.operator_bindings
          .at("generated-values-overlay-1")
          .capability()));

  auto background = build;
  auto* background_read = background.add_operator_bindings();
  *background_read = *overlay_binding;
  background_read->mutable_execution_policy()->set_idempotency_key("job-9:page-9:generated-overlay");
  auto* background_artifact = background_read->mutable_artifacts(0);
  for (auto& object : *background_artifact->mutable_split_objects()) {
    object.set_opaque_uri("file:///tmp/generated/" + object.object_id());
  }
  signArtifact(background_artifact);
  background.mutable_resource_grant()->set_fill_keys(10);
  background.mutable_resource_grant()->set_object_store_read_bytes(128 * 1024 * 1024);
  EXPECT_THROW(parseTaskConfig(serializeRaw(background)), std::runtime_error);
  *background_read->mutable_capability() = pangrova::capability::generatedValuesBackgroundOverlayDescriptor().ref();
  EXPECT_NO_THROW(parseTaskConfig(serializeRaw(background)));

  auto remote_read = overlay;
  auto* read_binding = remote_read.mutable_operator_bindings(0);
  auto* read_artifact = read_binding->mutable_artifacts(0);
  read_artifact->set_artifact_id("generated-values-" + std::string(64, '2'));
  read_artifact->set_generation(std::string(64, '1'));
  const auto read_root = "s3://bucket/generated/v2/tenants/" +
      toHex(sha256(remote_read.security().tenant_id())).substr(0, 32) + "/artifacts/" +
      read_artifact->artifact_id() + "/generation-" + read_artifact->generation();
  auto& read_authority = *read_artifact->mutable_original_generated_values_storage();
  addNativeIndexRoute(remote_read, read_authority, read_root);
  auto* read_route = remote_read.mutable_worker_local_storage_bindings(remote_read.worker_local_storage_bindings_size() - 1);
  read_route->set_warehouse_uri("s3://bucket/generated");
  uint64_t read_bytes = 0;
  for (auto& object : *read_artifact->mutable_split_objects()) {
    const std::string key = read_root + "/attempt-" + std::string(64, '3') + "/" +
        object.object_role() + "-" + toHex(object.checksum().digest()) + ".bin";
    object.set_opaque_uri(key);
    object.set_s3_version_id("original-generated-version");
    auto* exact = object.mutable_exact_revision();
    exact->set_provider(proto::ExactObjectRevisionRef::PROVIDER_S3);
    exact->set_scope_sha256(read_authority.exact_revision_scope_sha256());
    exact->set_version_id(object.s3_version_id());
    exact->set_object_key(key.substr(std::string("s3://bucket/").size()));
    exact->set_size_bytes(object.size_bytes());
    read_bytes += object.size_bytes();
  }
  signArtifact(read_artifact);
  read_binding->mutable_resources()->set_object_store_read_bytes(read_bytes);
  remote_read.mutable_resource_grant()->set_object_store_read_bytes(read_bytes);
  EXPECT_THROW(taskConfigFromRequest(remote_read, kIndexAdmissionDigest), std::exception);
  auto* read_marker = read_route->add_qualified_generated_values_reads();
  read_marker->set_plan_node_id(read_binding->plan_node_id());
  read_marker->set_task_sha256(kIndexAdmissionDigest);
  read_marker->set_scope_sha256(read_authority.exact_revision_scope_sha256());
  read_marker->set_exact_object_read_bytes(read_bytes);
  EXPECT_NO_THROW(taskConfigFromRequest(remote_read, kIndexAdmissionDigest));
  read_marker->set_exact_object_read_bytes(read_bytes + 1);
  EXPECT_THROW(taskConfigFromRequest(remote_read, kIndexAdmissionDigest), std::exception);

  auto snapshot_mismatch = overlay;
  auto* artifact = snapshot_mismatch.mutable_operator_bindings(0)
                       ->mutable_artifacts(0);
  artifact->set_source_snapshot("124");
  signArtifact(artifact);
  EXPECT_THROW(
      parseTaskConfig(serializeRaw(snapshot_mismatch)), std::runtime_error);
}

proto::TaskRequest copyInputRequest() {
  auto request = validRequest();
  auto* file = addFileSplit(request);
  file->set_connector_id("copy");
  file->set_start_offset(0);
  file->set_opaque_location("s3://incoming/data.parquet");
  request.mutable_resource_grant()->set_object_store_read_bytes(15000);
  auto* digest = request.mutable_copy_source_staging_command_sha256();
  digest->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  digest->set_digest(std::string(32, 'c'));
  auto* local = request.mutable_worker_local_copy_input();
  local->set_split_id(file->split_id());
  local->set_source_version_id(file->source_snapshot());
  local->set_local_file_path("/tmp/copy-scan-private/source.parquet");
  local->set_content_sha256(std::string(32, 'h'));
  local->set_content_size(file->length());
  local->set_pre_native_read_bytes(file->length());
  return request;
}

TEST(ParseTaskConfigTest, CopySplitCannotUseOrdinaryAdmissionWithoutVerifiedLocalInput) {
  auto request = copyInputRequest();
  request.clear_copy_source_staging_command_sha256();
  request.clear_worker_local_copy_input();
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  EXPECT_THROW(taskConfigFromRequest(request), std::runtime_error);
}

TEST(ParseTaskConfigTest, CopyPrivateInputCannotDisguiseAnotherConnector) {
  auto request = copyInputRequest();
  request.mutable_splits(0)->set_connector_id("iceberg");
  EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error);
  EXPECT_THROW(taskConfigFromRequest(request), std::runtime_error);
}

TEST(ParseTaskConfigTest, CopyPrivateInputOnlyBindsRelationalReadOrWriteTasks) {
  auto request = copyInputRequest();
  EXPECT_NO_THROW(validateWorkerCopyInput(request));
  request.set_task_kind(proto::TASK_KIND_WRITE);
  EXPECT_NO_THROW(validateWorkerCopyInput(request));
  request.set_task_kind(proto::TASK_KIND_SHUFFLE_READ);
  EXPECT_THROW(validateWorkerCopyInput(request), std::runtime_error);
}

TEST(ParseTaskConfigTest, VerifiedCopyBindsOnlyExecutionConfigAndDeductsPreNativeReads) {
  auto request = copyInputRequest();
  const auto encoded = request.SerializeAsString();
  const auto config = parseTaskConfig(serializeRaw(request));
  ASSERT_EQ(config.splits.size(), 1);
  EXPECT_EQ(config.splits.front().file_path, "/tmp/copy-scan-private/source.parquet");
  EXPECT_EQ(config.splits.front().expected_file_sha256, std::string(32, 'h'));
  const auto cacheIds = pangrova::split::copyFileCacheIds(config.splits.front(), config.tenant_id);
  ASSERT_TRUE(cacheIds.has_value());
  EXPECT_FALSE(pangrova::split::copyFileCacheIds(config.splits.front(), "other-tenant"));
  auto changed = request;
  changed.mutable_copy_source_staging_command_sha256()->set_digest(std::string(32, 'z'));
  const auto changedConfig = parseTaskConfig(serializeRaw(changed));
  const auto changedIds = pangrova::split::copyFileCacheIds(changedConfig.splits.front(), changedConfig.tenant_id);
  ASSERT_TRUE(changedIds.has_value());
  EXPECT_NE(cacheIds->file, changedIds->file);
  EXPECT_NE(cacheIds->group, changedIds->group);
  EXPECT_EQ(config.resource_limit.max_object_store_read_bytes, 10000);
  EXPECT_EQ(request.SerializeAsString(), encoded);
}

TEST(ParseTaskConfigTest, WorkerCopyBindingPreservesOriginalCreationSealAndRestoresPrivateFields) {
  auto request = copyInputRequest();
  auto original = request;
  original.clear_worker_local_copy_input();
  const auto originalIdentity = creationIdentity(original).SerializeAsString();
  const auto encoded = request.SerializeAsString();
  EXPECT_EQ(creationIdentity(request).SerializeAsString(), originalIdentity);
  EXPECT_EQ(request.SerializeAsString(), encoded);
  request.mutable_worker_local_copy_input()->set_local_file_path("/tmp/copy-scan-other/source.parquet");
  EXPECT_EQ(creationIdentity(request).SerializeAsString(), originalIdentity);
  request.mutable_resource_grant()->set_object_store_read_bytes(15001);
  EXPECT_NE(creationIdentity(request).SerializeAsString(), originalIdentity);
}

TEST(ParseTaskConfigTest, CopyLocalInputRejectsVersionLengthDigestBudgetAndPathDrift) {
  const auto valid = copyInputRequest();
  for (int mutation = 0; mutation != 8; ++mutation) {
    auto request = valid;
    auto* local = request.mutable_worker_local_copy_input();
    switch (mutation) {
      case 0: local->set_source_version_id("other"); break;
      case 1: local->set_content_size(4999); break;
      case 2: local->set_content_sha256("bad"); break;
      case 3: local->set_pre_native_read_bytes(4999); break;
      case 4: request.mutable_resource_grant()->set_object_store_read_bytes(4999); break;
      case 5: local->set_local_file_path("/tmp/copy-scan-private/../source.parquet"); break;
      case 6: local->set_local_file_path("/tmp/unowned/source.parquet"); break;
      case 7: request.clear_copy_source_staging_command_sha256(); break;
    }
    EXPECT_THROW(parseTaskConfig(serializeRaw(request)), std::runtime_error) << mutation;
  }
}

}  // namespace
}  // namespace pangrova::jni::test
