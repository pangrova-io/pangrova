// Canonical v2 GET_CAPABILITIES dispatcher contract tests.

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <map>
#include <string>
#include <unordered_set>
#include <vector>

#include <openssl/evp.h>

#include "TestTempDirectory.h"
#include "engine/resource/artifact/cache/ImmutableArtifactCache.h"
#include "TestMemoryHelper.h"
#include "capabilities/capability/PlanFunctionDeclarations.h"
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "capabilities/capability/NativeCapabilityInventory.h"
#include "google/protobuf/descriptor.pb.h"
#include "command/NativeCommandDispatcher.h"
#include "jni/RuntimeInitializer.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "engine/resource/artifact/cache/ParsedArtifactCache.h"
#include "velox/expression/FunctionRegistrySnapshot.h"
#include "engine/velox/runtime/NativeEngineLifecycle.h"

namespace pangrova::jni::test {
namespace {

namespace proto = pangrova::protocol::v2;

std::vector<uint8_t> serialize(const google::protobuf::Message& message) {
  std::vector<uint8_t> bytes(message.ByteSizeLong());
  EXPECT_TRUE(message.SerializeToArray(bytes.data(), bytes.size()));
  return bytes;
}

std::vector<uint8_t> buildGetCapabilitiesCommand(
    uint32_t protocol_major = 2) {
  proto::RuntimeCommand command;
  command.mutable_protocol()->set_major(protocol_major);
  command.mutable_protocol()->set_minor(0);
  command.mutable_protocol()->set_rollout_epoch("test");
  command.set_command_type(proto::RUNTIME_COMMAND_TYPE_GET_CAPABILITIES);
  return serialize(command);
}

proto::RuntimeCommandResponse parseResponse(const std::vector<uint8_t>& bytes) {
  proto::RuntimeCommandResponse response;
  EXPECT_TRUE(response.ParseFromArray(bytes.data(), bytes.size()));
  return response;
}

proto::CapabilityInventory parseInventory(
    const proto::RuntimeCommandResponse& response) {
  proto::CapabilityResponse capabilities;
  EXPECT_TRUE(response.has_payload());
  EXPECT_TRUE(response.payload().UnpackTo(&capabilities));
  EXPECT_TRUE(capabilities.has_inventory());
  return capabilities.inventory();
}

void collectDescriptorFiles(
    const google::protobuf::FileDescriptor* descriptor,
    std::map<std::string, const google::protobuf::FileDescriptor*>& files) {
  if (!descriptor || !files.emplace(descriptor->name(), descriptor).second) {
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

std::string canonicalDescriptorSet() {
  std::map<std::string, const google::protobuf::FileDescriptor*> files;
  collectDescriptorFiles(proto::RuntimeCommand::descriptor()->file(), files);
  google::protobuf::FileDescriptorSet result;
  for (const auto& [name, descriptor] : files) {
    (void)name;
    auto* output = result.add_file();
    descriptor->CopyTo(output);
    for (auto& message : *output->mutable_message_type()) {
      clearDerivedFields(&message);
    }
    for (auto& extension : *output->mutable_extension()) {
      extension.clear_json_name();
    }
  }
  return result.SerializeAsString();
}

std::string sha256(const std::string& input) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  EXPECT_EQ(EVP_Digest(
      input.data(), input.size(), digest.data(), &size,
      EVP_sha256(), nullptr), 1);
  EXPECT_EQ(size, 32u);
  return {reinterpret_cast<const char*>(digest.data()), size};
}

std::string toHex(std::string_view bytes) {
  constexpr char kDigits[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (const unsigned char byte : bytes) {
    result.push_back(kDigits[byte >> 4]);
    result.push_back(kDigits[byte & 0x0f]);
  }
  return result;
}

std::vector<uint8_t> buildFinalizeCommand() {
  const auto registry = facebook::velox::exec::FunctionRegistrySnapshot::capture();
  proto::FunctionCatalogFinalizeRequest request;
  *request.mutable_protocol() = pangrova::capability::runtimeCapabilityInventory(*registry).protocol();
  request.set_binding_declaration_sha256(
      pangrova::capability::declaredPlanFunctions().binding_declaration_sha256());
  const auto digest = registry->executionSelectionContractSha256();
  std::string bytes;
  for (size_t offset = 0; offset < digest.size(); offset += 2) {
    bytes.push_back(static_cast<char>(std::stoul(std::string(digest.substr(offset, 2)), nullptr, 16)));
  }
  request.set_execution_selection_sha256(bytes);
  proto::RuntimeCommand command;
  *command.mutable_protocol() = request.protocol();
  command.set_command_type(proto::RUNTIME_COMMAND_TYPE_FINALIZE_FUNCTION_CATALOG);
  command.mutable_payload()->PackFrom(request);
  return serialize(command);
}

bool isParsedArtifactRetrieval(const proto::CapabilityDescriptor& descriptor) {
  const auto& ref = descriptor.ref();
  return pangrova::capability::isDiskAnnRetrieval(ref) ||
      pangrova::capability::isFilteredDiskAnnRetrieval(ref) ||
      pangrova::capability::isHnswRetrieval(ref) ||
      pangrova::capability::isIvfPqRetrieval(ref) ||
      pangrova::capability::isBm25Retrieval(ref);
}

class NativeCommandGetCapabilitiesTest : public ::testing::Test {
 protected:
  void SetUp() override {
    NativeRuntimeConfig config;
    config.max_memory_bytes = 256L * 1024 * 1024;
    config.io_thread_count = 2;
    config.num_drivers = 1;
    config.cache_enabled = false;
    initializeVeloxRuntime(config);
  }

  void TearDown() override {
    shutdownVeloxRuntime();
    // Preserve the default test runtime for other suites in one-process runs.
    pangrova::test::detail::ensureRuntimeInitialized();
  }

  void finalizeCatalogue() {
    const auto response = parseResponse(dispatchCommand(buildFinalizeCommand()));
    ASSERT_TRUE(response.success()) << response.error().message();
    proto::FunctionCatalogFinalizeResult result;
    ASSERT_TRUE(response.payload().UnpackTo(&result));
    EXPECT_EQ(result.manifest_sha256().size(), 32);
    EXPECT_GT(result.inventory_bytes(), 0);
    EXPECT_LE(result.encoded_inventory_bytes(), 4 * 1024 * 1024);
  }
};

TEST_F(NativeCommandGetCapabilitiesTest, ReturnsTypedV2SuccessResponse) {
  finalizeCatalogue();
  auto response = parseResponse(dispatchCommand(buildGetCapabilitiesCommand()));
  ASSERT_TRUE(response.success()) << response.error().message();
  ASSERT_TRUE(response.has_payload());
  EXPECT_EQ(
      response.payload().type_url(),
      "type.googleapis.com/pangrova.protocol.v2.CapabilityResponse");
}

TEST_F(NativeCommandGetCapabilitiesTest, ExactSourceCannotFallBackToPathOnlyPrefetchEvenWithCacheDisabled) {
  finalizeCatalogue();
  const auto inventory = parseInventory(parseResponse(dispatchCommand(buildGetCapabilitiesCommand())));
  proto::RuntimeCommand command;
  *command.mutable_protocol() = inventory.protocol();
  command.set_command_type(proto::RUNTIME_COMMAND_TYPE_PREFETCH_ARTIFACTS);
  proto::PrefetchArtifactsRequest payload;
  auto* split = payload.add_splits();
  split->set_split_id("ordinary-split");
  command.mutable_payload()->PackFrom(payload);
  EXPECT_TRUE(parseResponse(dispatchCommand(serialize(command))).success());

  const auto reject = [&]() {
    command.mutable_payload()->PackFrom(payload);
    const auto response = parseResponse(dispatchCommand(serialize(command)));
    EXPECT_FALSE(response.success());
    EXPECT_NE(response.error().message().find("qualified version-aware Native reader"), std::string::npos);
  };
  split->mutable_exact_source_revision()->set_version_id("original");
  reject();
  split->clear_exact_source_revision();
  split->set_split_id("exact-source-v1:" + std::string(64, 'a'));
  reject();
}

TEST_F(NativeCommandGetCapabilitiesTest, AdvertisesSubstraitSupportInInventory) {
  finalizeCatalogue();
  auto inventory = parseInventory(parseResponse(
      dispatchCommand(buildGetCapabilitiesCommand())));
  std::unordered_set<std::string> rel_types(
      inventory.supported_substrait_rel_types().begin(),
      inventory.supported_substrait_rel_types().end());
  std::unordered_set<std::string> expression_types(
      inventory.supported_substrait_expression_types().begin(),
      inventory.supported_substrait_expression_types().end());
  EXPECT_TRUE(rel_types.contains("ReadRel"));
  EXPECT_TRUE(rel_types.contains("ExchangeRel"));
  EXPECT_TRUE(rel_types.contains("ExtensionSingleRel"));
  EXPECT_TRUE(rel_types.contains("ExtensionMultiRel"));
  EXPECT_TRUE(expression_types.contains("Literal"));
  EXPECT_TRUE(expression_types.contains("ScalarFunction"));
  EXPECT_TRUE(rel_types.contains("NestedLoopJoinRel"));
  EXPECT_TRUE(expression_types.contains("WindowFunction"));
  EXPECT_EQ(rel_types.size(), 17u);
  EXPECT_EQ(expression_types.size(), 7u);
}

TEST_F(NativeCommandGetCapabilitiesTest, BindsInventoryToCanonicalDescriptor) {
  finalizeCatalogue();
  auto inventory = parseInventory(parseResponse(
      dispatchCommand(buildGetCapabilitiesCommand())));
  auto descriptor_set = canonicalDescriptorSet();
  EXPECT_EQ(inventory.protocol().major(), 2u);
  EXPECT_EQ(inventory.protocol().minor(), 0u);
  EXPECT_EQ(inventory.protocol().rollout_epoch(), "ai-native-function-resource-r3");
  EXPECT_EQ(inventory.protocol().descriptor_set_sha256(), sha256(descriptor_set));
  EXPECT_EQ(inventory.result_envelope_version(), 1u);
  EXPECT_FALSE(inventory.native_engine_version().empty());
}

TEST_F(NativeCommandGetCapabilitiesTest, AdvertisesTypedBoundedRetrievalContract) {
  pangrova::test::TestTempDirectory directory;
  pangrova::resource::ImmutableArtifactCache::instance().configure(
      directory.path().string(), 1024 * 1024);
  pangrova::resource::ParsedArtifactCache::instance().configure(
      1024 * 1024);
  finalizeCatalogue();
  auto inventory = parseInventory(parseResponse(
      dispatchCommand(buildGetCapabilitiesCommand())));
  ASSERT_EQ(inventory.capabilities_size(), 17);
  const auto& descriptor = inventory.capabilities(0);
  EXPECT_EQ(
      descriptor.ref().capability_id(),
      pangrova::capability::kExactTopKRetrievalId);
  EXPECT_TRUE(pangrova::capability::isExactTopKRetrieval(descriptor.ref()));
  EXPECT_GT(descriptor.limits().max_candidate_rows(), 0u);
  EXPECT_EQ(
      inventory.candidate_schema_version(),
      pangrova::capability::kRetrievalCandidateSchemaVersion);
  ASSERT_EQ(inventory.supported_relation_type_urls_size(), 1);
  EXPECT_EQ(
      inventory.supported_relation_type_urls(0),
      pangrova::capability::kRelationDetailEnvelopeTypeUrl);

  const auto& rrf = inventory.capabilities(1);
  EXPECT_EQ(rrf.ref().capability_id(), pangrova::capability::kRrfRetrievalMergeId);
  EXPECT_TRUE(pangrova::capability::isRrfRetrievalMerge(rrf.ref()));
  EXPECT_EQ(rrf.kind(), proto::CAPABILITY_KIND_RETRIEVAL_MERGE);
  EXPECT_GT(rrf.limits().max_candidate_bytes(), 0u);

  const auto& linear = inventory.capabilities(2);
  EXPECT_EQ(
      linear.ref().capability_id(),
      pangrova::capability::kLinearRetrievalMergeId);
  EXPECT_TRUE(pangrova::capability::isLinearRetrievalMerge(linear.ref()));
  EXPECT_EQ(linear.arguments_size(), 2);

  const auto& artifact = inventory.capabilities(3);
  EXPECT_TRUE(pangrova::capability::isDiskAnnArtifactBuild(artifact.ref()));
  EXPECT_EQ(artifact.kind(), proto::CAPABILITY_KIND_BACKGROUND_SINK);
  ASSERT_EQ(artifact.supported_artifact_formats_size(), 1);
  EXPECT_EQ(
      artifact.supported_artifact_formats(0).SerializeAsString(),
      pangrova::capability::diskAnnArtifactFormat().SerializeAsString());
  ASSERT_EQ(artifact.arguments_size(), 2);
  EXPECT_EQ(artifact.arguments(0).name(), "row_position");
  EXPECT_EQ(
      pangrova::capability::diskAnnArtifactFormat().major_version(), 2);
  EXPECT_EQ(pangrova::capability::diskAnnArtifactFormat().writer_build_id(),
            pangrova::capability::kDiskAnnReachableWriterBuildId);
  EXPECT_NE(pangrova::capability::diskAnnArtifactFormat().writer_build_id(),
            pangrova::capability::kExactTopKRetrievalBuildId);

  const auto& hnsw_artifact = inventory.capabilities(4);
  EXPECT_TRUE(
      pangrova::capability::isHnswArtifactBuild(hnsw_artifact.ref()));
  EXPECT_EQ(
      hnsw_artifact.supported_artifact_formats(0).SerializeAsString(),
      pangrova::capability::hnswArtifactFormat().SerializeAsString());
  EXPECT_EQ(pangrova::capability::hnswArtifactFormat().writer_build_id(),
            pangrova::capability::kHnswStrongLevelZeroWriterBuildId);
  EXPECT_NE(pangrova::capability::hnswArtifactFormat().writer_build_id(),
            pangrova::capability::kExactTopKRetrievalBuildId);

  const auto& ivf_pq_artifact = inventory.capabilities(5);
  EXPECT_TRUE(
      pangrova::capability::isIvfPqArtifactBuild(ivf_pq_artifact.ref()));
  EXPECT_EQ(
      ivf_pq_artifact.supported_artifact_formats(0).SerializeAsString(),
      pangrova::capability::ivfPqArtifactFormat().SerializeAsString());

  const auto& bm25_artifact = inventory.capabilities(6);
  EXPECT_TRUE(
      pangrova::capability::isBm25ArtifactBuild(bm25_artifact.ref()));
  EXPECT_EQ(bm25_artifact.kind(), proto::CAPABILITY_KIND_BACKGROUND_SINK);
  ASSERT_EQ(bm25_artifact.supported_artifact_formats_size(), 1);
  EXPECT_EQ(
      bm25_artifact.supported_artifact_formats(0).SerializeAsString(),
      pangrova::capability::bm25ArtifactFormat().SerializeAsString());

  const auto& generated_values = inventory.capabilities(7);
  EXPECT_TRUE(pangrova::capability::isGeneratedValuesArtifactBuild(
      generated_values.ref()));
  EXPECT_EQ(generated_values.ref().semantic_version(), "3.0.0");
  EXPECT_EQ(
      toHex(generated_values.ref().signature_sha256()),
      "a0b5cf59ab065ff9c0f5563d36928c8b174a69f84343bda9e01f04aef4e170be");
  ASSERT_EQ(generated_values.supported_artifact_formats_size(), 1);
  EXPECT_EQ(generated_values.supported_artifact_formats(0).major_version(), 3);
  EXPECT_EQ(
      toHex(generated_values.supported_artifact_formats(0).schema_sha256()),
      "cae2784d466a07684eec1eb95117478bdc34bd44665676b4a4eab067cf6b0042");

  const auto& tabular_export = inventory.capabilities(8);
  EXPECT_TRUE(pangrova::capability::isTabularExport(tabular_export.ref()));
  EXPECT_EQ(tabular_export.kind(), proto::CAPABILITY_KIND_BACKGROUND_SINK);
  EXPECT_EQ(
      tabular_export.supported_artifact_formats(0).SerializeAsString(),
      pangrova::capability::tabularExportFormat().SerializeAsString());

  const auto& diskann = inventory.capabilities(9);
  EXPECT_TRUE(pangrova::capability::isDiskAnnRetrieval(diskann.ref()));
  EXPECT_EQ(diskann.kind(), proto::CAPABILITY_KIND_RETRIEVAL_SOURCE);
  ASSERT_EQ(diskann.supported_artifact_formats_size(), 1);
  EXPECT_EQ(
      diskann.supported_artifact_formats(0).SerializeAsString(),
      pangrova::capability::diskAnnArtifactFormat().SerializeAsString());
  EXPECT_GT(diskann.limits().max_candidate_rows(), 0u);
  const auto& filtered = inventory.capabilities(10);
  EXPECT_TRUE(pangrova::capability::isFilteredDiskAnnRetrieval(filtered.ref()));
  EXPECT_EQ(filtered.kind(), proto::CAPABILITY_KIND_RETRIEVAL_SOURCE);
  ASSERT_EQ(filtered.supported_artifact_formats_size(), 1);
  EXPECT_EQ(filtered.supported_artifact_formats(0).SerializeAsString(),
            pangrova::capability::diskAnnArtifactFormat().SerializeAsString());
  EXPECT_GT(filtered.limits().max_candidate_rows(), 0u);
  const auto& hnsw = inventory.capabilities(11);
  EXPECT_TRUE(pangrova::capability::isHnswRetrieval(hnsw.ref()));
  EXPECT_EQ(
      hnsw.supported_artifact_formats(0).SerializeAsString(),
      pangrova::capability::hnswArtifactFormat().SerializeAsString());
  const auto& ivf_pq = inventory.capabilities(12);
  EXPECT_TRUE(pangrova::capability::isIvfPqRetrieval(ivf_pq.ref()));
  EXPECT_EQ(
      ivf_pq.supported_artifact_formats(0).SerializeAsString(),
      pangrova::capability::ivfPqArtifactFormat().SerializeAsString());
  const auto& bm25 = inventory.capabilities(13);
  EXPECT_TRUE(pangrova::capability::isBm25Retrieval(bm25.ref()));
  EXPECT_EQ(bm25.kind(), proto::CAPABILITY_KIND_RETRIEVAL_SOURCE);
  const auto& overlay = inventory.capabilities(14);
  EXPECT_TRUE(pangrova::capability::isGeneratedValuesOverlay(overlay.ref()));
  EXPECT_EQ(overlay.ref().semantic_version(), "3.0.0");
  EXPECT_EQ(overlay.kind(), proto::CAPABILITY_KIND_MATERIALIZER);
  ASSERT_EQ(overlay.supported_artifact_formats_size(), 2);
  EXPECT_EQ(overlay.supported_artifact_formats(0).major_version(), 3);
  EXPECT_EQ(overlay.supported_artifact_formats(1).major_version(), 2);
  EXPECT_EQ(
      toHex(overlay.ref().signature_sha256()),
      "7f20074806bf6748fdaa727eb53ddefec467ee72784dcd92c46d0830c037f8f0");
  const auto& background = inventory.capabilities(15);
  EXPECT_TRUE(pangrova::capability::isGeneratedValuesBackgroundOverlay(background.ref()));
  EXPECT_FALSE(pangrova::capability::isGeneratedValuesOverlay(background.ref()));
  EXPECT_EQ(background.ref().semantic_version(), "1.0.0");
  EXPECT_EQ(background.kind(), proto::CAPABILITY_KIND_MATERIALIZER);
  ASSERT_EQ(background.supported_artifact_formats_size(), 1);
  EXPECT_EQ(background.supported_artifact_formats(0).major_version(), 3);
  EXPECT_EQ(toHex(background.ref().signature_sha256()),
      "b4c7b1d67f0c378ccedd641db9ce162458ea65ce838bddd1b71e6501e042228a");
  const auto& typed = inventory.capabilities(16);
  EXPECT_TRUE(pangrova::capability::isTypedTabularExport(typed.ref()));
  EXPECT_FALSE(pangrova::capability::isTabularExport(typed.ref()));
  EXPECT_EQ(typed.kind(), proto::CAPABILITY_KIND_BACKGROUND_SINK);
  ASSERT_EQ(typed.supported_artifact_formats_size(), 1);
  EXPECT_EQ(typed.supported_artifact_formats(0).SerializeAsString(),
      pangrova::capability::tabularExportFormat().SerializeAsString());
  EXPECT_EQ(toHex(typed.ref().signature_sha256()),
      "435d2bd8c98d24930d6353d0dea4abbba10aa4288f814b1f4b7d93d9673bca77");
  pangrova::resource::ImmutableArtifactCache::instance().shutdown();
  pangrova::resource::ParsedArtifactCache::instance().shutdown();
}

TEST_F(NativeCommandGetCapabilitiesTest, OmitsParsedArtifactRetrievalWhenCachesAreNotReady) {
  if (pangrova::resource::ImmutableArtifactCache::instance().enabled()) {
    pangrova::resource::ImmutableArtifactCache::instance().shutdown();
  }
  if (pangrova::resource::ParsedArtifactCache::instance().enabled()) {
    pangrova::resource::ParsedArtifactCache::instance().shutdown();
  }
  finalizeCatalogue();
  auto inventory = parseInventory(parseResponse(
      dispatchCommand(buildGetCapabilitiesCommand())));
  EXPECT_EQ(inventory.capabilities_size(), 9);
  EXPECT_EQ(inventory.immutable_artifact_cache_capacity_bytes(), 0u);
  EXPECT_TRUE(std::none_of(
      inventory.capabilities().begin(), inventory.capabilities().end(),
      [](const proto::CapabilityDescriptor& descriptor) {
        return isParsedArtifactRetrieval(descriptor) ||
            pangrova::capability::isAnyGeneratedValuesOverlay(descriptor.ref()) ||
            pangrova::capability::isTypedTabularExport(descriptor.ref());
      }));
}

TEST_F(NativeCommandGetCapabilitiesTest,
     AdvertisesOverlayWithoutParsedArtifactCache) {
  pangrova::test::TestTempDirectory directory;
  pangrova::resource::ImmutableArtifactCache::instance().configure(
      directory.path().string(), 1024 * 1024);
  if (pangrova::resource::ParsedArtifactCache::instance().enabled()) {
    pangrova::resource::ParsedArtifactCache::instance().shutdown();
  }
  finalizeCatalogue();
  auto inventory = parseInventory(parseResponse(
      dispatchCommand(buildGetCapabilitiesCommand())));
  EXPECT_EQ(inventory.immutable_artifact_cache_capacity_bytes(), 1024u * 1024u);
  EXPECT_TRUE(std::any_of(
      inventory.capabilities().begin(), inventory.capabilities().end(),
      [](const proto::CapabilityDescriptor& descriptor) {
        return pangrova::capability::isGeneratedValuesOverlay(descriptor.ref());
      }));
  EXPECT_TRUE(std::any_of(
      inventory.capabilities().begin(), inventory.capabilities().end(),
      [](const proto::CapabilityDescriptor& descriptor) {
        return pangrova::capability::isGeneratedValuesBackgroundOverlay(descriptor.ref());
      }));
  EXPECT_TRUE(std::none_of(
      inventory.capabilities().begin(), inventory.capabilities().end(),
      isParsedArtifactRetrieval));

  pangrova::resource::ImmutableArtifactCache::instance().shutdown();
}

TEST_F(NativeCommandGetCapabilitiesTest, AdvertisesEffectiveTenantArtifactCeiling) {
  pangrova::test::TestTempDirectory directory;
  auto& cache = pangrova::resource::ImmutableArtifactCache::instance();
  cache.configure(directory.path().string(), 1024 * 1024, 2048);
  finalizeCatalogue();
  const auto inventory = parseInventory(parseResponse(
      dispatchCommand(buildGetCapabilitiesCommand())));
  EXPECT_EQ(inventory.immutable_artifact_cache_capacity_bytes(), 2048u);
  cache.shutdown();
}

TEST_F(NativeCommandGetCapabilitiesTest,
     OmitsArtifactRetrievalWithoutImmutableCache) {
  pangrova::resource::ParsedArtifactCache::instance().configure(1024 * 1024);
  finalizeCatalogue();
  auto inventory = parseInventory(parseResponse(
      dispatchCommand(buildGetCapabilitiesCommand())));
  EXPECT_EQ(inventory.capabilities_size(), 9);
  EXPECT_EQ(inventory.immutable_artifact_cache_capacity_bytes(), 0u);
  EXPECT_TRUE(std::none_of(
      inventory.capabilities().begin(), inventory.capabilities().end(),
      [](const proto::CapabilityDescriptor& descriptor) {
        return isParsedArtifactRetrieval(descriptor) ||
            pangrova::capability::isGeneratedValuesOverlay(descriptor.ref());
      }));
}

TEST_F(NativeCommandGetCapabilitiesTest, RejectsWrongProtocolMajor) {
  auto response = parseResponse(dispatchCommand(buildGetCapabilitiesCommand(1)));
  EXPECT_FALSE(response.success());
  EXPECT_EQ(
      response.error().error_class(), proto::ERROR_CLASS_PROTOCOL_MISMATCH);
  EXPECT_NE(response.error().message().find("protocol major"), std::string::npos);
}

TEST_F(NativeCommandGetCapabilitiesTest, RejectsMalformedEnvelope) {
  auto response = parseResponse(dispatchCommand({0xff, 0xff, 0xff}));
  EXPECT_FALSE(response.success());
  EXPECT_FALSE(response.error().message().empty());
}

TEST_F(NativeCommandGetCapabilitiesTest, ReadOnlyGetCannotFinalizeAnUnpublishedCatalogue) {
  const auto first = parseResponse(dispatchCommand(buildGetCapabilitiesCommand()));
  EXPECT_FALSE(first.success());
  EXPECT_NE(first.error().message().find("has not been published"), std::string::npos);
  const auto second = parseResponse(dispatchCommand(buildGetCapabilitiesCommand()));
  EXPECT_FALSE(second.success());
  finalizeCatalogue();
  EXPECT_TRUE(parseResponse(dispatchCommand(buildGetCapabilitiesCommand())).success());
}

TEST_F(NativeCommandGetCapabilitiesTest, RepeatedFinalizeCannotReplaceThePublishedCatalogue) {
  finalizeCatalogue();
  const auto original = parseInventory(parseResponse(dispatchCommand(buildGetCapabilitiesCommand())));
  const auto repeated = parseResponse(dispatchCommand(buildFinalizeCommand()));
  EXPECT_FALSE(repeated.success());
  const auto retained = parseInventory(parseResponse(dispatchCommand(buildGetCapabilitiesCommand())));
  EXPECT_EQ(retained.SerializeAsString(), original.SerializeAsString());
}

}  // namespace
}  // namespace pangrova::jni::test
