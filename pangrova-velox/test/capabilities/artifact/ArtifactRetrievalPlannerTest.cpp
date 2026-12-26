#include <gtest/gtest.h>
#include "CanonicalTestPlan.h"
#include "TestMemoryHelper.h"
#include "velox/expression/FunctionRegistrySnapshot.h"

#include <openssl/evp.h>

#include <array>
#include <bit>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <limits>
#include <string>
#include <system_error>
#include <unordered_map>
#include <vector>

#include "capabilities/artifact/ArtifactRetrievalPlanner.h"
#include "engine/resource/artifact/cache/ImmutableArtifactCache.h"
#include "capabilities/artifact/RowLocatorSidecar.h"
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "substrait/plan.pb.h"
#include "indexing/text/bm25/Bm25Segment.h"
#include "vector/ann/BinaryIndexIo.h"
#include "vector/diskann/DiskAnnBuilder.h"
#include "engine/resource/artifact/cache/ParsedArtifactCache.h"
#include "vector/hnsw/HnswIndex.h"
#include "vector/ivfpq/IvfPqIndex.h"
#include "engine/velox/plan/VeloxPlanConverter.h"
#include "engine/velox/plan/OperatorMemoryResource.h"

namespace pangrova::artifact::test {
namespace {

namespace proto = pangrova::protocol::v2;

enum class AnnAlgorithm : uint8_t { DISKANN, HNSW, IVF_PQ };

std::string annName(AnnAlgorithm algorithm) {
  if (algorithm == AnnAlgorithm::HNSW) {
    return "hnsw";
  }
  return algorithm == AnnAlgorithm::IVF_PQ ? "ivfpq" : "diskann";
}

proto::CapabilityDescriptor annRetrieval(AnnAlgorithm algorithm) {
  if (algorithm == AnnAlgorithm::HNSW) {
    return pangrova::capability::hnswRetrievalDescriptor();
  }
  return algorithm == AnnAlgorithm::IVF_PQ
      ? pangrova::capability::ivfPqRetrievalDescriptor()
      : pangrova::capability::diskAnnRetrievalDescriptor();
}

proto::ArtifactFormatRef annFormat(AnnAlgorithm algorithm) {
  if (algorithm == AnnAlgorithm::HNSW) {
    return pangrova::capability::hnswArtifactFormat();
  }
  return algorithm == AnnAlgorithm::IVF_PQ
      ? pangrova::capability::ivfPqArtifactFormat()
      : pangrova::capability::diskAnnArtifactFormat();
}

std::shared_ptr<ArtifactRetrievalPreparation> prepareWithScratch(
    const substrait::Plan& plan,
    const std::unordered_map<std::string, proto::OperatorBinding>& bindings,
    const std::vector<split::SplitConfig>& splits,
    uint64_t readBytes,
    std::shared_ptr<resource::TaskObjectReadBudget> taskBudget = {}) {
  auto pool = pangrova::test::testLeafPool("artifact-retrieval-preparation");
  velox::OperatorMemoryResource scratch(pool.get());
  auto preparation = ArtifactRetrievalPlanner::prepare(plan, bindings, splits, readBytes,
      taskBudget, [&]() -> resource::OwnerMemoryResource& { return scratch; }, [] {});
  EXPECT_EQ(pool->usedBytes(), 0) << "Search scratch must not escape preparation";
  return preparation;
}

class TestDirectory final {
 public:
  TestDirectory() {
    const auto pattern = (std::filesystem::temp_directory_path() /
                          "pangrova-artifact-retrieval-XXXXXX")
                             .string();
    std::vector<char> mutable_pattern(pattern.begin(), pattern.end());
    mutable_pattern.push_back('\0');
    const auto* created = ::mkdtemp(mutable_pattern.data());
    if (created == nullptr) {
      throw std::system_error(errno, std::generic_category(),
                              "Cannot create artifact retrieval test directory");
    }
    path_ = created;
  }
  ~TestDirectory() {
    resource::ImmutableArtifactCache::instance().shutdown();
    if (pangrova::resource::ParsedArtifactCache::instance().enabled()) {
      pangrova::resource::ParsedArtifactCache::instance().shutdown();
    }
    std::error_code ignored;
    std::filesystem::remove_all(path_, ignored);
  }
  const std::filesystem::path& path() const { return path_; }

 private:
  std::filesystem::path path_;
};

std::string sha256File(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary);
  EVP_MD_CTX* context = EVP_MD_CTX_new();
  EXPECT_NE(context, nullptr);
  EXPECT_EQ(EVP_DigestInit_ex(context, EVP_sha256(), nullptr), 1);
  std::string buffer(4096, '\0');
  while (input) {
    input.read(buffer.data(), buffer.size());
    if (input.gcount() > 0) {
      EXPECT_EQ(EVP_DigestUpdate(
          context, buffer.data(), static_cast<size_t>(input.gcount())), 1);
    }
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  EXPECT_EQ(EVP_DigestFinal_ex(context, digest.data(), &size), 1);
  EVP_MD_CTX_free(context);
  return {reinterpret_cast<const char*>(digest.data()), size};
}

void addObject(
    proto::ArtifactBinding* artifact,
    const std::filesystem::path& path,
    const std::string& role,
    uint32_t ordinal) {
  auto* object = artifact->add_split_objects();
  object->set_object_id("object-1:" + role);
  object->set_opaque_uri(path.string());
  object->set_size_bytes(std::filesystem::file_size(path));
  object->mutable_checksum()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  object->mutable_checksum()->set_digest(sha256File(path));
  object->set_object_role(role);
  object->set_source_object_id("object-1");
  object->set_row_count(4);
  object->set_ordinal(ordinal);
  object->set_scope(proto::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT);
}

void addGenerationObject(
    proto::ArtifactBinding* artifact,
    const std::filesystem::path& path,
    const std::string& role,
    uint32_t ordinal) {
  auto* object = artifact->add_split_objects();
  object->set_object_id("generation-1:" + role);
  object->set_opaque_uri(path.string());
  object->set_size_bytes(std::filesystem::file_size(path));
  object->mutable_checksum()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
  object->mutable_checksum()->set_digest(sha256File(path));
  object->set_object_role(role);
  object->set_source_object_id(artifact->generation());
  object->set_row_count(4);
  object->set_ordinal(ordinal);
  object->set_scope(proto::ARTIFACT_OBJECT_SCOPE_GENERATION);
}

void addOption(
    proto::CapabilityInvocation* invocation,
    const std::string& name,
    const proto::TypedValue& value) {
  auto* option = invocation->add_options();
  option->set_name(name);
  *option->mutable_value() = value;
}

substrait::Plan buildPlan(
    AnnAlgorithm algorithm = AnnAlgorithm::DISKANN,
    const std::string& metric_name = "L2", uint32_t candidate_limit = 2) {
  substrait::Plan plan;
  auto* root = plan.add_relations()->mutable_root();
  root->add_names("id");
  root->add_names("score");
  auto* extension = root->mutable_input()->mutable_extension_single();
  auto* read = extension->mutable_input()->mutable_read();
  read->mutable_named_table()->add_names("items");
  read->mutable_base_schema()->add_names("id");
  read->mutable_base_schema()->mutable_struct_()->add_types()->mutable_i64()
      ->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
  read->mutable_base_schema()->add_names("score");
  read->mutable_base_schema()->mutable_struct_()->add_types()->mutable_fp64()
      ->set_nullability(substrait::Type::NULLABILITY_NULLABLE);

  proto::RelationDetailEnvelope envelope;
  envelope.set_schema_version(1);
  auto* detail = envelope.mutable_retrieval_source();
  detail->set_plan_node_id(annName(algorithm) + "-1");
  detail->set_source_id("catalog.schema.items");
  detail->set_candidate_limit(candidate_limit);
  detail->set_output_limit(2);
  detail->set_exact_rescore_limit(2);
  auto* invocation = detail->mutable_invocation();
  *invocation->mutable_capability() = annRetrieval(algorithm).ref();
  auto* score = invocation->add_arguments();
  score->set_name("score");
  score->mutable_expression()->mutable_selection()->mutable_root_reference();
  score->mutable_expression()
      ->mutable_selection()
      ->mutable_direct_reference()
      ->mutable_struct_field()
      ->set_field(1);
  auto* contract = detail->mutable_output_contract();
  contract->set_schema_version(
      pangrova::capability::kRetrievalCandidateSchemaVersion);
  contract->set_identity_kind(pangrova::protocol::v2::CANDIDATE_IDENTITY_KIND_VALUE_FIELDS);
  contract->set_score_direction(proto::SCORE_DIRECTION_LOWER_IS_BETTER);
  contract->add_stable_key_fields("id");
  contract->mutable_schema()->add_names("id");
  contract->mutable_schema()->mutable_struct_()->add_types()->mutable_i64()
      ->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
  contract->mutable_schema()->add_names("score");
  contract->mutable_schema()->mutable_struct_()->add_types()->mutable_fp64()
      ->set_nullability(substrait::Type::NULLABILITY_NULLABLE);

  proto::TypedValue vector;
  vector.mutable_type()->set_canonical_sql("VECTOR(4, FLOAT)");
  auto* tensor = vector.mutable_tensor_value();
  tensor->set_element_type(proto::TensorValue::ELEMENT_TYPE_FLOAT32);
  tensor->add_shape(4);
  std::string packed;
  for (float value : std::vector<float>{1, 0, 0, 0}) {
    const uint32_t bits = std::bit_cast<uint32_t>(value);
    for (size_t byte = 0; byte < sizeof(uint32_t); ++byte) {
      packed.push_back(static_cast<char>((bits >> (byte * 8)) & 0xffU));
    }
  }
  tensor->set_packed_little_endian_values(packed);
  addOption(invocation, "query_vector", vector);
  proto::TypedValue metric;
  metric.set_string_value(metric_name);
  addOption(invocation, "metric", metric);
  proto::TypedValue search_list;
  search_list.set_int64_value(4);
  const std::string search_parameter = algorithm == AnnAlgorithm::HNSW
      ? "ef_search"
      : algorithm == AnnAlgorithm::IVF_PQ ? "nprobes" : "search_list_size";
  addOption(invocation, search_parameter, search_list);
  extension->mutable_detail()->PackFrom(envelope);

  return pangrova::test::canonicalTestPlan(std::move(plan));
}

substrait::Plan buildBm25Plan() {
  substrait::Plan plan;
  auto* root = plan.add_relations()->mutable_root();
  root->add_names("id");
  root->add_names("score");
  auto* extension = root->mutable_input()->mutable_extension_single();
  auto* read = extension->mutable_input()->mutable_read();
  read->mutable_named_table()->add_names("items");
  read->mutable_base_schema()->add_names("id");
  read->mutable_base_schema()->mutable_struct_()->add_types()->mutable_i64()
      ->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
  read->mutable_base_schema()->add_names("score");
  read->mutable_base_schema()->mutable_struct_()->add_types()->mutable_fp64()
      ->set_nullability(substrait::Type::NULLABILITY_NULLABLE);

  proto::RelationDetailEnvelope envelope;
  envelope.set_schema_version(1);
  auto* detail = envelope.mutable_retrieval_source();
  detail->set_plan_node_id("bm25-1");
  detail->set_source_id("catalog.schema.items");
  detail->set_candidate_limit(2);
  detail->set_output_limit(2);
  detail->set_exact_rescore_limit(2);
  auto* invocation = detail->mutable_invocation();
  *invocation->mutable_capability() =
      pangrova::capability::bm25RetrievalDescriptor().ref();
  auto* score = invocation->add_arguments();
  score->set_name("score");
  score->mutable_expression()->mutable_selection()->mutable_root_reference();
  score->mutable_expression()
      ->mutable_selection()
      ->mutable_direct_reference()
      ->mutable_struct_field()
      ->set_field(1);
  proto::TypedValue query;
  query.mutable_type()->set_canonical_sql("VARCHAR");
  query.set_string_value("distributed search");
  addOption(invocation, "query_text", query);
  proto::TypedValue analyzer;
  analyzer.mutable_type()->set_canonical_sql("VARCHAR");
  analyzer.set_string_value("standard-v1");
  addOption(invocation, "analyzer", analyzer);
  proto::TypedValue k1;
  k1.mutable_type()->set_canonical_sql("DOUBLE");
  k1.set_double_value(1.2);
  addOption(invocation, "k1", k1);
  proto::TypedValue b;
  b.mutable_type()->set_canonical_sql("DOUBLE");
  b.set_double_value(0.75);
  addOption(invocation, "b", b);
  extension->mutable_detail()->PackFrom(envelope);
  return pangrova::test::canonicalTestPlan(std::move(plan));
}

proto::OperatorBinding buildBinding(
    const std::filesystem::path& root,
    AnnAlgorithm algorithm = AnnAlgorithm::DISKANN,
    const std::string& metric_name = "L2", uint32_t candidate_limit = 2) {
  proto::OperatorBinding binding;
  binding.set_plan_node_id(annName(algorithm) + "-1");
  *binding.mutable_capability() = annRetrieval(algorithm).ref();
  auto* policy = binding.mutable_execution_policy();
  policy->set_coverage_policy(proto::COVERAGE_POLICY_REQUIRE_COMPLETE);
  policy->set_fallback_policy(proto::FALLBACK_POLICY_FORBID);
  policy->set_retry_class(proto::RETRY_CLASS_IDEMPOTENT);
  auto* approximation = policy->mutable_approximation();
  approximation->set_profile_id(annName(algorithm) +
      (algorithm == AnnAlgorithm::DISKANN ? "-l2-exact-rescore" : "-metric-exact-rescore"));
  approximation->set_candidate_limit(candidate_limit);
  approximation->set_exact_rescore_limit(2);
  approximation->set_required_recall_at_k(0.95);
  approximation->set_recall_k(2);

  auto* artifact = binding.add_artifacts();
  artifact->set_artifact_id("index-1");
  artifact->set_artifact_type("VECTOR_INDEX");
  artifact->set_generation("1");
  artifact->set_source_id("catalog.schema.items");
  artifact->set_source_snapshot("snapshot-1");
  *artifact->mutable_format() = annFormat(algorithm);
  *artifact->mutable_row_locator() =
      pangrova::capability::physicalRowLocatorContract();
  auto* dimension = artifact->add_properties();
  dimension->set_name("dimension");
  dimension->mutable_value()->set_int64_value(4);
  if (algorithm != AnnAlgorithm::DISKANN) {
    auto* metric = artifact->add_properties();
    metric->set_name("metric");
    metric->mutable_value()->set_string_value(metric_name);
  }
  const std::string role = algorithm == AnnAlgorithm::HNSW
      ? "HNSW_GRAPH"
      : algorithm == AnnAlgorithm::IVF_PQ ? "IVF_PQ_INDEX" : "DISKANN_GRAPH";
  addObject(
      artifact, root / ("segment." + annName(algorithm)), role, 0);
  addObject(
      artifact, root / ("segment." + annName(algorithm) + ".vecs"),
      "RAW_VECTORS", 1);
  addObject(artifact, root / "segment.locators", "ROW_LOCATORS", 2);
  return binding;
}

proto::OperatorBinding buildBm25Binding(const std::filesystem::path& root) {
  proto::OperatorBinding binding;
  binding.set_plan_node_id("bm25-1");
  *binding.mutable_capability() =
      pangrova::capability::bm25RetrievalDescriptor().ref();
  auto* policy = binding.mutable_execution_policy();
  policy->set_coverage_policy(proto::COVERAGE_POLICY_REQUIRE_COMPLETE);
  policy->set_fallback_policy(proto::FALLBACK_POLICY_FORBID);
  policy->set_retry_class(proto::RETRY_CLASS_IDEMPOTENT);
  auto* approximation = policy->mutable_approximation();
  approximation->set_profile_id("bm25-shard-exact");
  approximation->set_candidate_limit(2);
  approximation->set_exact_rescore_limit(2);
  approximation->set_required_recall_at_k(1.0);
  approximation->set_recall_k(2);

  auto* artifact = binding.add_artifacts();
  artifact->set_artifact_id("text-index-1");
  artifact->set_artifact_type("TEXT_INDEX");
  artifact->set_generation("1");
  artifact->set_source_id("catalog.schema.items");
  artifact->set_source_snapshot("snapshot-1");
  *artifact->mutable_format() = pangrova::capability::bm25ArtifactFormat();
  *artifact->mutable_row_locator() =
      pangrova::capability::physicalRowLocatorContract();
  auto* analyzer = artifact->add_properties();
  analyzer->set_name("analyzer");
  analyzer->mutable_value()->set_string_value("standard-v1");
  addObject(artifact, root / "segment.bm25", "BM25_POSTINGS", 0);
  addObject(artifact, root / "segment.locators", "ROW_LOCATORS", 1);
  addGenerationObject(
      artifact, root / "corpus.stats", "BM25_CORPUS_STATS", 0);
  return binding;
}

void buildArtifacts(
    const std::filesystem::path& root,
    AnnAlgorithm algorithm = AnnAlgorithm::DISKANN,
    vector::DistanceMetric metric = vector::DistanceMetric::L2,
    const std::vector<float>& vectors = {
        1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1}) {
  vector::diskann::VamanaConfig config;
  config.dimension = 4;
  config.maxDegree = 2;
  config.searchListSize = 4;
  config.pqSubvectors = 1;
  config.pqBitsPerCode = 2;
  config.beamWidth = 2;
  const auto index_path = root / ("segment." + annName(algorithm));
  if (algorithm == AnnAlgorithm::DISKANN) {
    vector::diskann::DiskAnnBuilder(config).buildFromVectors(
        vectors.data(), 4, 4, index_path.string());
  } else if (algorithm == AnnAlgorithm::HNSW) {
    vector::hnsw::HnswIndex index({4, 3, 4, metric});
    index.build(vectors.data(), 4, 4);
    ASSERT_TRUE(index.save(index_path.string()));
    std::ofstream raw(index_path.string() + ".vecs", std::ios::binary);
    for (float value : vectors) {
      vector::ann::writeFloat(raw, value);
    }
  } else {
    vector::ivfpq::IvfPqIndex index({4, 4, 1, 2, 4, 4, metric});
    index.build(vectors.data(), 4, 4);
    ASSERT_TRUE(index.save(index_path.string()));
    std::ofstream raw(index_path.string() + ".vecs", std::ios::binary);
    for (float value : vectors) {
      vector::ann::writeFloat(raw, value);
    }
  }
  const std::vector<uint64_t> positions{10, 20, 30, 40};
  RowLocatorSidecar::writePhysicalRowPositions(
      (root / "segment.locators").string(), positions);
}

void buildBm25Artifacts(const std::filesystem::path& root) {
  text::bm25::Bm25SegmentBuilder builder;
  builder.addDocument("distributed query engine search");
  builder.addDocument("unrelated document");
  builder.addDocument("distributed distributed search infrastructure");
  builder.addDocument("search engine");
  builder.write((root / "segment.bm25").string());
  builder.writeStatistics((root / "corpus.stats").string());
  const std::vector<uint64_t> positions{10, 20, 30, 40};
  RowLocatorSidecar::writePhysicalRowPositions(
      (root / "segment.locators").string(), positions);
}

}  // namespace

TEST(ArtifactRetrievalPlannerTest, RejectsIncompatibleVersionBeforeRetrievalInspection) {
  // No valid retrieval binding is provided: version rejection must precede
  // inspecting any relation or resolving an external artifact.
  for (int invalid = 0; invalid < 3; ++invalid) {
    substrait::Plan plan;
    plan.add_relations()->mutable_rel()->mutable_extension_single();
    if (invalid != 0) plan.mutable_version()->set_major_number(0);
    if (invalid == 2) {
      plan.mutable_version()->set_producer("future-producer");
      plan.mutable_version()->set_major_number(1);
    }
    try {
      prepareWithScratch(plan, {}, {}, 0);
      FAIL() << "Incompatible plan reached retrieval preparation";
    } catch (const std::runtime_error& failure) {
      const char* expected[] = {"missing required Version", "producer is empty", "major-version mismatch"};
      EXPECT_NE(std::string(failure.what()).find(expected[invalid]), std::string::npos);
    }
  }
}

TEST(ArtifactRetrievalPlannerTest, DiskAnnPreparationRequiresItsOwnLiveMemoryAndCancellation) {
  TestDirectory directory;
  buildArtifacts(directory.path());
  resource::ImmutableArtifactCache::instance().configure(
      (directory.path() / "cache").string(), 16 * 1024 * 1024);
  pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
  auto bindings = std::unordered_map<std::string, proto::OperatorBinding>{
      {"diskann-1", buildBinding(directory.path())}};
  split::SplitConfig split;
  split.split_id = "split-1";
  split.table_name = "catalog.schema.items";
  split.source_snapshot = "snapshot-1";
  split.data_object_id = "object-1";
  split.file_path = (directory.path() / "data.parquet").string();
  auto plan = buildPlan();
  EXPECT_THROW(ArtifactRetrievalPlanner::prepare(plan, bindings, {split}, 16 * 1024 * 1024), std::runtime_error);
  auto root = pangrova::test::testRootPool("artifact-retrieval-cancel");
  auto pool = root->addLeafChild("scratch");
  velox::OperatorMemoryResource owner(pool.get());
  size_t calls = 0;
  EXPECT_THROW(ArtifactRetrievalPlanner::prepare(plan, bindings, {split}, 16 * 1024 * 1024, nullptr,
      [&]() -> resource::OwnerMemoryResource& { return owner; }, [&] {
        if (++calls == 4) throw std::runtime_error("stop preparation");
      }), std::runtime_error);
  EXPECT_EQ(pool->usedBytes(), 0);
  auto normal = ArtifactRetrievalPlanner::prepare(plan, bindings, {split}, 16 * 1024 * 1024, nullptr,
      [&]() -> resource::OwnerMemoryResource& { return owner; }, [] {});
  ASSERT_TRUE(normal->split_overrides.contains("diskann-1"));
  EXPECT_EQ(pool->usedBytes(), 0);
  EXPECT_FALSE(split.retrieval_candidates);
}

TEST(ArtifactRetrievalPlannerTest, MaterializesSearchesAndReusesImmutableCache) {
  TestDirectory directory;
  buildArtifacts(directory.path());
  resource::ImmutableArtifactCache::instance().configure(
      (directory.path() / "cache").string(), 16 * 1024 * 1024);
  pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
  auto binding = buildBinding(directory.path());
  split::SplitConfig split;
  split.split_id = "split-1";
  split.table_name = "catalog.schema.items";
  split.source_snapshot = "snapshot-1";
  split.data_object_id = "object-1";
  split.file_path = (directory.path() / "data.parquet").string();

  const std::vector<split::SplitConfig> splits{split};
  auto prepared = prepareWithScratch(
      buildPlan(), {{"diskann-1", binding}}, splits, 16 * 1024 * 1024);
  EXPECT_FALSE(splits[0].retrieval_candidates);
  ASSERT_TRUE(prepared->split_overrides.contains("diskann-1"));
  const auto& prepared_split = prepared->split_overrides.at("diskann-1")[0];
  EXPECT_TRUE(prepared_split.retrieval_candidates);
  ASSERT_EQ(prepared_split.retrieval_candidates->positions.size(), 2);
  EXPECT_TRUE(std::binary_search(
      prepared_split.retrieval_candidates->positions.begin(),
      prepared_split.retrieval_candidates->positions.end(),
      10));
  EXPECT_GT(prepared->downloaded_bytes, 0);
  EXPECT_EQ(prepared->leases.size(), 3);

  auto cached = prepareWithScratch(
      buildPlan(), {{"diskann-1", binding}}, {split}, 0);
  EXPECT_EQ(cached->downloaded_bytes, 0);
  EXPECT_EQ(cached->split_overrides.at("diskann-1")[0].retrieval_candidates->positions,
            prepared_split.retrieval_candidates->positions);
}

TEST(ArtifactRetrievalPlannerTest, ExactTopKRequiresZeroDetailRescoreAndNoArtifact) {
  TestDirectory directory;
  buildArtifacts(directory.path());
  auto plan = buildPlan();
  auto* extension = plan.mutable_relations(0)
      ->mutable_root()
      ->mutable_input()
      ->mutable_extension_single();
  proto::RelationDetailEnvelope envelope;
  ASSERT_TRUE(extension->detail().UnpackTo(&envelope));
  auto* detail = envelope.mutable_retrieval_source();
  *detail->mutable_invocation()->mutable_capability() =
      pangrova::capability::exactTopKRetrievalDescriptor().ref();
  detail->mutable_invocation()->clear_options();
  detail->set_exact_rescore_limit(0);
  extension->mutable_detail()->PackFrom(envelope);
  plan = pangrova::test::canonicalTestPlan(std::move(plan));

  auto binding = buildBinding(directory.path());
  *binding.mutable_capability() =
      pangrova::capability::exactTopKRetrievalDescriptor().ref();
  binding.clear_artifacts();
  binding.mutable_execution_policy()
      ->mutable_approximation()
      ->set_exact_rescore_limit(detail->candidate_limit());
  split::SplitConfig split;
  split.split_id = "split-1";
  auto prepared = prepareWithScratch(
      plan, {{"diskann-1", binding}}, {split}, 0);
  EXPECT_EQ(prepared->downloaded_bytes, 0);
  EXPECT_TRUE(prepared->split_overrides.empty());
  EXPECT_TRUE(prepared->leases.empty());
}

TEST(ArtifactRetrievalPlannerTest, HnswAndIvfPqExecuteInNativeWithExactRescore) {
  for (AnnAlgorithm algorithm : {AnnAlgorithm::HNSW, AnnAlgorithm::IVF_PQ}) {
    TestDirectory directory;
    buildArtifacts(directory.path(), algorithm);
    resource::ImmutableArtifactCache::instance().configure(
        (directory.path() / "cache").string(), 16 * 1024 * 1024);
    pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
    auto binding = buildBinding(directory.path(), algorithm);
    split::SplitConfig split;
    split.split_id = "split-1";
    split.table_name = "catalog.schema.items";
    split.source_snapshot = "snapshot-1";
    split.data_object_id = "object-1";

    const std::string plan_node = annName(algorithm) + "-1";
    const auto plan = buildPlan(algorithm);
    const std::vector<split::SplitConfig> splits{split};
    auto prepared = prepareWithScratch(
        plan, {{plan_node, binding}}, splits,
        16 * 1024 * 1024);
    const auto& positions = prepared->split_overrides.at(plan_node)[0]
        .retrieval_candidates->positions;
    ASSERT_EQ(positions.size(), 2);
    EXPECT_TRUE(std::binary_search(positions.begin(), positions.end(), 10));
    EXPECT_EQ(prepared->leases.size(), 3);

    const auto converter_registry =
        facebook::velox::exec::FunctionRegistrySnapshot::capture();
    pangrova::velox::VeloxPlanConverter converter(converter_registry);
    auto converted = converter.convertValidatedPlan(
        plan, splits, {{plan_node, binding}}, nullptr, prepared->split_overrides, 0);
    auto final_topn = std::dynamic_pointer_cast<
        const facebook::velox::core::TopNNode>(converted);
    ASSERT_NE(final_topn, nullptr);
    EXPECT_FALSE(final_topn->isPartial());
    EXPECT_EQ(final_topn->count(), 2);
    EXPECT_EQ(converter.scanNodeSplitOverrides().size(), 1);
  }
}

TEST(ArtifactRetrievalPlannerTest, EveryAnnMetricUsesMatchingExactRescore) {
  const std::vector<float> vectors{
      1, 0.25F, 0, 0,
      2, 0, 0, 0,
      100, 1, 0, 0,
      -1, 0, 0, 0};
  for (auto algorithm : {AnnAlgorithm::HNSW, AnnAlgorithm::IVF_PQ}) {
    for (const std::string metric_name : {"L2", "COSINE", "INNER_PRODUCT"}) {
      TestDirectory directory;
      buildArtifacts(directory.path(), algorithm,
          vector::distanceMetricFromName(metric_name), vectors);
      resource::ImmutableArtifactCache::instance().configure(
          (directory.path() / "cache").string(), 16 * 1024 * 1024);
      pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
      auto binding = buildBinding(directory.path(), algorithm, metric_name, 4);
      split::SplitConfig split;
      split.split_id = "split-1";
      split.table_name = "catalog.schema.items";
      split.source_snapshot = "snapshot-1";
      split.data_object_id = "object-1";
      const auto plan_node = annName(algorithm) + "-1";
      auto prepared = prepareWithScratch(
          buildPlan(algorithm, metric_name, 4), {{plan_node, binding}}, {split},
          16 * 1024 * 1024);
      // All four candidates are scored from RAW_VECTORS; only two survive.
      // Hard-coded L2 rescore would return {10,20} for every metric.
      EXPECT_EQ(prepared->split_overrides.at(plan_node)[0].retrieval_candidates->positions,
          metric_name == "L2" ? (std::vector<uint64_t>{10, 20})
                              : (std::vector<uint64_t>{20, 30}));
      EXPECT_EQ(prepared->leases.size(), 3);
    }
  }
}

TEST(ArtifactRetrievalPlannerTest, AnnExactTieUsesPhysicalPositionBeforeLocalTruncation) {
  // The query is {1,0,0,0}. Every vector below has equal Euclidean distance,
  // but graph insertion order is deliberately different from physical order.
  const std::vector<float> vectors{
      0, 1, 0, 0,
      0, -1, 0, 0,
      0, 0, 1, 0,
      0, 0, -1, 0};
  for (AnnAlgorithm algorithm : {AnnAlgorithm::HNSW, AnnAlgorithm::IVF_PQ}) {
    TestDirectory directory;
    buildArtifacts(directory.path(), algorithm, vector::DistanceMetric::L2, vectors);
    RowLocatorSidecar::writePhysicalRowPositions(
        (directory.path() / "segment.locators").string(),
        std::array<uint64_t, 4>{40, 10, 30, 20});
    resource::ImmutableArtifactCache::instance().configure(
        (directory.path() / "cache").string(), 16 * 1024 * 1024);
    pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
    auto binding = buildBinding(directory.path(), algorithm, "L2", 4);
    split::SplitConfig split;
    split.split_id = "split-1";
    split.table_name = "catalog.schema.items";
    split.source_snapshot = "snapshot-1";
    split.data_object_id = "object-1";
    const auto plan_node = annName(algorithm) + "-1";
    auto prepared = prepareWithScratch(
        buildPlan(algorithm, "L2", 4), {{plan_node, binding}}, {split},
        16 * 1024 * 1024);
    EXPECT_EQ(prepared->split_overrides.at(plan_node)[0].retrieval_candidates->positions,
        (std::vector<uint64_t>{10, 20}));
    EXPECT_EQ(prepared->leases.size(), 3);
  }
}

TEST(ArtifactRetrievalPlannerTest, AnnMetricFencesQueryBindingAndPersistedBytes) {
  for (auto algorithm : {AnnAlgorithm::HNSW, AnnAlgorithm::IVF_PQ}) {
    TestDirectory directory;
    buildArtifacts(directory.path(), algorithm); // Persisted L2 bytes.
    resource::ImmutableArtifactCache::instance().configure(
        (directory.path() / "cache").string(), 16 * 1024 * 1024);
    pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
    const auto plan_node = annName(algorithm) + "-1";
    split::SplitConfig split;
    split.split_id = "split-1";
    split.table_name = "catalog.schema.items";
    split.source_snapshot = "snapshot-1";
    split.data_object_id = "object-1";
    auto binding = buildBinding(directory.path(), algorithm, "COSINE");
    EXPECT_THROW(prepareWithScratch(
        buildPlan(algorithm, "INNER_PRODUCT"), {{plan_node, binding}}, {split},
        16 * 1024 * 1024), std::runtime_error);
    EXPECT_THROW(prepareWithScratch(
        buildPlan(algorithm, "COSINE"), {{plan_node, binding}}, {split},
        16 * 1024 * 1024), std::runtime_error);
    // A metric is mandatory in v2 metadata, not inferred from a query.
    binding.mutable_artifacts(0)->mutable_properties()->DeleteSubrange(1, 1);
    EXPECT_THROW(prepareWithScratch(
        buildPlan(algorithm), {{plan_node, binding}}, {split},
        16 * 1024 * 1024), std::runtime_error);
  }
}

TEST(ArtifactRetrievalPlannerTest, RejectsNonfiniteRecallBeforeReadingActualArtifacts) {
  TestDirectory directory;
  buildArtifacts(directory.path());
  split::SplitConfig split;
  split.table_name = "catalog.schema.items";
  split.source_snapshot = "snapshot-1";
  split.data_object_id = "object-1";
  for (double invalid : {std::numeric_limits<double>::quiet_NaN(),
      std::numeric_limits<double>::infinity()}) {
    auto binding = buildBinding(directory.path());
    binding.mutable_execution_policy()->mutable_approximation()->set_required_recall_at_k(invalid);
    EXPECT_THROW(prepareWithScratch(buildPlan(), {{"diskann-1", binding}},
        {split}, 16 * 1024 * 1024), std::runtime_error);
  }
}

TEST(ArtifactRetrievalPlannerTest, DisjointSourceRangesUseTheSameCandidatesAndScoresAsOneScan) {
  for (int kind = 0; kind < 4; ++kind) {
    TestDirectory directory;
    bool bm25 = kind == 3;
    auto ann = kind == 0 ? AnnAlgorithm::DISKANN : kind == 1 ? AnnAlgorithm::HNSW : AnnAlgorithm::IVF_PQ;
    if (bm25) buildBm25Artifacts(directory.path());
    else buildArtifacts(directory.path(), ann);
    resource::ImmutableArtifactCache::instance().configure((directory.path() / "cache").string(), 16 * 1024 * 1024);
    pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
    const auto plan = bm25 ? buildBm25Plan() : buildPlan(ann);
    const auto binding = bm25 ? buildBm25Binding(directory.path()) : buildBinding(directory.path(), ann);
    const auto node = bm25 ? "bm25-1" : annName(ann) + "-1";
    auto prepare = [&](const std::vector<split::SplitConfig>& ranges) {
      return prepareWithScratch(plan, {{node, binding}}, ranges, 16 * 1024 * 1024);
    };

    split::SplitConfig first;
    first.split_id = "range-a";
    first.connector_id = "iceberg";
    first.table_name = "catalog.schema.items";
    first.source_snapshot = "snapshot-1";
    first.data_object_id = "object-1";
    first.file_path = (directory.path() / "data.parquet").string();
    auto whole = prepare({first});
    const auto expected = whole->split_overrides.at(node).front().retrieval_candidates;
    ASSERT_EQ(expected->positions.size(), 2);
    ASSERT_EQ(expected->scores.has_value(), bm25);

    first.length = 100;
    auto second = first;
    second.split_id = "range-b";
    second.start_offset = 100;
    auto foreign = first;
    foreign.source_snapshot = "snapshot-2";
    auto prepared = prepare({second, foreign, first});
    const auto& selected = prepared->split_overrides.at(node);
    ASSERT_EQ(selected.size(), 2U);
    EXPECT_EQ(selected[0].split_id, second.split_id);
    EXPECT_EQ(selected[0].retrieval_candidates, selected[1].retrieval_candidates);
    EXPECT_EQ(selected[0].retrieval_candidates->positions, expected->positions);
    EXPECT_EQ(selected[0].retrieval_candidates->scores, expected->scores);
    EXPECT_EQ(prepared->leases.size(), whole->leases.size());

    second.start_offset = 99;
    EXPECT_THROW(prepare({first, second}), std::runtime_error);
    second.start_offset = INT64_MAX;
    EXPECT_THROW(prepare({first, second}), std::runtime_error);
    second.start_offset = 100;
    second.file_path += ".other";
    EXPECT_THROW(prepare({first, second}), std::runtime_error);
    first.length = 0;
    EXPECT_THROW(prepare({first, second}), std::runtime_error);
  }
}

TEST(ArtifactRetrievalPlannerTest, FailsClosedOnDimensionDrift) {
  TestDirectory directory;
  buildArtifacts(directory.path());
  resource::ImmutableArtifactCache::instance().configure(
      (directory.path() / "cache").string(), 16 * 1024 * 1024);
  pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
  auto binding = buildBinding(directory.path());
  binding.mutable_artifacts(0)
      ->mutable_properties(0)
      ->mutable_value()
      ->set_int64_value(3);
  split::SplitConfig split;
  split.table_name = "catalog.schema.items";
  split.source_snapshot = "snapshot-1";
  split.data_object_id = "object-1";
  EXPECT_THROW(
      prepareWithScratch(
          buildPlan(), {{"diskann-1", binding}}, {split}, 16 * 1024 * 1024),
      std::runtime_error);
}

TEST(ArtifactRetrievalPlannerTest, MaterializesBm25CandidatesAndExactScores) {
  TestDirectory directory;
  buildBm25Artifacts(directory.path());
  resource::ImmutableArtifactCache::instance().configure(
      (directory.path() / "cache").string(), 16 * 1024 * 1024);
  pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
  auto binding = buildBm25Binding(directory.path());
  split::SplitConfig split;
  split.split_id = "split-1";
  split.table_name = "catalog.schema.items";
  split.source_snapshot = "snapshot-1";
  split.data_object_id = "object-1";
  split.file_path = (directory.path() / "data.parquet").string();

  const std::vector<split::SplitConfig> splits{split};
  auto prepared = prepareWithScratch(
      buildBm25Plan(), {{"bm25-1", binding}}, splits, 16 * 1024 * 1024);

  EXPECT_FALSE(splits[0].retrieval_candidates);
  ASSERT_TRUE(prepared->split_overrides.contains("bm25-1"));
  const auto& prepared_split = prepared->split_overrides.at("bm25-1")[0];
  EXPECT_TRUE(prepared_split.retrieval_candidates);
  EXPECT_TRUE(prepared_split.retrieval_candidates->scores.has_value());
  ASSERT_EQ(prepared_split.retrieval_candidates->positions.size(), 2);
  EXPECT_EQ(prepared_split.retrieval_candidates->scores->size(), 2);
  EXPECT_TRUE(std::binary_search(
      prepared_split.retrieval_candidates->positions.begin(),
      prepared_split.retrieval_candidates->positions.end(), 30));
  for (uint64_t position : prepared_split.retrieval_candidates->positions) {
    auto score = prepared_split.retrieval_candidates->scores->find(position);
    ASSERT_NE(score, prepared_split.retrieval_candidates->scores->end());
    EXPECT_GT(score->second, 0.0);
  }
  EXPECT_EQ(prepared->leases.size(), 3);
}

TEST(ArtifactRetrievalPlannerTest, Bm25TruncatesEqualScoresByPhysicalPositionNotBuildOrder) {
  TestDirectory directory;
  text::bm25::Bm25SegmentBuilder builder;
  for (size_t row = 0; row < 4; ++row) builder.addDocument("distributed search");
  builder.write((directory.path() / "segment.bm25").string());
  builder.writeStatistics((directory.path() / "corpus.stats").string());
  RowLocatorSidecar::writePhysicalRowPositions((directory.path() / "segment.locators").string(),
      std::array<uint64_t, 4>{40, 10, 30, 20});
  resource::ImmutableArtifactCache::instance().configure((directory.path() / "cache").string(), 16 * 1024 * 1024);
  pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
  auto binding = buildBm25Binding(directory.path());
  split::SplitConfig split;
  split.split_id = "split-1";
  split.table_name = "catalog.schema.items";
  split.source_snapshot = "snapshot-1";
  split.data_object_id = "object-1";
  split.file_path = (directory.path() / "data.parquet").string();
  auto prepared = prepareWithScratch(buildBm25Plan(), {{"bm25-1", binding}}, {split}, 16 * 1024 * 1024);
  ASSERT_TRUE(prepared->split_overrides.contains("bm25-1"));
  const auto& selected = prepared->split_overrides.at("bm25-1").front();
  EXPECT_EQ(selected.retrieval_candidates->positions, (std::vector<uint64_t>{10, 20}));
  ASSERT_EQ(selected.retrieval_candidates->scores->size(), 2);
  EXPECT_EQ(selected.retrieval_candidates->scores->at(10), selected.retrieval_candidates->scores->at(20));
}

TEST(ArtifactRetrievalPlannerTest, Bm25AnalyzerDriftFailsClosed) {
  TestDirectory directory;
  buildBm25Artifacts(directory.path());
  resource::ImmutableArtifactCache::instance().configure(
      (directory.path() / "cache").string(), 16 * 1024 * 1024);
  pangrova::resource::ParsedArtifactCache::instance().configure(16 * 1024 * 1024);
  auto binding = buildBm25Binding(directory.path());
  binding.mutable_artifacts(0)
      ->mutable_properties(0)
      ->mutable_value()
      ->set_string_value("unknown");
  split::SplitConfig split;
  split.table_name = "catalog.schema.items";
  split.source_snapshot = "snapshot-1";
  split.data_object_id = "object-1";

  EXPECT_THROW(
      prepareWithScratch(
          buildBm25Plan(), {{"bm25-1", binding}}, {split}, 16 * 1024 * 1024),
      std::runtime_error);
}

}  // namespace pangrova::artifact::test
