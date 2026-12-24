#include "TestTempDirectory.h"
#include "engine/columnar/ArrowCData.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/OrdinaryFileAllocation.h"
#include "lance/LanceDatasetPublication.h"
#include "lance/LanceBlobCandidateVersion.h"
#include "lance/LanceClosureProfile.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "lance/LanceOrdinaryFileStage.h"
#include "lance/LanceOrdinaryNestedProjection.h"
#include "pangrova/protocol/v2/task.pb.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <array>
#include <chrono>
#include <gtest/gtest.h>

namespace pangrova::lance {
namespace {
namespace pb = protocol::v2;

TEST(LanceOrdinaryFileStageTest, NestedProjectionOnlyRestoresCompleteComputedNames) {
  const auto pair = [](const std::string& first, const std::string& second) {
    return arrow::struct_({arrow::field(first, arrow::int32()), arrow::field(second, arrow::int32())});
  };
  const auto expected = pair("one", "two");
  const auto computed = pair("field_0", "field_1");
  const auto bind = [](const auto& actual, const auto& target) {
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("payload", actual)}), 2,
        {arrow::MakeArrayOfNull(actual, 2).ValueOrDie()});
    return bindOrdinaryNestedProjection(batch, arrow::schema({arrow::field("payload", target)}));
  };
  EXPECT_NO_THROW(bind(expected, expected));
  EXPECT_NO_THROW(bind(computed, expected));
  const auto list = arrow::list(arrow::list(expected));
  auto restored = bind(arrow::list(arrow::list(computed)), list);
  EXPECT_TRUE(restored->column(0)->type()->Equals(list, true));
  EXPECT_EQ(restored->column(0)->null_count(), 2);
  EXPECT_THROW(bind(pair("two", "one"), expected), std::invalid_argument);
  EXPECT_THROW(bind(pair("field_1", "field_0"), expected), std::invalid_argument);
  EXPECT_THROW(bind(pair("one", "field_1"), expected), std::invalid_argument);
  EXPECT_THROW(bind(pair("bad", "two"), expected), std::invalid_argument);
  EXPECT_THROW(bind(arrow::list(pair("field_1", "field_0")), arrow::list(expected)), std::invalid_argument);
  EXPECT_THROW(bind(arrow::list(arrow::int64()), arrow::list(arrow::int32())), std::invalid_argument);
  EXPECT_THROW(bind(arrow::list(expected), expected), std::invalid_argument);
  EXPECT_THROW(bind(arrow::struct_({arrow::field("one", arrow::int32())}), expected), std::invalid_argument);
  const auto map = arrow::map(arrow::int32(), expected);
  EXPECT_THROW(bind(map, map), std::invalid_argument);
  EXPECT_THROW(bind(arrow::list(map), arrow::list(map)), std::invalid_argument);
}

TEST(LanceOrdinaryFileStageTest, OriginalStandardReplacementRequiresItsVersionedRemoteProvider) {
  pb::LanceWriteBinding binding;
  binding.set_operation(pb::LANCE_WRITE_OPERATION_OVERWRITE);
  binding.set_schema_profile(pb::LANCE_DATASET_SCHEMA_PROFILE_STANDARD);
  EXPECT_TRUE(resource::ordinaryReplacement(binding, pb::ExactObjectRevisionRef::PROVIDER_S3));
  EXPECT_TRUE(resource::ordinaryReplacement(binding, pb::ExactObjectRevisionRef::PROVIDER_OSS));
  EXPECT_FALSE(resource::ordinaryReplacement(binding, pb::ExactObjectRevisionRef::PROVIDER_UNSPECIFIED));
  for (auto excluded : {pb::LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR,
                        pb::LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT}) {
    binding.set_schema_profile(excluded);
    EXPECT_FALSE(resource::ordinaryReplacement(binding, pb::ExactObjectRevisionRef::PROVIDER_OSS));
  }
  binding.set_schema_profile(pb::LANCE_DATASET_SCHEMA_PROFILE_STANDARD);
  binding.set_operation(pb::LANCE_WRITE_OPERATION_APPEND);
  EXPECT_FALSE(resource::ordinaryReplacement(binding, pb::ExactObjectRevisionRef::PROVIDER_OSS));
}

// Positive SDK staging/transaction metadata test. The separate V311
// integration exercises actual provider receipts; this fixture proves the
// official local encoder and deterministic canonical uncommitted transaction.
TEST(LanceOrdinaryFileStageTest, ProducesOneDeterministicOfficialTransactionFromClosedData) {
  pangrova::test::TestTempDirectory spill;
  auto schema = arrow::schema({arrow::field("id", arrow::int32())});
  columnar::ArrowCData schemaData;
  ASSERT_TRUE(arrow::ExportSchema(*schema, &schemaData.schema).ok());
  const auto fingerprint = LanceDatasetPublication::schemaFingerprint(schemaData.schema);
  pb::TaskAttemptId attempt;
  attempt.set_query_or_job_id("ordinary-original");
  attempt.set_task_id("ordinary-original-1");
  attempt.set_stage_id(1);
  attempt.set_plan_epoch(1);
  attempt.set_fencing_token(1);
  attempt.set_control_epoch(1);
  attempt.mutable_execution_owner()->set_owner_id("original-owner");
  attempt.mutable_execution_owner()->set_owner_incarnation("original-owner-incarnation");
  attempt.mutable_execution_owner()->set_fencing_token(1);
  const auto attemptBytes = attempt.SerializeAsString();
  resource::FileContentDigest attemptDigest;
  attemptDigest.append(attemptBytes);
  const auto hash = attemptDigest.finish().sha256;
  constexpr char hex[] = "0123456789abcdef";
  std::string name = "attempt-";
  for (unsigned char byte : hash) { name += hex[byte >> 4]; name += hex[byte & 15]; }

  pb::LanceWriteBinding binding;
  binding.set_dataset_uri("oss://bucket/warehouse/table.lance");
  binding.set_operation(pb::LANCE_WRITE_OPERATION_CREATE);
  binding.set_write_id("ordinary-write");
  binding.set_generation("ordinary-generation");
  binding.set_allocation_staging_prefix("_pangrova/write-staging/original");
  binding.set_transaction_staging_prefix(binding.allocation_staging_prefix() + "/" + name);
  binding.add_write_column_names("id");
  binding.mutable_catalog()->set_catalog_name("lake");
  binding.mutable_schema_fence_sha256()->set_algorithm(pb::Checksum::ALGORITHM_SHA256);
  binding.mutable_schema_fence_sha256()->set_digest(fingerprint.data(), fingerprint.size());
  auto* file = binding.mutable_ordinary_file();
  *file->mutable_task_attempt() = attempt;
  file->set_data_uri(binding.dataset_uri() + "/data/" + name + ".lance");
  file->set_maximum_file_bytes(64ULL * 1024 * 1024);
  file->set_maximum_transaction_bytes(1024 * 1024);
  file->set_writer_cache_bytes(4 * 1024 * 1024);
  const auto bytes = binding.SerializeAsString();
  const auto directory = spill.path().string();
  const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  LanceCOrdinaryFileOptions options{};
  options.binding = reinterpret_cast<const uint8_t*>(bytes.data());
  options.binding_len = bytes.size();
  options.task_attempt = reinterpret_cast<const uint8_t*>(attemptBytes.data());
  options.task_attempt_len = attemptBytes.size();
  options.spill_directory = directory.c_str();
  options.spill_bytes = file->maximum_file_bytes();
  options.native_memory_bytes = file->writer_cache_bytes();
  options.object_read_bytes = file->maximum_file_bytes() + file->maximum_transaction_bytes();
  options.object_write_bytes = options.object_read_bytes;
  options.deadline_epoch_ms = now + 60000;
  struct Close {
    LanceOrdinaryFileStage& owner;
    ~Close() { try { owner.close(); } catch (...) {} }
  };
  // Real zero-row official SDK closure yields transaction metadata only.
  // No DATA stream, version or receipt is manufactured by this stage.
  {
    LanceOrdinaryFileStage empty(options, schemaData.schema);
    Close closeEmpty{empty};
    const auto facts = empty.finish();
    ASSERT_EQ(facts.rows, 0u);
    ASSERT_EQ(facts.bytes, 0u);
    ASSERT_EQ(facts.file_count, 0u);
    const auto transaction = empty.prepareTransaction({});
    ASSERT_FALSE(transaction.empty());
    EXPECT_LE(transaction.size(), file->maximum_transaction_bytes());
    EXPECT_EQ(empty.prepareTransaction({}), transaction);
    ASSERT_NO_THROW(empty.close());
  }
  LanceOrdinaryFileStage stage(options, schemaData.schema);
  Close cleanup{stage};

  arrow::Int32Builder data;
  constexpr uint32_t rows = 65537;
  uint32_t value = 31;
  for (uint32_t row = 0; row < rows; ++row) {
    value ^= value << 13; value ^= value >> 17; value ^= value << 5;
    ASSERT_TRUE(data.Append(static_cast<int32_t>(value)).ok());
  }
  auto record = arrow::RecordBatch::Make(schema, rows, {data.Finish().ValueOrDie()});
  columnar::ArrowCData encoded;
  ASSERT_TRUE(arrow::ExportRecordBatch(*record, &encoded.array, &encoded.schema).ok());
  stage.write(encoded.array, encoded.schema);
  const auto facts = stage.finish();
  ASSERT_EQ(facts.rows, rows);
  ASSERT_GT(facts.bytes, 64 * 1024u);
  ASSERT_EQ(facts.file_count, 1u);
  const auto fileFacts = stage.fileFacts(0);
  ASSERT_EQ(fileFacts.rows, facts.rows);
  ASSERT_EQ(fileFacts.bytes, facts.bytes);
  ASSERT_TRUE(stage.matchesOriginalBinding(bytes));
  std::array<char, 64 * 1024> scratch{};
  const auto content = resource::inspectFileContent(stage.stream(0), scratch);
  ASSERT_EQ(content.size, facts.bytes);
  ASSERT_EQ(content.sha256, std::string(reinterpret_cast<const char*>(fileFacts.sha256), sizeof(fileFacts.sha256)));
  // Fixture exact receipt for official metadata preparation, not a claimed
  // provider transaction. The true provider proof is separate and unchanged.
  pb::ExactObjectRevisionRef receipt;
  receipt.set_provider(pb::ExactObjectRevisionRef::PROVIDER_OSS);
  receipt.set_scope_sha256(std::string(32, 's'));
  receipt.set_object_key("warehouse/table.lance/data/" + name + ".lance");
  receipt.set_size_bytes(facts.bytes);
  receipt.set_version_id("original-fixture-version");
  const std::array<LanceOrdinaryFileStage::VerifiedData, 1> verified{{
      {receipt.SerializeAsString(), content.sha256}}};
  const auto first = stage.prepareTransaction(verified);
  ASSERT_FALSE(first.empty());
  EXPECT_LE(first.size(), file->maximum_transaction_bytes());
  EXPECT_EQ(stage.prepareTransaction(verified), first);
  ASSERT_NO_THROW(stage.close());

  // Actual bounded multi-file encoder over the same input rows. The fixture
  // refers only to local exact completed bytes, never claims provider PUTs.
  file->set_maximum_files(5);
  file->set_maximum_file_bytes(128 * 1024);
  file->set_writer_cache_bytes(32 * 1024);
  file->add_data_uris(file->data_uri());
  for (unsigned ordinal = 1; ordinal < 5; ++ordinal) {
    file->add_data_uris(binding.dataset_uri() + "/data/" + name + "-00" + std::to_string(ordinal) + ".lance");
  }
  const auto multiBytes = binding.SerializeAsString();
  options.binding = reinterpret_cast<const uint8_t*>(multiBytes.data());
  options.binding_len = multiBytes.size();
  options.spill_bytes = file->maximum_file_bytes() * file->data_uris_size();
  options.object_read_bytes = options.spill_bytes + file->maximum_transaction_bytes();
  options.object_write_bytes = options.object_read_bytes;
  LanceOrdinaryFileStage multi(options, schemaData.schema);
  Close cleanupMulti{multi};
  columnar::ArrowCData multiInput;
  ASSERT_TRUE(arrow::ExportRecordBatch(*record, &multiInput.array, &multiInput.schema).ok());
  multi.write(multiInput.array, multiInput.schema);
  const auto multiFacts = multi.finish();
  ASSERT_EQ(multiFacts.rows, rows);
  ASSERT_GT(multiFacts.file_count, 1u);
  ASSERT_LE(multiFacts.file_count, 5u);
  ASSERT_LE(multiFacts.bytes, options.spill_bytes);
  uint64_t totalRows = 0, totalBytes = 0;
  std::vector<LanceOrdinaryFileStage::VerifiedData> multiReceipts;
  for (uint32_t ordinal = 0; ordinal < multiFacts.file_count; ++ordinal) {
    const auto facts = multi.fileFacts(ordinal);
    ASSERT_LE(facts.bytes, file->maximum_file_bytes());
    const auto actual = resource::inspectFileContent(multi.stream(ordinal), scratch);
    ASSERT_EQ(actual.size, facts.bytes);
    ASSERT_EQ(actual.sha256, std::string(reinterpret_cast<const char*>(facts.sha256), sizeof(facts.sha256)));
    auto exact = receipt;
    const auto uri = file->data_uris(static_cast<int>(ordinal));
    exact.set_object_key(uri.substr(std::string("oss://bucket/").size()));
    exact.set_version_id("local-fixture-ordinal-" + std::to_string(ordinal));
    exact.set_size_bytes(facts.bytes);
    multiReceipts.push_back({exact.SerializeAsString(), actual.sha256});
    totalRows += facts.rows;
    totalBytes += facts.bytes;
  }
  EXPECT_EQ(totalRows, multiFacts.rows);
  EXPECT_EQ(totalBytes, multiFacts.bytes);
  const auto transaction = multi.prepareTransaction(multiReceipts);
  ASSERT_FALSE(transaction.empty());
  EXPECT_EQ(multi.prepareTransaction(multiReceipts), transaction);
  ASSERT_NO_THROW(multi.close());
}
}  // namespace
}  // namespace pangrova::lance


TEST(LanceBlobCandidateVersionTest, OriginalCreateAndAcceptedAppendUseTheirExactNextVersion) {
  using pangrova::lance::originalBlobCandidateVersionMatches;
  EXPECT_TRUE(originalBlobCandidateVersionMatches(1, false, 0));
  EXPECT_TRUE(originalBlobCandidateVersionMatches(2, true, 1));
  EXPECT_TRUE(originalBlobCandidateVersionMatches(3, true, 2));
}

TEST(LanceBlobCandidateVersionTest, DirectExtentCreateRequiresItsExactParentlessReservation) {
  using namespace pangrova::protocol::v2;
  namespace profile = pangrova::lance::closure_profile;
  LanceBlobStageInputRequest input;
  input.set_closure_profile(LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
  input.set_rows(2);
  input.mutable_allocation();
  input.add_winners();
  auto* create = input.mutable_create_reservation();
  create->set_table_id("original-table");
  create->set_table_generation(1);
  create->set_tenant_id("original-tenant");
  create->set_manifest_relative_path("_pangrova/prepared/original.manifest");
  create->set_exact_revision_scope_sha256(std::string(32, 's'));
  EXPECT_TRUE(profile::extentCreate(input));
  EXPECT_FALSE(profile::legacy(input));
  EXPECT_FALSE(profile::firstExtentMigration(input));
  EXPECT_FALSE(profile::extentSuccessor(input));
  auto changed = input;
  changed.mutable_append_base();
  EXPECT_FALSE(profile::extentCreate(changed));
  changed = input;
  changed.mutable_create_reservation()->mutable_base_snapshot();
  EXPECT_FALSE(profile::extentCreate(changed));
  changed = input;
  changed.mutable_allocation()->mutable_retained_file();
  EXPECT_FALSE(profile::extentCreate(changed));
  changed = input;
  changed.mutable_allocation()->mutable_retained_media();
  EXPECT_FALSE(profile::extentCreate(changed));
  changed = input;
  changed.set_closure_profile(LANCE_SOURCE_CLOSURE_PROFILE_LEGACY);
  EXPECT_FALSE(profile::legacy(changed));
  changed = input;
  changed.set_rows(4097);
  EXPECT_FALSE(profile::extentCreate(changed));

  LanceBlobCandidateObserveRequest observer;
  auto* stage = observer.mutable_stage();
  stage->set_closure_profile(LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
  stage->mutable_security()->set_tenant_id(create->tenant_id());
  stage->set_exact_revision_scope_sha256(create->exact_revision_scope_sha256());
  auto* selection = observer.mutable_selection();
  selection->set_closure_profile(stage->closure_profile());
  *selection->mutable_create_reservation() = *create;
  selection->mutable_manifest()->set_relative_path(create->manifest_relative_path());
  selection->mutable_extent_pack();
  auto* inventory = selection->mutable_inventory();
  inventory->set_closure_profile(stage->closure_profile());
  inventory->set_version(1);
  inventory->set_rows(2);
  inventory->mutable_producer_extent_root()->set_version(1);
  inventory->mutable_producer_extent_root()->set_rows(2);
  inventory->mutable_producer_extent_root()->set_source_scope_sha256(std::string(32, 'r'));
  inventory->add_members(); inventory->add_members(); inventory->add_members();
  inventory->add_members()->set_role(LanceBlobStageInventory::Member::EXTENT_PACK);
  EXPECT_TRUE(profile::extentCreateObserver(observer));
  EXPECT_FALSE(profile::firstExtentObserver(observer));
  EXPECT_FALSE(profile::extentSuccessorObserver(observer));
  auto invalid = observer;
  invalid.mutable_selection()->mutable_append_base();
  EXPECT_FALSE(profile::extentCreateObserver(invalid));
  invalid = observer;
  invalid.mutable_selection()->mutable_inventory()->mutable_producer_extent_root()->set_parent_pack_sha256(std::string(32,'p'));
  EXPECT_FALSE(profile::extentCreateObserver(invalid));
  invalid = observer;
  invalid.mutable_stage()->mutable_security()->set_tenant_id("different");
  EXPECT_FALSE(profile::extentCreateObserver(invalid));
  invalid = observer;
  invalid.mutable_stage()->set_exact_revision_scope_sha256(std::string(32,'x'));
  EXPECT_FALSE(profile::extentCreateObserver(invalid));
  invalid = observer;
  invalid.mutable_selection()->mutable_manifest()->set_relative_path("different.manifest");
  EXPECT_FALSE(profile::extentCreateObserver(invalid));
}
