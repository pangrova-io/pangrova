#include "LanceDatasetTestFixture.h"
#include "lance/LanceSelectedPartitionReader.h"
#include "lance/SelectedLanceTaskFactory.h"
#include "CanonicalTestPlan.h"
#include "CanonicalTestAttempt.h"
#include "engine/executor/driver/TaskExecutor.h"
#include "engine/result/FlightResultServer.h"
#include "engine/shuffle/ShuffleTicketKeys.h"
#include "engine/shuffle/TicketSigner.h"
#include "velox/expression/FunctionRegistrySnapshot.h"
#include <arrow/flight/client.h>

#include <atomic>
#include <map>
#include <span>
#include <string_view>

namespace pangrova::lance::test {
namespace {

using namespace protocol::v2;
using namespace resource;
using namespace std::chrono_literals;

// Genuine SDK-written bytes from the current local PostgreSQL-managed test
// publication, with an explicit in-memory test transport. This is not a new
// S3 catalog acceptance or a production capability assertion.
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

class LanceSelectedBatchReaderTest : public LanceDatasetTestFixture {};

TEST_F(LanceSelectedBatchReaderTest, ImportsOriginalRowsInFrozenOrderAndOwnsBuffersAcrossCursorClose) {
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
  config.deadline_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60'000;
  config.resource_limit.max_threads = 1;
  config.resource_limit.max_memory_bytes = 256 * 1024 * 1024;
  config.resource_limit.max_object_store_read_bytes = 2 * 1024 * 1024;
  config.resource_limit.max_shuffle_buffer_bytes = 1024 * 1024;
  config.queue_poll_timeout = 10ms;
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
  planRoot->add_names("name");
  planRoot->add_names("id");
  planRoot->add_names("position");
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
  pangrova::executor::TaskExecutor executor(config);
  auto ready = std::make_shared<std::promise<void>>();
  auto readiness = ready->get_future();
  executor.start([ready] { ready->set_value(); });
  ASSERT_EQ(readiness.wait_for(20s), std::future_status::ready) << executor.errorMessage();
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
  while (true) {
    auto chunk = reader->Next();
    ASSERT_TRUE(chunk.ok()) << chunk.status().ToString();
    if (!chunk->data) break;
    ASSERT_EQ(chunk->data->num_columns(), 3);
    EXPECT_EQ(chunk->data->schema()->field(0)->name(), "name");
    EXPECT_EQ(chunk->data->schema()->field(1)->name(), "id");
    EXPECT_EQ(chunk->data->schema()->field(2)->name(), "position");
    ASSERT_EQ(chunk->data->column(0)->type_id(), arrow::Type::STRING);
    ASSERT_EQ(chunk->data->column(1)->type_id(), arrow::Type::INT64);
    ASSERT_EQ(chunk->data->column(2)->type_id(), arrow::Type::INT64);
    auto name = std::static_pointer_cast<arrow::StringArray>(chunk->data->column(0));
    auto ids = std::static_pointer_cast<arrow::Int64Array>(chunk->data->column(1));
    auto offsets = std::static_pointer_cast<arrow::Int64Array>(chunk->data->column(2));
    for (int64_t i = 0; i < chunk->data->num_rows(); ++i, ++expected) {
      EXPECT_EQ(name->GetString(i), "row_" + std::to_string(expected));
      EXPECT_EQ(ids->Value(i), expected);
      EXPECT_EQ(offsets->Value(i), expected - 1);
    }
  }
  EXPECT_EQ(expected, 4);
  reader.reset();
  client->reset();
  executor.release();
  EXPECT_EQ(closed->load(), 6);
  const auto stats = executor.objectReadStats();
  ASSERT_TRUE(stats.has_value());
  EXPECT_GT(stats->metadata_calls(), 0);
  EXPECT_GT(stats->payload_calls(), 0);
  EXPECT_EQ(stats->requested_bytes(), stats->returned_bytes());
}

}  // namespace
}  // namespace pangrova::lance::test
