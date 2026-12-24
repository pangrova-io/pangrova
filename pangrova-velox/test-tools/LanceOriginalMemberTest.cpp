// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
// Official SDK Arrow CREATE, original-name transfer and exact-version recovery.
// The local provider and owner are recording SPIs, not cloud or catalog evidence.
#include "lance/LanceBlobStageTransfer.h"
#include "lance/LanceBlobStageSlot.h"
#include "lance/LanceBlobStageAdmission.h"
#include "lance/LanceBlobInputReader.h"
#include "lance/LanceBlobInputWriter.h"
#include "lance/LanceBlobInputRetention.h"
#include "engine/velox/serde/CanonicalArrowBatchBridge.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/executor/driver/PlanExecutionWriteSinks.h"
#include "TestTempDirectory.h"
#include "engine/velox/memory/VeloxMemoryGovernor.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>

#include "pangrova/protocol/v2/runtime.pb.h"

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <optional>
#include <sstream>

namespace {
using namespace pangrova::resource;
using namespace pangrova::lance;

void require(bool ok, const char* error) {
  if (!ok) throw std::runtime_error(error);
}

class LocalVersion final : public ScopedArtifactStorage {
 public:
  explicit LocalVersion(ArtifactObjectProvider p) : provider_(p) {}
  ArtifactObjectProvider provider() const noexcept override { return provider_; }
  size_t writes = 0;
  uint64_t nextOffset = 0;
  size_t reads = 0;
  std::string content;

 private:
  ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool*, const std::function<void()>& checkpoint) override {
    ++writes;
    uri_ = draft.uri();
    std::array<char, 4096> scratch{};
    copyExactFileContent(source, draft.content(), scratch, [&](std::string_view s) { content.append(s); });
    if (checkpoint) checkpoint();
    return {provider_, uri_, "local-version-1", draft.content().size, draft.content().sha256};
  }
  class Reader final : public ScopedObjectVersionReader {
   public:
    explicit Reader(LocalVersion& owner) : owner_(owner) {}
    void readRange(uint64_t offset, uint64_t count, char* dst, const ScopedRangeReadContext&) const override {
      require(offset == owner_.nextOffset && offset <= owner_.content.size() && count <= 4096 &&
          count <= owner_.content.size() - offset, "bounded contiguous read");
      std::copy_n(owner_.content.data() + offset, count, dst);
      owner_.nextOffset += count;
      ++owner_.reads;
    }
   private:
    LocalVersion& owner_;
  };

  std::unique_ptr<ScopedObjectVersionReader> openOriginalVersion(const ArtifactObjectRevision& rev) override {
    require(rev.uri() == uri_ && rev.version() == "local-version-1", "must reopen original version");
    return std::make_unique<Reader>(*this);
  }
  ArtifactObjectProvider provider_;
  std::string uri_;
};

class LocalOwner final : public OriginalBlobMember {
 public:
  explicit LocalOwner(BlobMemberIntent target) : target_(std::move(target)) {}
  const BlobMemberIntent& intent() const override { return target_; }
  void requireCurrent() const override {}
  void start() override { require(++starts == 1, "original starts once"); }
  void record(const ArtifactObjectRevision& v) override {
    require(starts == 1 && !ack_.has_value(), "record exactly one original write");
    ack_.emplace(v);
  }
  ArtifactObjectRevision acknowledged() const override { return ack_.value(); }
  void confirm(const ArtifactObjectRevision& v) override {
    require(ack_.value().version() == v.version() && ack_->uri() == v.uri(), "confirmed original receipt");
    ++confirms;
  }
  unsigned starts = 0, confirms = 0;

 private:
  BlobMemberIntent target_;
  std::optional<ArtifactObjectRevision> ack_;
};

void run(ArtifactObjectProvider p, std::string path, uint32_t role) {
  const auto base = std::string(artifactObjectProviderScheme(p)) + "local-bucket/warehouse/media";
  std::string bytes(128 * 1024 + 13, ' ');
  for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = static_cast<char>((i * 17) & 255);
  FileContentDigest digest;
  digest.append(bytes);
  auto expected = digest.finish();
  LocalOwner owner({{}, {}, 0, role, path, base, base + "/" + path, expected});
  LocalVersion storage(p);
  std::istringstream input(bytes);
  std::array<char, 4096> scratch{};
  auto draft = ArtifactObjectDraft::inspectReserved(input, owner.intent().originalUri, expected, scratch,
      [&] { owner.requireCurrent(); });
  require(draft.uri() == base + "/" + path && input.tellg() == 0, "retain SDK name and rewind original stream");
  owner.start();
  owner.record(storage.putVersionedFile(input, draft, nullptr, [&] { owner.requireCurrent(); }));
  require(storage.content == bytes, "preserve all binary bytes");
  auto budget = std::make_shared<TaskObjectReadBudget>(2 * bytes.size());
  for (unsigned int i = 1; i <= 2; ++i) {
    storage.nextOffset = 0;
    LanceBlobStageTransfer::verifyRecorded(owner, storage, *budget, scratch);
    auto counters = budget->snapshot();
    require(storage.nextOffset == bytes.size() && counters.returned_bytes == i * bytes.size() &&
        counters.requested_bytes == counters.returned_bytes && counters.payload_calls == storage.reads &&
        storage.reads == i * ((bytes.size() + scratch.size() - 1) / scratch.size()) &&
        owner.confirms == i && owner.starts == 1 && storage.writes == 1,
        "read back original in bounded windows without a second write");
  }
}
template <class T>
T checked(arrow::Result<T> value) {
  if (!value.ok()) throw std::runtime_error(value.status().ToString());
  return std::move(value).ValueOrDie();
}

// Do not infer original paths from file roles. Transfer exactly the inventory
// the SDK emitted, then dispose of the private stage before replaying its ACKs.
void sdkInventoryAndTransfer() {
  using namespace pangrova::protocol::v2;
  const auto ids = checked(arrow::MakeArrayFromScalar(arrow::Int64Scalar(47), 1));
  auto media = arrow::BinaryScalar(arrow::Buffer::FromString(std::string(2 * 1024 * 1024, 'a')));
  const auto payloads = checked(arrow::MakeArrayFromScalar(media, 1));
  const auto uris = checked(arrow::MakeArrayOfNull(arrow::utf8(), 1));
  arrow::FieldVector children{arrow::field("data", arrow::binary()), arrow::field("uri", arrow::utf8())};
  const auto blob = checked(arrow::StructArray::Make({payloads, uris}, children));
  const auto physicalSchema = arrow::schema({arrow::field("id", arrow::int64()),
      arrow::field("payload", blob->type())});
  const auto field = arrow::field("payload", arrow::struct_({
      arrow::field("data", arrow::large_binary()), arrow::field("uri", arrow::utf8())}), true,
      arrow::key_value_metadata({"ARROW:extension:name", "lance-encoding:blob-inline-size-threshold"},
                                {"lance.blob.v2", "16"}));
  const auto schema = arrow::schema({arrow::field("id", arrow::int64(), false), field},
      arrow::key_value_metadata({"lance.blob.managed"}, {"true"}));
  const auto batch = arrow::RecordBatch::Make(physicalSchema, 1, {ids, blob});
  // Exercise the same verified, ordered retained Arrow reader as the Native
  // Blob input path. This fixture retains its local original instead of
  // contacting a versioned provider or proving a Catalog ownership grant.
  pangrova::test::TestTempDirectory originalInput;
  pangrova::velox::VeloxMemoryGovernor governor(128LL << 20, nullptr);
  auto pool = governor.veloxMemoryManager()->addLeafPool("lance-sdk-original-transfer");
  auto arrowPool = std::make_shared<pangrova::memory::ColumnarMemoryPool>(pool);
  auto schemaBytes = checked(arrow::io::BufferOutputStream::Create(1024, arrowPool.get()));
  auto schemaWriter = checked(arrow::ipc::MakeStreamWriter(schemaBytes, schema));
  const auto schemaStatus = schemaWriter->Close();
  if (!schemaStatus.ok()) throw std::runtime_error(schemaStatus.ToString());
  const auto frozenIpc = checked(schemaBytes->Finish())->ToString();
  FileContentDigest schemaDigest;
  schemaDigest.append(frozenIpc);
  LanceWriteBinding base;
  base.set_operation(pangrova::protocol::v2::LANCE_WRITE_OPERATION_CREATE);
  base.set_write_id("native-blob-fixture");
  base.set_generation("original-1");
  base.mutable_schema_fence_sha256()->set_algorithm(Checksum::ALGORITHM_SHA256);
  base.mutable_schema_fence_sha256()->set_digest(std::string(32, 0x31));
  for (const auto& name : schema->field_names()) base.add_write_column_names(name);
  OriginalArrowInputAllocation inputAllocation;
  inputAllocation.set_write_id(base.write_id());
  inputAllocation.set_generation(base.generation());
  *inputAllocation.mutable_dataset_schema_fence_sha256() = base.schema_fence_sha256();
  *inputAllocation.mutable_write_column_names() = base.write_column_names();
  inputAllocation.set_logical_schema_ipc(frozenIpc);
  inputAllocation.mutable_logical_schema_sha256()->set_algorithm(Checksum::ALGORITHM_SHA256);
  inputAllocation.mutable_logical_schema_sha256()->set_digest(schemaDigest.finish().sha256);
  inputAllocation.set_maximum_rows(2);
  inputAllocation.set_maximum_object_bytes(8ULL << 20);
  inputAllocation.set_maximum_total_bytes(16ULL << 20);
  inputAllocation.set_maximum_objects(2);

  auto vector = pangrova::velox::importArrowRecordBatch(*batch, pool.get());
  auto planType = std::dynamic_pointer_cast<const facebook::velox::RowType>(vector->type());
  const auto computed = checked(arrow::StructArray::Make({payloads, uris},
      {arrow::field("field_0", arrow::binary()), arrow::field("field_1", arrow::utf8())}));
  auto physical = arrow::RecordBatch::Make(arrow::schema({arrow::field("column_0", arrow::int64()),
      arrow::field("column_1", computed->type())}), 1, {ids, computed});
  auto computedVector = pangrova::velox::importArrowRecordBatch(*physical, pool.get());
  // An unbound missing value or a client-supplied URI must fail before any winner or upload.
  auto missing = checked(arrow::MakeArrayOfNull(arrow::binary(), 1));
  auto external = checked(arrow::MakeArrayFromScalar(arrow::StringScalar("unbound"), 1));
  for (const auto& uri : {uris, external}) {
    pangrova::test::TestTempDirectory producer;
    auto writer = LanceBlobInputWriter::fromAllocation(pool, planType, inputAllocation, base,
        {producer.path(), 2, 8ULL << 20, 16ULL << 20, 2, [] { return false; }});
    auto value = checked(arrow::StructArray::Make({missing, uri}, children));
    auto invalid = arrow::RecordBatch::Make(physicalSchema, 1, {ids, value});
    auto attempted = pangrova::velox::importArrowRecordBatch(*invalid, pool.get());
    bool rejected = false;
    try {
      writer->writeBatch(attempted);
    } catch (const std::invalid_argument& error) {
      rejected = std::string_view(error.what()).starts_with("Managed Blob input differs");
    }
    require(rejected, "unbound managed Blob value reached the spool");
  }
  // Supply only the Worker-private historical bytes to the existing Arrow
  // producer. The receipt must describe the converted binary, not its locator.
  {
    auto parent = base;
    parent.set_operation(pangrova::protocol::v2::LANCE_WRITE_OPERATION_APPEND);
    parent.set_dataset_uri("s3://local-bucket/append-target");
    parent.set_expected_read_version(1);
    auto* snapshot = parent.mutable_base_snapshot();
    snapshot->set_version(1);
    snapshot->set_dataset_uri(parent.dataset_uri());
    *snapshot->mutable_physical_schema_sha256() = parent.schema_fence_sha256();
    auto input = inputAllocation;
    input.set_maximum_rows(1);
    auto* file = input.mutable_retained_file();
    file->set_destination_column("payload");
    const std::string contents("A\0B", 3);
    FileContentDigest hash;
    hash.append(contents);
    file->mutable_revision()->set_size_bytes(contents.size());
    file->mutable_content_sha256()->set_algorithm(Checksum::ALGORITHM_SHA256);
    file->mutable_content_sha256()->set_digest(hash.finish().sha256);
    auto placeholder = checked(arrow::StructArray::Make({missing, uris}, children));
    auto projected = arrow::RecordBatch::Make(physicalSchema, 1, {ids, placeholder});
    auto attempted = pangrova::velox::importArrowRecordBatch(*projected, pool.get());
    pangrova::test::TestTempDirectory scratch;
    const auto path = scratch.path() / "source.blob";
    std::filesystem::permissions(scratch.path(), std::filesystem::perms::owner_all);
    std::ofstream(path, std::ios::binary).write(contents.data(), contents.size());
    std::filesystem::permissions(path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    bool cancelled = false;
    auto create = [&](const auto& directory) {
      return LanceBlobInputWriter::fromAllocation(pool, planType, input, parent,
          {directory, 1, 8ULL << 20, 16ULL << 20, 2, [&] { return cancelled; }, path.string()});
    };
    {
      pangrova::test::TestTempDirectory producer;
      auto writer = create(producer.path());
      writer->writeBatch(attempted);
      auto facts = writer->finish();
      require(facts.size() == 1 && facts.front().row_count == 1, "retained FILE produces one Arrow row");
      auto retained = checked(LanceBlobInputReader::open(std::move(facts), schema, 1, 16ULL << 20,
          arrowPool, [] { return false; }));
      std::shared_ptr<arrow::RecordBatch> read;
      require(retained->ReadNext(&read).ok() && read && read->num_rows() == 1, "retained FILE readback");
      auto cell = std::static_pointer_cast<arrow::StructArray>(read->column(1));
      require(!cell->IsNull(0) && cell->field(1)->IsNull(0) &&
          std::static_pointer_cast<arrow::LargeBinaryArray>(cell->field(0))->GetString(0) == contents,
          "retained FILE materializes bytes with no destination URI");
    }
    auto reject = [&](const auto& batchToWrite, std::string_view expected, bool stopAfterOpen = false) {
      pangrova::test::TestTempDirectory producer;
      auto writer = create(producer.path());
      cancelled = stopAfterOpen;
      try {
        writer->writeBatch(batchToWrite);
      } catch (const std::invalid_argument& error) {
        if (error.what() != expected) throw;
        return;
      } catch (const std::runtime_error& error) {
        if (error.what() != expected) throw;
        return;
      }
      throw std::runtime_error("Substitute retained FILE input was accepted");
    };
    reject(vector, "Managed Blob input differs from its admitted byte or retained source");
    reject(attempted, "Retained FILE task stopped", true);
    // An already cancelled task must fail before a writer escapes the factory.
    {
      pangrova::test::TestTempDirectory producer;
      bool rejected = false;
      try {
        (void)create(producer.path());
      } catch (const std::runtime_error& error) {
        rejected = std::string_view(error.what()) == "Original Blob input is closed or cancelled";
      }
      require(rejected, "Cancelled task opened a retained FILE writer");
    }
    cancelled = false;
    std::ofstream(path, std::ios::binary).write("bad", 3);
    reject(attempted, "Retained FILE receipt could not be confirmed");
    std::filesystem::rename(path, scratch.path() / "foreign");
    std::filesystem::create_symlink(scratch.path() / "foreign", path);
    reject(attempted, "Retained FILE unavailable");
  }
  // Two independent Native output attempts each produce and retain a
  // complete Arrow stream under their own originally reserved root.
  FileContentDigest allocationDigest;
  allocationDigest.append(inputAllocation.SerializeAsString());
  const auto allocationSha = allocationDigest.finish().sha256;
  CatalogExecutionBinding catalog;
  catalog.set_catalog_name("fixture");
  catalog.set_connector_provider("lance");
  catalog.set_catalog_incarnation_id("fixture-catalog-1");
  catalog.set_catalog_revision(1);
  catalog.mutable_configuration_fingerprint()->set_algorithm(Checksum::ALGORITHM_SHA256);
  catalog.mutable_configuration_fingerprint()->set_digest(std::string(32, 0x21));
  LanceBlobStageInputRequest elected;
  elected.set_publication_intent_sha256(std::string(32, 0x41));
  elected.set_transaction_uuid(std::string(16, 0x52));
  elected.set_timestamp_nanos(1234567);
  elected.set_stage_bytes(32ULL << 20);
  elected.set_metadata_bytes(8ULL << 20);
  *elected.mutable_allocation() = inputAllocation;
  pangrova::test::TestTempDirectory restored;
  std::vector<pangrova::resource::TabularRangeFile> files;
  std::array<char, 4096> retainedScratch{};
  for (int partition = 0; partition < 2; ++partition) {
    pangrova::test::TestTempDirectory producer;
    auto original = LanceBlobInputWriter::fromAllocation(pool, planType, inputAllocation, base,
        {producer.path(), 2, 8ULL << 20, 16ULL << 20, 2, [] { return false; }});
    pangrova::executor::OutputQueue queue(1);
    auto outcome = std::make_shared<std::atomic<pangrova::executor::WriteProducerOutcome>>(
        pangrova::executor::WriteProducerOutcome::RUNNING);
    require(queue.tryPush(partition == 0 ? computedVector : vector), "actual Native output queue");
    require(pangrova::executor::markWriteProducerSucceeded(outcome), "completed producer");
    queue.close();
    auto facts = pangrova::executor::drainOutputToOriginalLanceInput(&queue, outcome, *original);
    require(facts.has_value() && facts->size() == 1, "original result only after completed producer drain");
    LocalVersion retainedStorage(ArtifactObjectProvider::S3);
    const auto id = std::to_string(partition);
    const auto root = "s3://local-bucket/retained/winner-" + id + "/original-arrow";
    const auto firstSlot = root + "/segment-0.arrow";
    int inputStarts = 0, inputAcks = 0;
    auto retained = retainOriginalBlobInput(*facts, {{"input-" + id, firstSlot}}, retainedStorage,
        pool.get(), 1, 16ULL << 20, retainedScratch, [] {},
        [&](uint32_t ordinal) { require(ordinal == 0 && ++inputStarts == 1, "one input START"); },
        [&](const RetainedBlobInputMember& member) {
          require(member.rows == 1 && ++inputAcks == 1, "one original input ACK");
        });
    OriginalArrowInputTaskIssuance issued;
    auto* attempt = issued.mutable_task_attempt();
    attempt->set_query_or_job_id("fixture-create");
    attempt->set_stage_id(1);
    attempt->set_partition_id(partition);
    attempt->set_task_id("fixture-work-unit-" + id);
    attempt->set_plan_epoch(1);
    attempt->set_fencing_token(1);
    attempt->set_control_epoch(1);
    attempt->mutable_execution_owner()->set_owner_id("fixture-create-owner");
    issued.mutable_logical_allocation_sha256()->set_algorithm(Checksum::ALGORITHM_SHA256);
    issued.mutable_logical_allocation_sha256()->set_digest(allocationSha);
    auto* authority = issued.mutable_storage_authority();
    *authority->mutable_catalog() = catalog;
    authority->set_root_uri(root);
    authority->set_require_s3_version(true);
    authority->set_exact_revision_scope_sha256(std::string(32, static_cast<char>(0x63 + partition)));
    issued.add_object_uris(firstSlot);
    issued.add_object_uris(root + "/segment-1.arrow");
    auto originalReceipt = retainedBlobInputFragment(retained, issued);
    auto receipts = retainedBlobInputObjects(retained, *authority, attempt->task_id());
    require(originalReceipt.objects_size() == 1 && originalReceipt.objects(0).SerializeAsString() ==
        receipts[0].SerializeAsString() && originalReceipt.rows_written() == 1,
        "typed original producer winner describes actual retained receipt");
    require(receipts.size() == 1 && receipts[0].exact_revision().version_id() == "local-version-1",
        "real input ACK becomes the existing typed artifact receipt");
    const auto restoredPath = restored.path() / (id + ".arrow");
    const auto& originalRevision = retained[0].revision;
    auto readBudget = std::make_shared<TaskObjectReadBudget>(originalRevision.size());
    std::ofstream file(restoredPath, std::ios::binary);
    retainedStorage.copyVersionedFile(originalRevision, retainedScratch, *readBudget,
        [&](std::string_view bytes) { file.write(bytes.data(), bytes.size()); }, [] {});
    file.close();
    require(file.good(), "restore exact retained IPC artifact independently for each producer");
    files.push_back({restoredPath.string(), receipts[0].size_bytes(), receipts[0].checksum().digest(), 1, 0, 1});
    elected.set_rows(elected.rows() + originalReceipt.rows_written());
    elected.set_input_object_bytes(elected.input_object_bytes() + originalReceipt.input_bytes());
    *elected.add_winners() = std::move(originalReceipt);
  }
  const auto frozen = LanceBlobStageTransfer::requireElectedInput(elected, catalog, arrowPool.get());
  require(frozen.schema()->Equals(*schema, true) && elected.rows() == 2,
      "original winner plan preserves independently retained scopes and complete logical schema");
  auto reader = checked(LanceBlobInputReader::open(std::move(files), frozen.schema(),
      elected.rows(), elected.input_object_bytes(), arrowPool, [] { return false; }));
  ArrowArrayStream input{};
  const auto status = arrow::ExportRecordBatchReader(std::move(reader), &input);
  if (!status.ok()) throw std::runtime_error(status.ToString());
  auto directory = originalInput.path().string();
  LanceCBlobStageOptions options{};
  options.spill_directory = directory.c_str();
  std::fill(std::begin(options.intent_sha256), std::end(options.intent_sha256), 0x41);
  std::fill(std::begin(options.transaction_uuid), std::end(options.transaction_uuid), 0x52);
  options.timestamp_nanos = 1234567;
  options.input_bytes = 16ULL << 20;
  options.stage_bytes = 32ULL << 20;
  options.metadata_bytes = 8ULL << 20;
  LanceBlobStageSlot<LanceBlobStageTransfer> stageSlot;
  stageSlot.activate();
  const LanceBlobStageInvocation invocation{"fixture-create", "fixture-invocation", "fixture-request-sha",
      "fixture-tenant", catalog.SerializeAsString(), "s3://local-bucket/retained", "scope"};
  const auto originalInventory = stageSlot.prepare(invocation, [&] {
    return std::make_unique<LanceBlobStageTransfer>(input, options);
  });
  require(stageSlot.observe(invocation) == originalInventory, "reopen exact original live SDK inventory");
  LanceBlobStageInventory report;
  require(report.ParseFromString(originalInventory), "valid canonical SDK inventory");
  require(report.rows() == elected.rows() && report.version() == 1 && report.blob_field_ids_size() == 1
      && report.blob_field_ids(0) >= 0
      && report.physical_schema_sha256().size() == 32 && report.semantic_schema_sha256().size() == 32
      && report.publication_intent_sha256() == std::string(32, 0x41)
      && report.transaction_uuid() == std::string(16, 0x52) && report.timestamp_nanos() == options.timestamp_nanos,
      "frozen CREATE identity, schema and rows");
  struct Original {
    Original(ArtifactObjectProvider provider, BlobMemberIntent target)
        : storage(provider), owner(std::move(target)) {}
    LocalVersion storage;
    LocalOwner owner;
  };
  std::vector<std::unique_ptr<Original>> originals;
  originals.reserve(2 * report.members_size());
  std::array<char, 4096> scratch{};
  auto budget = std::make_shared<TaskObjectReadBudget>(4 * report.total_bytes());
  std::array<bool, 6> seen{};
  uint64_t total = 0;
  stageSlot.withStage(invocation, [&](LanceBlobStageTransfer& stage) {
    require(report.inventory_sha256().size() == 32 &&
        static_cast<uint32_t>(report.members_size()) == stage.inventory().member_count, "every original member");
    // The production private PUT/OBSERVE/VERIFY split keeps the true
    // provider ACK before the independent exact-version readback.
    const auto direct = stage.member(0);
    const std::string directRoot = "s3://local-bucket/warehouse/original-private-stage";
    BlobMemberIntent directIntent{{}, {}, 0, direct.role, direct.relativePath, directRoot,
        directRoot + "/" + direct.relativePath, direct.content};
    std::copy_n(report.publication_intent_sha256().begin(), directIntent.intent.size(), directIntent.intent.begin());
    std::copy_n(report.inventory_sha256().begin(), directIntent.inventory.size(), directIntent.inventory.begin());
    LocalVersion directStorage(ArtifactObjectProvider::S3);
    const auto ack = stage.upload(directIntent, directStorage, *pool, scratch, [] {});
    require(directStorage.writes == 1 && directStorage.reads == 0, "one original provider PUT before verification");
    const auto reopenedAck = stage.observeUpload(directIntent);
    require(reopenedAck && reopenedAck->version() == ack.version() && directStorage.writes == 1,
        "reopen original actual provider ACK without another PUT");
    auto exactBudget = std::make_shared<TaskObjectReadBudget>(ack.size());
    LanceBlobStageTransfer::verifyUploaded(directIntent, directStorage, *reopenedAck, *exactBudget, scratch, [] {});
    require(exactBudget->snapshot().returned_bytes == ack.size() && directStorage.writes == 1,
        "independent bounded exact-version readback joins original ACK");
    // Use real SDK member shapes and make only the *last* member too large.
    // A transport cannot issue the earlier members of that closure.
    std::vector<SealedBlobMember> oversized;
    for (uint32_t i = 0; i < stage.inventory().member_count; ++i) oversized.push_back(stage.member(i));
    auto& last = oversized.back().content.size;
    const auto prefix = report.total_bytes() - last;
    last = 64ULL * 1024 * 1024 + 1;
    bool rejected = false;
    try {
      pangrova::lance::detail::requireTransferableInventory(oversized, prefix + last);
    } catch (const std::runtime_error&) {
      rejected = true;
    }
    require(rejected, "untransferable final member must reject the entire inventory");
    const auto segment = std::find_if(oversized.begin(), oversized.end(), [](const auto& member) {
      return member.role == 5;
    });
    require(segment != oversized.end(), "original version includes one segment manifest");
    oversized.back() = stage.member(stage.inventory().member_count - 1);
    const auto duplicate = *segment;
    oversized.push_back(duplicate);
    rejected = false;
    try {
      pangrova::lance::detail::requireTransferableInventory(oversized,
          report.total_bytes() + duplicate.content.size);
    } catch (const std::runtime_error&) {
      rejected = true;
    }
    require(rejected, "duplicate version-level metadata must reject before any PUT");

    for (int i = 0; i < report.members_size(); ++i) {
      const auto original = stage.member(i);
      const auto& reported = report.members(i);
      require(original.role <= 5 && reported.relative_path() == original.relativePath
          && reported.size_bytes() == original.content.size && reported.sha256() == original.content.sha256
          && static_cast<uint32_t>(reported.role()) == original.role, "exact SDK member identity");
      seen.at(original.role) = true;
      total += original.content.size;
      for (const auto p : {ArtifactObjectProvider::S3, ArtifactObjectProvider::OSS}) {
        const auto root = std::string(artifactObjectProviderScheme(p)) + "local-bucket/warehouse/sdk";
        BlobMemberIntent target{{}, {}, static_cast<uint32_t>(i), static_cast<uint32_t>(reported.role()),
            reported.relative_path(), root, root + "/" + reported.relative_path(),
            {reported.sha256(), reported.size_bytes()}};
        std::copy_n(report.publication_intent_sha256().begin(), target.intent.size(), target.intent.begin());
        std::copy_n(report.inventory_sha256().begin(), target.inventory.size(), target.inventory.begin());
        // LocalVersion is a non-copyable provider; create and retain the
        // original instance so readback after retirement cannot see stage bytes.
        auto entry = std::make_unique<Original>(p, std::move(target));
        stage.transfer(entry->owner, entry->storage, *pool, *budget, scratch);
        require(entry->owner.starts == 1 && entry->owner.confirms == 1 && entry->storage.writes == 1 &&
            entry->storage.nextOffset == reported.size_bytes(), "one exact SDK member transfer and ACK");
        originals.push_back(std::move(entry));
      }
    }
    require(seen[1] && seen[2] && seen[3] && seen[4] && seen[5] && total == report.total_bytes(), "complete original closure");
  });
  require(stageSlot.retire(invocation) && !stageSlot.observe(invocation), "retire original SDK stage exactly once");
  stageSlot.drain();
  for (const auto& entry : originals) {
    entry->storage.nextOffset = 0;
    LanceBlobStageTransfer::verifyRecorded(entry->owner, entry->storage, *budget, scratch);
    require(entry->owner.starts == 1 && entry->owner.confirms == 2 && entry->storage.writes == 1 &&
        entry->storage.nextOffset == entry->owner.intent().content.size, "recovery does not reissue original PUT");
  }
  const auto counts = budget->snapshot();
  require(counts.returned_bytes == 4 * total && counts.requested_bytes == counts.returned_bytes,
      "both providers charge only exact transfer and recovery bytes");
}
}  // namespace

int main() {
  try {
    for (const auto p : {ArtifactObjectProvider::S3, ArtifactObjectProvider::OSS}) {
      run(p, "_pangrova/prepared/ordinary.manifest", 1);
      run(p, "_transactions/0-ordinary.txn", 2);
      run(p, "data/ordinary.lance", 3);
      run(p, "_blobs/ordinary", 4);
    }
    sdkInventoryAndTransfer();
    std::cout << "official Lance SDK Arrow CREATE, sealed member transfer and recovery on both local providers passed\n";
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
