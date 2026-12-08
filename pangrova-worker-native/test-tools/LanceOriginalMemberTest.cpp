// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
// Official SDK Arrow CREATE, original-name transfer and exact-version recovery.
// The local provider and owner are recording SPIs, not cloud or catalog evidence.
#include "lance/LanceBlobStageTransfer.h"
#include "lance/LanceBlobStageAdmission.h"
#include "lance/LanceBlobInputReader.h"
#include "lance/LanceBlobInputWriter.h"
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
      facebook::velox::memory::MemoryPool*) override {
    ++writes;
    uri_ = draft.uri();
    std::array<char, 4096> scratch{};
    copyExactFileContent(source, draft.content(), scratch, [&](std::string_view s) { content.append(s); });
    return {provider_, uri_, "local-version-1", draft.content().size, draft.content().sha256};
  }
  void readOriginalVersionRange(const ArtifactObjectRevision& rev, uint64_t offset, uint64_t count,
      char* dst) override {
    require(rev.uri() == uri_ && rev.version() == "local-version-1", "must reopen original version");
    require(offset == nextOffset && offset <= content.size() && count <= 4096 &&
        count <= content.size() - offset, "bounded contiguous read");
    std::copy_n(content.data() + offset, count, dst);
    nextOffset += count;
    ++reads;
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
  owner.record(storage.putVersionedFile(input, draft, nullptr));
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
  auto frozen = LanceBlobInputSchema::fromAllocation(frozenIpc, schemaDigest.finish().sha256, arrowPool.get());

  auto vector = pangrova::velox::importArrowRecordBatch(*batch, pool.get());
  auto planType = std::dynamic_pointer_cast<const facebook::velox::RowType>(vector->type());
  LanceBlobInputWriter original(pool, planType, frozen,
      {originalInput.path(), 1, 8ULL << 20, 16ULL << 20, 2, [] { return false; }});
  pangrova::executor::OutputQueue queue(1);
  auto outcome = std::make_shared<std::atomic<pangrova::executor::WriteProducerOutcome>>(
      pangrova::executor::WriteProducerOutcome::RUNNING);
  require(queue.tryPush(vector), "actual Native output queue");
  require(pangrova::executor::markWriteProducerSucceeded(outcome), "completed producer");
  queue.close();
  auto facts = pangrova::executor::drainOutputToOriginalLanceInput(&queue, outcome, original);
  require(facts.has_value(), "original result only after completed producer drain");
  auto reader = checked(LanceBlobInputReader::open(
      std::move(*facts), frozen.schema(), 1, 16ULL << 20, arrowPool, [] { return false; }));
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
  LanceBlobStageTransfer stage(input, options);
  LanceBlobStageInventory report;
  require(report.ParseFromString(stage.describeSealedInventory()), "valid canonical SDK inventory");
  require(report.rows() == 1 && report.version() == 1 && report.has_blob_field_id() && report.blob_field_id() >= 0
      && report.physical_schema_sha256().size() == 32 && report.semantic_schema_sha256().size() == 32
      && report.publication_intent_sha256() == std::string(32, 0x41)
      && report.transaction_uuid() == std::string(16, 0x52) && report.timestamp_nanos() == options.timestamp_nanos,
      "frozen CREATE identity, schema and rows");
  require(report.inventory_sha256().size() == 32 &&
      static_cast<uint32_t>(report.members_size()) == stage.inventory().member_count, "every original member");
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
  std::array<bool, 5> seen{};
  uint64_t total = 0;
  for (int i = 0; i < report.members_size(); ++i) {
    const auto original = stage.member(i);
    const auto& reported = report.members(i);
    require(original.role <= 4 && reported.relative_path() == original.relativePath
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
  require(seen[1] && seen[2] && seen[3] && seen[4] && total == report.total_bytes(), "complete original closure");
  stage.retire();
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
