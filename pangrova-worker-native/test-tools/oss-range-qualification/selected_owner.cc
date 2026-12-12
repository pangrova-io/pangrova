#include "SelectedLanceOwnerFixture.h"
#include "lance/LanceSelectedReadOwners.h"
#include "lance/LanceSelectedPartitionReader.h"
#include "engine/resource/s3/S3ScopedVersionReader.h"
#include "lance/LanceStorageContext.h"

#include <array>
#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include <openssl/evp.h>

namespace {
using namespace pangrova::protocol::v2;
using namespace pangrova::resource;
using pangrova::lance::LanceSelectedReadOwners;
using pangrova::lance::LanceSelectedReadTask;
using pangrova::lance::LanceSelectedPartitionReader;
using Clock = StorageReadLease::Clock;
using namespace std::chrono_literals;

struct Original {
  LanceReadObjectReceipt receipt;
  std::shared_ptr<const std::vector<uint8_t>> bytes;
};
using Inventory = std::map<std::string, Original>;

class LocalOriginal final : public ScopedObjectVersionReader {
 public:
  LocalOriginal(Original original, std::shared_ptr<std::atomic_uint64_t> closed)
      : original_(std::move(original)), closed_(std::move(closed)) {}
  ~LocalOriginal() override { ++*closed_; }
  void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    if (offset > original_.bytes->size() || count > original_.bytes->size() - offset) {
      throw ScopedRangeReadError(RangeStatus::INVALID_RANGE);
    }
    context.beforeCall();
    std::copy_n(original_.bytes->data() + offset, count, destination);
  }
  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    context.beforeCall();
    return {original_.receipt.revision().version_id(), original_.bytes->size(),
        std::chrono::sys_seconds{std::chrono::seconds{1700000000}}, std::nullopt};
  }
 private:
  const Original original_;
  const std::shared_ptr<std::atomic_uint64_t> closed_;
};

// Test observation only; the actual original provider reader is invoked
// unchanged through the Worker task lease. Count after releasing it.
class CountedReader final : public ScopedObjectVersionReader {
 public:
  CountedReader(std::unique_ptr<ScopedObjectVersionReader> reader,
      std::shared_ptr<std::atomic_uint64_t> closed)
      : reader_(std::move(reader)), closed_(std::move(closed)) {}
  ~CountedReader() override { reader_.reset(); ++*closed_; }
  void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    reader_->readRange(offset, count, destination, context);
  }
  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    return reader_->statExact(context);
  }
 private:
  std::unique_ptr<ScopedObjectVersionReader> reader_;
  const std::shared_ptr<std::atomic_uint64_t> closed_;
};

std::string hash(std::span<const uint8_t> bytes) {
  std::array<uint8_t, 32> digest{};
  unsigned length = 0;
  if (EVP_Digest(bytes.data(), bytes.size(), digest.data(), &length, EVP_sha256(), nullptr) != 1 ||
      length != digest.size()) throw std::runtime_error("Local SDK fixture digest unavailable");
  return {reinterpret_cast<const char*>(digest.data()), digest.size()};
}

struct Fixture final {
  Fixture(ScanPartitionDetail selected, std::span<const PangrovaSelectedFixtureBytes> data, uint64_t epoch)
      : partition(std::move(selected)), epoch(epoch), until(Clock::now() + 1min),
        budget(std::make_shared<TaskObjectReadBudget>(2 * 1024 * 1024)),
        lease(std::make_shared<StorageReadLease>(budget, until, 1, kExactReadRangeBytes)),
        closed(std::make_shared<std::atomic_uint64_t>(0)) {
    const auto& snapshot = partition.accepted_snapshot();
    const auto& receipts = partition.exact_read_receipts();
    if (!partition.has_accepted_snapshot() || !partition.has_exact_read_receipts() ||
        !receipts.has_manifest() || data.size() != static_cast<size_t>(receipts.objects_size()) + 1) {
      throw std::invalid_argument("Missing actual fixture receipts");
    }
    *storage.mutable_catalog() = snapshot.catalog();
    storage.set_tenant_id(snapshot.tenant_id());
    storage.set_warehouse_uri("s3://bucket/warehouse");
    auto* s3 = storage.mutable_s3();
    s3->set_endpoint("https://localhost:9000");
    s3->set_region("us-east-1");
    s3->set_path_style_access(true);
    s3->set_tls_enabled(true);
    auto original = std::make_shared<Inventory>();
    size_t index = 0;
    auto add = [&](const LanceReadObjectReceipt& receipt) {
      const auto& member = data[index++];
      if (!receipt.has_revision() || !member.bytes || member.length == 0 ||
          receipt.revision().size_bytes() != member.length || member.length > 64 * 1024 ||
          receipt.content_sha256().algorithm() != Checksum::ALGORITHM_SHA256 ||
          receipt.content_sha256().digest() != hash({member.bytes, member.length})) {
        throw std::invalid_argument("Actual local SDK fixture bytes differ from their original receipt");
      }
      auto bytes = std::make_shared<const std::vector<uint8_t>>(member.bytes, member.bytes + member.length);
      if (!original->emplace(receipt.revision().object_key(), Original{receipt, std::move(bytes)}).second) {
        throw std::invalid_argument("Original fixture member repeated");
      }
    };
    add(receipts.manifest());
    for (const auto& member : receipts.objects()) add(member);
    factory = [inventory = std::shared_ptr<const Inventory>(std::move(original)), closed = closed](const auto& receipt) {
      const auto& original = inventory->at(receipt.revision().object_key());
      if (original.receipt.SerializeAsString() != receipt.SerializeAsString()) {
        throw std::invalid_argument("Fixture factory requires its original captured object");
      }
      return std::make_unique<LocalOriginal>(original, closed);
    };
  }
  Fixture(ScanPartitionDetail selected, ObjectStoreExecutionBinding originalStorage, uint64_t epoch)
      : partition(std::move(selected)), epoch(epoch), until(Clock::now() + 1min),
        budget(std::make_shared<TaskObjectReadBudget>(8 * 1024 * 1024)),
        lease(std::make_shared<StorageReadLease>(budget, until, 1, kExactReadRangeBytes)),
        closed(std::make_shared<std::atomic_uint64_t>(0)), storage(std::move(originalStorage)) {
    if (!partition.has_accepted_snapshot() || !partition.has_exact_read_receipts() || !storage.has_s3()) {
      throw std::invalid_argument("Original versioned S3 fixture requires its actual selected storage");
    }
    // One already-resolved immutable Worker storage authority for the whole
    // selected cohort; reader opening consumes each actual original receipt.
    const auto binding = std::make_shared<const ObjectStoreExecutionBinding>(storage);
    const auto authority = std::make_shared<const pangrova::lance::LanceStorageContext>(storage.SerializeAsString());
    factory = [binding, authority, accepted = partition.accepted_snapshot(), closed = closed](const auto& original) {
      auto reader = openScopedS3RetainedReader(authority->get(), accepted, original,
          *binding, binding->tenant_id());
      return std::make_unique<CountedReader>(std::move(reader), closed);
    };
  }
  void owners(std::span<LanceCJoinedReadOwner> output) {
    LanceSelectedReadOwners cohort(partition, storage, storage.tenant_id(), lease, epoch, until, factory);
    auto slots = cohort.slots();
    if (slots.size() != output.size() ||
        std::any_of(output.begin(), output.end(), [](const auto& owner) { return owner.owner != nullptr; })) {
      throw std::invalid_argument("Fixture callback output differs from its original cohort");
    }
    // The actual Rust selected cursor receives precisely these one-shot
    // contexts, just as a future qualified Worker cursor would.
    for (size_t i = 0; i < slots.size(); ++i) {
      output[i] = slots[i];
      slots[i] = {};
    }
  }
  void requireActive() const {
    const auto deadline = lease->exactReadDeadline(epoch);
    if (!deadline) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    lease->requireReadActive(*deadline, until);
  }
  std::unique_ptr<LanceSelectedPartitionReader> openSelected(
      uint64_t rowBound, uint64_t metadataBytes, uint64_t decodedBytes) {
    if (!selectedTask) {
      selectedTask = std::make_shared<LanceSelectedReadTask>(lease, epoch, until, rowBound, metadataBytes, decodedBytes);
    }
    return std::make_unique<LanceSelectedPartitionReader>(
        selectedTask, partition, storage, storage.tenant_id(), factory);
  }
  void drain() {
    // The actual outer host owner, never an individual object, retires.
    selectedTask.reset();
    budget->requestCancel();
    lease->revokeAndDrain();
    budget->stopAndDrain();
  }

  const ScanPartitionDetail partition;
  const uint64_t epoch;
  const Clock::time_point until;
  const std::shared_ptr<TaskObjectReadBudget> budget;
  const std::shared_ptr<StorageReadLease> lease;
  const std::shared_ptr<std::atomic_uint64_t> closed;
  ObjectStoreExecutionBinding storage;
  LanceSelectedReadOwners::Factory factory;
  std::shared_ptr<LanceSelectedReadTask> selectedTask;
};
}  // namespace

extern "C" int32_t pangrova_selected_owner_fixture_create(const uint8_t* partition, size_t partition_len,
    const PangrovaSelectedFixtureBytes* data, size_t count, uint64_t deadline_epoch_ms, void** out) {
  if (!out) return -1;
  *out = nullptr;
  if (!partition || !partition_len || partition_len > 2 * 1024 * 1024 || !data || !count || count > 257) return -1;
  try {
    ScanPartitionDetail selected;
    if (!selected.ParseFromArray(partition, static_cast<int>(partition_len))) return -1;
    auto owner = std::make_unique<Fixture>(std::move(selected),
        std::span<const PangrovaSelectedFixtureBytes>(data, count), deadline_epoch_ms);
    *out = owner.release();
    return 0;
  } catch (...) { return -1; }
}

extern "C" int32_t pangrova_selected_s3_owner_fixture_create(const uint8_t* partition, size_t partition_len,
    const uint8_t* binding, size_t binding_len, uint64_t deadline_epoch_ms, void** out) {
  if (!out) return -1;
  *out = nullptr;
  if (!partition || !partition_len || partition_len > 2 * 1024 * 1024 ||
      !binding || !binding_len || binding_len > 64 * 1024) return -1;
  try {
    ScanPartitionDetail selected;
    ObjectStoreExecutionBinding originalStorage;
    if (!selected.ParseFromArray(partition, static_cast<int>(partition_len)) ||
        !originalStorage.ParseFromArray(binding, static_cast<int>(binding_len))) return -1;
    auto owner = std::make_unique<Fixture>(std::move(selected), std::move(originalStorage), deadline_epoch_ms);
    *out = owner.release();
    return 0;
  } catch (...) { return -1; }
}

extern "C" int32_t pangrova_selected_owner_fixture_slots(void* task, LanceCJoinedReadOwner* out, size_t count) {
  if (!task || !out || count == 0 || count > 257) return -1;
  try {
    static_cast<Fixture*>(task)->owners({out, count});
    return 0;
  } catch (...) { return -1; }
}

extern "C" int32_t pangrova_selected_owner_fixture_require_active(void* task) {
  if (!task) return -1;
  try {
    static_cast<const Fixture*>(task)->requireActive();
    return 0;
  } catch (...) { return -1; }
}
extern "C" int32_t pangrova_selected_owner_fixture_facts(void* task, PangrovaSelectedFixtureFacts* out) {
  if (!task || !out) return -1;
  const auto& fixture = *static_cast<Fixture*>(task);
  const auto actual = fixture.budget->snapshot();
  *out = {actual.metadata_calls, actual.payload_calls, actual.requested_bytes,
      actual.returned_bytes, fixture.budget->activeReads(), fixture.closed->load(),
      fixture.budget->stopped() ? uint64_t{1} : uint64_t{0}};
  return 0;
}

extern "C" int32_t pangrova_selected_owner_fixture_close(void* task) {
  if (!task) return -1;
  try {
    std::unique_ptr<Fixture> fixture(static_cast<Fixture*>(task));
    fixture->drain();
    return fixture->budget->activeReads() == 0 && fixture->budget->stopped() ? 0 : -1;
  } catch (...) { return -1; }
}


extern "C" int32_t pangrova_selected_reader_fixture_open(void* task, uint64_t row_bound,
    uint64_t metadata_bytes, uint64_t decoded_bytes, void** cursor) {
  if (!task || !cursor) return -1;
  *cursor = nullptr;
  try {
    auto reader = static_cast<Fixture*>(task)->openSelected(row_bound, metadata_bytes, decoded_bytes);
    *cursor = reader.release();
    return 0;
  } catch (...) { return -1; }
}
extern "C" int32_t pangrova_selected_reader_fixture_schema(void* cursor, struct ArrowSchema* schema) {
  if (!cursor || !schema) return -1;
  try {
    static_cast<LanceSelectedPartitionReader*>(cursor)->schema(schema);
    return 0;
  } catch (...) { return -1; }
}
extern "C" int32_t pangrova_selected_reader_fixture_next(void* cursor, uint64_t max_rows,
    struct ArrowArray* array, struct ArrowSchema* schema) {
  if (!cursor || !array || !schema) return -1;
  try {
    return static_cast<LanceSelectedPartitionReader*>(cursor)->next(max_rows, array, schema);
  } catch (...) { return -1; }
}
extern "C" void pangrova_selected_reader_fixture_close(void* cursor) {
  delete static_cast<LanceSelectedPartitionReader*>(cursor);
}
