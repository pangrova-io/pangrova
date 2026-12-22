#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "engine/resource/OrdinaryMaintenanceRewrite.h"
#include "lance/LanceOrdinaryMaintenanceReads.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::lance {

// One existing original Worker-owned ordinary rewrite child. Opening this
// local class conveys no qualification, dispatch, storage or publication right.
// Canonical original V249 request, worker-local original catalog storage lease,
// exact complete retained source and already issued group are its only inputs.
class LanceOrdinaryRewriteOwner final : public resource::OrdinaryMaintenanceRewrite {
 public:
  using Request = protocol::v2::TaskRequest;
  using Accepted = protocol::v2::AcceptedSourceSnapshotRef;
  using Storage = protocol::v2::ObjectStoreExecutionBinding;
  using Receipt = protocol::v2::LanceReadObjectReceipt;
  using Budget = resource::TaskObjectReadBudget;
  using Lease = resource::StorageReadLease;

  LanceOrdinaryRewriteOwner(Request original, std::string acceptedWire,
      std::vector<std::string> receiptWire, std::string completeDigest, Storage storage,
      std::string spillRoot)
      : original_(std::move(original)), accepted_wire_(std::move(acceptedWire)),
        receipt_wire_(std::move(receiptWire)), storage_(std::move(storage)), spill_(std::move(spillRoot)) {
    require(original_.task_kind() == protocol::v2::TASK_KIND_COMPACT_STAGE && original_.has_compaction_stage() &&
        original_.has_resource_grant() && original_.has_security() && original_.has_attempt() &&
        original_.worker_local_storage_bindings_size() == 0 && !original_.security().principal().empty() &&
        !original_.security().tenant_id().empty() && original_.deadline_epoch_ms() > 0);
    require(accepted_.ParseFromString(accepted_wire_) && receipt_wire_.size() >= 2 && receipt_wire_.size() <= 257 &&
        completeDigest.size() == 32 && storage_.tenant_id() == original_.security().tenant_id());
    std::copy_n(completeDigest.begin(), complete_.size(), complete_.begin());
    const auto& issued = original_.compaction_stage();
    require(issued.has_group() && issued.has_budget() && issued.has_catalog() &&
        original_.attempt().query_or_job_id() == issued.run_id() &&
        accepted_.has_catalog() && accepted_.catalog().SerializeAsString() == issued.catalog().SerializeAsString() &&
        storage_.catalog().SerializeAsString() == issued.catalog().SerializeAsString() &&
        accepted_.tenant_id() == original_.security().tenant_id() && accepted_.dataset_uri() == issued.table_location() &&
        accepted_.table_id() == issued.format_table_uuid() && accepted_.has_manifest_sha256() &&
        accepted_.manifest_sha256().digest().size() == 32 && accepted_.has_physical_schema_sha256() &&
        hex(accepted_.physical_schema_sha256().digest()) == issued.schema_fingerprint() &&
        spill_.find('\0') == std::string::npos && std::filesystem::path(spill_).is_absolute());
    decodeGroup(issued);
    const auto& grant = original_.resource_grant();
    const auto& limits = issued.budget();
    constexpr uint64_t rangeAndTransfer = resource::kExactReadRangeBytes + 2 * PANGROVA_LANCE_ORDINARY_REWRITE_CHUNK_BYTES;
    require(metadata_bytes_ <= grant.native_memory_bytes() && decoded_bytes_ <= grant.native_memory_bytes() - metadata_bytes_ &&
        rangeAndTransfer <= grant.native_memory_bytes() - metadata_bytes_ - decoded_bytes_ &&
        grant.cpu_slots() > 0 && grant.jvm_heap_bytes() >= issued.group().working_set_bytes() &&
        grant.object_store_read_bytes() >= group_.input_bytes &&
        limits.max_output_bytes_per_group() <= grant.object_store_read_bytes() - group_.input_bytes &&
        limits.max_output_files_per_group() >= 2 &&
        limits.max_output_files_per_group() <= 256 && profile_.max_file_bytes <= limits.max_output_bytes_per_group() &&
        limits.max_output_bytes_per_group() <= grant.spill_bytes() &&
        limits.max_output_bytes_per_group() <= grant.object_store_write_bytes());
    size_t wire = 0;
    receipts_.reserve(receipt_wire_.size());
    for (const auto& value : receipt_wire_) {
      require(!value.empty() && value.size() <= metadata_bytes_ && wire <= metadata_bytes_ - value.size());
      wire += value.size();
      Receipt receipt;
      require(receipt.ParseFromString(value));
      receipts_.push_back(std::move(receipt));
    }
    budget_ = std::make_shared<Budget>(grant.object_store_read_bytes() - limits.max_output_bytes_per_group());
    lease_ = std::make_shared<Lease>(budget_, Lease::Deadline::max(), 1, resource::kExactReadRangeBytes);
    requireActive();
  }

  LanceOrdinaryRewriteOwner(const LanceOrdinaryRewriteOwner&) = delete;
  LanceOrdinaryRewriteOwner& operator=(const LanceOrdinaryRewriteOwner&) = delete;

  // Construct one actual original SDK child. The owner exists before a call
  // starts so an outer lease cancellation can reach the original read budget.
  void prepare() override {
    requireActive();
    require(!entered_);
    entered_ = true;
    std::vector<const Receipt*> members;
    members.reserve(receipts_.size());
    for (const auto& receipt : receipts_) members.push_back(&receipt);
    std::vector<LanceCRewriteBytes> wire;
    wire.reserve(receipt_wire_.size());
    for (const auto& value : receipt_wire_) {
      wire.push_back({reinterpret_cast<const uint8_t*>(value.data()), value.size()});
    }
    LanceCRewriteBytes accepted{reinterpret_cast<const uint8_t*>(accepted_wire_.data()), accepted_wire_.size()};
    task_ = openOrdinaryMaintenanceReads(accepted_, storage_, members, lease_, accepted,
        wire, complete_.data(), profile_, original_.deadline_epoch_ms(), row_bound_, metadata_bytes_, decoded_bytes_,
        btree_ ? &*btree_ : nullptr);
    if (!task_) ffiError();
    requireActive();
    const auto& limits = original_.compaction_stage().budget();
    const auto stage = btree_ ? lance_ffi_indexed_btree_rewrite_stage : lance_ffi_ordinary_rewrite_stage;
    if (stage(task_, &group_, attempt_.data(), spill_.c_str(), limits.max_output_files_per_group(),
        limits.max_output_bytes_per_group()) != 0) ffiError();
    requireActive();
  }

  size_t outputCount() const override {
    requireActive();
    size_t count = 0;
    if (!task_ || lance_ffi_ordinary_rewrite_output_count(task_, &count) != 0) ffiError();
    return count;
  }
  Output output(size_t index) const override {
    requireActive();
    LanceCOrdinaryRewriteOutput output{};
    if (!task_ || lance_ffi_ordinary_rewrite_output(task_, index, &output) != 0) ffiError();
    require(output.path_len > 0 && output.path_len <= sizeof(output.path) && output.bytes > 0);
    return {std::string(reinterpret_cast<const char*>(output.path), output.path_len), output.bytes,
        hex(std::string_view(reinterpret_cast<const char*>(output.sha256), sizeof(output.sha256)))};
  }
  void read(size_t index, uint64_t offset, std::span<uint8_t> destination) const override {
    requireActive();
    require(!destination.empty() && destination.size() <= PANGROVA_LANCE_ORDINARY_REWRITE_CHUNK_BYTES);
    if (!task_ || lance_ffi_ordinary_rewrite_read(task_, index, offset, destination.data(), destination.size()) != 0) {
      ffiError();
    }
    requireActive();
  }

  // Original Worker cancellation can race reads/staging. It never frees
  // this owner, waits on provider I/O or certifies retirement.
  void cancel() const override { lease_->requestTaskCancel(); }

  // A failed SDK or physical read cleanup leaves the very same owner alive
  // for retry in the Worker's retained scoped lease. No terminal receipt here.
  void close() override {
    cancel();
    if (task_) {
      if (lance_ffi_ordinary_rewrite_close(task_) != 0) ffiError();
      task_ = nullptr;
    }
    lease_->revokeAndDrain();
    budget_->stopAndDrain();
  }

  static std::string hex(std::string_view bytes) {
    static constexpr char digits[] = "0123456789abcdef";
    std::string result;
    result.reserve(bytes.size() * 2);
    for (unsigned char byte : bytes) {
      result.push_back(digits[byte >> 4]);
      result.push_back(digits[byte & 15]);
    }
    return result;
  }

 private:
  static void require(bool valid) { if (!valid) throw std::invalid_argument("Invalid original Lance rewrite stage"); }
  [[noreturn]] static void ffiError() {
    const char* message = lance_ffi_last_error();
    throw std::runtime_error(message ? message : "Original Lance rewrite SDK operation failed");
  }
  void requireActive() const {
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    if (!budget_ || budget_->stopped() || now < 0 || original_.deadline_epoch_ms() <= static_cast<uint64_t>(now)) {
      throw std::runtime_error("Original Lance rewrite owner is no longer active");
    }
  }
  static unsigned nibble(char c) {
    if (c >= '0' && c <= '9') return static_cast<unsigned>(c - '0');
    if (c >= 'a' && c <= 'f') return static_cast<unsigned>(c - 'a' + 10);
    throw std::invalid_argument("Noncanonical original Lance rewrite digest");
  }
  static void decodeHex(std::string_view value, std::span<uint8_t> bytes) {
    require(value.size() == bytes.size() * 2);
    for (size_t i = 0; i < bytes.size(); ++i) {
      bytes[i] = static_cast<uint8_t>((nibble(value[i * 2]) << 4) | nibble(value[i * 2 + 1]));
    }
  }
  static uint64_t number(std::string_view text) {
    require(!text.empty() && (text.size() == 1 || text.front() != '0'));
    uint64_t value = 0;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
    require(result.ec == std::errc{} && result.ptr == text.data() + text.size());
    return value;
  }
  void decodeGroup(const protocol::v2::CompactionStageAdmission& issued) {
    const auto& group = issued.group();
    const auto& reference = group.input_reference();
    require(reference.size() <= 1024);
    std::vector<std::string_view> parts;
    std::string_view text(reference);
    while (true) {
      const auto end = text.find(':');
      parts.push_back(text.substr(0, end));
      if (end == std::string_view::npos) break;
      text.remove_prefix(end + 1);
    }
    require(parts.size() == 21 && parts[0] == "lance-roster-sdk15-v2" &&
        parts[1] == hex(accepted_.manifest_sha256().digest()) && parts[2] == issued.plan_fingerprint() &&
        number(parts[3]) == group.ordinal());
    const auto roster = parts[20];
    const bool indexed = roster.size() == 108 && roster.starts_with("0101");
    require(indexed || roster == "0100");
    decodeHex(parts[2], group_.plan_sha256);
    decodeHex(parts[4], group_.sdk_task_sha256);
    decodeHex(group.input_inventory_sha256(), group_.input_inventory_sha256);
    group_.ordinal = group.ordinal();
    group_.input_files = group.input_files();
    group_.input_bytes = group.input_bytes();
    group_.physical_rows = number(parts[5]);
    row_bound_ = number(parts[6]);
    metadata_bytes_ = number(parts[7]);
    decoded_bytes_ = number(parts[8]);
    profile_ = {number(parts[9]), number(parts[10]), number(parts[11]), number(parts[12]), number(parts[13]),
        number(parts[14]), number(parts[15]), number(parts[16]), number(parts[17]), number(parts[18]), 0};
    const auto threshold = number(parts[19]);
    require(threshold <= UINT32_MAX && group_.physical_rows > 0 && group_.physical_rows <= row_bound_ &&
        group_.input_files > 0 && group_.input_bytes > 0 && group_.input_bytes <= profile_.max_source_bytes);
    profile_.deletion_threshold_bits = static_cast<uint32_t>(threshold);
    decodeUuid(issued.group_attempt_id(), attempt_);
    if (indexed) {
      // Reopen only the recorded BTree contributor carried in this exact issued group.
      require(group_.ordinal == 0);
      auto& evidence = btree_.emplace();
      evidence.roster_version = 1;
      evidence.roster_count = 1;
      decodeHex(roster.substr(4, 32), evidence.contributor_uuid);
      std::array<uint8_t, 4> field{};
      decodeHex(roster.substr(36, 8), field);
      uint32_t value = 0;
      for (auto byte : field) value = (value << 8) | byte;
      require(value <= static_cast<uint32_t>(INT32_MAX));
      evidence.field_id = static_cast<int32_t>(value);
      decodeHex(roster.substr(44), evidence.membership_sha256);
    }
  }

  static void decodeUuid(std::string_view id, std::span<uint8_t> result) {
    require(id.size() == 36 && id[8] == '-' && id[13] == '-' && id[18] == '-' && id[23] == '-');
    std::string compact;
    for (char c : id) if (c != '-') compact.push_back(c);
    decodeHex(compact, result);
  }

  const Request original_;
  const std::string accepted_wire_;
  const std::vector<std::string> receipt_wire_;
  const Storage storage_;
  const std::string spill_;
  Accepted accepted_;
  std::vector<Receipt> receipts_;
  std::array<uint8_t, 32> complete_{};
  std::array<uint8_t, 16> attempt_{};
  LanceCOrdinaryRewriteProfile profile_{};
  LanceCOrdinaryRewriteGroup group_{};
  std::optional<LanceCRecordedBTreeSource> btree_;
  uint64_t row_bound_ = 0, metadata_bytes_ = 0, decoded_bytes_ = 0;
  std::shared_ptr<Budget> budget_;
  std::shared_ptr<Lease> lease_;
  LanceCOrdinaryRewriteTask* task_ = nullptr;
  bool entered_ = false;
};

}  // namespace pangrova::lance
