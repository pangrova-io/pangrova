// Independent C++ consumer of the ordinary canonical Dataset C ABI.
// Fixture membership, partition and exact original bytes were generated
// from the official SDK by the positive Rust integration test.
#include "lance_c_ffi.h"
#include <arrow/c/abi.h>

#include <algorithm>
#include <array>
#include <bit>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {

void require(bool condition, const char* message) {
  if (!condition) {
    const auto* detail = lance_ffi_last_error();
    throw std::runtime_error(std::string(message) + (detail ? std::string(": ") + detail : ""));
  }
}

std::vector<uint8_t> bytes(const std::filesystem::path& path) {
  std::ifstream file(path, std::ios::binary | std::ios::ate);
  require(static_cast<bool>(file), "Cannot open official fixture bytes");
  const auto size = file.tellg();
  require(size > 0, "Official fixture bytes are empty");
  std::vector<uint8_t> data(static_cast<size_t>(size));
  file.seekg(0);
  file.read(reinterpret_cast<char*>(data.data()), size);
  require(static_cast<bool>(file), "Cannot read complete official fixture");
  return data;
}

struct Page {
  LanceCBuffer value{};
  ~Page() { if (value.data) lance_ffi_buffer_free(value); }
};

struct Batch {
  ArrowArray array{};
  ArrowSchema schema{};
  ~Batch() {
    if (array.release) array.release(&array);
    if (schema.release) schema.release(&schema);
  }
};

int64_t int64_value(const ArrowArray& array, const ArrowSchema& schema, const char* name) {
  require(array.length == 1 && array.offset >= 0 && array.n_buffers == 2 &&
              array.buffers && array.buffers[1] && array.null_count == 0 &&
              schema.format && std::string(schema.format) == "l" &&
              schema.name && std::string(schema.name) == name,
          "Expected exact non-null int64 Arrow child");
  int64_t result{};
  const auto* values = static_cast<const uint8_t*>(array.buffers[1]);
  std::memcpy(&result, values + sizeof(result) * static_cast<size_t>(array.offset), sizeof(result));
  return result;
}

void verify(const std::filesystem::path& scope, bool positions_only) {
  const auto binding = bytes(scope / "binding.pb");
  const auto request = bytes(scope / "request.pb");
  const auto expected_page = bytes(scope / "page.pb");
  const auto split = bytes(scope / "split.pb");
  std::ifstream descriptor(scope / "dataset.txt");
  std::string dataset;
  uint64_t version{};
  require(static_cast<bool>(std::getline(descriptor, dataset)) &&
              static_cast<bool>(descriptor >> version) && !dataset.empty() && version != 0,
          "Invalid original Dataset descriptor");

  std::unique_ptr<LanceCStorage, decltype(&lance_ffi_storage_close)> storage(
      lance_ffi_storage_open(binding.data(), binding.size()), lance_ffi_storage_close);
  require(storage != nullptr, "Cannot open ordinary Dataset storage owner");
  Page page;
  require(lance_ffi_scan_partitions(storage.get(), request.data(), request.size(), &page.value) == 0,
          "Official Dataset partition enumeration failed");
  require(page.value.len == expected_page.size() && page.value.data &&
              std::memcmp(page.value.data, expected_page.data(), expected_page.size()) == 0,
          "Exact canonical partition page differs");

  std::unique_ptr<LanceCReader, decltype(&lance_ffi_reader_close)> reader(
      lance_ffi_reader_open(storage.get(), dataset.c_str(), version, split.data(), split.size(), 0),
      lance_ffi_reader_close);
  require(reader != nullptr, "Cannot open ordinary exact Dataset partition");
  storage.reset();  // The real reader retains its storage owner.
  constexpr const char* position = "$pangrova$row_position";
  const std::array<const char*, 2> columns{"id", position};
  require(lance_ffi_reader_set_projection(reader.get(), columns.data() + (positions_only ? 1 : 0),
                                          positions_only ? 1 : 2) == 0,
          "Cannot select the ordinary read projection");
  std::vector<int64_t> ids, positions;
  while (true) {
    Batch batch;
    const auto status = lance_ffi_reader_next(reader.get(), &batch.array, &batch.schema, 1);
    if (status == 0) break;
    const auto expected_children = positions_only ? 1 : 2;
    require(status == 1 && batch.array.length == 1 &&
                batch.array.n_children == expected_children &&
                batch.schema.n_children == expected_children &&
                batch.array.children && batch.schema.children,
            "Ordinary Dataset Arrow batch differs");
    if (!positions_only) {
      ids.push_back(int64_value(*batch.array.children[0], *batch.schema.children[0], "id"));
    }
    const auto position_index = positions_only ? 0 : 1;
    positions.push_back(int64_value(*batch.array.children[position_index],
                                    *batch.schema.children[position_index], position));
  }

  if (positions_only) {
    require(ids.empty() && positions == std::vector<int64_t>{0, 2},
            "Deleted historical Dataset visible row positions differ");
  } else {
    require(ids == std::vector<int64_t>{std::numeric_limits<int64_t>::min(), 7,
                                       std::numeric_limits<int64_t>::max()} &&
                positions == std::vector<int64_t>{0, 1, 2},
            "Original historical Dataset values or row positions differ");
  }
}

// Independent archived selected cursor with the same locally captured original
// SDK member inventory. Real Worker StorageReadLease linkage is separately
// qualified; no provider credential or ordinary task admission here.
struct SelectedOwner {
  const std::vector<uint8_t>& data;
  std::atomic<size_t>& closed;
};
constexpr std::string_view kOriginalVersion = "local-fixture-1";

int32_t selected_stat(void* opaque, LanceCObjectStat* out) noexcept {
  if (!opaque || !out) return -1;
  const auto& member = *static_cast<SelectedOwner*>(opaque);
  LanceCObjectStat stat{};
  stat.size = member.data.size();
  stat.last_modified_seconds = 1700000000;
  stat.version_len = static_cast<uint32_t>(kOriginalVersion.size());
  std::copy(kOriginalVersion.begin(), kOriginalVersion.end(), stat.version);
  *out = stat;
  return 0;
}
int32_t selected_read(void* opaque, uint64_t offset, uint8_t* out, size_t size) noexcept {
  if (!opaque || !out || size == 0) return -1;
  const auto& member = *static_cast<SelectedOwner*>(opaque);
  if (offset > member.data.size() || size > member.data.size() - offset) return -1;
  std::copy_n(member.data.data() + offset, size, out);
  return 0;
}
void selected_cancel(void*) noexcept {}
void selected_close(void* opaque) noexcept {
  std::unique_ptr<SelectedOwner> member(static_cast<SelectedOwner*>(opaque));
  if (member) ++member->closed;
}

struct SelectedSlots {
  std::vector<LanceCJoinedReadOwner> value;
  SelectedSlots(const std::vector<std::vector<uint8_t>>& data, std::atomic<size_t>& count) {
    value.reserve(data.size());
    try {
      for (const auto& member : data) {
        auto owner = std::make_unique<SelectedOwner>(SelectedOwner{member, count});
        value.push_back({owner.get(), selected_stat, selected_read, selected_cancel, selected_close});
        (void)owner.release();
      }
    } catch (...) {
      release();
      throw;
    }
  }
  ~SelectedSlots() { release(); }
  void release() noexcept {
    for (auto& slot : value) if (slot.owner) { slot.close(slot.owner); slot = {}; }
  }
};

void verify_selected(const std::filesystem::path& root) {
  const auto partition = bytes(root / "partition.pb");
  size_t count = 0;
  std::ifstream countFile(root / "member-count.txt");
  require(static_cast<bool>(countFile >> count) && count >= 2 && count <= 257,
      "Missing original bounded selected inventory");
  std::vector<std::vector<uint8_t>> data;
  data.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    data.push_back(bytes(root / ("member-" + std::to_string(i) + ".bin")));
  }
  const auto deadline = std::chrono::duration_cast<std::chrono::milliseconds>(
      (std::chrono::system_clock::now() + std::chrono::seconds(60)).time_since_epoch()).count();
  std::atomic<size_t> closed{0};
  std::unique_ptr<LanceCSelectedReadTask, decltype(&lance_ffi_selected_read_task_close)> task(
      lance_ffi_selected_read_task_open(static_cast<uint64_t>(deadline), 1048576, 64 * 1024 * 1024,
          64 * 1024 * 1024), lance_ffi_selected_read_task_close);
  require(task != nullptr, "Cannot open official ABI43 selected SDK task");
  auto open = [&] {
    SelectedSlots slots(data, closed);
    std::unique_ptr<LanceCSelectedPartition, decltype(&lance_ffi_selected_partition_close)> cursor(
        lance_ffi_selected_partition_open(task.get(), partition.data(), partition.size(),
            slots.value.data(), slots.value.size()), lance_ffi_selected_partition_close);
    require(cursor != nullptr, "Cannot consume exact selected partition in the official archive");
    require(std::all_of(slots.value.begin(), slots.value.end(), [](const auto& slot) {
          return !slot.owner && !slot.close;
        }), "Selected cursor did not transfer each original owner exactly once");
    return cursor;
  };
  auto first = open();
  auto second = open();
  Batch schema;
  require(lance_ffi_selected_partition_schema(first.get(), &schema.schema) == 0 &&
      schema.schema.n_children > 0, "Original selected base schema unavailable");
  Batch retained;
  require(lance_ffi_selected_partition_next(first.get(), 1, &retained.array, &retained.schema) == 1,
      "Selected archive first batch unavailable");
  require(retained.array.n_children == 2 && retained.schema.n_children == 2 &&
      retained.array.children && retained.schema.children, "Selected retained first Arrow batch differs");
  first.reset();
  require(closed.load() == count, "Closing one cursor must release only its own objects");
  std::vector<int64_t> ids, positions;
  while (true) {
    Batch batch;
    const auto status = lance_ffi_selected_partition_next(second.get(), 1, &batch.array, &batch.schema);
    if (status == 0) break;
    require(status == 1 && batch.array.length == 1 && batch.array.n_children == 2 &&
        batch.schema.n_children == 2 && batch.array.children && batch.schema.children,
        "Selected archived Arrow output differs from its frozen projection");
    ids.push_back(int64_value(*batch.array.children[0], *batch.schema.children[0], "id"));
    positions.push_back(int64_value(*batch.array.children[1], *batch.schema.children[1], "$pangrova$row_position"));
  }
  require(ids == std::vector<int64_t>{std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max()} &&
      positions == std::vector<int64_t>{0, 2}, "Selected archived historical values or row positions differ");
  second.reset();
  require(closed.load() == 2 * count, "All original selected objects must release exactly once");
  require(lance_ffi_selected_read_task_close(task.release()) == 0, "Selected SDK task did not join");
  require(int64_value(*retained.array.children[0], *retained.schema.children[0], "id") ==
      std::numeric_limits<int64_t>::min(), "Arrow output lost ownership after selected cursor closed");
}

// Qualification-only canonical protobuf writer for the original output receipt.
void write_varint(std::vector<uint8_t>& bytes, uint64_t value) {
  while (value >= 128) {
    bytes.push_back(static_cast<uint8_t>(value & 127) | 128);
    value >>= 7;
  }
  bytes.push_back(static_cast<uint8_t>(value));
}
template <class Bytes>
void write_blob(std::vector<uint8_t>& bytes, uint8_t tag, const Bytes& value) {
  bytes.push_back(tag);
  write_varint(bytes, std::size(value));
  bytes.insert(bytes.end(), std::begin(value), std::end(value));
}
std::vector<uint8_t> settled_receipt(const LanceCOrdinaryRewriteOutput& output, bool oss) {
  const std::string relative(reinterpret_cast<const char*>(output.path), output.path_len);
  // These are the exact retained namespace fixtures emitted by the official Rust SDK test.
  const std::array<uint8_t, 32> s3_scope{0x56, 0xaa, 0xf9, 0x5b, 0x68, 0x11, 0xe8, 0x3b,
      0x88, 0xdb, 0xb1, 0xda, 0xd2, 0x73, 0xdc, 0xa2, 0x9b, 0x8f, 0x86, 0x58,
      0x25, 0xea, 0x43, 0x3b, 0xe3, 0x04, 0x9c, 0x6b, 0x9a, 0x46, 0x80, 0x4c};
  auto scope = s3_scope;
  if (oss) scope.fill(0x6e);
  std::vector<uint8_t> revision{8, static_cast<uint8_t>(oss ? 2 : 1)};
  write_blob(revision, 18, scope);
  write_blob(revision, 26, "warehouse/table.lance/" + relative);
  write_blob(revision, 34, kOriginalVersion);
  revision.push_back(40);
  write_varint(revision, output.bytes);
  std::vector<uint8_t> digest{8, 1};
  write_blob(digest, 18, output.sha256);
  std::vector<uint8_t> receipt;
  write_blob(receipt, 10, relative);
  write_blob(receipt, 18, revision);
  write_blob(receipt, 26, digest);
  return receipt;
}

// A distinct private ordinary maintenance consumer of the same linked archive.
// The real source was created by the pinned Rust SDK fixture, not handcrafted
// fragment metadata. Two owner cohorts independently reopen the original plan.
void verify_ordinary_rewrite(const std::filesystem::path& root, bool oss) {
  const auto accepted = bytes(root / "accepted.pb");
  const auto complete = bytes(root / "complete.sha256");
  require(complete.size() == 32, "Missing original complete membership seal");
  size_t count = 0;
  std::ifstream countFile(root / "member-count.txt");
  require(static_cast<bool>(countFile >> count) && count >= 2 && count <= 257,
      "Missing original ordinary rewrite inventory");
  std::vector<std::vector<uint8_t>> receipt_data, data;
  receipt_data.reserve(count);
  data.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    receipt_data.push_back(bytes(root / ("receipt-" + std::to_string(i) + ".pb")));
    data.push_back(bytes(root / ("member-" + std::to_string(i) + ".bin")));
  }
  std::vector<LanceCRewriteBytes> receipts;
  receipts.reserve(count);
  for (const auto& member : receipt_data) receipts.push_back({member.data(), member.size()});
  const LanceCRewriteBytes original{accepted.data(), accepted.size()};
  constexpr uint64_t budget = 8 * 1024 * 1024;
  const LanceCOrdinaryRewriteProfile profile{4, 2, 1024 * 1024, 0, 2, 1024 * 1024,
      1024 * 1024, 64, 64, budget, std::bit_cast<uint32_t>(0.1F)};
  const auto deadline = std::chrono::duration_cast<std::chrono::milliseconds>(
      (std::chrono::system_clock::now() + std::chrono::seconds(60)).time_since_epoch()).count();
  const auto open_source = oss ? lance_ffi_ordinary_oss_rewrite_open : lance_ffi_ordinary_rewrite_open;
  const auto wrong_source = oss ? lance_ffi_ordinary_rewrite_open : lance_ffi_ordinary_oss_rewrite_open;
  std::atomic<size_t> rejected_closed{0};
  {
    SelectedSlots slots(data, rejected_closed);
    auto* refused = wrong_source(&original, receipts.data(), count, complete.data(), slots.value.data(),
        &profile, static_cast<uint64_t>(deadline), 64, budget, budget);
    require(refused == nullptr, "Ordinary rewrite unexpectedly accepted the other provider");
    require(std::all_of(slots.value.begin(), slots.value.end(), [](const auto& slot) {
      return slot.owner && slot.close;
    }), "Provider rejection unexpectedly took a borrowed owner");
  }
  require(rejected_closed.load() == count, "Each rejected slot must close exactly once in the caller");
  std::atomic<size_t> closed{0};
  auto open = [&] {
    SelectedSlots slots(data, closed);
    auto* handle = open_source(&original, receipts.data(), count, complete.data(),
        slots.value.data(), &profile, static_cast<uint64_t>(deadline), 64, budget, budget);
    require(handle != nullptr, "Cannot open original ordinary rewrite SDK source");
    require(std::all_of(slots.value.begin(), slots.value.end(), [](const auto& slot) {
      return !slot.owner && !slot.close;
    }), "Ordinary rewrite did not transfer its original joined owners");
    return std::unique_ptr<LanceCOrdinaryRewriteTask, decltype(&lance_ffi_ordinary_rewrite_close)>(
        handle, lance_ffi_ordinary_rewrite_close);
  };
  auto planner = open();
  size_t groups = 0;
  require(lance_ffi_ordinary_rewrite_group_count(planner.get(), &groups) == 0 && groups > 1,
      "Official original ordinary plan requires independent groups");
  LanceCOrdinaryRewriteSummary summary{};
  require(lance_ffi_ordinary_rewrite_summary(planner.get(), &summary) == 0 && summary.groups == groups &&
      std::any_of(std::begin(summary.plan_sha256), std::end(summary.plan_sha256), [](auto b) { return b != 0; }),
      "Actual official original plan summary differs");
  LanceCOrdinaryRewriteGroup original_group{};
  require(lance_ffi_ordinary_rewrite_group(planner.get(), 0, &original_group) == 0 &&
      original_group.ordinal == 0 && original_group.input_files > 0 &&
      original_group.input_bytes > 0 && original_group.physical_rows > 0,
      "Original SDK plan group lacks actual physical facts");
  require(std::equal(std::begin(summary.plan_sha256), std::end(summary.plan_sha256), original_group.plan_sha256),
      "Original actual SDK plan summary and first group differ");
  require(lance_ffi_ordinary_rewrite_close(planner.release()) == 0 && closed.load() == count,
      "Original planning owner did not join");
  auto worker = open();
  LanceCOrdinaryRewriteSummary independent{};
  require(lance_ffi_ordinary_rewrite_summary(worker.get(), &independent) == 0 &&
      independent.groups == summary.groups && std::equal(std::begin(summary.plan_sha256),
          std::end(summary.plan_sha256), independent.plan_sha256), "Original official plan summary changed");
  LanceCOrdinaryRewriteGroup replay{};
  require(lance_ffi_ordinary_rewrite_group(worker.get(), 0, &replay) == 0 &&
      original_group.ordinal == replay.ordinal && original_group.input_files == replay.input_files &&
      original_group.input_bytes == replay.input_bytes && original_group.physical_rows == replay.physical_rows &&
      std::equal(std::begin(original_group.plan_sha256), std::end(original_group.plan_sha256), replay.plan_sha256) &&
      std::equal(std::begin(original_group.sdk_task_sha256), std::end(original_group.sdk_task_sha256), replay.sdk_task_sha256) &&
      std::equal(std::begin(original_group.input_inventory_sha256), std::end(original_group.input_inventory_sha256),
          replay.input_inventory_sha256), "Independent Worker changed its frozen original SDK plan");
  const std::array<uint8_t, 16> attempt{0x12, 0x34, 0x56, 0x78, 0x90, 0xab, 0x4c, 0xde,
      0x8f, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd};
  const auto spill = std::filesystem::absolute(root / "spill");
  std::filesystem::create_directories(spill);
  require(lance_ffi_ordinary_rewrite_stage(worker.get(), &original_group, attempt.data(), spill.c_str(), 8, budget) == 0,
      "Cannot execute original ordinary SDK stage in actual linked archive");
  size_t output_count = 0;
  require(lance_ffi_ordinary_rewrite_output_count(worker.get(), &output_count) == 0 &&
      output_count >= 2 && output_count <= 8, "Original ordinary output inventory differs");
  uint64_t total = 0;
  std::array<uint8_t, PANGROVA_LANCE_ORDINARY_REWRITE_CHUNK_BYTES> chunk{};
  for (size_t index = 0; index < output_count; ++index) {
    LanceCOrdinaryRewriteOutput output{};
    require(lance_ffi_ordinary_rewrite_output(worker.get(), index, &output) == 0 &&
        output.path_len > 0 && output.path_len <= sizeof(output.path) && output.bytes > 0 &&
        std::any_of(std::begin(output.sha256), std::end(output.sha256), [](uint8_t byte) { return byte != 0; }),
        "Missing original closed SDK output descriptor");
    const std::string relative(reinterpret_cast<const char*>(output.path), output.path_len);
    require(index == 0 ? relative == "_pangrova/maintenance/12345678-90ab-4cde-8f01-23456789abcd.rewrite" :
        relative.starts_with("data/"), "Original SDK output relative role differs");
    require(output.bytes <= budget - total, "Original SDK output exceeds grant");
    for (uint64_t offset = 0; offset < output.bytes;) {
      const auto extent = static_cast<size_t>(std::min<uint64_t>(chunk.size(), output.bytes - offset));
      require(lance_ffi_ordinary_rewrite_read(worker.get(), index, offset, chunk.data(), extent) == 0,
          "Cannot stream exact actual ordinary SDK output range");
      offset += extent;
    }
    total += output.bytes;
  }
  require(total > 0 && lance_ffi_ordinary_rewrite_close(worker.release()) == 0 && closed.load() == 2 * count,
      "Original rewrite output/source owner did not join");
  require(std::filesystem::is_empty(spill), "Original local rewrite stage was not retired");
  // Real archive test: the independent final owner reads exact staged bytes retained by the
  // fixture after the producer retired. A local callback supplies a fixture version, not cloud proof.
  std::vector<std::vector<std::vector<uint8_t>>> retained;
  retained.reserve(groups);
  std::vector<std::vector<std::vector<uint8_t>>> settled_wires;
  settled_wires.reserve(groups);
  auto finalizer = open();
  require(lance_ffi_ordinary_rewrite_begin_readback(finalizer.get(), summary.plan_sha256) == 0,
      "Cannot start original settled rewrite readback");
  const std::array<uint8_t, 32> intent{0x43};
  const auto timestamp = std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  require(lance_ffi_ordinary_rewrite_prepare_final(finalizer.get(), intent.data(), attempt.data(),
      static_cast<uint64_t>(timestamp)) != 0, "Incomplete original settlement cannot prepare metadata");
  size_t staged_receipts = 0;
  std::map<std::string, uint64_t> expected_generated;
  for (size_t ordinal = 0; ordinal < groups; ++ordinal) {
    auto producer = open();
    LanceCOrdinaryRewriteGroup group{};
    auto original_attempt = attempt;
    original_attempt.back() = static_cast<uint8_t>(ordinal);
    require(lance_ffi_ordinary_rewrite_group(producer.get(), ordinal, &group) == 0 &&
        lance_ffi_ordinary_rewrite_stage(producer.get(), &group, original_attempt.data(), spill.c_str(), 8, budget) == 0,
        "Cannot produce original independently staged SDK group");
    size_t members = 0;
    require(lance_ffi_ordinary_rewrite_output_count(producer.get(), &members) == 0 && members >= 2 && members <= 8,
        "Missing original settled group output inventory");
    auto& payload = retained.emplace_back();
    std::vector<std::vector<uint8_t>> wire;
    for (size_t member = 0; member < members; ++member) {
      LanceCOrdinaryRewriteOutput output{};
      require(lance_ffi_ordinary_rewrite_output(producer.get(), member, &output) == 0 &&
          output.path_len > 0 && output.path_len <= sizeof(output.path) && output.bytes <= budget,
          "Invalid original settled object descriptor");
      auto& data = payload.emplace_back(static_cast<size_t>(output.bytes));
      for (size_t offset = 0; offset < data.size();) {
        const auto extent = std::min(chunk.size(), data.size() - offset);
        require(lance_ffi_ordinary_rewrite_read(producer.get(), member, offset, data.data() + offset, extent) == 0,
            "Cannot retain actual published output bytes in fixture");
        offset += extent;
      }
      wire.push_back(settled_receipt(output, oss));
      if (member > 0) {
        const std::string path(reinterpret_cast<const char*>(output.path), output.path_len);
        require(path.starts_with("data/") && expected_generated.emplace(path, output.bytes).second,
            "A generated physical object must have one original settled receipt");
      }
    }
    require(lance_ffi_ordinary_rewrite_close(producer.release()) == 0 && std::filesystem::is_empty(spill),
        "Original producer must retire before independent readback");
    std::vector<LanceCRewriteBytes> refs;
    for (const auto& receipt : wire) refs.push_back({receipt.data(), receipt.size()});
    SelectedSlots slots(payload, closed);
    require(lance_ffi_ordinary_rewrite_reopen_stage(finalizer.get(), &group, original_attempt.data(),
        refs.data(), slots.value.data(), members, 8, budget) == 0, "Original retained stage readback failed");
    staged_receipts += members;
    settled_wires.push_back(std::move(wire));
  }
  require(lance_ffi_ordinary_rewrite_prepare_final(finalizer.get(), intent.data(), attempt.data(),
      static_cast<uint64_t>(timestamp)) == 0, "Official SDK final metadata preparation failed");
  std::vector<std::vector<uint8_t>> final_bytes, final_wires;
  std::array<LanceCOrdinaryRewriteOutput, 2> final_objects{};
  for (size_t index = 0; index < 2; ++index) {
    auto& output = final_objects[index];
    require(lance_ffi_ordinary_rewrite_final_output(finalizer.get(), index, &output) == 0 &&
        output.bytes > 0 && output.bytes <= budget, "Missing bounded original final metadata");
    const std::string path(reinterpret_cast<const char*>(output.path), output.path_len);
    require(index == 0 ? path.starts_with("_pangrova/prepared/") : path.starts_with("_transactions/"),
        "Final metadata is not in its original reservation domain");
    auto& data = final_bytes.emplace_back(static_cast<size_t>(output.bytes));
    for (size_t offset = 0; offset < data.size();) {
      const auto extent = std::min(chunk.size(), data.size() - offset);
      require(lance_ffi_ordinary_rewrite_final_read(finalizer.get(), index, offset, data.data() + offset, extent) == 0,
          "Cannot stream frozen original final metadata");
      offset += extent;
    }
    final_wires.push_back(settled_receipt(output, oss));
    require(lance_ffi_ordinary_rewrite_final_read(finalizer.get(), index, output.bytes, chunk.data(), 1) != 0,
        "Final metadata read must reject bytes beyond the original extent");
  }
  require(lance_ffi_ordinary_rewrite_close(finalizer.release()) == 0 &&
      closed.load() == (3 + groups) * count + staged_receipts,
      "Original readback must join each source and staged object owner exactly once");
  auto observer = open();
  require(lance_ffi_ordinary_rewrite_begin_readback(observer.get(), summary.plan_sha256) == 0,
      "Cannot start independent original final observer");
  for (size_t ordinal = 0; ordinal < groups; ++ordinal) {
    auto original_attempt = attempt;
    original_attempt.back() = static_cast<uint8_t>(ordinal);
    LanceCOrdinaryRewriteGroup group{};
    require(lance_ffi_ordinary_rewrite_group(observer.get(), ordinal, &group) == 0,
        "Independent observer changed its admitted group");
    std::vector<LanceCRewriteBytes> refs;
    for (const auto& receipt : settled_wires[ordinal]) refs.push_back({receipt.data(), receipt.size()});
    SelectedSlots slots(retained[ordinal], closed);
    require(lance_ffi_ordinary_rewrite_reopen_stage(observer.get(), &group, original_attempt.data(),
        refs.data(), slots.value.data(), refs.size(), 8, budget) == 0, "Independent observer changed a settled stage");
  }
  std::vector<LanceCRewriteBytes> final_refs;
  for (const auto& receipt : final_wires) final_refs.push_back({receipt.data(), receipt.size()});
  SelectedSlots final_slots(final_bytes, closed);
  LanceCOrdinaryRewriteObservation observed{};
  require(lance_ffi_ordinary_rewrite_observe_final(observer.get(), intent.data(), attempt.data(),
      static_cast<uint64_t>(timestamp), final_refs.data(), final_slots.value.data(), final_refs.size(), &observed) == 0 &&
      observed.version > 1 && observed.rows == 21 && observed.retained > 0 && observed.generated > 0,
      "Independent SDK observation differs from the actual retained compaction");
  require(std::equal(std::begin(observed.manifest_sha256), std::end(observed.manifest_sha256),
      final_objects[0].sha256) && std::equal(std::begin(observed.transaction_sha256),
      std::end(observed.transaction_sha256), final_objects[1].sha256),
      "Independent SDK observation changed the original metadata receipts");
  require(observed.generated == expected_generated.size() && observed.retained < count,
      "Independent observer returned a different bounded object roster");
  for (uint32_t generated = 0; generated < 2; ++generated) {
    std::string previous;
    for (size_t index = 0; index < (generated == 0 ? observed.retained : observed.generated); ++index) {
      LanceCOrdinaryRewriteMember member{};
      require(lance_ffi_ordinary_rewrite_observed_member(observer.get(), generated, index, &member) == 0 &&
          member.path_len > 0 && member.path_len <= sizeof(member.path) && member.bytes > 0,
          "Independent SDK observation has an incomplete object member");
      const std::string path(reinterpret_cast<const char*>(member.path), member.path_len);
      require(path.starts_with("data/") && path > previous,
          "Independent SDK observation must return unique original relative data paths in order");
      previous = path;
      const auto expected = expected_generated.find(path);
      if (generated) {
        require(expected != expected_generated.end() && expected->second == member.bytes,
            "Independently observed output does not match the original settled stage receipt");
        expected_generated.erase(expected);
      } else {
        require(expected == expected_generated.end(),
            "Independently observed retained objects must not name a new stage output");
      }
    }
  }
  require(expected_generated.empty(), "Independent SDK observation omitted an original settled data object");
  require(lance_ffi_ordinary_rewrite_close(observer.release()) == 0 &&
      closed.load() == (4 + groups) * count + 2 * staged_receipts + 2,
      "Independent observer must join all retained and final metadata callbacks");
  std::cout << "Official ordinary rewrite ABI43: replan " << groups << " groups, streamed " << output_count
      << " closed members / " << total << " bytes, joined " << closed.load() << " exact source owners\n";
}

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("Usage: modern-managed-abi-probe <fixture-root>");
    require(lance_ffi_abi_version() == 43u, "Expected single official Lance ABI43");
    auto* volatile history_observe = &lance_ffi_realtime_history_observe;
    auto* volatile history_open = &lance_ffi_selected_realtime_history_open;
    require(history_observe && history_open, "Expected the original readonly retained history ABI");
    auto* volatile event_init = &lance_ffi_prepare_realtime_event_initialization;
    auto* volatile event_init_observe = &lance_ffi_observe_realtime_event_initialization;
    require(event_init != nullptr && event_init_observe != nullptr,
            "Expected both official realtime initialization and independent reopen symbols");
    auto* volatile event_observe = &lance_ffi_realtime_event_store_observe;
    auto* volatile event_publish = &lance_ffi_realtime_events_publish;
    require(event_observe != nullptr && event_publish != nullptr,
            "Expected the official realtime event observation and publication symbols");
    auto* volatile scalar_prepare = &lance_ffi_scalar_index_stage_prepare;
    auto* volatile scalar_put = &lance_ffi_scalar_index_stage_member_put;
    auto* volatile scalar_observe = &lance_ffi_scalar_index_observe;
    auto* volatile scalar_retire = &lance_ffi_scalar_index_stage_validate_retire;
    auto* volatile scalar_close = &lance_ffi_scalar_index_stage_close;
    require(scalar_prepare && scalar_put && scalar_observe && scalar_retire && scalar_close,
            "Expected the complete same-version original scalar stage ABI");
    require(lance_ffi_runtime_init() == 0, "Cannot initialize official Lance runtime");
    const std::filesystem::path root(argv[1]);
    verify(root / "legacy-dataset", false);
    verify(root / "legacy-deleted-dataset", true);
    verify_selected(root / "selected");
    verify_ordinary_rewrite(root / "ordinary-rewrite", false);
    verify_ordinary_rewrite(root / "ordinary-oss-rewrite", true);
    lance_ffi_runtime_shutdown();
    std::cout << "Official ordinary and exact selected Dataset ABI43 C++: original rows/positions and joined owner release verified\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
