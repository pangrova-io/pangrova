// Linked C++ consumer of the actual standalone SDK15 C ABI. All bytes come
// from the genuine official historical local fixture and its prepared
// manifest. No Native admission, cloud provider or legacy Rust is linked.
#include "lance_modern_read_ffi.h"
#include <arrow/c/abi.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

static_assert(sizeof(LanceCObjectStat) == 5144);
static_assert(sizeof(LanceCModernText) == 16);
static_assert(sizeof(LanceCModernReadObject) == 80);
static_assert(offsetof(LanceCModernReadObject, owner) == 40);
static_assert(sizeof(LanceCModernReadUnit) == 160);
static_assert(offsetof(LanceCModernReadUnit, projection) == 120);
static_assert(sizeof(LanceCModernObjectRequirement) == 32);

constexpr std::string_view kVersion = "official-local-fixture";
constexpr uint64_t kReadLimit = 8u * 1024u * 1024u;

void require(bool condition, std::string_view message) {
  if (!condition) throw std::runtime_error(std::string(message) + ": " + lance_modern_read_last_error());
}

std::string line(std::ifstream& input) {
  std::string value;
  if (!std::getline(input, value) || value.empty()) throw std::runtime_error("Missing actual fixture field");
  return value;
}

template <typename T>
T number(std::ifstream& input) {
  const auto value = line(input);
  T result{};
  const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
  if (error != std::errc{} || end != value.data() + value.size()) throw std::runtime_error("Invalid fixture number");
  return result;
}

void digest(std::ifstream& input, uint8_t (&out)[32]) {
  const auto value = line(input);
  require(value.size() == 64, "Actual fixture digest size");
  for (size_t i = 0; i < 32; ++i) {
    unsigned byte{};
    const auto* start = value.data() + i * 2;
    const auto [end, error] = std::from_chars(start, start + 2, byte, 16);
    require(error == std::errc{} && end == start + 2 && byte <= 255, "Actual fixture digest byte");
    out[i] = static_cast<uint8_t>(byte);
  }
}

LanceCModernText view(std::string_view text) {
  return {reinterpret_cast<const uint8_t*>(text.data()), text.size()};
}

std::string copy(LanceCModernText text) {
  return {reinterpret_cast<const char*>(text.data), text.len};
}

struct LocalObject final {
  LocalObject(const std::string& path, std::atomic_size_t& released)
      : size(std::filesystem::file_size(path)), input(path, std::ios::binary), released(released) {
    if (!input) throw std::runtime_error("Cannot open original SDK fixture file");
  }
  const uint64_t size;
  std::mutex mutex;
  std::ifstream input;
  std::atomic_size_t& released;
};

int32_t stat(void* opaque, LanceCObjectStat* output) noexcept {
  if (!opaque || !output) return -1;
  *output = {};
  output->size = static_cast<LocalObject*>(opaque)->size;
  output->last_modified_seconds = 1700000000;
  output->version_len = static_cast<uint32_t>(kVersion.size());
  std::copy(kVersion.begin(), kVersion.end(), output->version);
  return 0;
}

int32_t read(void* opaque, uint64_t offset, uint8_t* destination, size_t count) noexcept {
  if (!opaque || !destination || count == 0 || count > kReadLimit) return -1;
  auto& owner = *static_cast<LocalObject*>(opaque);
  if (offset > owner.size || count > owner.size - offset ||
      offset > static_cast<uint64_t>(std::numeric_limits<std::streamoff>::max())) return -1;
  try {
    const std::lock_guard lock(owner.mutex);
    owner.input.clear();
    owner.input.seekg(static_cast<std::streamoff>(offset));
    owner.input.read(reinterpret_cast<char*>(destination), static_cast<std::streamsize>(count));
    return owner.input.gcount() == static_cast<std::streamsize>(count) ? 0 : -1;
  } catch (...) {
    return -1;
  }
}

void cancel(void*) noexcept {}

void close(void* opaque) noexcept {
  if (opaque) {
    std::unique_ptr<LocalObject> owner(static_cast<LocalObject*>(opaque));
    owner->released.fetch_add(1, std::memory_order_relaxed);
  }
}

struct ObjectFact {
  std::string key;
  std::string file;
};

LanceCModernReadObject open(const ObjectFact& fact, std::atomic_size_t& released) {
  auto owner = std::make_unique<LocalObject>(fact.file, released);
  const auto size = owner->size;
  return {view(fact.key), view(kVersion), size, {owner.release(), &stat, &read, &cancel, &close}};
}

// The C ABI zeroes consumed slots. A failed call leaves unconsumed contexts
// to this actual host-side owner; never double release a consumed slot.
struct ObjectSlots {
  std::vector<LanceCModernReadObject> values;
  ~ObjectSlots() {
    for (auto& object : values) {
      if (object.owner.owner) object.owner.close(object.owner.owner);
    }
  }
};

struct Task {
  LanceCModernReadTask* value = lance_modern_read_task_open();
  ~Task() { if (value) lance_modern_read_task_close(&value); }
};

struct Plan {
  LanceCModernPartitionPlan* value = nullptr;
  ~Plan() { lance_modern_partition_plan_close(&value); }
};

struct Reader {
  LanceCModernPartitionReader* value = nullptr;
  ~Reader() { lance_modern_partition_reader_close(&value); }
};

struct CData {
  ArrowArray array{};
  ArrowSchema schema{};
  ~CData() {
    if (array.release) array.release(&array);
    if (schema.release) schema.release(&schema);
  }
};

int64_t int64At(const ArrowArray& child, int64_t row) {
  require(child.n_buffers == 2 && child.buffers && child.buffers[1] &&
      row >= 0 && row < child.length && child.null_count == 0, "Actual Int64 C Data shape");
  return static_cast<const int64_t*>(child.buffers[1])[child.offset + row];
}

}  // namespace

int main(int argc, char** argv) {
  try {
    require(argc == 2, "Expected actual fixture file");
    std::ifstream input(argv[1]);
    require(input.is_open(), "Actual fixture unit");
    const auto root = line(input);
    const ObjectFact manifest{line(input), line(input)};
    const auto membership = line(input);
    LanceCModernReadUnit unit{};
    unit.dataset_root = view(root);
    unit.membership_id = view(membership);
    unit.version = number<uint64_t>(input);
    unit.partition_id = number<uint64_t>(input);
    unit.physical_rows = number<uint64_t>(input);
    digest(input, unit.manifest_sha256);
    digest(input, unit.schema_sha256);
    const auto rows = number<size_t>(input);
    const auto count = number<size_t>(input);
    require(rows > 0 && count > 0 && count <= 256, "Bounded actual fixture");
    std::vector<ObjectFact> objects;
    for (size_t i = 0; i < count; ++i) objects.push_back({line(input), line(input)});
    std::vector<std::pair<int64_t, int64_t>> expected;
    for (size_t i = 0; i < rows; ++i) {
      const auto key = number<int64_t>(input);
      const auto position = number<int64_t>(input);
      expected.emplace_back(key, position);
    }
    const std::array projection{view("key"), view("$pangrova$row_position")};
    unit.projection = projection.data();
    unit.projection_count = projection.size();
    unit.row_budget = 1048576;
    unit.metadata_bytes = 64u * 1024u * 1024u;
    unit.decoded_bytes = unit.metadata_bytes;
    std::atomic_size_t released{0};
    Task task;
    require(task.value, "Open actual modern task");
    {
      ObjectSlots slots;
      slots.values.reserve(1);
      slots.values.push_back(open(manifest, released));
      Plan plan{lance_modern_partition_plan(task.value, &unit, &slots.values[0])};
      require(plan.value && !slots.values[0].owner.owner, "Actual manifest-only planner");
      require(lance_modern_partition_plan_count(plan.value) == count, "Actual requirements count");
      for (size_t i = 0; i < count; ++i) {
        LanceCModernObjectRequirement requirement{};
        require(lance_modern_partition_plan_requirement(plan.value, i, &requirement) == 0,
            "Actual partition requirement");
        require(copy(requirement.path) == objects[i].key, "Original selected fixture path");
        if (requirement.has_expected_size) {
          require(requirement.expected_size == std::filesystem::file_size(objects[i].file),
              "Original selected fixture bytes");
        }
      }
    }
    require(released.load(std::memory_order_relaxed) == 1, "Planner released its original manifest context");
    ObjectSlots manifest_slot;
    manifest_slot.values.reserve(1);
    manifest_slot.values.push_back(open(manifest, released));
    ObjectSlots object_slots;
    object_slots.values.reserve(count);
    for (const auto& object : objects) object_slots.values.push_back(open(object, released));
    Reader reader{lance_modern_partition_reader_open(task.value, &unit, &manifest_slot.values[0],
        object_slots.values.data(), object_slots.values.size())};
    require(reader.value && !manifest_slot.values[0].owner.owner, "Open actual selected partition");
    for (const auto& object : object_slots.values) require(!object.owner.owner, "Selected owner transfer");
    {
      CData declared;
      require(lance_modern_partition_reader_schema(reader.value, &declared.schema) == 0 &&
          declared.schema.release, "Actual accepted Arrow schema");
    }
    std::vector<std::pair<int64_t, int64_t>> actual;
    for (;;) {
      CData data;
      const auto status = lance_modern_partition_reader_next(reader.value, &data.array, &data.schema, 2);
      if (status == 0) break;
      require(status == 1 && data.array.release && data.schema.release &&
          data.array.n_children == 2 && data.array.length > 0 && data.array.length <= 2,
          "Bounded actual Arrow batch");
      for (int64_t row = 0; row < data.array.length; ++row) {
        actual.emplace_back(int64At(*data.array.children[0], row),
            int64At(*data.array.children[1], row));
      }
    }
    lance_modern_partition_reader_close(&reader.value);
    require(lance_modern_read_task_close(&task.value) == 0 && !task.value, "Actual task joined");
    require(actual == expected && released.load(std::memory_order_relaxed) == count + 2, "Original rows and context release");
    std::cout << "Official Lance15 linked C++ ABI: " << actual.size()
              << " rows, " << count << " selected original objects\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
