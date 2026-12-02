#include "engine/velox/connector/IcebergManifestEntryReader.h"
#include "engine/velox/connector/IcebergMetricBounds.h"
#include "engine/velox/connector/IcebergPartitionProjection.h"

#include <algorithm>
#include <array>
#include <unordered_map>
#include <charconv>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <unordered_set>
#include <vector>

#include "velox/common/file/File.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/LazyVector.h"

namespace pangrova::velox {
namespace {

constexpr uint64_t kMaxBatchRows = 1024;
constexpr size_t kMaxBatchArrayElements = 1'000'000;

std::unique_ptr<AvroContainerReader> openPinned(const MetadataObjectReference& object,
    const MetadataReadContext& reads) {
  return std::make_unique<AvroContainerReader>(reads.open(object.uri), object.length,
      object.sha256, reads.cancellationToken());
}

int64_t headerLong(const AvroContainerReader& container, const char* name) {
  const auto value = container.metadataValue(name);
  int64_t parsed = 0;
  const auto [end, error] = std::from_chars(
      value.data(), value.data() + value.size(), parsed);
  if (error != std::errc{} || end != value.data() + value.size()) {
    throw std::runtime_error(std::string("Invalid Iceberg manifest header: ") + name);
  }
  return parsed;
}

int64_t requiredLong(const folly::dynamic& object, const char* name) {
  if (!object.isObject() || !object.count(name) || !object[name].isInt()) {
    throw std::runtime_error(std::string("Invalid Iceberg file integer: ") + name);
  }
  return object[name].asInt();
}

int32_t requiredInt(const folly::dynamic& object, const char* name) {
  const auto value = requiredLong(object, name);
  if (value < std::numeric_limits<int32_t>::min() ||
      value > std::numeric_limits<int32_t>::max()) {
    throw std::runtime_error(std::string("Iceberg file int32 overflow: ") + name);
  }
  return static_cast<int32_t>(value);
}

std::string requiredText(const folly::dynamic& object, const char* name) {
  if (!object.isObject() || !object.count(name) || !object[name].isString()) {
    throw std::runtime_error(std::string("Invalid Iceberg file string: ") + name);
  }
  const auto& text = object[name].asString();
  if (text.empty()) {
    throw std::runtime_error(std::string("Empty Iceberg file string: ") + name);
  }
  return text;
}

bool avroKind(const folly::dynamic& schema, std::string_view kind) {
  if (schema.isString()) {
    const auto& value = schema.asString();
    return std::string_view(value.data(), value.size()) == kind;
  }
  if (!schema.isObject() || !schema.count("type") || !schema["type"].isString()) {
    return false;
  }
  const auto& value = schema["type"].asString();
  return std::string_view(value.data(), value.size()) == kind;
}

const folly::dynamic& avroField(const folly::dynamic& record,
    std::string_view name, int64_t fieldId) {
  if (!avroKind(record, "record") || !record.count("fields") ||
      !record["fields"].isArray()) {
    throw std::runtime_error("Invalid Iceberg $files Avro record schema");
  }
  const folly::dynamic* found = nullptr;
  for (const auto& field : record["fields"]) {
    if (!field.isObject() || !field.count("name") ||
        !field["name"].isString() || !field.count("type")) {
      throw std::runtime_error("Invalid Iceberg $files Avro field schema");
    }
    const auto& fieldName = field["name"].asString();
    if (std::string_view(fieldName.data(), fieldName.size()) != name) continue;
    if (found || !field.count("field-id") || !field["field-id"].isInt() ||
        field["field-id"].asInt() != fieldId) {
      throw std::runtime_error("Iceberg $files Avro field ID differs");
    }
    found = &field["type"];
  }
  if (!found) throw std::runtime_error("Iceberg $files Avro field is missing");
  return *found;
}

const folly::dynamic& nonNullAvroSchema(const folly::dynamic& schema) {
  if (!schema.isArray()) return schema;
  if (schema.size() != 2) {
    throw std::runtime_error("Unsupported Iceberg $files Avro union");
  }
  if (avroKind(schema[0], "null") && !avroKind(schema[1], "null")) {
    return schema[1];
  }
  if (avroKind(schema[1], "null") && !avroKind(schema[0], "null")) {
    return schema[0];
  }
  throw std::runtime_error("Unsupported Iceberg $files Avro union");
}

struct MetricMapField {
  const char* name;
  const char* readableName;
  int fieldId;
  int keyId;
  int valueId;
  bool binary;
};

constexpr MetricMapField kMetricMaps[] = {
    {"column_sizes", "column_size", 108, 117, 118, false},
    {"value_counts", "value_count", 109, 119, 120, false},
    {"null_value_counts", "null_value_count", 110, 121, 122, false},
    {"nan_value_counts", "nan_value_count", 137, 138, 139, false},
    {"lower_bounds", "lower_bound", 125, 126, 127, true},
    {"upper_bounds", "upper_bound", 128, 129, 130, true}};

const MetricMapField* metricMapField(std::string_view name) {
  for (const auto& field : kMetricMaps) {
    if (name == field.name) return &field;
  }
  return nullptr;
}

void validateMetricMapSchema(const folly::dynamic& writerSchema, const MetricMapField& field) {
  const auto& dataFile = nonNullAvroSchema(avroField(writerSchema, "data_file", 2));
  const auto& map = nonNullAvroSchema(avroField(dataFile, field.name, field.fieldId));
  if (!avroKind(map, "array") || !map.count("logicalType") ||
      !map["logicalType"].isString() || map["logicalType"].asString() != "map" ||
      !map.count("items")) {
    throw std::runtime_error(std::string("Unsupported Iceberg logical map: ") + field.name);
  }
  const auto& item = map["items"];
  if (!avroKind(avroField(item, "key", field.keyId), "int") ||
      !avroKind(avroField(item, "value", field.valueId), field.binary ? "bytes" : "long")) {
    throw std::runtime_error(std::string("Unsupported Iceberg map key/value type: ") + field.name);
  }
}

template <typename T>
std::optional<std::vector<T>> optionalIntegerArray(
    const folly::dynamic& object, const char* name) {
  if (!object.count(name) || object[name].isNull()) return std::nullopt;
  const auto& array = object[name];
  if (!array.isArray() || array.size() > kMaxBatchArrayElements) {
    throw std::runtime_error(std::string("Invalid Iceberg file array: ") + name);
  }
  std::vector<T> values;
  values.reserve(array.size());
  for (const auto& item : array) {
    if (!item.isInt() || item.asInt() < 0 ||
        (std::is_same_v<T, int32_t> &&
            item.asInt() > std::numeric_limits<int32_t>::max())) {
      throw std::runtime_error(std::string("Invalid Iceberg file array value: ") + name);
    }
    values.push_back(static_cast<T>(item.asInt()));
  }
  return values;
}

std::optional<int32_t> optionalSortOrderId(const folly::dynamic& file) {
  if (!file.count("sort_order_id") || file["sort_order_id"].isNull()) {
    return std::nullopt;
  }
  const auto value = requiredInt(file, "sort_order_id");
  if (value < 0) throw std::runtime_error("Invalid Iceberg sort order ID");
  return value;
}

struct ParentManifestIdentity {
  int64_t addedSnapshotId = 0;
  int64_t sequenceNumber = 0;
  std::optional<int64_t> firstRowId;
};

ParentManifestIdentity verifyParentMembership(AvroContainerReader& list,
    const std::string& childUri, uint64_t childLength,
    uint64_t snapshotId, uint64_t sequenceNumber, int32_t formatVersion,
    int32_t specId, int32_t content, bool requireEntryMetadata) {
  if (snapshotId == 0 || headerLong(list, "snapshot-id") !=
          static_cast<int64_t>(snapshotId) ||
      headerLong(list, "sequence-number") != static_cast<int64_t>(sequenceNumber) ||
      headerLong(list, "format-version") != formatVersion) {
    throw std::runtime_error("Pinned Iceberg manifest-list header differs");
  }
  int matches = 0;
  ParentManifestIdentity identity;
  while (auto record = list.nextRecord()) {
    if (!record->isObject()) {
      throw std::runtime_error("Invalid Iceberg manifest-list record");
    }
    if (requiredText(*record, "manifest_path") != childUri) continue;
    if (requiredLong(*record, "manifest_length") !=
            static_cast<int64_t>(childLength) ||
        requiredInt(*record, "partition_spec_id") != specId ||
        requiredInt(*record, "content") != content) {
      throw std::runtime_error("Pinned Iceberg child differs from manifest list");
    }
    if (requireEntryMetadata) {
      identity.addedSnapshotId = requiredLong(*record, "added_snapshot_id");
      identity.sequenceNumber = requiredLong(*record, "sequence_number");
      if (identity.addedSnapshotId <= 0 || identity.sequenceNumber < 0 ||
          identity.sequenceNumber > static_cast<int64_t>(sequenceNumber)) {
        throw std::runtime_error("Invalid Iceberg manifest entry inheritance");
      }
      if (formatVersion == 3 && record->count("first_row_id") &&
          !(*record)["first_row_id"].isNull()) {
        const auto first = requiredLong(*record, "first_row_id");
        if (first < 0) throw std::runtime_error("Negative Iceberg manifest first row ID");
        identity.firstRowId = first;
      }
    }
    ++matches;
  }
  if (matches != 1) {
    throw std::runtime_error("Pinned Iceberg child is missing or duplicated in manifest list");
  }
  return identity;
}

struct FileRow {
  int32_t content;
  std::string path;
  std::string format;
  int32_t specId;
  int64_t recordCount;
  int64_t fileSize;
  std::optional<std::vector<int64_t>> splitOffsets;
  std::optional<std::vector<int32_t>> equalityIds;
  std::optional<int32_t> sortOrderId;
  int64_t snapshotId = 0;
  int64_t sequenceNumber = 0;
  int64_t fileSequenceNumber = 0;
  int32_t status = 0;
  std::optional<int64_t> firstRowId;
  folly::dynamic dataFile{nullptr};
};

template <typename T>
facebook::velox::VectorPtr arrayColumn(const std::vector<FileRow>& rows,
    const facebook::velox::TypePtr& type,
    std::optional<std::vector<T>> FileRow::* member,
    facebook::velox::memory::MemoryPool* pool) {
  using namespace facebook::velox;
  auto offsets = AlignedBuffer::allocate<vector_size_t>(rows.size(), pool);
  auto sizes = AlignedBuffer::allocate<vector_size_t>(rows.size(), pool);
  auto nulls = AlignedBuffer::allocate<bool>(rows.size(), pool, bits::kNotNull);
  auto* rawOffsets = offsets->asMutable<vector_size_t>();
  auto* rawSizes = sizes->asMutable<vector_size_t>();
  auto* rawNulls = nulls->asMutable<uint64_t>();
  std::vector<T> flat;
  for (size_t row = 0; row < rows.size(); ++row) {
    rawOffsets[row] = flat.size();
    const auto& values = rows[row].*member;
    if (!values) {
      bits::setNull(rawNulls, row, true);
      rawSizes[row] = 0;
      continue;
    }
    if (values->size() > kMaxBatchArrayElements - flat.size()) {
      throw std::runtime_error("Iceberg file arrays exceed batch element limit");
    }
    rawSizes[row] = values->size();
    flat.insert(flat.end(), values->begin(), values->end());
  }
  auto elements = BaseVector::create(type->asArray().elementType(), flat.size(), pool);
  auto* typed = elements->template asFlatVector<T>();
  for (size_t index = 0; index < flat.size(); ++index) {
    typed->set(index, flat[index]);
  }
  return std::make_shared<ArrayVector>(pool, type, nulls, rows.size(),
      offsets, sizes, elements);
}

facebook::velox::VectorPtr mapColumn(const std::vector<FileRow>& rows,
    const facebook::velox::TypePtr& type, const MetricMapField& field,
    facebook::velox::memory::MemoryPool* pool) {
  using namespace facebook::velox;
  auto offsets = AlignedBuffer::allocate<vector_size_t>(rows.size(), pool);
  auto sizes = AlignedBuffer::allocate<vector_size_t>(rows.size(), pool);
  auto nulls = AlignedBuffer::allocate<bool>(rows.size(), pool, bits::kNotNull);
  vector_size_t count = 0;
  for (size_t row = 0; row < rows.size(); ++row) {
    offsets->asMutable<vector_size_t>()[row] = count;
    const auto* map = rows[row].dataFile.get_ptr(field.name);
    if (!map || map->isNull()) {
      bits::setNull(nulls->asMutable<uint64_t>(), row, true);
      sizes->asMutable<vector_size_t>()[row] = 0;
      continue;
    }
    if (!map->isArray() || map->size() > kMaxBatchArrayElements - count) {
      throw std::runtime_error(std::string("Invalid Iceberg metric map size: ") + field.name);
    }
    sizes->asMutable<vector_size_t>()[row] = map->size();
    count += map->size();
  }
  auto keys = BaseVector::create(type->asMap().keyType(), count, pool);
  auto values = BaseVector::create(type->asMap().valueType(), count, pool);
  vector_size_t index = 0;
  for (const auto& row : rows) {
    const auto* map = row.dataFile.get_ptr(field.name);
    if (!map || map->isNull()) continue;
    std::unordered_set<int32_t> seen;
    for (const auto& entry : *map) {
      const int32_t key = requiredInt(entry, "key");
      if (key <= 0 || !seen.insert(key).second) {
        throw std::runtime_error(std::string("Invalid Iceberg metric map key: ") + field.name);
      }
      keys->asFlatVector<int32_t>()->set(index, key);
      if (field.binary) {
        const auto* value = entry.get_ptr("value");
        if (!value || !value->isString()) throw std::runtime_error("Invalid Iceberg binary bound");
        values->asFlatVector<StringView>()->set(index, StringView(value->getString().data(), value->getString().size()));
      } else {
        const int64_t value = requiredLong(entry, "value");
        if (value < 0) throw std::runtime_error("Negative Iceberg file metric");
        values->asFlatVector<int64_t>()->set(index, value);
      }
      ++index;
    }
  }
  return std::make_shared<MapVector>(pool, type, nulls, rows.size(), offsets, sizes, keys, values);
}

size_t metricIndex(std::string_view name) {
  for (size_t index = 0; index < std::size(kMetricMaps); ++index) {
    if (name == kMetricMaps[index].readableName) return index;
  }
  throw std::runtime_error("Invalid Iceberg readable metric: " + std::string(name));
}

using MetricFieldIndex = std::unordered_map<std::string_view, const split::IcebergMetricField*>;

MetricFieldIndex indexMetricFields(const std::vector<split::IcebergMetricField>& fields) {
  MetricFieldIndex result;
  for (const auto& field : fields) result.emplace(field.name, &field);
  return result;
}

bool geospatialMetric(const split::IcebergMetricField& field) {
  return field.type.starts_with("geometry") || field.type.starts_with("geography");
}

// A scan may carry the full declared row into an outer physical-column projection.
// Materializing this unsupported SDK struct must fail even when its file has no bounds.
class UnsupportedGeospatialMetrics final : public facebook::velox::VectorLoader {
  void loadInternal(facebook::velox::RowSet, facebook::velox::ValueHook*,
      facebook::velox::vector_size_t, facebook::velox::VectorPtr*) override {
    throw std::runtime_error("Iceberg readable_metrics cannot project GeospatialBound");
  }
};

void validateReadableMetrics(const facebook::velox::TypePtr& type,
    const std::vector<split::IcebergMetricField>& fields, const folly::dynamic& writerSchema) {
  using namespace facebook::velox;
  if (!type->isRow()) throw std::runtime_error("Invalid Iceberg readable_metrics declaration");
  const auto& output = type->asRow();
  const auto definitions = indexMetricFields(fields);
  std::unordered_set<std::string> names;
  std::array<bool, std::size(kMetricMaps)> checked{};
  for (size_t col = 0; col < output.size(); ++col) {
    const auto definition = definitions.find(output.nameOf(col));
    if (definition == definitions.end() || !names.insert(output.nameOf(col)).second ||
        !output.childAt(col)->isRow()) {
      throw std::runtime_error("Unbound Iceberg readable_metrics source column: " + output.nameOf(col));
    }
    const auto& metrics = output.childAt(col)->asRow();
    std::unordered_set<size_t> seen;
    for (size_t index = 0; index < metrics.size(); ++index) {
      const auto pos = metricIndex(metrics.nameOf(index));
      if (!seen.insert(pos).second) throw std::runtime_error("Duplicate Iceberg readable metric");
      if (!checked[pos]) {
        validateMetricMapSchema(writerSchema, kMetricMaps[pos]);
        checked[pos] = true;
      }
      if (kMetricMaps[pos].binary) {
        if (!geospatialMetric(*definition->second)) {
          validateIcebergMetricType(definition->second->type, metrics.childAt(index));
        }
      } else if (!metrics.childAt(index)->equivalent(*BIGINT())) {
        throw std::runtime_error("Invalid Iceberg readable metric count type");
      }
    }
  }
}

facebook::velox::VectorPtr readableMetrics(const std::vector<FileRow>& rows,
    const facebook::velox::RowTypePtr& type, const std::vector<split::IcebergMetricField>& fields,
    facebook::velox::memory::MemoryPool* pool) {
  using namespace facebook::velox;
  if (std::any_of(fields.begin(), fields.end(), geospatialMetric)) {
    return std::make_shared<LazyVector>(pool, type, rows.size(), std::make_unique<UnsupportedGeospatialMetrics>());
  }
  const auto definitions = indexMetricFields(fields);
  struct Destination {
    const split::IcebergMetricField* field;
    VectorPtr output;
  };
  std::array<std::unordered_map<int32_t, Destination>, std::size(kMetricMaps)> targets;
  std::vector<VectorPtr> columns;
  for (size_t col = 0; col < type->size(); ++col) {
    const auto* field = definitions.at(type->nameOf(col));
    const auto& metrics = type->childAt(col)->asRow();
    std::vector<VectorPtr> metricColumns;
    for (size_t index = 0; index < metrics.size(); ++index) {
      auto output = BaseVector::create(metrics.childAt(index), rows.size(), pool);
      output->setNulls(AlignedBuffer::allocate<bool>(rows.size(), pool, bits::kNull));
      targets[metricIndex(metrics.nameOf(index))].emplace(field->id, Destination{field, output});
      metricColumns.push_back(std::move(output));
    }
    columns.push_back(std::make_shared<RowVector>(pool, type->childAt(col), nullptr,
        rows.size(), std::move(metricColumns)));
  }
  for (size_t pos = 0; pos < targets.size(); ++pos) {
    if (targets[pos].empty()) continue;
    const auto& metric = kMetricMaps[pos];
    auto map = mapColumn(rows, metric.binary ? MAP(INTEGER(), VARBINARY()) : MAP(INTEGER(), BIGINT()), metric, pool);
    const auto* values = map->as<MapVector>();
    const auto* keys = values->mapKeys()->asFlatVector<int32_t>();
    for (vector_size_t row = 0; row < values->size(); ++row) {
      for (auto at = values->offsetAt(row); at < values->offsetAt(row) + values->sizeAt(row); ++at) {
        const auto found = targets[pos].find(keys->valueAt(at));
        if (found == targets[pos].end()) continue;
        const auto& target = found->second;
        if (metric.binary) {
          const auto bytes = values->mapValues()->asFlatVector<StringView>()->valueAt(at);
          setIcebergMetricBound(target.field->type, {bytes.data(), bytes.size()}, target.output, row);
        } else {
          target.output->asFlatVector<int64_t>()->set(row,
              values->mapValues()->asFlatVector<int64_t>()->valueAt(at));
        }
      }
    }
  }
  return std::make_shared<RowVector>(pool, type, nullptr, rows.size(), std::move(columns));
}

FileRow decodeLiveEntry(const folly::dynamic& entry,
    int32_t specId, int32_t manifestContent) {
  if (!entry.isObject() || !entry.count("data_file") ||
      !entry["data_file"].isObject()) {
    throw std::runtime_error("Invalid Iceberg manifest entry");
  }
  const auto& file = entry["data_file"];
  const auto content = requiredInt(file, "content");
  if ((manifestContent == 0 && content != 0) ||
      (manifestContent == 1 && content != 1 && content != 2)) {
    throw std::runtime_error("Iceberg file content disagrees with manifest kind");
  }
  if (file.count("spec_id") && !file["spec_id"].isNull() &&
      requiredInt(file, "spec_id") != specId) {
    throw std::runtime_error("Iceberg file spec differs from manifest spec");
  }
  const auto recordCount = requiredLong(file, "record_count");
  const auto fileSize = requiredLong(file, "file_size_in_bytes");
  if (recordCount < 0 || fileSize < 0) {
    throw std::runtime_error("Negative Iceberg file count or size");
  }
  auto splitOffsets = optionalIntegerArray<int64_t>(file, "split_offsets");
  if (splitOffsets && !std::is_sorted(splitOffsets->begin(), splitOffsets->end())) {
    throw std::runtime_error("Iceberg split offsets are not sorted");
  }
  auto equalityIds = optionalIntegerArray<int32_t>(file, "equality_ids");
  if ((content == 2 && (!equalityIds || equalityIds->empty())) ||
      (content != 2 && equalityIds)) {
    throw std::runtime_error("Iceberg equality IDs disagree with file content");
  }
  FileRow result{content, requiredText(file, "file_path"),
      requiredText(file, "file_format"), specId, recordCount, fileSize,
      std::move(splitOffsets),
      std::move(equalityIds), optionalSortOrderId(file),
      0, 0, 0, 0, std::nullopt};
  return result;
}

facebook::velox::RowVectorPtr projectFileRows(const std::vector<FileRow>& rows,
    const facebook::velox::RowTypePtr& outputType,
    facebook::velox::memory::MemoryPool* pool,
    const IcebergPartitionProjection* partitionProjection,
    const std::vector<split::IcebergMetricField>& fields) {
  std::vector<facebook::velox::VectorPtr> columns;
  columns.reserve(outputType->size());
  for (size_t column = 0; column < outputType->size(); ++column) {
    const auto& name = outputType->nameOf(column);
    const auto type = outputType->childAt(column);
    if (name == "readable_metrics") {
      columns.push_back(readableMetrics(rows,
          std::dynamic_pointer_cast<const facebook::velox::RowType>(type), fields, pool));
      continue;
    }
    if (name == "partition") {
      std::vector<const folly::dynamic*> partitions;
      partitions.reserve(rows.size());
      const folly::dynamic absent(nullptr);
      for (const auto& row : rows) {
        const auto* partition = row.dataFile.get_ptr("partition");
        partitions.push_back(partition ? partition : &absent);
      }
      columns.push_back(partitionProjection->project(partitions, pool));
      continue;
    }
    if (name == "split_offsets") {
      columns.push_back(arrayColumn(rows, type, &FileRow::splitOffsets, pool));
      continue;
    }
    if (const auto* metric = metricMapField(name)) {
      columns.push_back(mapColumn(rows, type, *metric, pool));
      continue;
    }
    if (name == "equality_ids") {
      columns.push_back(arrayColumn(rows, type, &FileRow::equalityIds, pool));
      continue;
    }
    auto vector = facebook::velox::BaseVector::create(
        type, rows.size(), pool);
    for (size_t row = 0; row < rows.size(); ++row) {
      const auto& file = rows[row];
      if (name == "key_metadata" || name == "referenced_data_file") {
        const auto* value = file.dataFile.get_ptr(name);
        if (!value || value->isNull()) {
          vector->setNull(row, true);
        } else {
          if (!value->isString()) throw std::runtime_error("Invalid Iceberg file field: " + name);
          vector->asFlatVector<facebook::velox::StringView>()->set(
              row, facebook::velox::StringView(value->getString().data(), value->getString().size()));
        }
      } else if (name == "content_offset" || name == "content_size_in_bytes") {
        const auto* value = file.dataFile.get_ptr(name);
        if (!value || value->isNull()) {
          vector->setNull(row, true);
        } else {
          if (!value->isInt() || value->asInt() < 0) {
            throw std::runtime_error("Invalid Iceberg delete vector extent: " + name);
          }
          vector->asFlatVector<int64_t>()->set(row, value->asInt());
        }
      } else if (name == "first_row_id") {
        if (file.firstRowId) vector->asFlatVector<int64_t>()->set(row, *file.firstRowId);
        else vector->setNull(row, true);
      } else if (name == "sort_order_id") {
        if (file.sortOrderId) {
          vector->asFlatVector<int32_t>()->set(row, *file.sortOrderId);
        } else {
          vector->setNull(row, true);
        }
      } else if (name == "content" || name == "spec_id") {
        vector->asFlatVector<int32_t>()->set(row,
            name == "content" ? file.content : file.specId);
      } else if (name == "file_path" || name == "file_format") {
        vector->asFlatVector<facebook::velox::StringView>()->set(row,
            facebook::velox::StringView(
                name == "file_path" ? file.path : file.format));
      } else {
        vector->asFlatVector<int64_t>()->set(row,
            name == "record_count" ? file.recordCount : file.fileSize);
      }
    }
    columns.push_back(std::move(vector));
  }
  return std::make_shared<facebook::velox::RowVector>(
      pool, outputType, nullptr, rows.size(), std::move(columns));
}

void validateFileOutput(const facebook::velox::RowTypePtr& outputType,
    const folly::dynamic& writerSchema,
    const std::vector<split::IcebergMetricField>* fields) {
  using facebook::velox::TypeKind;
  std::unordered_set<std::string> names;
  for (size_t index = 0; index < outputType->size(); ++index) {
    const auto& name = outputType->nameOf(index);
    if (name == "readable_metrics" && fields && names.insert(name).second) {
      validateReadableMetrics(outputType->childAt(index), *fields, writerSchema);
      continue;
    }
    const auto* metric = metricMapField(name);
    const auto expected = name == "partition" ? TypeKind::ROW
        : metric ? TypeKind::MAP
        : name == "split_offsets" || name == "equality_ids"
        ? TypeKind::ARRAY : name == "content" || name == "spec_id" ||
            name == "sort_order_id"
        ? TypeKind::INTEGER
        : name == "key_metadata" ? TypeKind::VARBINARY
        : name == "file_path" || name == "file_format" || name == "referenced_data_file"
            ? TypeKind::VARCHAR : TypeKind::BIGINT;
    if ((name != "content" && name != "file_path" &&
            name != "file_format" && name != "spec_id" &&
            name != "record_count" && name != "file_size_in_bytes" &&
            !metric && name != "split_offsets" && name != "equality_ids" &&
            name != "sort_order_id" && name != "partition" && name != "first_row_id" &&
            name != "key_metadata" && name != "referenced_data_file" &&
            name != "content_offset" && name != "content_size_in_bytes") ||
        !names.insert(name).second || outputType->childAt(index)->kind() != expected) {
      throw std::runtime_error("Unsupported Iceberg $files output column: " + name);
    }
    if (expected == TypeKind::ARRAY && outputType->childAt(index)->asArray()
            .elementType()->kind() != (name == "split_offsets"
                ? TypeKind::BIGINT : TypeKind::INTEGER)) {
      throw std::runtime_error("Unsupported Iceberg $files array element type: " + name);
    }
    if (metric) {
      const auto& map = outputType->childAt(index)->asMap();
      if (map.keyType()->kind() != TypeKind::INTEGER ||
          map.valueType()->kind() != (metric->binary ? TypeKind::VARBINARY : TypeKind::BIGINT)) {
        throw std::runtime_error("Unsupported Iceberg $files map key/value type: " + name);
      }
      validateMetricMapSchema(writerSchema, *metric);
    }
  }
}

}  // namespace

IcebergManifestEntryReader::IcebergManifestEntryReader(const IcebergManifestEntryReadUnit& unit,
    facebook::velox::RowTypePtr outputType, facebook::velox::memory::MemoryPool* pool,
    const MetadataReadContext& reads)
    : spec_id_(unit.specId), manifest_content_(unit.manifestContent),
      format_version_(unit.formatVersion), entries_(unit.entries),
      snapshot_sequence_number_(static_cast<int64_t>(unit.sequenceNumber)),
      metric_fields_(unit.metricFields), output_type_(std::move(outputType)), pool_(pool) {
  const auto& childUri = unit.child.uri;
  const auto& listUri = unit.list.uri;
  const auto childLength = unit.child.length;
  const auto listLength = unit.list.length;
  const auto& childSha256 = unit.child.sha256;
  const auto& listSha256 = unit.list.sha256;
  const auto snapshotId = unit.snapshotId;
  const auto sequenceNumber = unit.sequenceNumber;
  const auto formatVersion = unit.formatVersion;
  const auto specId = unit.specId;
  const auto manifestContent = unit.manifestContent;
  const auto& partitionSpecs = unit.partitionSpecs;
  if (!output_type_ || !pool_ || childUri.empty() || listUri.empty() ||
      childUri == listUri || childLength == 0 || listLength == 0 ||
      childSha256.size() != 32 || listSha256.size() != 32 ||
      (formatVersion != 2 && formatVersion != 3) || specId < 0 ||
      (manifestContent != 0 && manifestContent != 1)) {
    throw std::invalid_argument("Invalid Iceberg files reader selection");
  }
  auto list = openPinned(unit.list, reads);
  const auto parent = verifyParentMembership(*list, childUri, childLength,
      snapshotId, sequenceNumber, formatVersion, specId, manifestContent,
      entries_ || (formatVersion == 3 && output_type_->containsChild("first_row_id")));
  inherited_snapshot_id_ = parent.addedSnapshotId;
  inherited_sequence_number_ = parent.sequenceNumber;
  inherited_first_row_id_ = parent.firstRowId;
  child_ = openPinned(unit.child, reads);
  if (headerLong(*child_, "format-version") != formatVersion ||
      headerLong(*child_, "partition-spec-id") != specId ||
      child_->metadataValue("content") !=
          (manifestContent == 0 ? "data" : "deletes")) {
    throw std::runtime_error("Pinned Iceberg child manifest header differs");
  }
  validateOutputSchema();
  auto fileOutput = entries_
      ? (output_type_->containsChild("data_file")
          ? std::dynamic_pointer_cast<const facebook::velox::RowType>(output_type_->findChild("data_file"))
          : nullptr)
      : output_type_;
  if (fileOutput && fileOutput->containsChild("partition")) {
    const auto& fileSchema = nonNullAvroSchema(avroField(child_->writerSchema(), "data_file", 2));
    const auto& partitionSchema = nonNullAvroSchema(avroField(fileSchema, "partition", 102));
    partition_projection_ = std::make_unique<IcebergPartitionProjection>(
        partitionSchema, specId, partitionSpecs,
        std::dynamic_pointer_cast<const facebook::velox::RowType>(fileOutput->findChild("partition")));
  }
}

IcebergManifestEntryReader::~IcebergManifestEntryReader() = default;

void IcebergManifestEntryReader::validateOutputSchema() const {
  if (!entries_) {
    validateFileOutput(output_type_, child_->writerSchema(), &metric_fields_);
    return;
  }
  using facebook::velox::TypeKind;
  std::unordered_set<std::string> names;
  for (size_t index = 0; index < output_type_->size(); ++index) {
    const auto& name = output_type_->nameOf(index);
    const auto& type = output_type_->childAt(index);
    if (!names.insert(name).second) throw std::runtime_error("Duplicate Iceberg entry output");
    if (name == "data_file" && type->kind() == TypeKind::ROW) {
      validateFileOutput(std::dynamic_pointer_cast<const facebook::velox::RowType>(type),
          child_->writerSchema(), nullptr);
    } else if (name == "readable_metrics") {
      validateReadableMetrics(type, metric_fields_, child_->writerSchema());
    } else if ((name == "status" && type->kind() == TypeKind::INTEGER) ||
        ((name == "snapshot_id" || name == "sequence_number" || name == "file_sequence_number") &&
         type->kind() == TypeKind::BIGINT)) {
      continue;
    } else {
      throw std::runtime_error("Unsupported Iceberg $entries output column: " + name);
    }
  }
}

facebook::velox::RowVectorPtr IcebergManifestEntryReader::next(uint64_t maxRows) {
  if (maxRows == 0) throw std::invalid_argument("Metadata scan batch size must be positive");
  std::vector<FileRow> rows;
  rows.reserve(std::min(maxRows, kMaxBatchRows));
  while (rows.size() < maxRows && rows.size() < kMaxBatchRows) {
    auto record = child_->nextRecord();
    if (!record) break;
    const auto status = requiredInt(*record, "status");
    if (status < 0 || status > 2) {
      throw std::runtime_error("Invalid Iceberg manifest entry status");
    }
    if (status != 2 || entries_) {
      auto file = decodeLiveEntry(*record, spec_id_, manifest_content_);
      if (entries_) {
        file.status = status;
        if (!record->count("snapshot_id") || !record->count("sequence_number") ||
            !record->count("file_sequence_number")) {
          throw std::runtime_error("Iceberg manifest entry lineage fields are missing");
        }
        const auto& snapshot = (*record)["snapshot_id"];
        const auto& sequence = (*record)["sequence_number"];
        const auto& fileSequence = (*record)["file_sequence_number"];
        if ((!snapshot.isNull() && !snapshot.isInt()) ||
            (!sequence.isNull() && !sequence.isInt()) ||
            (!fileSequence.isNull() && !fileSequence.isInt()) ||
            (snapshot.isNull() && status != 1) ||
            (sequence.isNull() && status != 1) ||
            (fileSequence.isNull() && status != 1)) {
          throw std::runtime_error("Invalid Iceberg manifest entry lineage");
        }
        file.snapshotId = snapshot.isNull()
            ? inherited_snapshot_id_ : snapshot.asInt();
        file.sequenceNumber = sequence.isNull()
            ? inherited_sequence_number_ : sequence.asInt();
        file.fileSequenceNumber = fileSequence.isNull()
            ? inherited_sequence_number_ : fileSequence.asInt();
        if (file.snapshotId <= 0 || file.sequenceNumber < 0 ||
            file.fileSequenceNumber < 0 ||
            file.sequenceNumber > snapshot_sequence_number_ ||
            file.fileSequenceNumber > snapshot_sequence_number_) {
          throw std::runtime_error("Invalid Iceberg manifest entry lineage value");
        }
      }
      if (format_version_ == 3 && inherited_first_row_id_) {
        const auto& dataFile = (*record)["data_file"];
        if (dataFile.count("first_row_id") && !dataFile["first_row_id"].isNull()) {
          const auto first = requiredLong(dataFile, "first_row_id");
          if (first < 0 || file.content != 0) {
            throw std::runtime_error("Invalid Iceberg data file first row ID");
          }
          file.firstRowId = first;
        } else if (file.content == 0 && status != 2) {
          const auto remaining = std::numeric_limits<int64_t>::max() - *inherited_first_row_id_;
          if (inherited_row_offset_ > remaining || file.recordCount > remaining - inherited_row_offset_) {
            throw std::runtime_error("Iceberg inherited first row ID overflow");
          }
          file.firstRowId = *inherited_first_row_id_ + inherited_row_offset_;
          inherited_row_offset_ += file.recordCount;
        }
      }
      file.dataFile = std::move((*record)["data_file"]);
      rows.push_back(std::move(file));
    }
  }
  if (rows.empty()) return nullptr;
  if (!entries_) return projectFileRows(rows, output_type_, pool_, partition_projection_.get(), metric_fields_);
  std::vector<facebook::velox::VectorPtr> columns;
  for (size_t index = 0; index < output_type_->size(); ++index) {
    const auto& name = output_type_->nameOf(index);
    const auto& type = output_type_->childAt(index);
    if (name == "readable_metrics") {
      columns.push_back(readableMetrics(rows,
          std::dynamic_pointer_cast<const facebook::velox::RowType>(type), metric_fields_, pool_));
      continue;
    }
    if (name == "data_file") {
      columns.push_back(projectFileRows(rows,
          std::dynamic_pointer_cast<const facebook::velox::RowType>(type),
          pool_, partition_projection_.get(), metric_fields_));
      continue;
    }
    auto vector = facebook::velox::BaseVector::create(type, rows.size(), pool_);
    for (size_t row = 0; row < rows.size(); ++row) {
      const auto& file = rows[row];
      if (name == "status") vector->asFlatVector<int32_t>()->set(row, file.status);
      else vector->asFlatVector<int64_t>()->set(row,
          name == "snapshot_id" ? file.snapshotId
          : name == "file_sequence_number" ? file.fileSequenceNumber : file.sequenceNumber);
    }
    columns.push_back(std::move(vector));
  }
  return std::make_shared<facebook::velox::RowVector>(
      pool_, output_type_, nullptr, rows.size(), std::move(columns));
}

}  // namespace pangrova::velox
