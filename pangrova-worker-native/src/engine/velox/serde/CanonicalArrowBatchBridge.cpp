#include "engine/velox/serde/CanonicalArrowBatchBridge.h"

#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/util/bitmap_ops.h>

#include <utility>
#include <vector>

#include "engine/columnar/ArrowCData.h"
#include "engine/velox/serde/ArrowBatchVectorSerde.h"
#include "velox/common/base/Exceptions.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/arrow/Bridge.h"

namespace pangrova::velox {
namespace {
// Velox may retain an old cached null count after an expression clears its
// nulls. Arrow's C Data Interface requires the count to describe the exported
// validity bitmap, so derive it from that bitmap at the transport boundary.
void reconcileExportedNullCounts(ArrowArray& array) {
  VELOX_CHECK_GE(array.length, 0);
  VELOX_CHECK_GE(array.offset, 0);
  VELOX_CHECK_GT(array.n_buffers, 0);
  VELOX_CHECK_NOT_NULL(array.buffers);
  if (const auto* validity = static_cast<const uint8_t*>(array.buffers[0])) {
    array.null_count = array.length -
        arrow::internal::CountSetBits(validity, array.offset, array.length);
  } else {
    VELOX_CHECK_EQ(array.null_count, 0,
        "Exported Arrow array has nulls but no validity bitmap");
  }
  VELOX_CHECK_GE(array.n_children, 0);
  for (int64_t i = 0; i < array.n_children; ++i) {
    VELOX_CHECK_NOT_NULL(array.children);
    VELOX_CHECK_NOT_NULL(array.children[i]);
    reconcileExportedNullCounts(*array.children[i]);
  }
  if (array.dictionary) reconcileExportedNullCounts(*array.dictionary);
}

// Velox's scalar Arrow flattener requires a flat innermost vector. A null-extended
// outer join can produce a dictionary over a scalar constant instead. Materialize
// only these unsupported scalar encodings; retain the buffers and selection of
// unchanged columns and complex wrappers. Never mutate the task's input batch.
facebook::velox::VectorPtr normalizeScalarArrowEncodings(
    const facebook::velox::VectorPtr& vector,
    facebook::velox::memory::MemoryPool* pool) {
  using namespace facebook::velox;
  VELOX_CHECK_NOT_NULL(vector, "Arrow export contains an absent vector");
  if (vector->isLazy()) {
    return normalizeScalarArrowEncodings(BaseVector::loadedVectorShared(vector), pool);
  }
  const bool dictionary = vector->encoding() == VectorEncoding::Simple::DICTIONARY;
  const bool constant = vector->isConstantEncoding();
  if (vector->isScalar()) {
    if ((dictionary || constant) && vector->valueVector() &&
        !vector->wrappedVector()->isFlatEncoding()) {
      return BaseVector::copy(*vector, pool);
    }
    return vector;
  }
  if (dictionary || constant) {
    if (constant && (vector->size() == 0 || vector->isNullAt(0))) return vector;
    const auto values = vector->valueVector();
    if (!values) return vector;
    auto normalized = normalizeScalarArrowEncodings(values, pool);
    if (normalized == values) return vector;
    if (dictionary) {
      return BaseVector::wrapInDictionary(vector->nulls(), vector->wrapInfo(),
          vector->size(), std::move(normalized));
    }
    return BaseVector::wrapInConstant(vector->size(),
        vector->wrapInfo()->as<vector_size_t>()[0], std::move(normalized));
  }
  if (vector->encoding() == VectorEncoding::Simple::ROW) {
    const auto* row = vector->asUnchecked<RowVector>();
    std::vector<VectorPtr> children;
    for (uint32_t i = 0; i < row->childrenSize(); ++i) {
      const auto& child = row->childAt(i);
      auto normalized = normalizeScalarArrowEncodings(child, pool);
      if (normalized == child) continue;
      if (children.empty()) children = row->children();
      children[i] = std::move(normalized);
    }
    if (children.empty()) return vector;
    return std::make_shared<RowVector>(vector->pool(), vector->type(),
        vector->nulls(), vector->size(), std::move(children));
  }
  if (vector->encoding() == VectorEncoding::Simple::ARRAY) {
    const auto* array = vector->asUnchecked<ArrayVector>();
    auto elements = normalizeScalarArrowEncodings(array->elements(), pool);
    if (elements == array->elements()) return vector;
    return std::make_shared<ArrayVector>(vector->pool(), vector->type(),
        vector->nulls(), vector->size(), array->offsets(), array->sizes(), std::move(elements));
  }
  if (vector->encoding() == VectorEncoding::Simple::MAP) {
    const auto* map = vector->asUnchecked<MapVector>();
    auto keys = normalizeScalarArrowEncodings(map->mapKeys(), pool);
    auto values = normalizeScalarArrowEncodings(map->mapValues(), pool);
    if (keys == map->mapKeys() && values == map->mapValues()) return vector;
    return std::make_shared<MapVector>(vector->pool(), vector->type(),
        vector->nulls(), vector->size(), map->offsets(), map->sizes(),
        std::move(keys), std::move(values));
  }
  return vector;
}

// Validates that all column types in the RowVector are representable in Arrow
// IPC format. Throws ArrowBatchUnsupportedTypeException for opaque types.
void validateExportType(const facebook::velox::TypePtr& type) {
  if (type->kind() == facebook::velox::TypeKind::OPAQUE) {
    throw ArrowBatchUnsupportedTypeException(type->toString());
  }
  for (uint32_t i = 0; i < type->size(); ++i) validateExportType(type->childAt(i));
}
}  // namespace

void validateArrowExportTypes(const facebook::velox::RowVectorPtr& vector) {
  validateExportType(vector->type());
}

void exportCanonicalArrowCData(const facebook::velox::VectorPtr& normalized,
    facebook::velox::memory::MemoryPool* pool, columnar::ArrowCData& data) {
  ArrowOptions arrow_opts;
  // Transport schema is fixed by the logical types, not per-batch encodings.
  arrow_opts.flattenDictionary = true;
  arrow_opts.flattenConstant = true;
  facebook::velox::exportToArrow(normalized, data.array, pool, arrow_opts);
  facebook::velox::exportToArrow(normalized, data.schema, arrow_opts);
  reconcileExportedNullCounts(data.array);
}

// Exports a Velox RowVector to an Arrow RecordBatch via Arrow C Data Interface.
// Physical encodings are normalized so every batch has one logical wire schema.
std::shared_ptr<arrow::RecordBatch> exportArrowRecordBatch(
    const facebook::velox::RowVectorPtr& vector,
    facebook::velox::memory::MemoryPool* pool) {
  columnar::ArrowCData data;
  exportCanonicalArrowCData(normalizeScalarArrowEncodings(vector, pool), pool, data);

  auto result = arrow::ImportRecordBatch(&data.array, &data.schema);
  VELOX_CHECK(
      result.ok(),
      "Failed to export RowVector to RecordBatch: {}",
      result.status().ToString());
  return *result;
}

facebook::velox::RowVectorPtr importArrowRecordBatch(
    const arrow::RecordBatch& batch, facebook::velox::memory::MemoryPool* pool) {
  columnar::ArrowCData data;
  const auto exported = arrow::ExportRecordBatch(batch, &data.array, &data.schema);
  VELOX_CHECK(exported.ok(), "Arrow batch export failed: {}", exported.ToString());
  auto vector = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::importFromArrowAsOwner(data.schema, data.array, pool));
  VELOX_CHECK_NOT_NULL(vector);
  return vector;
}

}  // namespace pangrova::velox
