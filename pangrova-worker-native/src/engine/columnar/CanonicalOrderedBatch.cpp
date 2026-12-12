#include "engine/columnar/CanonicalOrderedBatch.h"

#include <arrow/array.h>
#include <arrow/util/byte_size.h>

#include "engine/columnar/CanonicalArrowValidation.h"

namespace pangrova::columnar {

arrow::Status validateCanonicalOrderedBatch(const arrow::RecordBatch& batch,
    const arrow::Schema& schema, int32_t ordinalColumn, int64_t firstOrdinal,
    int64_t expectedRows, int64_t maxBatchRows, int64_t maxBatchBytes) {
  const auto rows = batch.num_rows();
  if (ordinalColumn < 0 || ordinalColumn >= schema.num_fields()
      || firstOrdinal < 0 || firstOrdinal > expectedRows
      || maxBatchRows <= 0 || maxBatchBytes <= 0 || rows <= 0
      || rows > maxBatchRows || rows > expectedRows - firstOrdinal) {
    return arrow::Status::Invalid("Ordered Arrow batch differs from its original row bounds");
  }
  const auto bytes = arrow::util::TotalBufferSize(batch);
  if (bytes < 0 || bytes > maxBatchBytes) {
    return arrow::Status::Invalid("Ordered Arrow batch exceeds its original byte bound");
  }
  ARROW_RETURN_NOT_OK(validateCanonicalArrowBatch(batch, schema));
  const auto ordinal = std::dynamic_pointer_cast<arrow::Int64Array>(batch.column(ordinalColumn));
  if (!ordinal || schema.field(ordinalColumn)->nullable() || ordinal->null_count() != 0) {
    return arrow::Status::Invalid("Ordered Arrow batch requires its original physical ordinal");
  }
  for (int64_t row = 0; row < rows; ++row) {
    if (ordinal->Value(row) != firstOrdinal + row) {
      return arrow::Status::Invalid("Ordered Arrow batch differs from its original physical row order");
    }
  }
  return arrow::Status::OK();
}

}  // namespace pangrova::columnar
