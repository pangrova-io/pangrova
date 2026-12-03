#include "engine/result/ResultPayloadProducer.h"
#include "engine/result/ResultBatchCursor.h"

#include <stdexcept>

#include "capabilities/capability/LogicalTypeContract.h"
#include "engine/columnar/CanonicalArrowValidation.h"
#include "engine/velox/serde/CanonicalArrowBatchBridge.h"
#include "engine/velox/serde/CanonicalArrowSchema.h"
#include "engine/velox/serde/CanonicalResultNullability.h"
#include "engine/velox/serde/CanonicalVectorNames.h"

namespace pangrova::result {
ResultPayloadProducer::ResultPayloadProducer(const substrait::NamedStruct& canonical,
    std::shared_ptr<arrow::Schema> wireSchema,
    std::vector<ResultColumnVectorDimension> vectorColumns,
    std::shared_ptr<memory::ColumnarMemoryPool> memory,
    std::shared_ptr<ResultOwnershipState> ownership, int64_t maximumFrameBytes)
    : canonical_type_(velox::admittedCanonicalResultType(canonical)),
      wire_schema_(std::move(wireSchema)), vector_columns_(std::move(vectorColumns)),
      memory_(std::move(memory)), ownership_(std::move(ownership)),
      maximum_frame_bytes_(maximumFrameBytes) {
  if (maximum_frame_bytes_ <= 0 || maximum_frame_bytes_ > columnar::kMaximumBatchStreamBytes) {
    throw std::invalid_argument("Result payload ceiling is outside the supported wire range");
  }
}

arrow::Result<ResultPayloadQueue::FrameSource> ResultPayloadProducer::source(
    const facebook::velox::RowVectorPtr& rows, std::shared_ptr<void> task) const {
  // Acquire a source owner before suspending the Driver. Validation and the
  // actual Arrow export happen only after the queue has reserved frame credit.
  auto prepare = [rows, canonicalType = canonical_type_, wireSchema = wire_schema_,
                      vectorColumns = vector_columns_, memory = memory_]()
      -> arrow::Result<std::shared_ptr<arrow::RecordBatch>> {
    const auto canonical = std::dynamic_pointer_cast<facebook::velox::RowVector>(
        velox::bindCanonicalVectorNames(rows, canonicalType));
    const auto batch = velox::bindCanonicalArrowSchema(
        velox::exportArrowRecordBatch(canonical, memory->source().get()), wireSchema);
    ARROW_RETURN_NOT_OK(columnar::validateCanonicalArrowBatch(*batch, *wireSchema));
    for (const auto& column : vectorColumns) {
      capability::validateVectorResultArray(column.logical_type, *batch->column(column.column_index));
    }
    return batch;
  };
  return ResultBatchCursor::makeSource(std::move(prepare), maximum_frame_bytes_, memory_, ownership_, std::move(task));
}

}  // namespace pangrova::result
