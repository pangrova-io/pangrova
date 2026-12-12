#include "engine/columnar/OwnedArrowImport.h"

#include <arrow/c/bridge.h>
#include <arrow/device.h>
#include <arrow/util/byte_size.h>

namespace pangrova::columnar {

arrow::Result<std::shared_ptr<arrow::RecordBatch>> copyImportedArrowBatch(
    ArrowCData& data, arrow::MemoryPool* pool, int64_t maxBytes) {
  if (!pool || maxBytes <= 0 || !data.array.release || !data.schema.release) {
    return arrow::Status::Invalid("Missing original C Data batch or Native allocation owner");
  }
  ARROW_ASSIGN_OR_RAISE(auto foreign, arrow::ImportRecordBatch(&data.array, &data.schema));
  ARROW_RETURN_NOT_OK(foreign->ValidateFull());
  const auto bytes = arrow::util::TotalBufferSize(*foreign);
  if (bytes < 0 || bytes > maxBytes) {
    return arrow::Status::Invalid("Foreign Arrow batch exceeds its original Native input allowance");
  }
  return foreign->CopyTo(arrow::CPUDevice::memory_manager(pool));
}

}  // namespace pangrova::columnar
