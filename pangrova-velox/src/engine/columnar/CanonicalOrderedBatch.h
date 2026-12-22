#pragma once

#include <arrow/record_batch.h>
#include <arrow/status.h>

#include <cstdint>

namespace pangrova::columnar {

// An exact nonempty bounded batch with a required, consecutive physical row
// ordinal. This check is independent of the execution engine or provider SDK.
arrow::Status validateCanonicalOrderedBatch(const arrow::RecordBatch& batch,
    const arrow::Schema& schema, int32_t ordinalColumn, int64_t firstOrdinal,
    int64_t expectedRows, int64_t maxBatchRows, int64_t maxBatchBytes);

}  // namespace pangrova::columnar
