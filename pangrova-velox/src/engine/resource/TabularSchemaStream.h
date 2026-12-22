#pragma once

#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>

#include "engine/columnar/ResultSchemaOrdinals.h"
#include "engine/resource/BoundedTabularOutputStream.h"

namespace pangrova::resource {

// The small artifact work report has its own independent total-size bound.
constexpr uint64_t kMaximumTabularSchemaStreamBytes = 1024 * 1024;

// Publish the same field metadata as Flight in a bounded zero-batch IPC stream.
inline arrow::Result<std::shared_ptr<arrow::Buffer>> tabularSchemaStream(
    const std::shared_ptr<arrow::Schema>& schema, arrow::MemoryPool* pool) {
  if (!pool || !schema) return arrow::Status::Invalid("Tabular schema requires its schema and task pool");
  ARROW_ASSIGN_OR_RAISE(auto sink, arrow::io::BufferOutputStream::Create(1024, pool));
  BoundedTabularOutputStream bounded(sink, kMaximumTabularSchemaStreamBytes);
  auto options = arrow::ipc::IpcWriteOptions::Defaults();
  options.memory_pool = pool;
  options.use_threads = false;
  options.write_legacy_ipc_format = false;
  ARROW_ASSIGN_OR_RAISE(auto display, columnar::resultSchemaWithOrdinals(schema->fields(), schema->metadata()));
  ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeStreamWriter(&bounded, display, options));
  ARROW_RETURN_NOT_OK(writer->Close());
  return sink->Finish();
}

}  // namespace pangrova::resource
