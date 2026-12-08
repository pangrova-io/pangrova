// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputReader.h"
#include "lance/LanceBlobInputSpool.h"
#include "lance/LanceBlobInputSchema.h"
#include "engine/resource/FileContentIdentity.h"
#include "TestTempDirectory.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/c/abi.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>

#include <filesystem>
#include <iostream>
#include <stdexcept>

namespace {
using pangrova::lance::LanceBlobInputSpool;
using pangrova::lance::LanceBlobInputReader;

void require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

template <class T> T checked(arrow::Result<T> result) {
  if (!result.ok()) throw std::runtime_error(result.status().ToString());
  return std::move(result).ValueOrDie();
}
void checked(arrow::Status status) {
  if (!status.ok()) throw std::runtime_error(status.ToString());
}

std::shared_ptr<arrow::Schema> logicalSchema() {
  auto field = arrow::field("payload", arrow::struct_({
      arrow::field("data", arrow::large_binary()), arrow::field("uri", arrow::utf8())}), true,
      arrow::key_value_metadata({"ARROW:extension:name", "lance-encoding:blob-inline-size-threshold"},
          {"lance.blob.v2", "16"}));
  return arrow::schema({arrow::field("id", arrow::int64(), false), field},
      arrow::key_value_metadata({"lance.blob.managed"}, {"true"}));
}

std::shared_ptr<arrow::RecordBatch> makeBatch(
    const std::shared_ptr<arrow::Schema>& schema, int64_t first, int64_t count) {
  arrow::Int64Builder ids;
  arrow::LargeBinaryBuilder payloads;
  for (auto id = first; id < first + count; ++id) {
    checked(ids.Append(id));
    checked(payloads.Append("media-" + std::to_string(id)));
  }
  auto uri = checked(arrow::MakeArrayOfNull(arrow::utf8(), count));
  auto data = checked(arrow::StructArray::Make({checked(payloads.Finish()), uri},
      schema->field(1)->type()->fields()));
  return arrow::RecordBatch::Make(schema, count, {checked(ids.Finish()), data});
}

std::shared_ptr<arrow::RecordBatch> physicalBatch(int64_t first, int64_t count) {
  arrow::Int64Builder ids;
  arrow::BinaryBuilder payloads;
  for (auto id = first; id < first + count; ++id) {
    checked(ids.Append(id));
    checked(payloads.Append("physical-" + std::to_string(id)));
  }
  auto uri = checked(arrow::MakeArrayOfNull(arrow::utf8(), count));
  auto blob = checked(arrow::StructArray::Make({checked(payloads.Finish()), uri},
      {arrow::field("data", arrow::binary()), arrow::field("uri", arrow::utf8())}));
  return arrow::RecordBatch::Make(arrow::schema({arrow::field("id", arrow::int64()),
      arrow::field("payload", blob->type())}), count, {checked(ids.Finish()), blob});
}

pangrova::lance::LanceBlobInputSchema allocatedSchema(
    const std::shared_ptr<arrow::Schema>& schema, arrow::MemoryPool* pool) {
  auto sink = checked(arrow::io::BufferOutputStream::Create(1024, pool));
  auto writer = checked(arrow::ipc::MakeStreamWriter(sink, schema));
  checked(writer->Close());
  const auto serialized = checked(sink->Finish())->ToString();
  pangrova::resource::FileContentDigest digest;
  digest.append(serialized);
  return pangrova::lance::LanceBlobInputSchema::fromAllocation(serialized, digest.finish().sha256, pool);
}

void runPhysicalProjection() {
  auto pool = std::shared_ptr<arrow::MemoryPool>(arrow::default_memory_pool(), [](auto*) {});
  const auto frozen = allocatedSchema(logicalSchema(), pool.get());
  auto logical = frozen.schema();
  require(logical->Equals(*logicalSchema(), true) && frozen.sha256().size() == 32,
      "retained metadata-only allocation survives original wire-buffer release");
  auto all = physicalBatch(0, 100);
  auto physical = all->Slice(3, 94);
  pangrova::lance::LanceBlobInputProjection projection(physical->schema(), logical);
  auto projected = checked(projection.bind(physical, pool.get()));
  require(projected->schema()->Equals(*logical, true), "restore the complete frozen logical schema");
  auto originalBlob = std::static_pointer_cast<arrow::StructArray>(physical->column(1));
  auto logicalBlob = std::static_pointer_cast<arrow::StructArray>(projected->column(1));
  auto originalData = originalBlob->field(0);
  auto logicalData = std::static_pointer_cast<arrow::LargeBinaryArray>(logicalBlob->field(0));
  require(logicalData->GetString(0) == "physical-3" && logicalData->GetString(93) == "physical-96",
      "preserve actual child offsets in sliced struct batches");
  require(originalData->data()->buffers[2] == logicalData->data()->buffers[2] &&
      physical->column(0)->data()->buffers[1] == projected->column(0)->data()->buffers[1],
      "reuse original media and scalar value buffers");
  require(originalData->data()->buffers[1] != logicalData->data()->buffers[1],
      "widen only the Blob offsets");

  pangrova::test::TestTempDirectory directory;
  LanceBlobInputSpool spool(directory.path(), logical, pool.get(), 94, 3500, 16384, 8,
      [] { return false; }, physical->schema());
  spool.appendPhysical(physical);
  auto input = checked(LanceBlobInputReader::open(spool.finish(), logical, 94, 16384, pool,
      [] { return false; }));
  int64_t rowId = 3;
  for (;;) {
    auto batch = checked(input->Next());
    if (!batch) break;
    const auto ids = std::static_pointer_cast<arrow::Int64Array>(batch->column(0));
    const auto blob = std::static_pointer_cast<arrow::StructArray>(batch->column(1));
    const auto media = std::static_pointer_cast<arrow::LargeBinaryArray>(blob->field(0));
    for (int64_t row = 0; row < batch->num_rows(); ++row, ++rowId) {
      require(ids->Value(row) == rowId && media->GetString(row) == "physical-" + std::to_string(rowId) &&
          blob->field(1)->IsNull(row), "physical Arrow batch -> logical spool -> exact ordered replay");
    }
  }
  require(rowId == 97, "consumed all rows with a sliced physical source");
}

void run() {
  auto schema = logicalSchema();
  pangrova::test::TestTempDirectory directory;
  auto pool = std::shared_ptr<arrow::MemoryPool>(arrow::default_memory_pool(), [](auto*) {});
  auto first = makeBatch(schema, 0, 71);
  auto second = makeBatch(schema, 71, 61);
  LanceBlobInputSpool spool(directory.path(), schema, pool.get(), 132, 3500, 16384, 8, [] { return false; });
  spool.append(first);
  spool.append(second);
  const auto originals = spool.finish();
  require(originals.size() > 1, "spill bounded independently reopenable IPC streams");
  uint64_t bytes = 0;
  for (const auto& file : originals) {
    require(file.size_bytes <= 3500 && file.sha256.size() == 32 && file.row_count != 0,
        "exact local spool facts");
    bytes += file.size_bytes;
  }
  auto input = checked(LanceBlobInputReader::open(originals, schema, 132, bytes, pool,
      [] { return false; }));
  require(input->schema()->Equals(*schema, true), "preserve table and logical extension metadata");

  // The same Arrow C Stream handoff consumed by the official SDK writer.
  ArrowArrayStream exported{};
  checked(arrow::ExportRecordBatchReader(std::move(input), &exported));
  auto reconstructed = checked(arrow::ImportRecordBatchReader(&exported));
  require(reconstructed->schema()->Equals(*schema, true), "preserve original schema through C stream");
  int64_t id = 0;
  int64_t batches = 0;
  for (;;) {
    auto batch = checked(reconstructed->Next());
    if (!batch) break;
    require(batch->num_rows() > 0 && batch->num_rows() <= 64 &&
        batch->schema()->Equals(*schema, true), "consume bounded complete ordered batches");
    auto ids = std::static_pointer_cast<arrow::Int64Array>(batch->column(0));
    auto blob = std::static_pointer_cast<arrow::StructArray>(batch->column(1));
    auto data = std::static_pointer_cast<arrow::LargeBinaryArray>(blob->field(0));
    for (int64_t row = 0; row < batch->num_rows(); ++row, ++id) {
      require(ids->Value(row) == id && data->GetString(row) == "media-" + std::to_string(id) &&
          blob->field(1)->IsNull(row), "preserve original values and order");
    }
    ++batches;
  }
  require(id == 132 && batches >= 3, "consume every original row exactly once");
  checked(reconstructed->Close());

  auto stopped = false;
  auto live = checked(LanceBlobInputReader::open(originals, schema, 132, bytes, pool,
      [&] { return stopped; }));
  require(checked(live->Next())->num_rows() > 0, "read initial batch");
  stopped = true;
  require(live->Next().status().IsCancelled(), "cancelled input stops before next batch");
  require(!LanceBlobInputReader::open(originals, schema, 132, bytes - 1, pool,
      [] { return false; }).ok(), "respect complete source byte grant");

  const auto mustFail = [](auto operation) {
    try { operation(); } catch (const std::exception&) { return; }
    throw std::runtime_error("Expected original input rejection");
  };
  pangrova::test::TestTempDirectory attempt;
  LanceBlobInputSpool drift(attempt.path(), schema, pool.get(), 132, 3500, 16384, 8, [] { return false; });
  mustFail([&] { drift.append(first->ReplaceSchemaMetadata(nullptr)); });
  mustFail([&] { (void)drift.finish(); });
  LanceBlobInputSpool fieldDrift(attempt.path(), schema, pool.get(), 132, 3500, 16384, 8, [] { return false; });
  const auto changed = checked(schema->SetField(1, schema->field(1)->RemoveMetadata()));
  mustFail([&] { fieldDrift.append(arrow::RecordBatch::Make(changed, first->num_rows(), first->columns())); });
  mustFail([&] { (void)fieldDrift.finish(); });
  LanceBlobInputSpool tooMany(attempt.path(), schema, pool.get(), 3, 3500, 16384, 8, [] { return false; });
  mustFail([&] { tooMany.append(first); });
  mustFail([&] { (void)tooMany.finish(); });
  mustFail([&] { (void)spool.finish(); });
  bool cancel = false;
  LanceBlobInputSpool interrupted(attempt.path(), schema, pool.get(), 132, 3500, 16384, 8, [&] { return cancel; });
  interrupted.append(first);
  cancel = true;
  mustFail([&] { (void)interrupted.finish(); });
  cancel = false;
  mustFail([&] { (void)interrupted.finish(); });

  pangrova::test::TestTempDirectory small;
  LanceBlobInputSpool oneObject(small.path(), schema, pool.get(), 132, 3500, 3500, 1, [] { return false; });
  mustFail([&] { oneObject.append(first); oneObject.append(second); });
  mustFail([&] { (void)oneObject.finish(); });
}
}  // namespace

int main() {
  try {
    run();
    runPhysicalProjection();
    std::cout << "Managed Blob frozen IPC schema, physical input, bounded spool and ordered Arrow replay passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
