// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputReader.h"
#include "lance/LanceBlobInputSpool.h"
#include "lance/LanceBlobInputSchema.h"
#include "lance/LanceBlobInputRetention.h"
#include "lance/LanceBlobStageSlot.h"
#include "engine/resource/FileContentIdentity.h"
#include "TestTempDirectory.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/c/abi.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>
#include <arrow/util/bit_util.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <unordered_map>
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

// Bounded local provider implementation for this test. Every input obtains
// an immutable version from the actual scoped storage interface.
class LocalOriginalStorage final : public pangrova::resource::ScopedArtifactStorage {
 public:
  pangrova::resource::ArtifactObjectProvider provider() const noexcept override {
    return pangrova::resource::ArtifactObjectProvider::S3;
  }
  int writes() const { return writes_; }
 protected:
  pangrova::resource::ArtifactObjectRevision putPreparedVersion(
      std::istream& source, const pangrova::resource::ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool*, const std::function<void()>& checkpoint) override {
    ++writes_;
    std::string payload;
    std::array<char, 127> window{};
    pangrova::resource::copyExactFileContent(source, draft.content(), window,
        [&](std::string_view bytes) { payload.append(bytes); });
    if (checkpoint) checkpoint();
    auto original = pangrova::resource::ArtifactObjectRevision(provider(), draft.uri(),
        "local-" + std::to_string(writes_), draft.content().size, draft.content().sha256);
    versions_.emplace(original.version(), std::move(payload));
    return original;
  }
  class Reader final : public pangrova::resource::ScopedObjectVersionReader {
   public:
    explicit Reader(const std::string& payload) : payload_(payload) {}
    void readRange(uint64_t offset, uint64_t count, char* output,
        const pangrova::resource::ScopedRangeReadContext&) const override {
      require(offset <= payload_.size() && count <= payload_.size() - offset, "local exact immutable range");
      std::copy_n(payload_.data() + offset, count, output);
    }
   private:
    const std::string& payload_;
  };

  std::unique_ptr<pangrova::resource::ScopedObjectVersionReader> openOriginalVersion(
      const pangrova::resource::ArtifactObjectRevision& original) override {
    return std::make_unique<Reader>(versions_.at(original.version()));
  }
 private:
  std::unordered_map<std::string, std::string> versions_;
  int writes_ = 0;
};

std::vector<pangrova::resource::TabularRangeFile> retainAndRestore(
    const std::vector<pangrova::resource::TabularRangeFile>& originals,
    const std::filesystem::path& reopened, const std::string& owner) {
  using namespace pangrova::lance;
  LocalOriginalStorage storage;
  std::vector<OriginalBlobInputTarget> targets;
  for (size_t ordinal = 0; ordinal < originals.size(); ++ordinal) {
    const auto identity = std::to_string(ordinal);
    targets.push_back({owner + "-" + identity, "s3://local/input/" + owner + "/segment-" + identity + ".arrow"});
  }
  std::array<char, 4096> scratch{};
  uint32_t starts = 0, acks = 0;
  auto members = retainOriginalBlobInput(originals, targets, storage, nullptr, 94, 16384,
      scratch, [] {},
      [&](uint32_t ordinal) { require(ordinal == starts++, "ordered original START"); },
      [&](const RetainedBlobInputMember& member) {
        require(member.ordinal == acks++ && member.objectId == targets[member.ordinal].objectId,
            "actual ordered ACK");
      });
  require(members.size() == originals.size() && starts == acks && storage.writes() == static_cast<int>(acks),
      "actual retained output cohort complete");
  std::vector<pangrova::resource::TabularRangeFile> files;
  for (const auto& member : members) {
    auto path = reopened / (member.objectId + ".arrow");
    std::ofstream output(path, std::ios::binary);
    const auto& rev = member.revision;
    for (uint64_t offset = 0; offset < rev.size();) {
      const auto count = std::min<uint64_t>(scratch.size(), rev.size() - offset);
      storage.readVersionRange(rev, offset, count, scratch.data());
      output.write(scratch.data(), static_cast<std::streamsize>(count));
      offset += count;
    }
    output.close();
    require(output.good(), "restore exact retained original");
    files.push_back({path.string(), rev.size(), rev.sha256(), member.rows, 0, member.rows});
  }
  return files;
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
  auto originalData = std::static_pointer_cast<arrow::BinaryArray>(originalBlob->field(0));
  auto logicalData = std::static_pointer_cast<arrow::LargeBinaryArray>(logicalBlob->field(0));
  require(logicalData->GetString(0) == "physical-3" && logicalData->GetString(93) == "physical-96",
      "preserve actual child offsets in sliced struct batches");
  require(originalData->data()->buffers[2]->data() + originalData->value_offset(0) ==
          logicalData->data()->buffers[2]->data() &&
      physical->column(0)->data()->buffers[1] == projected->column(0)->data()->buffers[1],
      "reuse original media and scalar value buffers");
  require(originalData->data()->buffers[1] != logicalData->data()->buffers[1],
      "widen only the Blob offsets");

  pangrova::test::TestTempDirectory directory;
  // Independent producers write independently bounded cohorts and obtain
  // their own provider receipts. The final reader consumes the ordered union.
  pangrova::test::TestTempDirectory secondDirectory;
  LanceBlobInputSpool spool(directory.path(), logical, pool.get(), 47, 3500, 8192, 4,
      [] { return false; }, physical->schema());
  LanceBlobInputSpool secondSpool(secondDirectory.path(), logical, pool.get(), 47, 3500, 8192, 4,
      [] { return false; }, physical->schema());
  spool.appendPhysical(physical->Slice(0, 47));
  secondSpool.appendPhysical(physical->Slice(47, 47));
  pangrova::test::TestTempDirectory reopened;
  auto retained = retainAndRestore(spool.finish(), reopened.path(), "winner-first");
  auto secondRetained = retainAndRestore(secondSpool.finish(), reopened.path(), "winner-second");
  retained.insert(retained.end(), secondRetained.begin(), secondRetained.end());
  auto input = checked(LanceBlobInputReader::open(std::move(retained), logical, 94, 16384, pool,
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
  require(rowId == 97, "consumed both independently retained cohorts with a sliced physical source");
}

// Independent original fields travel in the same bounded Arrow row stream,
// but remain separate media values. This is a preparation-level test;
// the current single-field SDK publication contract is not changed here.
void runMultipleMediaProjection() {
  constexpr int64_t start = 3, count = 36;
  auto pool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  auto physicalBlob = arrow::struct_({
      arrow::field("data", arrow::binary()), arrow::field("uri", arrow::utf8())});
  auto logicalBlob = [](const std::string& name, const std::string& mime) {
    return arrow::field(name, arrow::struct_({
        arrow::field("data", arrow::large_binary()), arrow::field("uri", arrow::utf8())}),
        true, arrow::key_value_metadata(
            {"ARROW:extension:name", "lance-encoding:blob-inline-size-threshold", "mime"},
            {"lance.blob.v2", "16", mime}));
  };
  auto physical = arrow::schema({arrow::field("id", arrow::int64()),
      arrow::field("camera", physicalBlob), arrow::field("microphone", physicalBlob),
      arrow::field("pose", arrow::struct_({arrow::field("xyz", arrow::list(arrow::float64()))}))});
  auto metadata = arrow::key_value_metadata({"lance.blob.managed", "purpose"},
      {"true", "paired-media"});
  auto schema = arrow::schema({arrow::field("id", arrow::int64(), false),
      logicalBlob("camera", "image/png"), logicalBlob("microphone", "audio/wav"),
      arrow::field("pose", arrow::struct_({
          arrow::field("xyz", arrow::fixed_size_list(arrow::float64(), 2), true,
              arrow::key_value_metadata({"unit"}, {"m"}))}), true,
          arrow::key_value_metadata({"role"}, {"optional-robot-pose"}))}, metadata);
  const auto frozen = allocatedSchema(schema, pool.get());
  require(frozen.schema()->Equals(*schema, true), "both original media fields are frozen");
  auto content = [](int64_t id, int64_t media) {
    const auto mode = (id + media * 2) % 6;
    const auto size = mode < 2 ? 0 : (mode == 2 ? 11 : 513 + id + media * 71);
    return std::string(size, static_cast<char>('a' + (id + media) % 24));
  };
  auto absent = [](int64_t id, int64_t media) {
    return (id + media * 2) % 6 == 0;
  };
  arrow::Int64Builder ids(pool.get());
  for (int64_t id = 0; id < start + count; ++id) checked(ids.Append(id));
  arrow::ArrayVector columns{checked(ids.Finish())};
  for (int64_t field = 0; field < 2; ++field) {
    arrow::BinaryBuilder builder(pool.get());
    for (int64_t id = 0; id < start + count; ++id) {
      checked(absent(id, field) ? builder.AppendNull() : builder.Append(content(id, field)));
    }
    auto data = checked(builder.Finish());
    auto uri = checked(arrow::MakeArrayOfNull(arrow::utf8(), start + count, pool.get()));
    columns.push_back(checked(arrow::StructArray::Make({data, uri}, physicalBlob->fields(),
        data->data()->buffers[0], data->null_count())));
  }
  {
    auto positions = std::make_shared<arrow::DoubleBuilder>(pool.get());
    arrow::ListBuilder xyz(pool.get(), positions);
    arrow::Int32Builder presence(pool.get());
    for (int64_t id = 0; id < start + count; ++id) {
      checked(xyz.Append());
      if (id % 7 == 0) {
        // Legitimate absent ROW: its non-null physical LIST child has zero
        // slots. This hidden value must not invalidate the visible VECTOR.
        checked(presence.AppendNull());
      } else {
        checked(presence.Append(0));
        checked(positions->Append(static_cast<double>(id)));
        checked(positions->Append(-static_cast<double>(id) / 2));
      }
    }
    auto validity = checked(presence.Finish());
    columns.push_back(checked(arrow::StructArray::Make({checked(xyz.Finish())},
        physical->field(3)->type()->fields(), validity->data()->buffers[0], validity->null_count())));
  }
  auto original = arrow::RecordBatch::Make(physical, start + count, std::move(columns));
  {
    // The changed preparation must not make ordinary visible dimension
    // mismatches acceptable. The frozen VECTOR(3) cannot store visible
    // vectors with two values, even though some other rows have a NULL pose.
    const auto xyz = schema->field(3)->type()->field(0);
    const auto otherPose = schema->field(3)->WithType(
        arrow::struct_({xyz->WithType(arrow::fixed_size_list(arrow::float64(), 3))}));
    auto incompatible = checked(schema->SetField(3, otherPose));
    pangrova::lance::LanceBlobInputProjection exact(physical, incompatible);
    const auto result = exact.bind(original->Slice(start, count), pool.get());
    require(!result.ok() && result.status().IsInvalid(), "visible VECTOR dimensions remain exact");
  }
  pangrova::test::TestTempDirectory directory;
  std::vector<pangrova::resource::TabularRangeFile> files;
  uint64_t bytes = 0;
  {
    LanceBlobInputSpool spool(directory.path(), frozen.schema(), pool.get(),
        count, 4096, 128 * 1024, 36, [] { return false; }, physical);
    for (int64_t row = start; row < start + count; row += 9) {
      spool.appendPhysical(original->Slice(row, 9));
    }
    files = spool.finish();
    require(files.size() > 1 && files.size() <= 36, "paired media stay within the object-count grant");
    uint64_t rows = 0;
    for (const auto& file : files) {
      require(file.size_bytes <= 4096 && file.start_row == 0 && file.stop_row == file.row_count,
          "paired media preserve every exact original row window");
      rows += file.row_count;
      bytes += file.size_bytes;
    }
    require(rows == count && bytes <= 128 * 1024, "paired media retain bounded input extent");
  }
  original.reset();
  require(pool->bytes_allocated() == 0, "release all paired-media producer value buffers");
  auto streamPool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  auto input = checked(LanceBlobInputReader::open(files, frozen.schema(), count, bytes,
      streamPool, [] { return false; }));
  ArrowArrayStream stream{};
  checked(arrow::ExportRecordBatchReader(std::move(input), &stream));
  auto decoded = checked(arrow::ImportRecordBatchReader(&stream));
  require(decoded->schema()->Equals(*schema, true), "preserve both fields and their independent metadata");
  int64_t rowId = start;
  while (auto batch = checked(decoded->Next())) {
    require(batch->num_rows() > 0 && batch->num_rows() <= 64, "paired media bounded batches");
    const auto keys = std::static_pointer_cast<arrow::Int64Array>(batch->column(0));
    for (int64_t row = 0; row < batch->num_rows(); ++row, ++rowId) {
      require(keys->Value(row) == rowId, "paired media retain stable input row order");
      const auto pose = std::static_pointer_cast<arrow::StructArray>(batch->column(3));
      require(pose->IsNull(row) == (rowId % 7 == 0), "optional pose retains its parent NULL");
      if (pose->IsValid(row)) {
        const auto xyz = std::static_pointer_cast<arrow::FixedSizeListArray>(pose->field(0));
        const auto values = std::static_pointer_cast<arrow::DoubleArray>(xyz->value_slice(row));
        require(xyz->IsValid(row) && values->length() == 2 &&
            values->Value(0) == static_cast<double>(rowId) &&
            values->Value(1) == -static_cast<double>(rowId) / 2,
            "visible optional ROW retains exact floating-point VECTOR values");
      }
      for (int64_t field = 0; field < 2; ++field) {
        const auto blob = std::static_pointer_cast<arrow::StructArray>(batch->column(field + 1));
        require(blob->IsNull(row) == absent(rowId, field), "each media has an independent NULL");
        if (blob->IsValid(row)) {
          const auto data = std::static_pointer_cast<arrow::LargeBinaryArray>(blob->field(0));
          require(data->IsValid(row) && data->GetString(row) == content(rowId, field) &&
              blob->field(1)->IsNull(row), "each media retains exact bytes including valid empty objects");
        }
      }
    }
  }
  require(rowId == start + count, "paired media replay is complete");
  checked(decoded->Close());
  decoded.reset();
  require(streamPool->bytes_allocated() == 0, "release all paired-media reader owners");
  std::cout << "Dual media frozen original-input pipeline: " << count << " rows, "
            << files.size() << " exact original objects, " << bytes << " bytes passed\n";
}

// The ordinary original-input Native stream can include VECTOR beside a
// managed media field. Velox sends its variable LIST representation; the
// frozen SDK shape retains exact vector dimension, element precision, nulls.
void runVectorProjection() {
  auto pool = std::shared_ptr<arrow::MemoryPool>(arrow::default_memory_pool(), [](auto*) {});
  auto values = std::make_shared<arrow::DoubleBuilder>(pool.get());
  arrow::ListBuilder vectors(pool.get(), values);
  const auto append = [&](double x, double y, bool nullElement = false) {
    checked(vectors.Append());
    checked(values->Append(x));
    checked(nullElement ? values->AppendNull() : values->Append(y));
  };
  append(-1, -2);
  append(1.25, 2.5);
  checked(vectors.AppendNull());
  append(3.125, 0, true);
  append(8, 9);
  auto input = physicalBatch(0, 5);
  auto vector = checked(vectors.Finish());
  auto physical = checked(input->AddColumn(2, arrow::field("embedding", vector->type()), vector))->Slice(1, 4);
  auto logical = checked(logicalSchema()->AddField(2, arrow::field("embedding",
      arrow::fixed_size_list(arrow::field("item", arrow::float64()), 2))));
  pangrova::lance::LanceBlobInputProjection projection(physical->schema(), logical);
  const auto requireValues = [](const std::shared_ptr<arrow::RecordBatch>& batch) {
    const auto fixed = std::static_pointer_cast<arrow::FixedSizeListArray>(batch->column(2));
    const auto elements = std::static_pointer_cast<arrow::DoubleArray>(fixed->values());
    require(fixed->length() == 4 && fixed->IsNull(1) && elements->Value(0) == 1.25 &&
        elements->Value(1) == 2.5 && elements->Value(4) == 3.125 && elements->IsNull(5) &&
        elements->Value(6) == 8 && elements->Value(7) == 9, "retain exact visible vector values and nulls");
  };
  requireValues(checked(projection.bind(physical, pool.get())));
  auto dense = checked(projection.bind(physical->Slice(2, 2), pool.get()));
  const auto denseVector = std::static_pointer_cast<arrow::FixedSizeListArray>(dense->column(2));
  const auto originalVector = std::static_pointer_cast<arrow::ListArray>(physical->column(2));
  require(denseVector->values()->data()->buffers[1] == originalVector->values()->data()->buffers[1],
      "fixed dense vector conversion retains the original element buffer");

  pangrova::test::TestTempDirectory directory;
  LanceBlobInputSpool spool(directory.path(), logical, pool.get(), 4, 16384, 16384, 1,
      [] { return false; }, physical->schema());
  spool.appendPhysical(physical);
  auto restored = checked(LanceBlobInputReader::open(spool.finish(), logical, 4, 16384, pool,
      [] { return false; }));
  auto batch = checked(restored->Next());
  require(batch && batch->schema()->Equals(*logical, true), "retain logical vector and Blob extension");
  requireValues(batch);
  const auto media = std::static_pointer_cast<arrow::StructArray>(batch->column(1));
  const auto payload = std::static_pointer_cast<arrow::LargeBinaryArray>(media->field(0));
  require(payload->GetString(0) == "physical-1" && payload->GetString(3) == "physical-4",
      "coexisting managed media bytes remain exact");
  require(!checked(restored->Next()), "replay consumes complete vector and media cohort");
}

// A normal small slice of a larger task batch must not allocate offsets for
// unselected rows or copy the original media payload, even with two NULL masks.
// Alternating ordinary null vectors in a full, admitted batch must not
// allocate one temporary child array for every run. Child validity remains
// exact even when both the child and the parent are sliced.
template <typename ArrowType>
void runSparseVectorProjection() {
  using Value = typename ArrowType::c_type;
  constexpr int64_t rows = 4096, dimension = 8, prefix = 3;
  auto* base = arrow::default_memory_pool();
  arrow::NumericBuilder<ArrowType> values(base);
  for (int64_t i = 0; i < prefix; ++i) checked(values.Append(static_cast<Value>(-1)));
  arrow::Int32Builder offsets(base);
  checked(offsets.Append(0));
  auto validity = checked(arrow::AllocateBitmap(rows, base));
  std::fill_n(validity->mutable_data(), validity->size(), 0);
  for (int64_t row = 0; row < rows; ++row) {
    if (row % 2 == 0) {
      arrow::bit_util::SetBit(validity->mutable_data(), row);
      for (int64_t element = 0; element < dimension; ++element) {
        if (element == 3 && row % 7 == 0) {
          checked(values.AppendNull());
        } else {
          checked(values.Append(static_cast<Value>(row) + static_cast<Value>(element) / 16));
        }
      }
    }
    checked(offsets.Append(static_cast<int32_t>(values.length() - prefix)));
  }
  auto child = checked(values.Finish())->Slice(prefix);
  auto list = checked(arrow::ListArray::FromArrays(*checked(offsets.Finish()), *child, base,
      validity, rows / 2));
  auto physical = checked(physicalBatch(0, rows)->AddColumn(2,
      arrow::field("embedding", list->type()), list))->Slice(1, rows - 2);
  auto logical = checked(logicalSchema()->AddField(2, arrow::field("embedding",
      arrow::fixed_size_list(arrow::field("item", child->type()), dimension))));
  pangrova::lance::LanceBlobInputProjection projection(physical->schema(), logical);
  arrow::ProxyMemoryPool pool(base);
  {
    auto projected = checked(projection.bind(physical, &pool));
    auto fixed = std::static_pointer_cast<arrow::FixedSizeListArray>(projected->column(2));
    auto elements = std::static_pointer_cast<arrow::NumericArray<ArrowType>>(fixed->values());
    require(elements->length() == (rows - 2) * dimension, "fixed vector child slots");
    for (int64_t outputRow = 0; outputRow < rows - 2; ++outputRow) {
      const int64_t row = outputRow + 1;
      require(fixed->IsNull(outputRow) == (row % 2 != 0), "sparse parent validity");
      for (int64_t element = 0; element < dimension; ++element) {
        const auto ordinal = outputRow * dimension + element;
        const bool null = row % 2 != 0 || (element == 3 && row % 7 == 0);
        require(elements->IsNull(ordinal) == null, "sparse child validity");
        if (!null) {
          require(elements->Value(ordinal) ==
              static_cast<Value>(row) + static_cast<Value>(element) / 16,
              "sliced sparse vector child value");
        }
      }
    }
    require(pool.num_allocations() < 32, "sparse vector must use bounded Arrow allocations");
  }
  require(pool.bytes_allocated() == 0, "sparse vector releases task Arrow allocation");
}

void runVisibleOffsetWindow() {
  constexpr int64_t baseRows = 65'536;
  constexpr int64_t count = 31;
  auto pool = arrow::default_memory_pool();
  auto data = std::make_shared<arrow::BinaryBuilder>(pool);
  auto uris = std::make_shared<arrow::StringBuilder>(pool);
  const auto structType = arrow::struct_({arrow::field("data", arrow::binary()),
      arrow::field("uri", arrow::utf8())});
  arrow::StructBuilder blobs(structType, pool, {data, uris});
  arrow::Int64Builder ids(pool);
  for (int64_t row = 0; row < baseRows; ++row) {
    checked(ids.Append(row));
    if (row % 7 == 0) {
      checked(blobs.AppendNull());
    } else {
      checked(blobs.Append());
      if (row % 3 == 0) checked(data->AppendNull());
      else checked(data->Append("media-" + std::to_string(row)));
      checked(uris->AppendNull());
    }
  }
  auto physicalSchema = arrow::schema({arrow::field("id", arrow::int64()),
      arrow::field("payload", structType)});
  auto full = arrow::RecordBatch::Make(physicalSchema, baseRows,
      {checked(ids.Finish()), checked(blobs.Finish())});
  auto logical = logicalSchema();
  pangrova::lance::LanceBlobInputProjection projection(physicalSchema, logical);
  for (const int64_t start : {40'000, 40'003}) {
    auto batch = full->Slice(start, count);
    arrow::ProxyMemoryPool projectionPool(pool);
    auto projected = checked(projection.bind(batch, &projectionPool));
    auto original = std::static_pointer_cast<arrow::StructArray>(batch->column(1));
    auto restored = std::static_pointer_cast<arrow::StructArray>(projected->column(1));
    auto originalData = std::static_pointer_cast<arrow::BinaryArray>(original->field(0));
    auto restoredData = std::static_pointer_cast<arrow::LargeBinaryArray>(restored->field(0));
    require(restored->offset() == 0 && restoredData->offset() == 0,
        "visible Blob offsets and null bitmaps are rebased");
    require(restoredData->data()->buffers[1]->size() == (count + 1) * sizeof(int64_t),
        "only the visible Blob offsets are widened");
    require(originalData->data()->buffers[2]->data() + originalData->value_offset(0) ==
            restoredData->data()->buffers[2]->data(),
        "the large original Blob payload remains shared");
    require(projectionPool.max_memory() <= 512, "bounded offsets and at most two visible NULL bitmaps");
    for (int64_t row = 0; row < count; ++row) {
      require(original->IsNull(row) == restored->IsNull(row) &&
          originalData->IsNull(row) == restoredData->IsNull(row), "preserve both NULL masks");
      if (!originalData->IsNull(row)) {
        require(originalData->GetString(row) == restoredData->GetString(row), "exact selected media bytes");
      }
    }
    std::cout << "visible_blob_offsets base_rows=" << baseRows << " start=" << start
        << " selected_rows=" << count << " offset_bytes=" << restoredData->data()->buffers[1]->size()
        << " projection_peak_bytes=" << projectionPool.max_memory() << std::endl;

    // Exercise actual serialization, retained version receipt and ordered
    // local provider reopen, not only the Arrow array in memory.
    pangrova::test::TestTempDirectory directory;
    pangrova::test::TestTempDirectory reopened;
    LanceBlobInputSpool spool(directory.path(), logical, pool, count, 8192, 16384, 4,
        [] { return false; }, physicalSchema);
    spool.appendPhysical(batch);
    auto retained = retainAndRestore(spool.finish(), reopened.path(), "visible-" + std::to_string(start));
    auto input = checked(LanceBlobInputReader::open(std::move(retained), logical, count, 16384,
        std::shared_ptr<arrow::MemoryPool>(pool, [](auto*) {}), [] { return false; }));
    auto reopenedBatch = checked(input->Next());
    require(reopenedBatch && reopenedBatch->num_rows() == count, "reopen all selected Blob rows");
    auto reopenedIds = std::static_pointer_cast<arrow::Int64Array>(reopenedBatch->column(0));
    auto reopenedBlob = std::static_pointer_cast<arrow::StructArray>(reopenedBatch->column(1));
    auto reopenedData = std::static_pointer_cast<arrow::LargeBinaryArray>(reopenedBlob->field(0));
    for (int64_t row = 0; row < count; ++row) {
      require(reopenedIds->Value(row) == start + row && reopenedBlob->IsNull(row) == original->IsNull(row),
          "exact visible IDs and parent validity after IPC reopen");
      if (!original->IsNull(row)) {
        require(reopenedData->IsNull(row) == originalData->IsNull(row), "exact visible media validity");
        if (!originalData->IsNull(row)) {
          require(reopenedData->GetString(row) == originalData->GetString(row), "exact retained media bytes");
        }
      }
    }
    require(!checked(input->Next()), "read exactly the selected cohort");
  }
}

// Real process-local file owner: this exercises the same lifetime slot used
// by LanceBlobStageOwner, independently from a Velox/official SDK build.
class LocalSealedStage final {
 public:
  explicit LocalSealedStage(std::filesystem::path path) : path_(std::move(path)) {
    std::ofstream output(path_, std::ios::binary);
    output << "sealed-original-members";
    output.close();
    require(output.good(), "create real local sealed resource");
  }
  std::string describeSealedInventory() const {
    return std::to_string(std::filesystem::file_size(path_));
  }
  std::string read() const {
    std::ifstream input(path_, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>{input}, std::istreambuf_iterator<char>{});
  }
  void retire() {
    require(std::filesystem::remove(path_), "explicit owner retires original spill");
  }
 private:
  std::filesystem::path path_;
};

void runStageLifetime() {
  using namespace pangrova::lance;
  pangrova::test::TestTempDirectory directory;
  const auto path = directory.path() / "original-member";
  const LanceBlobStageInvocation original{"write-1", "invocation-1", "original-sha", "tenant", "catalog", "s3://local/fixture", "scope"};
  LanceBlobStageSlot<LocalSealedStage> slot;
  slot.activate();
  int starts = 0;
  const auto inventory = slot.prepare(original, [&] {
    ++starts;
    return std::make_unique<LocalSealedStage>(path);
  });
  require(starts == 1 && std::filesystem::exists(path), "stage survives synchronous prepare return");
  require(slot.observe(original) == inventory && slot.observe(original) == inventory && starts == 1,
      "reopen exact live original inventory without creating new SDK names");
  slot.withStage(original, [&](LocalSealedStage& stage) {
    require(stage.read() == "sealed-original-members", "member operation retains original stage resource");
  });
  require(slot.retire(original) && !std::filesystem::exists(path) && !slot.observe(original),
      "explicit local retirement joins owner before releasing its slot");
  require(!slot.retire(original), "absence is not an additional successful retire receipt");
  const LanceBlobStageInvocation second{"write-2", "invocation-2", "next-sha", "tenant", "catalog", "s3://local/fixture", "scope"};
  slot.prepare(second, [&] {
    ++starts;
    return std::make_unique<LocalSealedStage>(path);
  });
  slot.drain();
  require(starts == 2 && !std::filesystem::exists(path) && !slot.observe(second),
      "runtime drain retires its remaining stage before shutdown");
  slot.activate();
  const LanceBlobStageInvocation next{"write-3", "invocation-3", "third-sha", "tenant", "catalog", "s3://local/fixture", "scope"};
  slot.prepare(next, [&] {
    ++starts;
    return std::make_unique<LocalSealedStage>(path);
  });
  require(starts == 3 && slot.observe(next).has_value(), "fresh runtime has its own stage owner");
  slot.drain();
}

struct OriginalScalarStageIdentity {
  std::string original;
  bool operator==(const OriginalScalarStageIdentity&) const = default;
};

struct OriginalScalarStageMessages {
  static constexpr const char* alreadyActive = "Scalar stage runtime already active";
  static constexpr const char* notAvailable = "Original scalar stage is not available";
  static constexpr const char* missingResult = "Original scalar result is absent";
  static constexpr const char* missingInventory = "Original scalar inventory is absent";
  static constexpr const char* missingOwner = "Original scalar stage has no live owner";
  static constexpr const char* unconfirmed = "Original scalar stage is unconfirmed";
};

void runOriginalScalarStageLifetime() {
  pangrova::test::TestTempDirectory directory;
  const auto path = directory.path() / "original-scalar-member";
  using Slot = pangrova::resource::OriginalOwnedStageSlot<
      OriginalScalarStageIdentity, LocalSealedStage, OriginalScalarStageMessages>;
  Slot slot;
  slot.activate();
  const OriginalScalarStageIdentity current{"original execution/fingerprint/request/Worker"};
  const auto result = slot.prepare(current, [&] { return std::make_unique<LocalSealedStage>(path); });
  require(slot.observe(current) == result && std::filesystem::exists(path), "actual scalar stage retained");
  int observations = 0;
  const auto verify = [&](LocalSealedStage& stage) {
    require(stage.read() == "sealed-original-members", "original observer joins the actual local stage");
    ++observations;
  };
  require(slot.retireWithProof(current, "original durable observation digest", verify), "retire actual scalar stage");
  require(!std::filesystem::exists(path) && observations == 1, "actual local cleanup");
  require(slot.retireWithProof(current, "original durable observation digest", verify) && observations == 1,
      "same original exact retirement acknowledgement replay");
  const OriginalScalarStageIdentity next{"another actual original execution"};
  slot.prepare(next, [&] { return std::make_unique<LocalSealedStage>(path); });
  bool rejected = false;
  try {
    slot.discardExpired(current);
  } catch (const std::logic_error&) {
    rejected = true;
  }
  require(rejected && slot.observe(next).has_value(), "stale expiry cannot discard a different live owner");
  slot.discardExpired(next);
  require(!std::filesystem::exists(path), "deadline releases only the local spill");
  require(!slot.retireWithProof(next, "missing durable acknowledgement", verify),
      "local expiry cannot produce a durable retirement");
  try {
    slot.prepare(current, []() -> std::unique_ptr<LocalSealedStage> {
      throw std::runtime_error("injected stage construction failure");
    });
    throw std::logic_error("expected an unconfirmed preparation");
  } catch (const std::runtime_error&) {
    slot.discardExpired(current);
  }
  slot.prepare(next, [&] { return std::make_unique<LocalSealedStage>(path); });
  slot.drain();
  require(!std::filesystem::exists(path), "runtime drains its next actual owned stage");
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
  auto streamPool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  auto input = checked(LanceBlobInputReader::open(originals, schema, 132, bytes, streamPool,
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
  reconstructed.reset();
  require(streamPool->bytes_allocated() == 0, "ordinary C stream releases all task-owned batch allocations");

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
    runMultipleMediaProjection();
    runVectorProjection();
    runSparseVectorProjection<arrow::FloatType>();
    runSparseVectorProjection<arrow::DoubleType>();
    runVisibleOffsetWindow();
    runStageLifetime();
    runOriginalScalarStageLifetime();
    std::cout << "Managed Blob frozen IPC schema, physical input, retained original versions, ordered Arrow replay and local stage lifetime passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
