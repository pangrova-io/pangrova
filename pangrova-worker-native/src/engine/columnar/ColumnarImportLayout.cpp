#include "engine/columnar/ColumnarImportLayout.h"

#include "engine/columnar/ArrowDictionaryIndices.h"
#include "engine/columnar/ArrowListOffsetWindow.h"
#include "engine/memory/ArrowBufferOwnership.h"

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/type.h>
#include <arrow/extension_type.h>
#include <arrow/util/bitmap_ops.h>

#include <cstdint>
#include <limits>

namespace pangrova::columnar {
namespace {
arrow::Result<std::shared_ptr<arrow::DataType>> normalizeType(
    const std::shared_ptr<arrow::DataType>& type) {
  arrow::FieldVector fields;
  for (const auto& field : type->fields()) {
    ARROW_ASSIGN_OR_RAISE(auto child, normalizeType(field->type()));
    fields.push_back(field->WithType(std::move(child)));
  }
  switch (type->id()) {
    // Both standard Arrow date encodings represent an exact calendar day.
    // Velox's DATE import uses Date32 (tdD), not Date64 (tdm).
    case arrow::Type::DATE64:
      return arrow::date32();
    case arrow::Type::FIXED_SIZE_LIST:
    case arrow::Type::LARGE_LIST:
    case arrow::Type::LIST:
      return arrow::list(fields.at(0));
    case arrow::Type::STRUCT:
      return arrow::struct_(std::move(fields));
    case arrow::Type::MAP:
      return arrow::MapType::Make(fields.at(0),
          static_cast<const arrow::MapType&>(*type).keys_sorted());
    case arrow::Type::DICTIONARY: {
      const auto& dictionary = static_cast<const arrow::DictionaryType&>(*type);
      ARROW_ASSIGN_OR_RAISE(auto values, normalizeType(dictionary.value_type()));
      return arrow::dictionary(arrow::int32(), std::move(values), dictionary.ordered());
    }
    case arrow::Type::EXTENSION: {
      // The data pass below dispatches on the type id, so an extension wrapper hides its storage
      // layout: nested storage would keep non-zero child offsets and a native importer would then
      // read the wrong window. A fixed-width storage is imported through its unwrapped buffers.
      const auto storage = static_cast<const arrow::ExtensionType&>(*type).storage_type()->id();
      switch (storage) {
        case arrow::Type::LIST:
        case arrow::Type::LARGE_LIST:
        case arrow::Type::FIXED_SIZE_LIST:
        case arrow::Type::MAP:
        case arrow::Type::STRUCT:
        case arrow::Type::DICTIONARY:
          return arrow::Status::NotImplemented(
              "Extension-typed column with nested Arrow storage cannot be imported: ", type->ToString());
        default:
          return type;
      }
    }
    default:
      return type;
  }
}

arrow::Result<std::shared_ptr<arrow::Buffer>> alignedBitmap(
    const std::shared_ptr<arrow::Buffer>& source, int64_t offset, int64_t length,
    const std::shared_ptr<arrow::MemoryPool>& pool,
    ColumnarImportUsage& usage) {
  if (!source || offset == 0) return source;
  // Native bitmaps are also consumed by word/SIMD readers. Share only a
  // naturally aligned complete Arrow allocation-alignment block window.
  // The exact visible length needs no tail masking, and Arrow retains the
  // original owner. Other slices still materialize the aligned bitmap.
  constexpr int64_t alignment = arrow::kDefaultBufferAlignment;
  constexpr int64_t blockBits = alignment * 8;
  if (length > 0 && offset % 8 == 0 && length % blockBits == 0 &&
      reinterpret_cast<uintptr_t>(source->data() + offset / 8) % alignment == 0) {
    return arrow::SliceBuffer(source, offset / 8, length / 8);
  }
  ARROW_ASSIGN_OR_RAISE(auto copied,
      arrow::internal::CopyBitmap(pool.get(), source->data(), offset, length));
  usage.copiedBytes += copied->size();
  return memory::retainArrowBuffer(std::move(copied), pool);
}

arrow::Result<std::shared_ptr<arrow::ArrayData>> normalizeData(
    const std::shared_ptr<arrow::ArrayData>& source,
    const std::shared_ptr<arrow::DataType>& normalized_type,
    const std::shared_ptr<arrow::MemoryPool>& pool,
    ColumnarImportUsage& usage);

arrow::Status normalizeFixedList(
    const std::shared_ptr<arrow::ArrayData>& source, arrow::ArrayData& output,
    const std::shared_ptr<arrow::MemoryPool>& pool,
    ColumnarImportUsage& usage) {
  const auto dimension = static_cast<const arrow::FixedSizeListType&>(*source->type).list_size();
  if (dimension < 0 || (dimension > 0 &&
      source->length > std::numeric_limits<int32_t>::max() / dimension)) {
    return arrow::Status::CapacityError("Fixed list exceeds task list offset range");
  }
  const auto bytes = (source->length + 1) * sizeof(int32_t);
  ARROW_ASSIGN_OR_RAISE(auto offsets, arrow::AllocateBuffer(bytes, pool.get()));
  auto* values = reinterpret_cast<int32_t*>(offsets->mutable_data());
  for (int64_t row = 0; row <= source->length; ++row) values[row] = row * dimension;
  usage.allocatedOffsetBytes += offsets->capacity();
  output.buffers = {output.buffers.at(0),
      memory::retainArrowBuffer(std::move(offsets), pool)};
  auto child = source->child_data.at(0)->Slice(source->offset * dimension,
      source->length * dimension);
  ARROW_ASSIGN_OR_RAISE(output.child_data.at(0), normalizeData(child, output.type->field(0)->type(), pool, usage));
  return arrow::Status::OK();
}

template <typename Array>
arrow::Status normalizeList(const std::shared_ptr<arrow::ArrayData>& source,
    arrow::ArrayData& output, const std::shared_ptr<arrow::MemoryPool>& pool,
    ColumnarImportUsage& usage) {
  auto list = std::static_pointer_cast<Array>(arrow::MakeArray(source));
  ARROW_ASSIGN_OR_RAISE(auto window, listOffsetWindow32(*list, pool.get()));
  if (window.allocatedOffsets) {
    usage.allocatedOffsetBytes += window.offsets->capacity();
    window.offsets = memory::retainArrowBuffer(std::move(window.offsets), pool);
  }
  output.buffers = {output.buffers.at(0), std::move(window.offsets)};
  auto child = source->child_data.at(0)->Slice(window.childStart, window.childLength);
  ARROW_ASSIGN_OR_RAISE(output.child_data.at(0), normalizeData(child, output.type->field(0)->type(), pool, usage));
  return arrow::Status::OK();
}

// Variable-width values keep exactly their visible byte window. Offset
// rebasing allocates only one bounded offset array; the actual payload remains
// shared with its original Arrow owner, including for nested list children.
template <typename Offset>
arrow::Status normalizeVariableWindow(
    const arrow::ArrayData& source, arrow::ArrayData& output,
    const std::shared_ptr<arrow::MemoryPool>& pool, ColumnarImportUsage& usage) {
  constexpr int64_t width = sizeof(Offset);
  if (source.buffers.size() < 3) {
    return arrow::Status::Invalid("Variable-width column carries ", source.buffers.size(),
        " buffers instead of validity, offsets and payload");
  }
  if (source.length > std::numeric_limits<int64_t>::max() / width - 1) {
    return arrow::Status::CapacityError("Visible variable-width offsets exceed task range");
  }
  const auto* original = source.GetValues<Offset>(1);
  if (!original) {
    // A null offset buffer means no rows; visible rows without it cannot be windowed, and
    // reading through the null pointer would take down the whole Worker process.
    if (source.length != 0) {
      return arrow::Status::Invalid("Variable-width column selects ", source.length,
          " rows but carries no offset buffer");
    }
    return arrow::Status::OK();
  }
  const int64_t bytes = (source.length + 1) * width;
  const int64_t begin = original[0];
  const int64_t end = original[source.length];
  if (begin == 0) {
    if (source.offset != 0 || source.buffers.at(1)->size() != bytes) {
      output.buffers.at(1) = arrow::SliceBuffer(source.buffers.at(1), source.offset * width, bytes);
    }
  } else {
    ARROW_ASSIGN_OR_RAISE(auto offsets, arrow::AllocateBuffer(bytes, pool.get()));
    auto* values = reinterpret_cast<Offset*>(offsets->mutable_data());
    for (int64_t index = 0; index <= source.length; ++index) {
      values[index] = static_cast<Offset>(original[index] - begin);
    }
    usage.allocatedOffsetBytes += offsets->capacity();
    output.buffers.at(1) = memory::retainArrowBuffer(std::move(offsets), pool);
  }
  const auto& payload = source.buffers.at(2);
  if (payload && (begin != 0 || end != payload->size())) {
    output.buffers.at(2) = arrow::SliceBuffer(payload, begin, end - begin);
  }
  return arrow::Status::OK();
}

arrow::Status normalizeOffsetBuffers(
    const arrow::ArrayData& source, arrow::ArrayData& output,
    const std::shared_ptr<arrow::MemoryPool>& pool,
    ColumnarImportUsage& usage) {
  switch (source.type->id()) {
    case arrow::Type::STRING:
    case arrow::Type::BINARY:
      return normalizeVariableWindow<int32_t>(source, output, pool, usage);
    case arrow::Type::LARGE_STRING:
    case arrow::Type::LARGE_BINARY:
      return normalizeVariableWindow<int64_t>(source, output, pool, usage);
    default:
      break;
  }
  if (source.offset == 0 || source.type->id() == arrow::Type::NA) return arrow::Status::OK();
  if (source.type->id() == arrow::Type::BOOL) {
    ARROW_ASSIGN_OR_RAISE(output.buffers.at(1),
        alignedBitmap(source.buffers.at(1), source.offset, source.length, pool, usage));
    return arrow::Status::OK();
  }
  int64_t width = 0;
  switch (source.type->id()) {
    case arrow::Type::STRING_VIEW:
    case arrow::Type::BINARY_VIEW:
      // Each Arrow view is one fixed-size descriptor. Slice just those
      // descriptors; their heap-buffer indices and offsets are still relative
      // to the original variadic payload buffers retained by ArrayData::Copy.
      width = arrow::BinaryViewType::kSize;
      break;
    case arrow::Type::STRUCT:
    case arrow::Type::FIXED_SIZE_LIST:
    case arrow::Type::LARGE_LIST:
    case arrow::Type::LIST:
    case arrow::Type::MAP:
      return arrow::Status::OK();
    default: {
      auto physical = source.type;
      if (physical->id() == arrow::Type::DICTIONARY) {
        physical = static_cast<const arrow::DictionaryType&>(*physical).index_type();
      }
      if (physical->id() == arrow::Type::EXTENSION) {
        physical = static_cast<const arrow::ExtensionType&>(*physical).storage_type();
      }
      auto fixed = std::dynamic_pointer_cast<arrow::FixedWidthType>(physical);
      if (!fixed || fixed->bit_width() % 8 != 0) {
        return arrow::Status::NotImplemented("Sliced Arrow layout cannot be imported: ", physical->ToString());
      }
      width = fixed->bit_width() / 8;
    }
  }
  if (source.buffers.size() < 2) {
    return arrow::Status::Invalid("Fixed-width column carries no value buffer");
  }
  if (!source.buffers.at(1)) {
    if (source.length != 0) {
      return arrow::Status::Invalid("Fixed-width column selects ", source.length,
          " rows but carries no value buffer");
    }
    return arrow::Status::OK();
  }
  output.buffers.at(1) = arrow::SliceBuffer(source.buffers.at(1), source.offset * width, source.length * width);
  return arrow::Status::OK();
}

// Date64 stores milliseconds from the Unix epoch at precisely whole-day
// boundaries. Convert only those exact DAY values representable by Native
// DATE. A cast with truncation would change the user's calendar date.
arrow::Result<std::shared_ptr<arrow::ArrayData>> normalizeDate64(
    const std::shared_ptr<arrow::ArrayData>& source,
    const std::shared_ptr<arrow::MemoryPool>& pool, ColumnarImportUsage& usage) {
  constexpr int64_t millisPerDay = 86'400'000;
  arrow::Date64Array input(source);
  arrow::Date32Builder builder(pool.get());
  ARROW_RETURN_NOT_OK(builder.Reserve(input.length()));
  for (int64_t row = 0; row < input.length(); ++row) {
    if (input.IsNull(row)) {
      ARROW_RETURN_NOT_OK(builder.AppendNull());
      continue;
    }
    const auto millis = input.Value(row);
    const auto days = millis / millisPerDay;
    if (millis % millisPerDay != 0 || days < std::numeric_limits<int32_t>::min() ||
        days > std::numeric_limits<int32_t>::max()) {
      return arrow::Status::Invalid("Arrow Date64 is not an exact Native DATE");
    }
    ARROW_RETURN_NOT_OK(builder.Append(static_cast<int32_t>(days)));
  }
  ARROW_ASSIGN_OR_RAISE(auto converted, builder.Finish());
  auto output = converted->data()->Copy();
  for (auto& buffer : output->buffers) {
    if (!buffer) continue;
    usage.copiedBytes += buffer->size();
    buffer = memory::retainArrowBuffer(std::move(buffer), pool);
  }
  return output;
}

arrow::Result<std::shared_ptr<arrow::ArrayData>> normalizeData(
    const std::shared_ptr<arrow::ArrayData>& source,
    const std::shared_ptr<arrow::DataType>& normalized_type,
    const std::shared_ptr<arrow::MemoryPool>& pool,
    ColumnarImportUsage& usage) {
  if (source->type->id() == arrow::Type::DATE64 && normalized_type->id() == arrow::Type::DATE32) {
    return normalizeDate64(source, pool, usage);
  }
  auto output = source->Copy();
  output->type = normalized_type;
  const bool recodeDictionary = source->type->id() == arrow::Type::DICTIONARY &&
      static_cast<const arrow::DictionaryType&>(*source->type).index_type()->id() != arrow::Type::INT32;
  if (recodeDictionary) {
    auto dictionary = std::static_pointer_cast<arrow::DictionaryArray>(arrow::MakeArray(source));
    ARROW_ASSIGN_OR_RAISE(auto indices, dictionaryIndices32(*dictionary->indices(), pool.get()));
    // The Arrow builder owns exactly the visible indices and validity. Retain
    // the task pool for these new buffers; dictionary values are still shared.
    output->buffers = indices->data()->buffers;
    output->SetNullCount(indices->null_count());
    for (auto& buffer : output->buffers) {
      if (!buffer) continue;
      usage.copiedBytes += buffer->size();
      buffer = memory::retainArrowBuffer(std::move(buffer), pool);
    }
  } else {
    if (!output->buffers.empty()) {
      ARROW_ASSIGN_OR_RAISE(output->buffers.at(0),
          alignedBitmap(source->buffers.at(0), source->offset, source->length, pool, usage));
    }
    ARROW_RETURN_NOT_OK(normalizeOffsetBuffers(*source, *output, pool, usage));
  }
  if (source->type->id() == arrow::Type::FIXED_SIZE_LIST) {
    ARROW_RETURN_NOT_OK(normalizeFixedList(source, *output, pool, usage));
  } else if (source->type->id() == arrow::Type::LARGE_LIST) {
    ARROW_RETURN_NOT_OK(normalizeList<arrow::LargeListArray>(source, *output, pool, usage));
  } else if (source->type->id() == arrow::Type::LIST || source->type->id() == arrow::Type::MAP) {
    // Arrow MapArray inherits ListArray and uses the same int32 offset layout.
    ARROW_RETURN_NOT_OK(normalizeList<arrow::ListArray>(source, *output, pool, usage));
  } else {
    for (size_t index = 0; index < source->child_data.size(); ++index) {
      auto child = source->child_data[index];
      if (source->type->id() == arrow::Type::STRUCT) {
        child = child->Slice(source->offset, source->length);
        ARROW_ASSIGN_OR_RAISE(output->child_data[index],
            normalizeData(child, normalized_type->field(static_cast<int>(index))->type(), pool, usage));
      } else {
        // For other nested layouts the original normalizeType contract keeps
        // their parent type unchanged; preserve their independent child pass.
        ARROW_ASSIGN_OR_RAISE(auto child_type, normalizeType(child->type));
        ARROW_ASSIGN_OR_RAISE(output->child_data[index], normalizeData(child, child_type, pool, usage));
      }
    }
  }
  if (source->dictionary) {
    if (normalized_type->id() == arrow::Type::DICTIONARY) {
      const auto& dictionary = static_cast<const arrow::DictionaryType&>(*normalized_type);
      ARROW_ASSIGN_OR_RAISE(output->dictionary,
          normalizeData(source->dictionary, dictionary.value_type(), pool, usage));
    } else {
      ARROW_ASSIGN_OR_RAISE(auto value_type, normalizeType(source->dictionary->type));
      ARROW_ASSIGN_OR_RAISE(output->dictionary, normalizeData(source->dictionary, value_type, pool, usage));
    }
  }
  output->offset = 0;
  return output;
}
}  // namespace

arrow::Result<std::shared_ptr<arrow::Schema>> normalizeImportSchema(const arrow::Schema& schema) {
  arrow::FieldVector fields;
  for (const auto& field : schema.fields()) {
    ARROW_ASSIGN_OR_RAISE(auto type, normalizeType(field->type()));
    fields.push_back(field->WithType(std::move(type)));
  }
  return arrow::schema(std::move(fields), schema.metadata());
}

arrow::Result<std::shared_ptr<arrow::RecordBatch>> normalizeImportLayout(
    const arrow::RecordBatch& batch,
    const std::shared_ptr<arrow::MemoryPool>& pool,
    ColumnarImportUsage& usage) {
  if (!pool) return arrow::Status::Invalid("Columnar layout conversion requires its task allocator owner");
  ARROW_RETURN_NOT_OK(batch.ValidateFull());
  ARROW_ASSIGN_OR_RAISE(auto schema, normalizeImportSchema(*batch.schema()));
  arrow::ArrayVector columns;
  // The schema already contains the complete normalized type tree. Reuse
  // those child types during data conversion instead of recreating every
  // ancestor's entire subtree for each nested array in every batch.
  for (int index = 0; index < batch.num_columns(); ++index) {
    ARROW_ASSIGN_OR_RAISE(auto data,
        normalizeData(batch.column(index)->data(), schema->field(index)->type(), pool, usage));
    columns.push_back(arrow::MakeArray(std::move(data)));
  }
  auto output = arrow::RecordBatch::Make(std::move(schema), batch.num_rows(), std::move(columns));
  ARROW_RETURN_NOT_OK(output->ValidateFull());
  return output;
}
}  // namespace pangrova::columnar
