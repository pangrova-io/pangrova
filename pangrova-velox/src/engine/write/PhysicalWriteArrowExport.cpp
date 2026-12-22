#include "engine/write/PhysicalWriteArrowExport.h"

#include <arrow/array.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/memory_pool.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <vector>

namespace pangrova::write {
namespace {

uint64_t nanosPerUnit(arrow::TimeUnit::type unit) {
  switch (unit) {
    case arrow::TimeUnit::SECOND: return 1'000'000'000;
    case arrow::TimeUnit::MILLI: return 1'000'000;
    case arrow::TimeUnit::MICRO: return 1'000;
    case arrow::TimeUnit::NANO: return 1;
  }
  throw std::invalid_argument("Unknown allocated physical timestamp unit");
}

std::shared_ptr<arrow::ArrayData> bindData(
    const std::shared_ptr<arrow::ArrayData>& source,
    const std::shared_ptr<arrow::DataType>& target, bool encoded_timestamps);

std::shared_ptr<arrow::Field> bindChild(
    const std::shared_ptr<arrow::ArrayData>& source,
    const std::shared_ptr<arrow::Field>& target,
    std::shared_ptr<arrow::ArrayData>& output, bool encoded_timestamps) {
  output = bindData(source, target->type(), encoded_timestamps);
  return target->WithType(output->type);
}

void bindStruct(
    arrow::ArrayData& output, const arrow::StructType& target, bool encoded_timestamps) {
  if (output.child_data.size() != static_cast<size_t>(target.num_fields())) {
    throw std::invalid_argument("Physical ROW child count differs from output");
  }
  arrow::FieldVector fields;
  for (int i = 0; i < target.num_fields(); ++i) {
    fields.push_back(bindChild(output.child_data[i], target.field(i),
        output.child_data[i], encoded_timestamps));
  }
  output.type = arrow::struct_(std::move(fields));
}

void bindList(arrow::ArrayData& output,
    const arrow::BaseListType& target, bool encoded_timestamps) {
  if (output.child_data.size() != 1) {
    throw std::invalid_argument("Physical ARRAY must retain its one value child");
  }
  auto field = bindChild(output.child_data[0], target.value_field(),
      output.child_data[0], encoded_timestamps);
  if (output.type->id() == arrow::Type::LIST) {
    output.type = arrow::list(std::move(field));
  } else {
    const auto& source = static_cast<const arrow::FixedSizeListType&>(*output.type);
    if (target.id() != arrow::Type::FIXED_SIZE_LIST || source.list_size() !=
        static_cast<const arrow::FixedSizeListType&>(target).list_size()) {
      throw std::invalid_argument("Physical fixed ARRAY dimension/layout differs");
    }
    output.type = arrow::fixed_size_list(std::move(field), source.list_size());
  }
}

void bindMap(arrow::ArrayData& output, const arrow::MapType& target) {
  const auto& source = static_cast<const arrow::MapType&>(*output.type);
  if (source.keys_sorted() != target.keys_sorted() || output.child_data.size() != 1) {
    throw std::invalid_argument("Physical MAP layout/order differs from output");
  }
  auto entries = bindChild(output.child_data[0], target.value_field(),
      output.child_data[0], false);
  auto result = arrow::MapType::Make(std::move(entries), target.keys_sorted());
  if (!result.ok()) {
    throw std::invalid_argument("Invalid physical MAP metadata: " + result.status().ToString());
  }
  output.type = *result;
}

std::shared_ptr<arrow::ArrayData> bindData(
    const std::shared_ptr<arrow::ArrayData>& source,
    const std::shared_ptr<arrow::DataType>& target, bool encoded_timestamps) {
  // Copy() retains the original buffers, offsets, lengths, validity bitmap and
  // child owners. No values are flattened, numerically cast, or reconstructed.
  auto output = source->Copy();
  if (source->type->id() == arrow::Type::STRUCT && target->id() == arrow::Type::STRUCT) {
    bindStruct(*output, static_cast<const arrow::StructType&>(*target), encoded_timestamps);
  } else if ((source->type->id() == arrow::Type::LIST ||
      source->type->id() == arrow::Type::FIXED_SIZE_LIST) &&
      (target->id() == arrow::Type::LIST || target->id() == arrow::Type::FIXED_SIZE_LIST)) {
    bindList(*output, static_cast<const arrow::BaseListType&>(*target), encoded_timestamps);
  } else if (source->type->id() == arrow::Type::MAP && target->id() == arrow::Type::MAP) {
    bindMap(*output, static_cast<const arrow::MapType&>(*target));
  } else if (encoded_timestamps && target->id() == arrow::Type::TIMESTAMP) {
    if (source->type->id() != arrow::Type::INT64) {
      throw std::invalid_argument("Physical nested timestamp requires its explicit encoded leaf");
    }
    // Only the caller's explicitly encoded timestamp leaves have this
    // representation. Their exact unit is already present in the int64
    // buffer; bind its Arrow type without rescaling or copying any value.
    output->type = target;
  } else if (!source->type->Equals(target)) {
    throw std::invalid_argument("Physical scalar layout differs; coercion is forbidden");
  }
  return output;
}

}  // namespace

PhysicalTimestampEncoder::PhysicalTimestampEncoder(
    const std::shared_ptr<arrow::DataType>& target, int32_t declared_precision)
    : unit_(0), precision_(1) {
  if (!target || target->id() != arrow::Type::TIMESTAMP ||
      declared_precision < 0 || declared_precision > 9) {
    throw std::invalid_argument("Physical timestamp requires its complete unit and precision");
  }
  const auto& timestamp = static_cast<const arrow::TimestampType&>(*target);
  // Paimon uses a timezone-free wall timestamp or its explicit UTC instant.
  if (!timestamp.timezone().empty() && timestamp.timezone() != "UTC") {
    throw std::invalid_argument("Physical timestamp timezone differs from the declared SDK representation");
  }
  unit_ = nanosPerUnit(timestamp.unit());
  for (int32_t digits = declared_precision; digits < 9; ++digits) precision_ *= 10;
}

int64_t PhysicalTimestampEncoder::encode(const PhysicalTimestampValue& value) const {
  if (value.nanos >= 1'000'000'000 || value.nanos % precision_ != 0 ||
      value.nanos % unit_ != 0) {
    throw std::invalid_argument("Physical timestamp cannot retain its declared precision");
  }
  const auto encoded = static_cast<__int128_t>(value.seconds) *
      (1'000'000'000 / unit_) + value.nanos / unit_;
  if (encoded < std::numeric_limits<int64_t>::min() ||
      encoded > std::numeric_limits<int64_t>::max()) {
    throw std::overflow_error("Physical timestamp exceeds its allocated Arrow unit");
  }
  return static_cast<int64_t>(encoded);
}

std::shared_ptr<arrow::Array> buildPhysicalTimestampColumn(
    const std::shared_ptr<arrow::DataType>& target, int32_t declared_precision,
    int64_t rows, arrow::MemoryPool* pool,
    const std::function<std::optional<PhysicalTimestampValue>(int64_t)>& read) {
  if (rows < 0 || !pool || !read) {
    throw std::invalid_argument("Physical timestamp requires its task allocator and rows");
  }
  const PhysicalTimestampEncoder encoder(target, declared_precision);
  arrow::TimestampBuilder builder(target, pool);
  const auto check = [](const arrow::Status& status) {
    if (!status.ok()) throw std::runtime_error("Physical timestamp export failed: " + status.ToString());
  };
  check(builder.Reserve(rows));
  for (int64_t row = 0; row < rows; ++row) {
    if (const auto value = read(row)) {
      check(builder.Append(encoder.encode(*value)));
    } else {
      check(builder.AppendNull());
    }
  }
  auto result = builder.Finish();
  check(result.status());
  return *result;
}

std::shared_ptr<arrow::RecordBatch> bindPhysicalWriteMetadata(
    const arrow::RecordBatch& source, const arrow::Schema& target,
    std::span<const int> encoded_timestamp_columns) {
  if (source.num_columns() != target.num_fields() || source.num_columns() == 0) {
    throw std::invalid_argument("Physical write requires the complete allocated output schema");
  }
  if (!std::is_sorted(encoded_timestamp_columns.begin(), encoded_timestamp_columns.end()) ||
      std::adjacent_find(encoded_timestamp_columns.begin(), encoded_timestamp_columns.end()) !=
          encoded_timestamp_columns.end() ||
      (!encoded_timestamp_columns.empty() && (encoded_timestamp_columns.front() < 0 ||
          encoded_timestamp_columns.back() >= source.num_columns()))) {
    throw std::invalid_argument("Invalid physical encoded timestamp column ordinals");
  }
  arrow::FieldVector fields;
  arrow::ArrayVector columns;
  for (int i = 0; i < source.num_columns(); ++i) {
    auto data = bindData(source.column(i)->data(), target.field(i)->type(),
        std::binary_search(encoded_timestamp_columns.begin(), encoded_timestamp_columns.end(), i));
    fields.push_back(target.field(i)->WithType(data->type));
    columns.push_back(arrow::MakeArray(std::move(data)));
  }
  auto output = arrow::RecordBatch::Make(
      arrow::schema(std::move(fields), target.metadata()), source.num_rows(), std::move(columns));
  auto status = output->ValidateFull();
  if (!status.ok()) {
    throw std::invalid_argument("Invalid physical write buffers: " + status.ToString());
  }
  return output;
}

}  // namespace pangrova::write
