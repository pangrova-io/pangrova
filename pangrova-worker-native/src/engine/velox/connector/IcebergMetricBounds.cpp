#include "engine/velox/connector/IcebergMetricBounds.h"

#include <bit>
#include <charconv>
#include <mutex>
#include <type_traits>
#include <stdexcept>

#include "arrow/util/utf8.h"
#include "capabilities/capability/CanonicalPhysicalTypes.h"
#include "velox/functions/prestosql/types/UuidType.h"
#include "velox/type/DecimalUtil.h"
#include "velox/type/Timestamp.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::velox {
namespace {
using namespace facebook::velox;

int parameter(std::string_view text) {
  while (text.starts_with(' ')) text.remove_prefix(1);
  int value = -1;
  auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
  if (error != std::errc{} || end != text.data() + text.size() || value < 0) {
    throw std::runtime_error("Invalid Iceberg bound type parameter");
  }
  return value;
}

template <typename T>
T little(std::string_view bytes) {
  if (bytes.size() != sizeof(T)) throw std::runtime_error("Invalid Iceberg scalar bound width");
  using Bits = std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>;
  Bits bits = 0;
  for (size_t i = 0; i < bytes.size(); ++i) {
    bits |= static_cast<Bits>(static_cast<uint8_t>(bytes[i])) << (8 * i);
  }
  return std::bit_cast<T>(bits);
}

int128_t signedBigEndian(std::string_view bytes) {
  if (bytes.empty() || bytes.size() > 16) throw std::runtime_error("Invalid Iceberg decimal bound width");
  __uint128_t bits = (static_cast<uint8_t>(bytes.front()) & 0x80) ? ~__uint128_t{0} : 0;
  for (char byte : bytes) bits = (bits << 8) | static_cast<uint8_t>(byte);
  return std::bit_cast<int128_t>(bits);
}
}  // namespace

void validateIcebergMetricType(std::string_view type, const facebook::velox::TypePtr& output) {
  using namespace facebook::velox;
  bool matches = false;
  if (type == "boolean") matches = output->equivalent(*BOOLEAN());
  else if (type == "int") matches = output->equivalent(*INTEGER());
  else if (type == "long") matches = output->equivalent(*BIGINT());
  else if (type == "float") matches = output->equivalent(*REAL());
  else if (type == "double") matches = output->equivalent(*DOUBLE());
  else if (type == "string") matches = output->equivalent(*VARCHAR());
  else if (type == "binary") matches = output->equivalent(*VARBINARY());
  else if (type == "date") matches = output->isDate();
  else if (type == "time") matches = output->equivalent(*capability::canonicalTimeType(6));
  else if (type == "timestamp" || type == "timestamptz" || type == "timestamp_ns" || type == "timestamptz_ns") {
    matches = output->kind() == TypeKind::TIMESTAMP;
  } else if (type == "uuid") matches = isUuidType(output);
  else if (type.starts_with("fixed[") && type.ends_with(']')) {
    matches = parameter(type.substr(6, type.size() - 7)) > 0 && output->equivalent(*VARBINARY());
  } else if (type.starts_with("decimal(") && type.ends_with(')') && output->isDecimal()) {
    const auto comma = type.find(',');
    if (comma != std::string_view::npos) {
      const auto [precision, scale] = getDecimalPrecisionScale(*output);
      matches = parameter(type.substr(8, comma - 8)) == precision &&
          parameter(type.substr(comma + 1, type.size() - comma - 2)) == scale;
    }
  }
  if (!matches) throw std::runtime_error("Incompatible Iceberg readable metric bound: " + std::string(type));
}

void setIcebergMetricBound(std::string_view type, std::string_view bytes,
    const facebook::velox::VectorPtr& output, facebook::velox::vector_size_t row) {
  using namespace facebook::velox;
  if (type == "boolean") {
    if (bytes.size() != 1) throw std::runtime_error("Invalid Iceberg boolean bound");
    output->asFlatVector<bool>()->set(row, bytes[0] != 0);
  } else if (type == "int" || type == "date") {
    output->asFlatVector<int32_t>()->set(row, little<int32_t>(bytes));
  } else if (type == "long" || type == "time") {
    const int64_t value = type == "long" && bytes.size() == 4 ? little<int32_t>(bytes) : little<int64_t>(bytes);
    if (type == "time" && (value < 0 || value >= 86'400'000'000)) {
      throw std::runtime_error("Iceberg time bound is outside one day");
    }
    output->asFlatVector<int64_t>()->set(row, value);
  } else if (type == "float") {
    output->asFlatVector<float>()->set(row, little<float>(bytes));
  } else if (type == "double") {
    output->asFlatVector<double>()->set(row, bytes.size() == 4 ? little<float>(bytes) : little<double>(bytes));
  } else if (type.starts_with("timestamp")) {
    const auto value = little<int64_t>(bytes);
    output->asFlatVector<Timestamp>()->set(row, type.ends_with("_ns")
        ? Timestamp::fromNanos(value) : Timestamp::fromMicros(value));
  } else if (type == "uuid") {
    if (bytes.size() != 16) throw std::runtime_error("Invalid Iceberg UUID bound");
    output->asFlatVector<int128_t>()->set(row, signedBigEndian(bytes));
  } else if (output->type()->isDecimal()) {
    const auto value = signedBigEndian(bytes);
    const auto precision = getDecimalPrecisionScale(*output->type()).first;
    if (value <= -DecimalUtil::kPowersOfTen[precision] || value >= DecimalUtil::kPowersOfTen[precision]) {
      throw std::runtime_error("Iceberg decimal bound exceeds precision");
    }
    if (output->type()->isShortDecimal()) output->asFlatVector<int64_t>()->set(row, static_cast<int64_t>(value));
    else output->asFlatVector<int128_t>()->set(row, value);
  } else {
    if (type == "string") {
      static std::once_flag initialized;
      std::call_once(initialized, arrow::util::InitializeUTF8);
      if (!arrow::util::ValidateUTF8(bytes)) throw std::runtime_error("Invalid UTF-8 Iceberg bound");
    }
    if (type.starts_with("fixed[") && bytes.size() != static_cast<size_t>(parameter(type.substr(6, type.size() - 7)))) {
      throw std::runtime_error("Invalid Iceberg fixed bound width");
    }
    output->asFlatVector<StringView>()->set(row, StringView(bytes.data(), bytes.size()));
  }
}

}  // namespace pangrova::velox
