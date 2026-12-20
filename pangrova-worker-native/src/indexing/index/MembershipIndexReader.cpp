#include "indexing/index/MembershipIndexReader.h"

#include <cstdint>
#include <unordered_set>

#include "indexing/index/ScalarIndexInput.h"
#include "pangrova/protocol/v2/connector.pb.h"

namespace pangrova::index::scalar {
namespace proto = pangrova::protocol::v2;

bool canonicalValue(const proto::ComparableValue& value, std::string& result) {
  switch (value.value_case()) {
    case proto::ComparableValue::kStringValue:
      result = value.string_value();
      return true;
    case proto::ComparableValue::kInt64Value:
      result = std::to_string(value.int64_value());
      return true;
    case proto::ComparableValue::kInt32Value:
      result = std::to_string(value.int32_value());
      return true;
    case proto::ComparableValue::kBoolValue:
      result = value.bool_value() ? "true" : "false";
      return true;
    default:
      // Floating-point decimal canonicalization must exactly match Java's
      // IndexValueNormalizer before it can participate in safe pruning.
      return false;
  }
}

namespace {

template <typename Add>
bool collectKeys(const proto::IndexPredicate& predicate, Add add) {
  if (predicate.column().empty()) return false;
  if (predicate.has_equal_to()) return add(predicate.equal_to().value());
  if (!predicate.has_in_list() || predicate.in_list().values_size() == 0 ||
      predicate.in_list().values_size() > 1024) return false;
  for (const auto& value : predicate.in_list().values()) {
    if (!add(value)) return false;
  }
  return true;
}

// HashStrategyProvider stores a seeded 64-bit fingerprint per occupied
// slot. A collision retains the split. The slot address is not evidence.
uint64_t fingerprint(std::string_view key) {
  uint64_t h = 0x517cc1b727220a95ULL;
  for (unsigned char c : key) {
    h = (h ^ c) * 0x100000001b3ULL;
  }
  h ^= h >> 33;
  h *= 0xc4ceb9fe1a85ec53ULL;
  return h ^ (h >> 33);
}

}  // namespace

bool hashExcludes(std::string_view payload, const proto::IndexPredicate& predicate) {
  if (payload.size() < 12) return false;
  Input input(payload);
  const auto entries = input.readU32();
  const auto capacity = input.readU32();
  const auto size = input.readU32();
  if (capacity < 16 || (capacity & (capacity - 1)) != 0 || entries >= capacity ||
      size != input.remaining() || size != uint64_t{capacity} * 9) return false;

  std::unordered_set<uint64_t> keys;
  if (!collectKeys(predicate, [&](const auto& value) {
        std::string key;
        if (!canonicalValue(value, key)) return false;
        keys.insert(fingerprint(key));
        return true;
      })) return false;
  uint32_t occupied = 0;
  while (input.remaining()) {
    const auto state = input.readByte();
    const auto value = static_cast<uint64_t>(input.readI64());
    if (state == 0 && value == 0) continue;
    if (state != 1 || keys.contains(value)) return false;
    ++occupied;
  }
  return occupied == entries;
}

bool bitmapExcludes(std::string_view payload, const proto::IndexPredicate& predicate) {
  if (payload.size() < 5) return false;
  Input input(payload);
  if (input.readByte() != 0) return false;  // Partial dictionaries omit keys.
  const auto entries = input.readU32();
  std::unordered_set<std::u16string> strings;
  std::unordered_set<int64_t> integers;
  if (!collectKeys(predicate, [&](const auto& value) {
        if (value.has_string_value()) strings.insert(readUtf8(value.string_value()));
        else if (value.has_int32_value()) integers.insert(value.int32_value());
        else if (value.has_int64_value()) integers.insert(value.int64_value());
        else return false;
        return strings.empty() || integers.empty();
      })) return false;
  // SerdeCodec uses modified UTF-8 strings and canonical Long integers.
  // Only the complete key set matters here. Row positions stay opaque.
  for (uint32_t i = 0; i < entries; ++i) {
    const auto tag = input.readByte();
    if (tag == 1 && !strings.empty()) {
      if (strings.contains(input.readModifiedUtf8())) return false;
    } else if (tag == 3 && !integers.empty()) {
      if (integers.contains(input.readI64())) return false;
    } else {
      return false;
    }
    const auto length = input.readU32();
    if (length <= 8 || input.readU32() != 0x4152424d || input.readU32() != 1) return false;
    input.skip(length - 8);
  }
  return input.remaining() == 0;
}

}  // namespace pangrova::index::scalar
