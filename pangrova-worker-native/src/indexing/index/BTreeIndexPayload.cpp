#include "indexing/index/BTreeIndexPayload.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace pangrova::index::btree {
namespace {

using Result = BTreeIndexReader::Result;

constexpr uint8_t kNullTag = 0;
constexpr uint8_t kStringTag = 1;
constexpr uint8_t kInt32Tag = 2;
constexpr uint8_t kInt64Tag = 3;
constexpr uint8_t kDoubleTag = 4;
constexpr uint8_t kFloatTag = 5;
constexpr uint8_t kShortTag = 6;
constexpr uint8_t kByteTag = 7;
constexpr uint8_t kBigDecimalTag = 8;
constexpr uint8_t kBigIntegerTag = 9;
constexpr uint8_t kUuidTag = 10;
constexpr uint8_t kCompositeTag = 11;
constexpr uint32_t kMaxCompositeComponents = 1024;

[[noreturn]] void malformed() {
  throw std::runtime_error("Malformed B-tree index payload");
}

class Input {
 public:
  explicit Input(std::string_view bytes) : bytes_(bytes) {}

  size_t remaining() const { return bytes_.size() - position_; }

  uint8_t readByte() {
    if (remaining() < 1) malformed();
    return static_cast<uint8_t>(bytes_[position_++]);
  }

  uint16_t readU16() {
    if (remaining() < 2) malformed();
    const auto* raw = reinterpret_cast<const unsigned char*>(bytes_.data() + position_);
    position_ += 2;
    return static_cast<uint16_t>((raw[0] << 8) | raw[1]);
  }

  uint32_t readU32() {
    if (remaining() < 4) malformed();
    const auto* raw = reinterpret_cast<const unsigned char*>(bytes_.data() + position_);
    position_ += 4;
    return (static_cast<uint32_t>(raw[0]) << 24) |
           (static_cast<uint32_t>(raw[1]) << 16) |
           (static_cast<uint32_t>(raw[2]) << 8) | raw[3];
  }

  int32_t readI32() { return std::bit_cast<int32_t>(readU32()); }

  int64_t readI64() {
    const auto high = readU32();
    const auto low = readU32();
    return std::bit_cast<int64_t>((static_cast<uint64_t>(high) << 32) | low);
  }

  double readDouble() { return std::bit_cast<double>(static_cast<uint64_t>(readI64())); }

  float readFloat() { return std::bit_cast<float>(readU32()); }

  std::string_view readBytes(size_t length) {
    if (length > remaining()) malformed();
    auto result = bytes_.substr(position_, length);
    position_ += length;
    return result;
  }

  void skip(size_t length) {
    if (length > remaining()) malformed();
    position_ += length;
  }

  std::u16string readModifiedUtf8() {
    const auto length = readU16();
    const auto bytes = readBytes(length);
    std::u16string result;
    result.reserve(length);
    size_t offset = 0;
    while (offset < bytes.size()) {
      const auto first = static_cast<uint8_t>(bytes[offset++]);
      if (first >= 0x01 && first <= 0x7f) {
        result.push_back(static_cast<char16_t>(first));
        continue;
      }
      if (first == 0xc0 && offset < bytes.size()
          && static_cast<uint8_t>(bytes[offset]) == 0x80) {
        ++offset;
        result.push_back(u'\0');
        continue;
      }
      if ((first & 0xe0) == 0xc0) {
        if (first < 0xc2 || offset >= bytes.size()) malformed();
        const auto second = static_cast<uint8_t>(bytes[offset++]);
        if ((second & 0xc0) != 0x80) malformed();
        const auto code = static_cast<uint32_t>(((first & 0x1f) << 6) | (second & 0x3f));
        result.push_back(static_cast<char16_t>(code));
        continue;
      }
      if ((first & 0xf0) == 0xe0) {
        if (offset + 1 >= bytes.size()) malformed();
        const auto second = static_cast<uint8_t>(bytes[offset++]);
        const auto third = static_cast<uint8_t>(bytes[offset++]);
        if ((second & 0xc0) != 0x80 || (third & 0xc0) != 0x80
            || (first == 0xe0 && second < 0xa0)) {
          malformed();
        }
        const auto code = static_cast<uint32_t>(((first & 0x0f) << 12)
            | ((second & 0x3f) << 6) | (third & 0x3f));
        result.push_back(static_cast<char16_t>(code));
        continue;
      }
      malformed();
    }
    return result;
  }

 private:
  std::string_view bytes_;
  size_t position_ = 0;
};

}  // namespace

std::u16string readUtf8(std::string_view bytes) {
  std::u16string result;
  size_t offset = 0;
  while (offset < bytes.size()) {
    const auto first = static_cast<uint8_t>(bytes[offset++]);
    if (first <= 0x7f) {
      result.push_back(static_cast<char16_t>(first));
      continue;
    }
    if ((first & 0xe0) == 0xc0) {
      if (first < 0xc2 || offset >= bytes.size()) malformed();
      const auto second = static_cast<uint8_t>(bytes[offset++]);
      if ((second & 0xc0) != 0x80) malformed();
      const auto code = static_cast<uint32_t>(((first & 0x1f) << 6) | (second & 0x3f));
      result.push_back(static_cast<char16_t>(code));
      continue;
    }
    if ((first & 0xf0) == 0xe0) {
      if (offset + 1 >= bytes.size()) malformed();
      const auto second = static_cast<uint8_t>(bytes[offset++]);
      const auto third = static_cast<uint8_t>(bytes[offset++]);
      const auto code = static_cast<uint32_t>(((first & 0x0f) << 12)
          | ((second & 0x3f) << 6) | (third & 0x3f));
      if ((second & 0xc0) != 0x80 || (third & 0xc0) != 0x80
          || code < 0x800 || (code >= 0xd800 && code <= 0xdfff)) {
        malformed();
      }
      result.push_back(static_cast<char16_t>(code));
      continue;
    }
    if ((first & 0xf8) == 0xf0) {
      if (offset + 2 >= bytes.size()) malformed();
      const auto second = static_cast<uint8_t>(bytes[offset++]);
      const auto third = static_cast<uint8_t>(bytes[offset++]);
      const auto fourth = static_cast<uint8_t>(bytes[offset++]);
      const auto code = static_cast<uint32_t>(((first & 0x07) << 18)
          | ((second & 0x3f) << 12) | ((third & 0x3f) << 6) | (fourth & 0x3f));
      if ((second & 0xc0) != 0x80 || (third & 0xc0) != 0x80
          || (fourth & 0xc0) != 0x80 || code < 0x10000 || code > 0x10ffff
          || (first == 0xf0 && second < 0x90) || (first == 0xf4 && second > 0x8f)) {
        malformed();
      }
      result.push_back(static_cast<char16_t>(0xd800 + ((code - 0x10000) >> 10)));
      result.push_back(static_cast<char16_t>(0xdc00 + ((code - 0x10000) & 0x3ff)));
      continue;
    }
    malformed();
  }
  return result;
}

std::optional<CompositeComponent> compositeComponent(const Key& key) {
  if (const auto* value = std::get_if<std::u16string>(&key)) return *value;
  if (const auto* value = std::get_if<int32_t>(&key)) return *value;
  if (const auto* value = std::get_if<int64_t>(&key)) return *value;
  return std::nullopt;
}

namespace {

std::optional<Key> parseKey(Input& input, bool allowComposite) {
  switch (input.readByte()) {
    case kNullTag:
      return std::nullopt;
    case kStringTag:
      return Key(input.readModifiedUtf8());
    case kInt32Tag:
      return Key(input.readI32());
    case kInt64Tag:
      return Key(input.readI64());
    case kDoubleTag:
      return Key(input.readDouble());
    case kFloatTag:
      return Key(input.readFloat());
    case kShortTag:
      input.skip(2);
      return Key(std::monostate{});
    case kByteTag:
      input.skip(1);
      return Key(std::monostate{});
    case kBigDecimalTag:
      input.skip(input.readU32());
      input.skip(4);
      return Key(std::monostate{});
    case kBigIntegerTag:
      input.skip(input.readU32());
      return Key(std::monostate{});
    case kUuidTag:
      input.skip(16);
      return Key(std::monostate{});
    case kCompositeTag: {
      if (!allowComposite) malformed();
      const auto count = input.readU32();
      if (count < 2 || count > kMaxCompositeComponents) malformed();
      CompositeKey tuple;
      tuple.components.reserve(count);
      bool qualified = true;
      for (uint32_t index = 0; index < count; ++index) {
        const auto component = parseKey(input, false);
        if (!component) malformed();
        auto value = compositeComponent(*component);
        if (!value) {
          qualified = false;
        } else {
          tuple.components.push_back(std::move(*value));
        }
      }
      if (!qualified) return Key(std::monostate{});
      return Key(std::move(tuple));
    }
    default:
      malformed();
  }
}

template <typename T>
int compareFloating(T left, T right) {
  if (std::isnan(left)) return std::isnan(right) ? 0 : 1;
  if (std::isnan(right)) return -1;
  if (left == right) {
    if (left == T{0} && std::signbit(left) != std::signbit(right)) {
      return std::signbit(left) ? -1 : 1;
    }
    return 0;
  }
  return left < right ? -1 : 1;
}

bool sameCompositeShape(const CompositeKey& left, const CompositeKey& right) {
  if (left.components.size() != right.components.size()) return false;
  for (size_t index = 0; index < left.components.size(); ++index) {
    if (left.components[index].index() != right.components[index].index()) return false;
  }
  return true;
}

template <typename TextCompare>
std::optional<int> compareComposite(const CompositeKey& left, const CompositeKey& right,
                                   TextCompare compareText) {
  if (!sameCompositeShape(left, right)) return std::nullopt;
  for (size_t index = 0; index < left.components.size(); ++index) {
    const auto& a = left.components[index];
    const auto& b = right.components[index];
    int comparison = 0;
    if (const auto* text = std::get_if<std::u16string>(&a)) {
      comparison = compareText(*text, std::get<std::u16string>(b));
    } else if (const auto* integer = std::get_if<int32_t>(&a)) {
      const auto value = std::get<int32_t>(b);
      comparison = *integer < value ? -1 : *integer > value ? 1 : 0;
    } else {
      const auto value = std::get<int64_t>(a);
      const auto other = std::get<int64_t>(b);
      comparison = value < other ? -1 : value > other ? 1 : 0;
    }
    if (comparison != 0) return comparison;
  }
  return 0;
}

// The serialized pages are ordered with Java Comparable semantics. Keep this
// comparator for integrity checks and do not use it to prove SQL absence.
std::optional<int> compareStoredKeys(const Key& left, const Key& right) {
  if (left.index() != right.index()) return std::nullopt;
  if (const auto* tuple = std::get_if<CompositeKey>(&left)) {
    return compareComposite(*tuple, std::get<CompositeKey>(right),
                            [](const auto& a, const auto& b) { return a.compare(b); });
  }
  if (const auto* a = std::get_if<std::u16string>(&left)) {
    const auto comparison = a->compare(*std::get_if<std::u16string>(&right));
    return comparison < 0 ? -1 : comparison > 0 ? 1 : 0;
  }
  if (const auto* a = std::get_if<int32_t>(&left)) {
    const auto b = *std::get_if<int32_t>(&right);
    return *a < b ? -1 : *a > b ? 1 : 0;
  }
  if (const auto* a = std::get_if<int64_t>(&left)) {
    const auto b = *std::get_if<int64_t>(&right);
    return *a < b ? -1 : *a > b ? 1 : 0;
  }
  if (const auto* a = std::get_if<double>(&left)) {
    return compareFloating(*a, *std::get_if<double>(&right));
  }
  if (const auto* a = std::get_if<float>(&left)) {
    return compareFloating(*a, *std::get_if<float>(&right));
  }
  if (const auto* a = std::get_if<bool>(&left)) {
    const auto b = *std::get_if<bool>(&right);
    return *a == b ? 0 : *a ? 1 : -1;
  }
  return std::nullopt;
}

// For valid Unicode scalar values, unsigned UTF-8 byte order (Velox StringView)
// is the code-point order. Java UTF-16 order instead sorts supplementary
// characters before part of the BMP. Reject unpaired surrogates before pruning.
uint32_t nextCodePoint(const std::u16string& value, size_t& offset) {
  const auto first = static_cast<uint32_t>(value[offset++]);
  if (first >= 0xd800 && first <= 0xdbff) {
    if (offset == value.size()) malformed();
    const auto second = static_cast<uint32_t>(value[offset++]);
    if (second < 0xdc00 || second > 0xdfff) malformed();
    return 0x10000 + ((first - 0xd800) << 10) + second - 0xdc00;
  }
  if (first >= 0xdc00 && first <= 0xdfff) malformed();
  return first;
}

void validateSqlText(const std::u16string& value) {
  size_t offset = 0;
  while (offset < value.size()) nextCodePoint(value, offset);
}

void validateSqlKey(const Key& key) {
  if (const auto* value = std::get_if<std::u16string>(&key)) {
    validateSqlText(*value);
  } else if (const auto* tuple = std::get_if<CompositeKey>(&key)) {
    if (tuple->components.size() < 2 || tuple->components.size() > kMaxCompositeComponents) malformed();
    for (const auto& component : tuple->components) {
      if (const auto* text = std::get_if<std::u16string>(&component)) validateSqlText(*text);
    }
  }
}

int compareSqlText(const std::u16string& a, const std::u16string& b) {
  size_t ai = 0, bi = 0;
  while (ai < a.size() && bi < b.size()) {
    const auto ac = nextCodePoint(a, ai);
    const auto bc = nextCodePoint(b, bi);
    if (ac != bc) return ac < bc ? -1 : 1;
  }
  return ai < a.size() ? 1 : bi < b.size() ? -1 : 0;
}

std::optional<int> compareSqlKeys(const Key& left, const Key& right) {
  if (left.index() != right.index()) return std::nullopt;
  if (const auto* tuple = std::get_if<CompositeKey>(&left)) {
    return compareComposite(*tuple, std::get<CompositeKey>(right), compareSqlText);
  }
  if (const auto* a = std::get_if<std::u16string>(&left)) {
    return compareSqlText(*a, std::get<std::u16string>(right));
  }
  // Velox equality and ordering treat the two signed zeros as equal; NaN
  // still compares equal to NaN and greater than all non-NaN values.
  if (const auto* a = std::get_if<double>(&left)) {
    if (*a == *std::get_if<double>(&right)) return 0;
  }
  if (const auto* a = std::get_if<float>(&left)) {
    if (*a == *std::get_if<float>(&right)) return 0;
  }
  return compareStoredKeys(left, right);
}

}  // namespace

bool sameKeyType(const Key& left, const Key& right) {
  if (left.index() != right.index() || std::holds_alternative<std::monostate>(left)) return false;
  if (const auto* a = std::get_if<CompositeKey>(&left)) {
    return sameCompositeShape(*a, std::get<CompositeKey>(right));
  }
  return true;
}

namespace {

bool validPredicate(const Predicate& predicate) {
  switch (predicate.kind) {
    case PredicateKind::kEqual:
      return !predicate.lower && !predicate.upper && predicate.values.size() == 1
          && sameKeyType(predicate.values.front(), predicate.values.front());
    case PredicateKind::kRange:
      if ((!predicate.lower && !predicate.upper) || !predicate.values.empty()) return false;
      if (predicate.lower && std::holds_alternative<CompositeKey>(*predicate.lower)) return false;
      if (predicate.upper && std::holds_alternative<CompositeKey>(*predicate.upper)) return false;
      return (!predicate.lower || sameKeyType(*predicate.lower, *predicate.lower))
          && (!predicate.upper || sameKeyType(*predicate.upper, *predicate.upper))
          && (!predicate.lower || !predicate.upper || sameKeyType(*predicate.lower, *predicate.upper));
    case PredicateKind::kInList:
      if (predicate.lower || predicate.upper || predicate.values.empty()
          || std::holds_alternative<CompositeKey>(predicate.values.front())) return false;
      for (const auto& key : predicate.values) {
        if (!sameKeyType(predicate.values.front(), key)) return false;
      }
      return true;
    case PredicateKind::kIsNull:
    case PredicateKind::kIsNotNull:
      return !predicate.lower && !predicate.upper && predicate.values.empty();
  }
  return false;
}

// Called only after predicate and stored key types have been qualified.
bool sqlLess(const Key& left, const Key& right) {
  return compareSqlKeys(left, right).value() < 0;
}

bool matches(const Key& key, const Predicate& predicate) {
  switch (predicate.kind) {
    case PredicateKind::kEqual:
      return compareSqlKeys(key, predicate.values.front()) == 0;
    case PredicateKind::kRange: {
      if (predicate.lower) {
        const auto comparison = compareSqlKeys(key, *predicate.lower);
        if (!comparison || (predicate.lowerInclusive ? *comparison < 0 : *comparison <= 0)) {
          return false;
        }
      }
      if (predicate.upper) {
        const auto comparison = compareSqlKeys(key, *predicate.upper);
        return comparison && (predicate.upperInclusive ? *comparison <= 0 : *comparison < 0);
      }
      return true;
    }
    case PredicateKind::kInList:
      return std::binary_search(predicate.values.begin(), predicate.values.end(), key, sqlLess);
    case PredicateKind::kIsNull:
      return false;
    case PredicateKind::kIsNotNull:
      return true;
  }
  return false;
}

Key requireKey(const std::optional<Key>& key) {
  if (!key || std::holds_alternative<std::monostate>(*key)) malformed();
  return *key;
}

}  // namespace

BTreeIndexReader::Result evaluatePayload(std::string_view payload, Predicate query) {
  try {
    if (!validPredicate(query) || query.kind == PredicateKind::kIsNull) return Result::kUnknown;
    for (const auto& key : query.values) validateSqlKey(key);
    // The protocol reader transfers ownership: prepare the IN values once
    // in place. Stored pages remain checked in their original Java ordering.
    if (query.kind == PredicateKind::kInList) {
      std::sort(query.values.begin(), query.values.end(), sqlLess);
    }
    if (query.lower) validateSqlKey(*query.lower);
    if (query.upper) validateSqlKey(*query.upper);
    const Key* queryKey = query.lower ? &*query.lower : query.upper ? &*query.upper
        : query.values.empty() ? nullptr : &query.values.front();
    Input input(payload);
    const auto storePositions = input.readByte();
    if (storePositions > 1) malformed();
    const auto pageCount = input.readU32();
    if (pageCount > input.remaining() / 7) malformed();

    bool sawKey = false;
    bool mayMatch = false;
    std::optional<Key> previousPageMaximum;
    for (uint32_t page = 0; page < pageCount; ++page) {
      const auto keyCount = input.readU32();
      if (keyCount == 0 || keyCount > input.remaining()) malformed();
      std::optional<Key> first;
      std::optional<Key> previous;
      for (uint32_t index = 0; index < keyCount; ++index) {
        auto key = requireKey(parseKey(input, true));
        validateSqlKey(key);
        if (queryKey && !sameKeyType(key, *queryKey)) {
          return Result::kUnknown;
        }
        if (!first.has_value()) first = key;
        if (previous.has_value()) {
          const auto comparison = compareStoredKeys(*previous, key);
          if (!comparison || *comparison > 0) malformed();
        }
        if (!mayMatch && queryKey && matches(key, query)) mayMatch = true;
        previous = std::move(key);
        sawKey = true;
      }
      const auto minimum = requireKey(parseKey(input, true));
      const auto maximum = requireKey(parseKey(input, true));
      const auto minimumComparison = first ? compareStoredKeys(minimum, *first) : std::nullopt;
      const auto maximumComparison = previous ? compareStoredKeys(maximum, *previous) : std::nullopt;
      if (!minimumComparison || *minimumComparison != 0
          || !maximumComparison || *maximumComparison != 0) {
        malformed();
      }
      if (previousPageMaximum) {
        const auto pageComparison = compareStoredKeys(*previousPageMaximum, minimum);
        if (!pageComparison || *pageComparison > 0) malformed();
      }
      previousPageMaximum = maximum;
      if (storePositions != 0) {
        for (uint32_t index = 0; index < keyCount; ++index) {
          const auto positions = input.readU32();
          if (positions > input.remaining() / 4) malformed();
          input.skip(static_cast<size_t>(positions) * 4);
        }
      }
    }
    if (input.remaining() != 0 || !sawKey) return Result::kUnknown;
    if (query.kind == PredicateKind::kIsNotNull) return Result::kMayMatch;
    return mayMatch ? Result::kMayMatch : Result::kProvenAbsent;
  } catch (const std::exception& failure) {
    return Result::kUnknown;
  }
}

}  // namespace pangrova::index::btree
