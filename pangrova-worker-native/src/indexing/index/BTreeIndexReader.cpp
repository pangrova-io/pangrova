#include "indexing/index/BTreeIndexReader.h"

#include <exception>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <variant>

#include "indexing/index/BTreeIndexPayload.h"
#include "indexing/index/ScalarIndexInput.h"
#include "pangrova/protocol/v2/connector.pb.h"

namespace pangrova::index {
namespace {

namespace proto = pangrova::protocol::v2;
using btree::CompositeKey;
using btree::Key;
using btree::Predicate;
using btree::PredicateKind;
using btree::compositeComponent;
using scalar::readUtf8;
using btree::sameKeyType;

std::optional<Key> parseProtoKey(const proto::ComparableValue& value) {
  switch (value.value_case()) {
    case proto::ComparableValue::kStringValue:
      return Key(readUtf8(value.string_value()));
    case proto::ComparableValue::kInt32Value:
      return Key(value.int32_value());
    case proto::ComparableValue::kInt64Value:
      return Key(value.int64_value());
    case proto::ComparableValue::kDoubleValue:
      return Key(value.double_value());
    case proto::ComparableValue::kFloatValue:
      return Key(value.float_value());
    case proto::ComparableValue::kBoolValue:
      return Key(value.bool_value());
    default:
      return std::nullopt;
  }
}

std::optional<Predicate> parsePredicate(const proto::IndexPredicate& predicate) {
  if (predicate.column().empty()) return std::nullopt;
  switch (predicate.predicate_case()) {
    case proto::IndexPredicate::kCompositeEqual: {
      const auto& tuple = predicate.composite_equal();
      if (tuple.columns_size() < 2 || tuple.columns_size() > 1024
          || tuple.columns_size() != tuple.values_size() || tuple.columns(0) != predicate.column()) {
        return std::nullopt;
      }
      std::unordered_set<std::string> names;
      CompositeKey key;
      key.components.reserve(tuple.values_size());
      for (int index = 0; index < tuple.values_size(); ++index) {
        const auto& column = tuple.columns(index);
        if (column.find_first_not_of(" \t\r\n\f\v") == std::string::npos
            || !names.insert(column).second) return std::nullopt;
        readUtf8(column);
        const auto value = parseProtoKey(tuple.values(index));
        if (!value) return std::nullopt;
        auto component = compositeComponent(*value);
        if (!component) return std::nullopt;
        key.components.push_back(std::move(*component));
      }
      return Predicate{PredicateKind::kEqual, {Key(std::move(key))}, std::nullopt, std::nullopt, false, false};
    }
    case proto::IndexPredicate::kEqualTo: {
      auto value = parseProtoKey(predicate.equal_to().value());
      if (!value || std::holds_alternative<std::monostate>(*value)) return std::nullopt;
      return Predicate{PredicateKind::kEqual, {*value}, std::nullopt, std::nullopt, false, false};
    }
    case proto::IndexPredicate::kRangeQuery: {
      const auto& range = predicate.range_query();
      if (!range.has_lower() && !range.has_upper()) return std::nullopt;
      Predicate result{PredicateKind::kRange, {}, std::nullopt, std::nullopt,
                       range.lower_inclusive(), range.upper_inclusive()};
      if (range.has_lower()) {
        auto lower = parseProtoKey(range.lower());
        if (!lower || std::holds_alternative<std::monostate>(*lower)) return std::nullopt;
        result.lower = *lower;
      }
      if (range.has_upper()) {
        auto upper = parseProtoKey(range.upper());
        if (!upper || std::holds_alternative<std::monostate>(*upper)
            || (result.lower && !sameKeyType(*result.lower, *upper))) {
          return std::nullopt;
        }
        result.upper = *upper;
      }
      return result;
    }
    case proto::IndexPredicate::kInList: {
      if (predicate.in_list().values_size() == 0) return std::nullopt;
      Predicate result{PredicateKind::kInList, {}, std::nullopt, std::nullopt, false, false};
      for (const auto& value : predicate.in_list().values()) {
        auto key = parseProtoKey(value);
        if (!key || std::holds_alternative<std::monostate>(*key)
            || (!result.values.empty() && !sameKeyType(result.values.front(), *key))) {
          return std::nullopt;
        }
        result.values.push_back(std::move(*key));
      }
      return result;
    }
    case proto::IndexPredicate::kIsNull:
      return Predicate{PredicateKind::kIsNull, {}, std::nullopt, std::nullopt, false, false};
    case proto::IndexPredicate::kIsNotNull:
      return Predicate{PredicateKind::kIsNotNull, {}, std::nullopt, std::nullopt, false, false};
    default:
      return std::nullopt;
  }
}

}  // namespace

BTreeIndexReader::Result BTreeIndexReader::evaluate(
    std::string_view payload, const proto::IndexPredicate& predicate) {
  try {
    auto parsed = parsePredicate(predicate);
    return parsed ? btree::evaluatePayload(payload, std::move(*parsed)) : Result::kUnknown;
  } catch (const std::exception&) {
    return Result::kUnknown;
  }
}

}  // namespace pangrova::index
