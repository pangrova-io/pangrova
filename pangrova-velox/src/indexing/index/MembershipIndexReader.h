#pragma once

#include <string>
#include <string_view>

namespace pangrova::protocol::v2 {
class ComparableValue;
class IndexPredicate;
}

namespace pangrova::index::scalar {

/// The exact keys shared by HashStrategyProvider and BloomFilterStrategyProvider.
bool canonicalValue(const protocol::v2::ComparableValue& value, std::string& result);

/// Only a complete published dictionary can exclude all equality candidates.
bool bitmapExcludes(std::string_view payload, const protocol::v2::IndexPredicate& predicate);
bool hashExcludes(std::string_view payload, const protocol::v2::IndexPredicate& predicate);

}  // namespace pangrova::index::scalar
