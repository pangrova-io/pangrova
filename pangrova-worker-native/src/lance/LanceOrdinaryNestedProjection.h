#pragma once

#include "StructuralContractIdentities.h"
#include "engine/velox/serde/CanonicalArrowSchema.h"

#include <arrow/array.h>
#include <arrow/type.h>
#include <memory>
#include <stdexcept>
#include <string>

namespace pangrova::lance {

// Only the complete generated ordinal sequence identifies an anonymous
// computed ROW. A mixed, reordered or foreign physical schema must fail.
inline void requireOrdinaryChildNames(const arrow::DataType& actual, const arrow::DataType& expected) {
  if (actual.id() != expected.id() || actual.num_fields() != expected.num_fields() ||
      actual.id() == arrow::Type::MAP) {
    throw std::invalid_argument("Ordinary nested value differs from the allocated layout");
  }
  bool exact = true;
  bool computed = actual.id() == arrow::Type::STRUCT;
  for (int i = 0; i < actual.num_fields(); ++i) {
    const auto& child = actual.field(i);
    const auto& target = expected.field(i);
    exact = exact && child->name() == target->name();
    computed = computed && child->name() ==
        std::string(capability::generated::anonymousComputedFieldPrefix) + std::to_string(i);
    requireOrdinaryChildNames(*child->type(), *target->type());
  }
  if (!exact && !computed) throw std::invalid_argument("Ordinary nested field names differ from the allocation");
}

// Reuse the canonical zero-copy bridge only after proving the declared
// identities. It independently rejects incompatible scalar or buffer layouts.
inline std::shared_ptr<arrow::RecordBatch> bindOrdinaryNestedProjection(
    const std::shared_ptr<arrow::RecordBatch>& batch, const std::shared_ptr<arrow::Schema>& target) {
  if (!batch || !target || batch->num_columns() != target->num_fields() ||
      batch->schema()->field_names() != target->field_names()) {
    throw std::invalid_argument("Ordinary nested input columns differ from the allocation");
  }
  for (int i = 0; i < target->num_fields(); ++i) {
    requireOrdinaryChildNames(*batch->column(i)->type(), *target->field(i)->type());
  }
  return velox::bindCanonicalArrowSchema(batch, target);
}

}  // namespace pangrova::lance
