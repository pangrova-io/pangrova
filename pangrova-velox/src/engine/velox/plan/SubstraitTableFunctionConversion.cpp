// Registered table functions consume the one complete canonical output schema.
#include "engine/velox/plan/VeloxPlanConverter.h"

#include "StructuralContractIdentities.h"
#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "engine/velox/plan/CanonicalOrdinalIdentity.h"
#include "engine/velox/plan/TableFunctionNode.h"
#include "engine/velox/plan/TemporalMatchOperator.h"
#include "engine/velox/runtime/NativeEngineLifecycle.h"
#include "engine/velox/runtime/TableFunctionRegistry.h"

namespace pangrova::velox {
namespace {
using namespace facebook::velox;
}  // namespace

std::shared_ptr<const facebook::velox::core::PlanNode>
VeloxPlanConverter::convertExtensionMultiRel(
    const substrait::ExtensionMultiRel& relation,
    const std::vector<split::SplitConfig>& splits) {
  protocol::v2::RelationDetailEnvelope envelope;
  if (!relation.detail().UnpackTo(&envelope) || envelope.schema_version() != 1 ||
      !envelope.has_temporal_match() || relation.inputs_size() != 2 || relation.common().has_emit()) {
    throw std::runtime_error("Unsupported multi-input Native extension relation");
  }
  // The canonical shape visitor has checked this typed relation and its input
  // ordinals before conversion. Preserve both sides' exact physical values.
  auto reference = convertRel(relation.inputs(0), splits);
  auto observations = convertRel(relation.inputs(1), splits);
  const size_t leftWidth = reference->outputType()->size();
  const size_t width = leftWidth + observations->outputType()->size();
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  names.reserve(width + 1);
  types.reserve(width);
  for (size_t ordinal = 0; ordinal < width; ++ordinal) {
    names.push_back(physicalFieldAlias(ordinal));
    types.push_back(ordinal < leftWidth ? reference->outputType()->childAt(ordinal)
                                        : observations->outputType()->childAt(ordinal - leftWidth));
  }
  auto output = ROW(names, types);
  names.push_back(physicalFieldAlias(width));
  auto tag = [&](const core::PlanNodePtr& input, bool observation) {
    std::vector<core::TypedExprPtr> values;
    values.reserve(width + 1);
    for (size_t ordinal = 0; ordinal < width; ++ordinal) {
      const auto& type = types[ordinal];
      if ((ordinal >= leftWidth) != observation) {
        values.push_back(std::make_shared<core::ConstantTypedExpr>(type, variant::null(type->kind())));
        continue;
      }
      const auto sourceOrdinal = observation ? ordinal - leftWidth : ordinal;
      values.push_back(std::make_shared<core::FieldAccessTypedExpr>(type, input->outputType()->nameOf(sourceOrdinal)));
    }
    values.push_back(std::make_shared<core::ConstantTypedExpr>(BOOLEAN(), variant(observation)));
    return std::make_shared<core::ProjectNode>(nextNodeId(), names, std::move(values), input);
  };
  auto gathered = core::LocalPartitionNode::gather(nextNodeId(), {tag(reference, false), tag(observations, true)});
  return std::make_shared<TemporalMatchNode>(nextNodeId(), envelope.temporal_match(), leftWidth,
      std::move(output), std::move(gathered));
}

std::shared_ptr<const facebook::velox::core::PlanNode>
VeloxPlanConverter::convertTableFunctionDetail(
    const pangrova::protocol::v2::TableFunctionDetail& detail,
    std::shared_ptr<const facebook::velox::core::PlanNode> input) {
  const auto& reference = detail.invocation().capability();
  const auto& identity = pangrova::capability::generated::pangrova_table_generate_series;
  const std::string signature(reinterpret_cast<const char*>(identity.signature.data()),
                              identity.signature.size());
  const auto& functionName = reference.capability_id();
  if (detail.plan_node_id().empty() || functionName.empty()) {
    throw std::runtime_error("Table function requires plan_node_id and capability_id");
  }
  if (functionName != identity.id || reference.semantic_version() != identity.version ||
      reference.signature_sha256() != signature ||
      !reference.implementation_build_id().empty()) {
    throw std::runtime_error("Table function capability identity mismatch: " + functionName);
  }
  if (detail.invocation().arguments_size() < 2 ||
      detail.invocation().arguments_size() > 3 ||
      detail.invocation().options_size() != 0) {
    throw std::runtime_error("GENERATE_SERIES requires 2 or 3 arguments and no options");
  }
  constexpr const char* names[] = {"start", "stop", "step"};
  for (int i = 0; i < detail.invocation().arguments_size(); ++i) {
    if (detail.invocation().arguments(i).name() != names[i]) {
      throw std::runtime_error("GENERATE_SERIES arguments must use canonical names and order");
    }
  }
  auto* registry = pangrova::jni::NativeEngineLifecycle::instance().tableFunctionRegistry();
  if (!registry || !registry->isRegistered(functionName)) {
    throw std::runtime_error("Unsupported table function: " + functionName);
  }
  if (!detail.has_output_schema()) {
    throw std::runtime_error("Table function missing complete output_schema: " + functionName);
  }
  const auto declared = convertNamedStruct(detail.output_schema());
  const auto inputType = input ? input->outputType() : ROW({}, {});
  const auto width = inputType->size();
  if (declared->size() != width + 1 || declared->nameOf(width) != "val" ||
      !(*declared->childAt(width) == *BIGINT())) {
    throw std::runtime_error("GENERATE_SERIES output requires one BIGINT val after its input");
  }
  for (size_t i = 0; i < width; ++i) {
    if (!(*declared->childAt(i) == *inputType->childAt(i))) {
      throw std::runtime_error("GENERATE_SERIES input prefix type mismatch");
    }
  }
  std::vector<core::TypedExprPtr> arguments;
  bool correlated = false;
  for (const auto& argument : detail.invocation().arguments()) {
    const auto& expression = argument.expression();
    if (expression.has_selection()) {
      const auto& selection = expression.selection();
      if (!input || !selection.has_root_reference() || !selection.has_direct_reference() ||
          !selection.direct_reference().has_struct_field() ||
          selection.direct_reference().struct_field().has_child()) {
        throw std::runtime_error("GENERATE_SERIES requires direct lateral input references");
      }
      const auto index = selection.direct_reference().struct_field().field();
      if (index < 0 || static_cast<size_t>(index) >= width) {
        throw std::runtime_error("GENERATE_SERIES input reference out of range");
      }
      correlated = true;
    } else if (!expression.has_literal() ||
               (!expression.literal().has_i32() && !expression.literal().has_i64())) {
      throw std::runtime_error("GENERATE_SERIES requires non-null integer literals or input fields");
    }
    const auto value = convertExpression(expression, inputType);
    if (value->type()->kind() != TypeKind::BIGINT && value->type()->kind() != TypeKind::INTEGER) {
      throw std::runtime_error("GENERATE_SERIES arguments must be integer-typed");
    }
    arguments.push_back(value);
  }
  auto physical = physicalRowType(declared);
  if (input) {
    if (!correlated) throw std::runtime_error("Lateral GENERATE_SERIES must reference its input");
    return std::make_shared<TableFunctionNode>(detail.plan_node_id(), functionName,
        std::move(arguments), std::move(physical), std::move(input));
  }
  return std::make_shared<TableFunctionNode>(detail.plan_node_id(), functionName,
      std::move(arguments), std::move(physical));
}
}  // namespace pangrova::velox

