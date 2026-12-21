// Canonical relation output ordinals and task-local physical column identity.
// Logical names remain metadata; they are never lookup keys inside Velox tasks.
#include "engine/velox/plan/VeloxPlanConverter.h"

#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>
#include <unordered_set>

#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "engine/velox/plan/CanonicalOrdinalIdentity.h"
#include "engine/velox/plan/CanonicalPlanSchema.h"
#include "engine/velox/type/CanonicalPhysicalTypes.h"
#include "lance/SelectedLanceReadUnit.h"

namespace pangrova::velox {
using namespace facebook::velox;

namespace {
const google::protobuf::Message& payload(const substrait::Rel& relation) {
  const auto field = relation.GetDescriptor()->FindFieldByNumber(
      static_cast<int>(relation.rel_type_case()));
  if (!field) throw std::runtime_error("Relation has no declared operator");
  return relation.GetReflection()->GetMessage(relation, field);
}

const substrait::RelCommon& common(const substrait::Rel& relation) {
  const auto& message = payload(relation);
  const auto field = message.GetDescriptor()->FindFieldByName("common");
  if (!field) throw std::runtime_error("Relation operator has no common contract");
  return static_cast<const substrait::RelCommon&>(
      message.GetReflection()->GetMessage(message, field));
}

std::vector<const substrait::Rel*> children(const substrait::Rel& relation) {
  const auto& message = payload(relation);
  std::vector<const substrait::Rel*> result;
  const auto descriptor = message.GetDescriptor();
  const auto reflection = message.GetReflection();
  for (int i = 0; i < descriptor->field_count(); ++i) {
    const auto field = descriptor->field(i);
    if (field->message_type() != substrait::Rel::descriptor()) continue;
    if (field->is_repeated()) {
      for (int j = 0; j < reflection->FieldSize(message, field); ++j) {
        result.push_back(static_cast<const substrait::Rel*>(
            &reflection->GetRepeatedMessage(message, field, j)));
      }
    } else if (reflection->HasField(message, field)) {
      result.push_back(static_cast<const substrait::Rel*>(
          &reflection->GetMessage(message, field)));
    }
  }
  return result;
}

bool projectsDistinctNamedReadFields(const substrait::ReadRel& read) {
  if (!read.has_named_table() || read.named_table().names_size() != 3 ||
      read.named_table().names(2).find('$') != std::string::npos || !read.has_base_schema() ||
      !read.base_schema().has_struct_() || !read.common().has_emit() ||
      read.has_filter() || read.has_best_effort_filter() ||
      read.has_projection()) {
    return false;
  }
  const auto& fields = read.common().emit().output_mapping();
  if (fields.empty() || fields.size() >= read.base_schema().struct_().types_size()) return false;
  return std::unordered_set<int32_t>(fields.begin(), fields.end()).size() ==
      static_cast<size_t>(fields.size());
}

// Only a direct Project that consumes this scan privately can narrow it.
// Inspect every expression, including repeats and roots forwarded by emit.
// Complex expressions, policies and non-partition reads keep the full input.
core::PlanNodePtr projectSelectedChildren(const substrait::ProjectRel& project,
    const core::PlanNodePtr& node, const std::vector<split::SplitConfig>& units,
    RowTypePtr& logicalScan) {
  const auto& read = project.input().read();
  if (!project.common().has_emit() || read.has_filter() || read.has_best_effort_filter() ||
      read.has_projection() || read.has_advanced_extension() || units.empty() ||
      std::any_of(units.begin(), units.end(), [](const auto& unit) {
        return !unit.selected_lance || unit.selected_lance->isIndexedRead() ||
            unit.selected_lance->isRetainedHistory();
      }) || std::any_of(logicalScan->names().begin(), logicalScan->names().end(),
          [](const auto& name) { return name.starts_with("$pangrova$"); })) {
    return node;
  }
  const auto direct = std::dynamic_pointer_cast<const core::ProjectNode>(node);
  const auto scan = std::dynamic_pointer_cast<const core::TableScanNode>(node->sources().front());
  const auto width = logicalScan->size();
  if (!direct || !scan || direct->projections().size() != width + project.expressions_size()) return node;
  std::set<uint32_t> whole;
  std::map<uint32_t, std::set<uint32_t>> requested;
  for (const auto ordinal : project.common().emit().output_mapping()) {
    if (ordinal >= 0 && static_cast<uint32_t>(ordinal) < width) whole.insert(ordinal);
  }
  for (const auto& expression : project.expressions()) {
    const auto& selection = expression.selection();
    if (!selection.has_root_reference() || !selection.direct_reference().has_struct_field()) return node;
    const auto& field = selection.direct_reference().struct_field();
    if (!field.has_child()) {
      whole.insert(field.field());
    } else if (field.child().has_struct_field() && !field.child().struct_field().has_child()) {
      requested[field.field()].insert(field.child().struct_field().field());
    } else {
      return node;
    }
  }
  auto children = logicalScan->children();
  std::map<std::pair<uint32_t, uint32_t>, uint32_t> remap;
  auto expressions = direct->projections();
  for (const auto& [root, fields] : requested) {
    const auto& original = logicalScan->childAt(root)->asRow();
    if (whole.contains(root) || fields.size() == original.size()) continue;
    if (remap.size() + fields.size() > 256 ||
        std::unordered_set<std::string>(original.names().begin(), original.names().end()).size() !=
            original.size()) return node;
    std::vector<std::string> names;
    std::vector<TypePtr> types;
    for (auto child : fields) {
      remap.emplace(std::make_pair(root, child), names.size());
      names.push_back(original.nameOf(child));
      types.push_back(original.childAt(child));
    }
    children[root] = ROW(std::move(names), std::move(types));
    expressions[root] = std::make_shared<core::FieldAccessTypedExpr>(
        children[root], scan->outputType()->nameOf(root));
  }
  if (remap.empty()) return node;
  for (int i = 0; i < project.expressions_size(); ++i) {
    const auto& field = project.expressions(i).selection().direct_reference().struct_field();
    if (!field.has_child()) continue;
    const auto position = remap.find({field.field(), field.child().struct_field().field()});
    if (position != remap.end()) {
      expressions[width + i] = std::make_shared<core::DereferenceTypedExpr>(
          expressions[width + i]->type(), expressions[field.field()], position->second);
    }
  }
  // Preserve the complete canonical schema on the table handle for validation
  // against the original manifest. Only the private physical scan is narrower.
  logicalScan = ROW(logicalScan->names(), children);
  auto narrowed = std::make_shared<core::TableScanNode>(scan->id(), physicalRowType(logicalScan),
      scan->tableHandle(), scan->assignments());
  return std::make_shared<core::ProjectNode>(node->id(), direct->names(), expressions, narrowed);
}

void consumeNestedNames(const TypePtr& type, const substrait::RelRoot& root,
                        int& index) {
  if (type->isRow()) {
    for (uint32_t child = 0; child < type->size(); ++child) {
      if (index >= root.names_size()) throw std::runtime_error("Root names are missing DFS fields");
      ++index;
      consumeNestedNames(type->childAt(child), root, index);
    }
  } else if (type->isArray() || type->isMap()) {
    for (uint32_t child = 0; child < type->size(); ++child) {
      consumeNestedNames(type->childAt(child), root, index);
    }
  }
}
}  // namespace

const RowTypePtr& VeloxPlanConverter::logicalNodeType(
    const std::shared_ptr<const core::PlanNode>& node) const {
  const auto found = logical_node_types_.find(node->id());
  if (found == logical_node_types_.end()) {
    throw std::runtime_error("Plan node has no canonical logical output binding");
  }
  return found->second;
}

RowTypePtr VeloxPlanConverter::directLogicalType(
    const substrait::Rel& relation, const std::shared_ptr<const core::PlanNode>& node) {
  std::vector<substrait::NamedStruct> inputs;
  for (const auto child : children(relation)) inputs.push_back(relation_output_schemas_.at(child));
  auto declared = schema::direct(relation, inputs);
  auto physical = capability::canonicalPhysicalSchema(declared);
  if (!physical->equivalent(*node->outputType())) {
    throw std::runtime_error("Native direct output differs from its canonical relation schema");
  }
  if (std::dynamic_pointer_cast<const core::ExchangeNode>(node)) {
    if (!serde_schema_bindings_.emplace(node->id(), declared).second) {
      throw std::runtime_error("Exchange node has duplicate canonical schema bindings");
    }
  }
  relation_output_schemas_[&relation] = std::move(declared);
  return physical;
}

std::shared_ptr<const core::PlanNode> VeloxPlanConverter::convertRel(
    const substrait::Rel& relation, const std::vector<split::SplitConfig>& splits) {
  // Match NativeDatasetReadPlanCodec: distinct direct read emits prune the
  // frozen physical projection. Enhanced reads keep their own input contract.
  if (relation.has_read() && projectsDistinctNamedReadFields(relation.read()) &&
      !relation.read().has_advanced_extension() &&
      (!selectedNamedSource(relation.read()) ||
       std::none_of(relation.read().base_schema().names().begin(),
                    relation.read().base_schema().names().end(),
                    [](const auto& name) { return name.starts_with("$pangrova$"); }))) {
    const auto& read = relation.read();
    auto base = schema::direct(relation, {});
    auto projected = schema::emit(base, read.common());
    auto logicalType = capability::canonicalPhysicalSchema(projected);
    std::shared_ptr<const core::PlanNode> node;
    if (selectedNamedSource(read)) {
      // Reuse the selected reader's exact per-occurrence split binding and
      // validation. The logical output has already consumed the emit.
      auto narrowed = read;
      *narrowed.mutable_base_schema() = projected;
      narrowed.mutable_common()->clear_emit();
      node = convertReadRel(narrowed, splits);
    } else {
      node = namedTableScan(read, capability::canonicalPhysicalSchema(base),
          logicalType, physicalRowType(logicalType), nullptr);
    }
    relation_output_types_[&relation] = logicalType;
    relation_output_schemas_[&relation] = std::move(projected);
    logical_node_types_[node->id()] = std::move(logicalType);
    return node;
  }
  auto node = convertDirectRel(relation, splits);
  const auto logicalType = directLogicalType(relation, node);
  if (relation.has_project() && relation.project().input().has_read() && node->sources().size() == 1) {
    const auto& scanId = node->sources().front()->id();
    auto units = scan_node_split_overrides_.find(scanId);
    if (units != scan_node_split_overrides_.end() && scan_node_output_types_.contains(scanId)) {
      node = projectSelectedChildren(relation.project(), node, units->second, scan_node_output_types_.at(scanId));
    }
  }
  const auto physicalType = node->outputType();
  std::vector<std::string> logicalNames;
  std::vector<TypePtr> types;
  std::vector<std::string> aliases;
  std::vector<core::TypedExprPtr> expressions;
  auto emit = [&](int32_t index) {
    if (index < 0 || static_cast<size_t>(index) >= physicalType->size()) {
      throw std::runtime_error("Relation emit ordinal is out of bounds");
    }
    logicalNames.push_back(logicalType->nameOf(index));
    types.push_back(physicalType->childAt(index));
    aliases.push_back(physicalFieldAlias(aliases.size()));
    expressions.push_back(std::make_shared<core::FieldAccessTypedExpr>(
        physicalType->childAt(index), physicalType->nameOf(index)));
  };
  const auto& output = common(relation);
  if (output.has_emit()) {
    for (const auto index : output.emit().output_mapping()) emit(index);
  } else {
    for (size_t i = 0; i < physicalType->size(); ++i) emit(i);
  }
  const auto logicalOutput = ROW(std::move(logicalNames), std::move(types));
  if (output.has_emit() || aliases != physicalType->names()) {
    node = std::make_shared<core::ProjectNode>(nextNodeId(),
        std::move(aliases), std::move(expressions), node);
  }
  relation_output_types_[&relation] = logicalOutput;
  relation_output_schemas_[&relation] = schema::emit(relation_output_schemas_.at(&relation), output);
  logical_node_types_[node->id()] = logicalOutput;
  return node;
}

void VeloxPlanConverter::bindResultColumnLabels(
    const substrait::RelRoot& root, const RowTypePtr& type) {
  result_output_schema_ = canonical_output_schema_;
  result_output_schema_.clear_names();
  for (const auto& name : root.names()) result_output_schema_.add_names(name);
  schema::fields(result_output_schema_);
  int index = 0;
  for (const auto& child : type->children()) {
    if (index >= root.names_size()) throw std::runtime_error("Root names are missing output fields");
    result_column_labels_.push_back(root.names(index++));
    consumeNestedNames(child, root, index);
  }
  if (index != root.names_size()) throw std::runtime_error("Root names contain extra DFS fields");
}

}  // namespace pangrova::velox
