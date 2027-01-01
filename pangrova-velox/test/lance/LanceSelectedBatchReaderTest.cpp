// Local selected-read component checks. Managed catalog acceptance and
// transport receipts require the Meta-native authority and are covered by the
// Java/Meta integration tests.
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "lance/SelectedLanceReadUnit.h"
#include "lance/LanceSelectedPartitionReader.h"
#include "CanonicalTestPlan.h"
#include "engine/velox/plan/VeloxPlanConverter.h"
#include "velox/expression/FunctionRegistrySnapshot.h"

namespace pangrova::lance::test {
namespace {

using namespace protocol::v2;

TEST(SelectedLanceOriginalWireTest, DistinguishesOriginalPartitionAndScalarOccurrence) {
  ScanPartitionDetail partition;
  auto* accepted = partition.mutable_accepted_snapshot();
  accepted->set_table_id("original-table");
  accepted->set_version(7);
  partition.set_partition_id(2);
  partition.mutable_exact_read_receipts()->add_physical_projection("key");
  auto unit = SelectedLanceReadUnit{partition, nullptr, {}};
  FileSplitDetail original;
  *original.mutable_scan_partition() = partition;
  EXPECT_TRUE(unit.hasOriginalReceipts());
  EXPECT_FALSE(unit.isScalar());
  EXPECT_EQ(unit.dataObjectId(), "original-table:7:2");
  EXPECT_TRUE(unit.matches(original));

  LanceScalarIndexReadSelection scalar;
  *scalar.mutable_accepted_snapshot() = *accepted;
  scalar.set_field_id(9);
  scalar.set_field_name("key");
  scalar.set_equals_i64(-42);
  scalar.set_physical_rows(514);
  scalar.set_segment_uuid(std::string(16, 's'));
  scalar.mutable_exact_read_receipts()->add_physical_projection("key");
  auto scalarUnit = SelectedLanceReadUnit{scalar, nullptr, {}};
  *original.mutable_lance_scalar_index() = scalar;
  EXPECT_TRUE(scalarUnit.isScalar());
  EXPECT_TRUE(scalarUnit.hasOriginalReceipts());
  EXPECT_TRUE(scalarUnit.matches(original));
  EXPECT_EQ(scalarUnit.accepted().SerializeAsString(), accepted->SerializeAsString());
  EXPECT_EQ(scalarUnit.receipts().physical_projection(0), "key");
  const auto id = scalarUnit.dataObjectId();
  EXPECT_EQ(id.size(), std::string("original-table:7:scalar:").size() + 64);
  EXPECT_EQ(id.find("original-table:7:scalar:"), 0);
  EXPECT_NE(id, unit.dataObjectId());
  scalar.set_equals_i64(0);
  EXPECT_NE((SelectedLanceReadUnit{scalar, nullptr, {}}).dataObjectId(), id);
}

TEST(SelectedLanceOriginalWireTest, OnlyPrivateDirectStructConsumersNarrowSelectedScans) {
  namespace vx = facebook::velox;
  split::SplitConfig unit;
  unit.table_name = "lake.fixture.records";
  unit.file_format = split::FileFormatType::LANCE;
  unit.selected_lance = std::make_shared<const SelectedLanceReadUnit>(
      SelectedLanceReadUnit{ScanPartitionDetail{}, nullptr, {}});
  substrait::Plan plan;
  auto* root = plan.add_relations()->mutable_root();
  auto* project = root->mutable_input()->mutable_project();
  auto* read = project->mutable_input()->mutable_read();
  for (const auto* part : {"lake", "fixture", "records"}) read->mutable_named_table()->add_names(part);
  auto* schema = read->mutable_base_schema();
  for (const auto* name : {"payload", "first", "unused", "last"}) schema->add_names(name);
  auto* payload = schema->mutable_struct_()->add_types()->mutable_struct_();
  payload->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
  for (int i = 0; i < 3; ++i) {
    payload->add_types()->mutable_i32()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
  }
  auto* emit = project->mutable_common()->mutable_emit();
  auto addField = [&] {
    auto* reference = project->add_expressions()->mutable_selection();
    reference->mutable_root_reference();
    auto* field = reference->mutable_direct_reference()->mutable_struct_field();
    field->set_field(0);
    emit->add_output_mapping(project->expressions_size());
    return field;
  };
  for (int ordinal : {2, 0, 2}) {
    addField()->mutable_child()->mutable_struct_field()->set_field(ordinal);
    root->add_names("value_" + std::to_string(project->expressions_size()));
  }
  pangrova::velox::VeloxPlanConverter converter(vx::exec::FunctionRegistrySnapshot::capture());
  auto convert = [&] {
    const auto wire = pangrova::test::canonicalTestPlan(plan).SerializeAsString();
    return converter.convert({wire.begin(), wire.end()}, {unit});
  };
  const auto narrowed = convert();
  ASSERT_EQ(converter.scanNodeOutputTypes().size(), 1);
  const auto& type = converter.scanNodeOutputTypes().begin()->second->childAt(0)->asRow();
  EXPECT_EQ(type.names(), (std::vector<std::string>{"first", "last"}));
  auto direct = std::dynamic_pointer_cast<const vx::core::ProjectNode>(narrowed->sources().front());
  ASSERT_NE(direct, nullptr);
  for (size_t i = 1; i <= 3; ++i) {
    auto field = std::dynamic_pointer_cast<const vx::core::DereferenceTypedExpr>(direct->projections().at(i));
    ASSERT_NE(field, nullptr);
    EXPECT_EQ(field->index(), i % 2);
  }
  auto* child = project->mutable_expressions(0)->mutable_selection()->mutable_direct_reference()
      ->mutable_struct_field()->mutable_child()->mutable_struct_field();
  child->set_field(3);
  EXPECT_THROW(convert(), std::runtime_error);
  child->set_field(2);
  emit->add_output_mapping(0);
  for (const auto* name : {"payload", "first", "unused", "last"}) root->add_names(name);
  EXPECT_TRUE(convert());
  EXPECT_EQ(converter.scanNodeOutputTypes().begin()->second->childAt(0)->size(), 3);
  emit->mutable_output_mapping()->RemoveLast();
  addField();
  EXPECT_TRUE(convert());
  EXPECT_EQ(converter.scanNodeOutputTypes().begin()->second->childAt(0)->size(), 3);
}

}  // namespace
}  // namespace pangrova::lance::test
