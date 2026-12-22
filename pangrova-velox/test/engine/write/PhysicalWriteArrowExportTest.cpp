#include "engine/write/PhysicalWriteArrowExport.h"

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/record_batch.h>
#include <arrow/c/bridge.h>
#include <arrow/memory_pool.h>
#include <gtest/gtest.h>
#include <stdexcept>
#include <vector>

namespace pangrova::write {
namespace {

std::shared_ptr<arrow::Array> doubles() {
  arrow::DoubleBuilder builder;
  EXPECT_TRUE(builder.Append(1.0000000001).ok());
  EXPECT_TRUE(builder.AppendNull().ok());
  EXPECT_TRUE(builder.Append(-4.0).ok());
  auto result = builder.Finish();
  EXPECT_TRUE(result.ok());
  return *result;
}

TEST(PhysicalWriteArrowExportTest, OrdinalNamesRetainSlicedNestedOwnersAndNullMasks) {
  auto values = doubles();
  auto row_data = arrow::ArrayData::Make(
      arrow::struct_({arrow::field("c0", arrow::float64(), true)}), 3, {nullptr});
  row_data->child_data = {values->data()};
  auto rows = arrow::MakeArray(row_data)->Slice(1, 2);
  auto source = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("ordinal0", rows->type(), true)}), 2, {rows});
  auto target = arrow::schema({arrow::field("records",
      arrow::struct_({arrow::field("quoted\"field", arrow::float64(), true)}), true)});
  auto rebound = bindPhysicalWriteMetadata(*source, *target);
  ASSERT_EQ(rebound->num_columns(), 1);
  EXPECT_EQ(rebound->schema()->field(0)->name(), "records");
  auto actual = rebound->column(0)->data();
  EXPECT_EQ(actual->offset, rows->offset());
  EXPECT_EQ(actual->length, rows->length());
  EXPECT_EQ(actual->buffers, rows->data()->buffers);
  ASSERT_EQ(actual->child_data.size(), 1);
  EXPECT_EQ(actual->child_data[0]->buffers, values->data()->buffers);
  EXPECT_EQ(actual->child_data[0]->offset, values->offset());
  EXPECT_EQ(static_cast<const arrow::StructType&>(*actual->type).field(0)->name(), "quoted\"field");
  auto row = std::static_pointer_cast<arrow::StructArray>(rebound->column(0));
  auto child = std::static_pointer_cast<arrow::DoubleArray>(row->field(0));
  EXPECT_TRUE(child->IsNull(0));
  EXPECT_DOUBLE_EQ(child->Value(1), -4.0);
}

TEST(PhysicalWriteArrowExportTest, VariableVectorOffsetsStayForSoleDimensionAdapter) {
  auto value_builder = std::make_shared<arrow::DoubleBuilder>();
  arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder);
  ASSERT_TRUE(builder.Append().ok());
  ASSERT_TRUE(value_builder->Append(99.0).ok());
  ASSERT_TRUE(value_builder->Append(98.0).ok());
  ASSERT_TRUE(builder.Append().ok());
  ASSERT_TRUE(value_builder->Append(1.0000000001).ok());
  ASSERT_TRUE(value_builder->AppendNull().ok());
  ASSERT_TRUE(builder.AppendNull().ok());
  auto result = builder.Finish();
  ASSERT_TRUE(result.ok());
  auto vectors = (*result)->Slice(1, 2);
  auto source = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("c0", vectors->type(), true)}), 2, {vectors});
  auto target = arrow::schema({arrow::field("embedding",
      arrow::fixed_size_list(arrow::field("element", arrow::float64(), true), 2), true)});
  auto rebound = bindPhysicalWriteMetadata(*source, *target);
  auto actual = rebound->column(0)->data();
  EXPECT_EQ(actual->type->id(), arrow::Type::LIST);
  EXPECT_EQ(actual->offset, vectors->offset());
  EXPECT_EQ(actual->buffers, vectors->data()->buffers);
  EXPECT_EQ(actual->child_data[0]->buffers, vectors->data()->child_data[0]->buffers);
  auto list = std::static_pointer_cast<arrow::ListArray>(rebound->column(0));
  EXPECT_EQ(list->value_offset(0), 2);
  EXPECT_EQ(list->value_length(0), 2);
  EXPECT_FALSE(list->IsNull(0));
  EXPECT_TRUE(list->IsNull(1));
  auto values = std::static_pointer_cast<arrow::DoubleArray>(list->values());
  EXPECT_DOUBLE_EQ(values->Value(2), 1.0000000001);
  EXPECT_TRUE(values->IsNull(3));
}

TEST(PhysicalWriteArrowExportTest, ExactAllocatedTimestampUnitsRetainFarDatesAndNulls) {
  arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
  {
    auto millis = buildPhysicalTimestampColumn(arrow::timestamp(arrow::TimeUnit::MILLI), 3, 3, &pool,
        [](int64_t row) -> std::optional<PhysicalTimestampValue> {
          if (row == 1) return std::nullopt;
          return row == 0 ? PhysicalTimestampValue{10'000'000'000, 123'000'000}
                          : PhysicalTimestampValue{-1, 999'000'000};
        });
    auto micros = buildPhysicalTimestampColumn(arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"), 6, 3, &pool,
        [](int64_t row) -> std::optional<PhysicalTimestampValue> {
          if (row == 1) return std::nullopt;
          return row == 0 ? PhysicalTimestampValue{10'000'000'000, 123'456'000}
                          : PhysicalTimestampValue{-1, 999'999'000};
        });
    auto schema = arrow::schema({arrow::field("millis", millis->type(), true),
        arrow::field("micros", micros->type(), true)});
    auto original = arrow::RecordBatch::Make(schema, 3, {millis, micros});
    auto bound = bindPhysicalWriteMetadata(*original, *schema);
    ArrowArray array{};
    ArrowSchema exported{};
    ASSERT_TRUE(arrow::ExportRecordBatch(*bound, &array, &exported).ok());
    auto imported = arrow::ImportRecordBatch(&array, &exported).ValueOrDie();
    EXPECT_TRUE(imported->schema()->Equals(*schema));
    const auto& ms = static_cast<const arrow::TimestampArray&>(*imported->column(0));
    const auto& us = static_cast<const arrow::TimestampArray&>(*imported->column(1));
    EXPECT_EQ(ms.Value(0), 10'000'000'000'123);
    EXPECT_EQ(us.Value(0), 10'000'000'000'123'456);
    EXPECT_TRUE(ms.IsNull(1));
    EXPECT_TRUE(us.IsNull(1));
    EXPECT_EQ(ms.Value(2), -1);
    EXPECT_EQ(us.Value(2), -1);
    EXPECT_GT(pool.bytes_allocated(), 0);
  }
  EXPECT_EQ(pool.bytes_allocated(), 0);
}

TEST(PhysicalWriteArrowExportTest, NestedTimestampSurrogatesRetainOrdinaryLeafAndContainerBuffers) {
  const auto wallType = arrow::timestamp(arrow::TimeUnit::MILLI);
  const auto instantType = arrow::timestamp(arrow::TimeUnit::MICRO, "UTC");
  const PhysicalTimestampEncoder wall(wallType, 3);
  const PhysicalTimestampEncoder instant(instantType, 6);
  arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
  {
    arrow::Int64Builder wallValues(&pool);
    ASSERT_TRUE(wallValues.Append(wall.encode({10'000'000'000, 123'000'000})).ok());
    ASSERT_TRUE(wallValues.AppendNull().ok());
    ASSERT_TRUE(wallValues.Append(wall.encode({-1, 999'000'000})).ok());
    auto instantValues = std::make_shared<arrow::Int64Builder>(&pool);
    arrow::ListBuilder lists(&pool, instantValues);
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(instantValues->Append(instant.encode({10'000'000'000, 123'456'000})).ok());
    ASSERT_TRUE(instantValues->AppendNull().ok());
    ASSERT_TRUE(lists.AppendNull().ok());
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(instantValues->Append(instant.encode({-1, 999'999'000})).ok());
    arrow::Int64Builder counts(&pool);
    ASSERT_TRUE(counts.AppendValues({7, 8, 9}).ok());
    arrow::BooleanBuilder validity(&pool);
    ASSERT_TRUE(validity.AppendValues(std::vector<bool>{true, false, true}).ok());
    auto row = arrow::StructArray::Make(
        {wallValues.Finish().ValueOrDie(), lists.Finish().ValueOrDie(), counts.Finish().ValueOrDie()},
        {"wall", "series", "count"}, validity.Finish().ValueOrDie()->data()->buffers[1]).ValueOrDie();
    auto target = arrow::schema({arrow::field("event", arrow::struct_({
        arrow::field("wall", wallType), arrow::field("series", arrow::list(instantType)),
        arrow::field("count", arrow::int64())}))});
    auto physical = arrow::RecordBatch::Make(arrow::schema({arrow::field("c0", row->type())}),
        3, {row});
    const std::vector<int> encoded{0};
    auto bound = bindPhysicalWriteMetadata(*physical, *target, encoded);
    EXPECT_TRUE(bound->schema()->Equals(*target, true));
    auto actual = std::static_pointer_cast<arrow::StructArray>(bound->column(0));
    EXPECT_TRUE(actual->IsNull(1));
    EXPECT_EQ(actual->data()->buffers, row->data()->buffers);
    EXPECT_EQ(actual->field(0)->data()->buffers, row->field(0)->data()->buffers);
    EXPECT_EQ(actual->field(1)->data()->buffers, row->field(1)->data()->buffers);
    EXPECT_EQ(actual->field(2)->data()->buffers, row->field(2)->data()->buffers);
    auto actualWall = std::static_pointer_cast<arrow::TimestampArray>(actual->field(0));
    EXPECT_EQ(actualWall->Value(0), 10'000'000'000'123);
    EXPECT_EQ(actualWall->Value(2), -1);
    auto actualList = std::static_pointer_cast<arrow::ListArray>(actual->field(1));
    auto actualInstant = std::static_pointer_cast<arrow::TimestampArray>(actualList->values());
    EXPECT_EQ(actualInstant->Value(0), 10'000'000'000'123'456);
    EXPECT_TRUE(actualInstant->IsNull(1));
    EXPECT_EQ(actualInstant->Value(2), -1);
    EXPECT_EQ(actualInstant->data()->buffers,
        std::static_pointer_cast<arrow::ListArray>(row->field(1))->values()->data()->buffers);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(actual->field(2))->Value(2), 9);
  }
  EXPECT_EQ(pool.bytes_allocated(), 0);
}

TEST(PhysicalWriteArrowExportTest, ScalarPrecisionAndMissingColumnsNeverCoerce) {
  auto source = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("c0", arrow::float64(), true)}), 3, {doubles()});
  auto narrowed = arrow::schema({arrow::field("value", arrow::float32(), true)});
  EXPECT_THROW(bindPhysicalWriteMetadata(*source, *narrowed), std::invalid_argument);
  auto missing = arrow::schema({arrow::field("value", arrow::float64(), true),
      arrow::field("other", arrow::int64(), false)});
  EXPECT_THROW(bindPhysicalWriteMetadata(*source, *missing), std::invalid_argument);
  auto wrong_nested = arrow::schema({arrow::field("value",
      arrow::struct_({arrow::field("value", arrow::float64(), true)}), true)});
  EXPECT_THROW(bindPhysicalWriteMetadata(*source, *wrong_nested), std::invalid_argument);
}

}  // namespace
}  // namespace pangrova::write
