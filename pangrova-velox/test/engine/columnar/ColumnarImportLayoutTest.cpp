#include "engine/columnar/ColumnarImportLayout.h"
#include "engine/columnar/ArrowListOffsetWindow.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/columnar/ArrowCData.h"

#include "TestMemoryHelper.h"
#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/extension/uuid.h>
#include <arrow/extension_type.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <string>

#include "velox/vector/arrow/Bridge.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"

namespace pangrova::columnar {
namespace {
TEST(ColumnarImportLayoutTest, SlicedArrowOwnerSurvivesUntilExportedBatchConsumption) {
  arrow::Int64Builder ids;
  arrow::StringBuilder labels;
  for (int64_t value : {10, 20, 30, 40, 50, 60}) ASSERT_TRUE(ids.Append(value).ok());
  ASSERT_TRUE(labels.Append("CN").ok());
  ASSERT_TRUE(labels.Append("SG").ok());
  ASSERT_TRUE(labels.AppendNull().ok());
  ASSERT_TRUE(labels.Append("DE").ok());
  ASSERT_TRUE(labels.Append("FR").ok());
  ASSERT_TRUE(labels.Append("US").ok());
  auto original = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("id", arrow::int64()), arrow::field("label", arrow::utf8())}),
      6, {ids.Finish().ValueOrDie(), labels.Finish().ValueOrDie()});
  auto input = original->Slice(1, 4);
  auto owner = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  std::weak_ptr<arrow::MemoryPool> retained = owner;
  ColumnarImportUsage usage;
  {
    auto normalized = normalizeImportLayout(*input, owner, usage).ValueOrDie();
    ASSERT_TRUE(normalized->ValidateFull().ok());
    EXPECT_TRUE(normalized->Equals(*input));
    EXPECT_GT(usage.copiedBytes, 0);
    EXPECT_EQ(usage.allocatedOffsetBytes, normalized->column(1)->data()->buffers[1]->capacity());
    EXPECT_EQ(normalized->column(0)->data()->buffers[1]->data(),
              original->column(0)->data()->buffers[1]->data() + sizeof(int64_t));
    ArrowCData exported;
    ASSERT_TRUE(arrow::ExportRecordBatch(*normalized, &exported.array, &exported.schema).ok());
    ASSERT_EQ(exported.array.n_children, 2);
    EXPECT_EQ(exported.array.children[0]->offset, 0);
    EXPECT_EQ(exported.array.children[1]->offset, 0);
    normalized.reset();
    owner.reset();
    EXPECT_FALSE(retained.expired());
    auto reopened = arrow::ImportRecordBatch(&exported.array, &exported.schema).ValueOrDie();
    EXPECT_TRUE(reopened->Equals(*input));
  }
  EXPECT_TRUE(retained.expired());
}

TEST(ColumnarImportLayoutTest, Date64WholeDaysPreserveNestedNullsAndArrowDateLayout) {
  constexpr int64_t day = 86'400'000;
  arrow::Date64Builder dates;
  for (int64_t value : {day * -25'568, day * -2, day * -1, int64_t{0}, day}) {
    ASSERT_TRUE(dates.Append(value).ok());
  }
  ASSERT_TRUE(dates.AppendNull().ok());
  ASSERT_TRUE(dates.Append(day * 20'797).ok());
  auto values = dates.Finish().ValueOrDie();
  auto field = arrow::field("capture_date", arrow::date64(), true,
      arrow::key_value_metadata({"calendar"}, {"UTC-date"}));
  auto schema = arrow::schema({field, arrow::field("frame", arrow::struct_({field}))},
      arrow::key_value_metadata({"purpose"}, {"training"}));
  auto full = arrow::RecordBatch::Make(schema, values->length(),
      {values, arrow::StructArray::Make({values}, {field}).ValueOrDie()});
  auto input = full->Slice(1, 6);
  auto owner = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  std::weak_ptr<arrow::MemoryPool> retained = owner;
  ColumnarImportUsage usage;
  auto normalized = normalizeImportLayout(*input, owner, usage).ValueOrDie();
  auto expectedSchema = normalizeImportSchema(*schema).ValueOrDie();
  ASSERT_TRUE(normalized->schema()->Equals(*expectedSchema, true));
  EXPECT_TRUE(expectedSchema->field(0)->type()->Equals(arrow::date32()));
  EXPECT_TRUE(expectedSchema->field(1)->type()->field(0)->type()->Equals(arrow::date32()));
  EXPECT_TRUE(expectedSchema->metadata()->Equals(*schema->metadata()));
  EXPECT_TRUE(expectedSchema->field(0)->metadata()->Equals(*field->metadata()));
  auto assertDays = [](const arrow::Array& array) {
    const auto& actual = static_cast<const arrow::Date32Array&>(array);
    EXPECT_EQ(actual.offset(), 0);
    EXPECT_EQ(actual.length(), 6);
    EXPECT_EQ(actual.Value(0), -2);
    EXPECT_EQ(actual.Value(1), -1);
    EXPECT_EQ(actual.Value(2), 0);
    EXPECT_EQ(actual.Value(3), 1);
    EXPECT_TRUE(actual.IsNull(4));
    EXPECT_EQ(actual.Value(5), 20'797);
  };
  assertDays(*normalized->column(0));
  assertDays(*std::static_pointer_cast<arrow::StructArray>(normalized->column(1))->field(0));
  EXPECT_GT(usage.copiedBytes, 0);
  EXPECT_EQ(usage.allocatedOffsetBytes, 0);
  {
    ArrowCData exported;
    ASSERT_TRUE(arrow::ExportRecordBatch(*normalized, &exported.array, &exported.schema).ok());
    EXPECT_STREQ(exported.schema.children[0]->format, "tdD");
    EXPECT_STREQ(exported.schema.children[1]->children[0]->format, "tdD");
    normalized.reset();
    owner.reset();
    EXPECT_FALSE(retained.expired());
    auto reopened = arrow::ImportRecordBatch(&exported.array, &exported.schema).ValueOrDie();
    assertDays(*reopened->column(0));
    assertDays(*std::static_pointer_cast<arrow::StructArray>(reopened->column(1))->field(0));
  }
  EXPECT_TRUE(retained.expired());
}

TEST(ColumnarImportLayoutTest, AlignedBooleanAndValiditySlicesKeepOriginalBuffers) {
  constexpr int64_t prefix = arrow::kDefaultBufferAlignment * 8;
  constexpr int64_t rows = 65'536;
  arrow::BooleanBuilder flags;
  arrow::Int32Builder ids;
  for (int64_t row = 0; row < prefix + rows + 37; ++row) {
    ASSERT_TRUE((row % 7 == 0 ? flags.AppendNull() : flags.Append(row % 3 == 0)).ok());
    ASSERT_TRUE((row % 11 == 0 ? ids.AppendNull() : ids.Append(static_cast<int32_t>(row))).ok());
  }
  auto originalFlags = flags.Finish().ValueOrDie();
  auto originalIds = ids.Finish().ValueOrDie();
  auto source = arrow::RecordBatch::Make(arrow::schema({arrow::field("flag", arrow::boolean()),
      arrow::field("id", arrow::int32())}), rows,
      {originalFlags->Slice(prefix, rows), originalIds->Slice(prefix, rows)});
  auto task = pangrova::test::testLeafPool("aligned-bitmaps-import");
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(task);
  ColumnarImportUsage usage;
  auto normalized = normalizeImportLayout(*source, pool, usage).ValueOrDie();
  EXPECT_TRUE(normalized->Equals(*source));
  EXPECT_EQ(usage.copiedBytes, 0);
  EXPECT_EQ(usage.allocatedOffsetBytes, 0);
  for (int buffer : {0, 1}) {
    const auto& input = originalFlags->data()->buffers.at(buffer);
    const auto& output = normalized->column(0)->data()->buffers.at(buffer);
    EXPECT_EQ(output->data(), input->data() + prefix / 8);
    EXPECT_EQ(output->size(), rows / 8);
  }
  EXPECT_EQ(normalized->column(1)->data()->buffers.at(0)->data(),
      originalIds->data()->buffers.at(0)->data() + prefix / 8);

  ArrowCData exported;
  ASSERT_TRUE(arrow::ExportRecordBatch(*normalized, &exported.array, &exported.schema).ok());
  auto imported = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::importFromArrowAsOwner(exported.schema, exported.array, task.get()));
  ASSERT_NE(imported, nullptr);
  originalFlags.reset();
  originalIds.reset();
  source.reset();
  normalized.reset();
  facebook::velox::DecodedVector values(*imported->childAt(0));
  facebook::velox::DecodedVector integers(*imported->childAt(1));
  for (int64_t row = 0; row < rows; ++row) {
    const auto original = prefix + row;
    EXPECT_EQ(values.isNullAt(row), original % 7 == 0);
    if (original % 7 != 0) EXPECT_EQ(values.valueAt<bool>(row), original % 3 == 0);
    EXPECT_EQ(integers.isNullAt(row), original % 11 == 0);
    if (original % 11 != 0) EXPECT_EQ(integers.valueAt<int32_t>(row), original);
  }
}

template <typename Builder, typename Array>
void expectVariableWindow(const std::shared_ptr<arrow::DataType>& type) {
  constexpr int64_t prefixBytes = 2 * 1024 * 1024;
  Builder builder;
  ASSERT_TRUE(builder.Append(std::string(prefixBytes, 'p')).ok());
  ASSERT_TRUE(builder.AppendNull().ok());
  ASSERT_TRUE(builder.Append("lake").ok());
  ASSERT_TRUE(builder.Append("").ok());
  ASSERT_TRUE(builder.Append("river").ok());
  ASSERT_TRUE(builder.Append(std::string(prefixBytes, 's')).ok());
  auto full = std::static_pointer_cast<Array>(builder.Finish().ValueOrDie());
  auto schema = arrow::schema({arrow::field("media", type, true,
      arrow::key_value_metadata({"logical"}, {"visible-bytes"}))});
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(
      pangrova::test::testLeafPool("visible-variable-import"));
  auto source = arrow::RecordBatch::Make(schema, 4, {full->Slice(1, 4)});
  ColumnarImportUsage usage;
  auto result = normalizeImportLayout(*source, pool, usage).ValueOrDie();
  ASSERT_TRUE(result->ValidateFull().ok());
  EXPECT_TRUE(result->Equals(*source));
  EXPECT_TRUE(result->schema()->Equals(*schema, true));
  auto actual = std::static_pointer_cast<Array>(result->column(0));
  EXPECT_EQ(actual->offset(), 0);
  EXPECT_EQ(actual->value_offset(0), 0);
  EXPECT_EQ(actual->value_data()->size(), 9);
  EXPECT_EQ(actual->value_data()->data(), full->value_data()->data() + prefixBytes);
  EXPECT_EQ(usage.allocatedOffsetBytes, actual->value_offsets()->capacity());
  EXPECT_EQ(usage.copiedBytes, 1);
  ColumnarImportUsage prefixUsage;
  auto prefix = arrow::RecordBatch::Make(schema, 1, {full->Slice(0, 1)});
  auto retainedPrefix = normalizeImportLayout(*prefix, pool, prefixUsage).ValueOrDie();
  EXPECT_TRUE(retainedPrefix->Equals(*prefix));
  auto prefixArray = std::static_pointer_cast<Array>(retainedPrefix->column(0));
  EXPECT_EQ(prefixArray->value_data()->data(), full->value_data()->data());
  EXPECT_EQ(prefixArray->value_data()->size(), prefixBytes);
  EXPECT_EQ(prefixUsage.allocatedOffsetBytes, 0);
}

TEST(ColumnarImportLayoutTest, VariableWidthImportsOnlyVisiblePayloadWithoutCopying) {
  expectVariableWindow<arrow::StringBuilder, arrow::StringArray>(arrow::utf8());
  expectVariableWindow<arrow::BinaryBuilder, arrow::BinaryArray>(arrow::binary());
  expectVariableWindow<arrow::LargeStringBuilder, arrow::LargeStringArray>(arrow::large_utf8());
  expectVariableWindow<arrow::LargeBinaryBuilder, arrow::LargeBinaryArray>(arrow::large_binary());
}

template <typename Builder>
void expectSlicedView(const std::shared_ptr<arrow::DataType>& type,
    const facebook::velox::TypePtr& expectedType) {
  Builder builder;
  builder.SetBlockSize(32);
  const std::string first(30, 'a');
  const std::string second(31, 'b');
  const std::string third(32, 'c');
  ASSERT_TRUE(builder.Append(first).ok());
  ASSERT_TRUE(builder.Append("inline").ok());
  ASSERT_TRUE(builder.Append(second).ok());
  ASSERT_TRUE(builder.AppendNull().ok());
  ASSERT_TRUE(builder.Append(third).ok());
  auto full = builder.Finish().ValueOrDie();
  auto source = full->Slice(1, 4);
  auto schema = arrow::schema({arrow::field("media", type, true)});
  auto input = arrow::RecordBatch::Make(schema, 4, {source});
  auto task = pangrova::test::testLeafPool("view-layout-" + type->ToString());
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(task);
  ColumnarImportUsage usage;
  auto normalized = normalizeImportLayout(*input, pool, usage).ValueOrDie();
  ASSERT_TRUE(normalized->ValidateFull().ok());
  EXPECT_TRUE(normalized->Equals(*input));
  EXPECT_TRUE(normalized->schema()->Equals(*schema, true));
  auto actual = normalized->column(0);
  EXPECT_EQ(actual->offset(), 0);
  EXPECT_EQ(actual->data()->buffers.at(1)->data(),
      full->data()->buffers.at(1)->data() + arrow::BinaryViewType::kSize);
  EXPECT_EQ(actual->data()->buffers.at(1)->size(), 4 * arrow::BinaryViewType::kSize);
  ASSERT_GT(actual->data()->buffers.size(), 3);
  ASSERT_EQ(actual->data()->buffers.size(), full->data()->buffers.size());
  for (size_t i = 2; i < actual->data()->buffers.size(); ++i) {
    EXPECT_EQ(actual->data()->buffers[i], full->data()->buffers[i]);
  }
  EXPECT_EQ(usage.allocatedOffsetBytes, 0);
  EXPECT_EQ(usage.copiedBytes, 1); // Only the sliced validity bitmap.
  ArrowCData exported;
  ASSERT_TRUE(arrow::ExportRecordBatch(*normalized, &exported.array, &exported.schema).ok());
  auto imported = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::importFromArrowAsOwner(exported.schema, exported.array, task.get()));
  ASSERT_NE(imported, nullptr);
  ASSERT_TRUE(imported->childAt(0)->type()->equivalent(*expectedType));
  facebook::velox::DecodedVector values(*imported->childAt(0));
  EXPECT_EQ(values.valueAt<facebook::velox::StringView>(0).str(), "inline");
  EXPECT_EQ(values.valueAt<facebook::velox::StringView>(1).str(), second);
  EXPECT_TRUE(values.isNullAt(2));
  EXPECT_EQ(values.valueAt<facebook::velox::StringView>(3).str(), third);
}

TEST(ColumnarImportLayoutTest, SlicedStringAndBinaryViewsKeepOriginalVariadicPayloads) {
  expectSlicedView<arrow::StringViewBuilder>(arrow::utf8_view(), facebook::velox::VARCHAR());
  expectSlicedView<arrow::BinaryViewBuilder>(arrow::binary_view(), facebook::velox::VARBINARY());
}

TEST(ColumnarImportLayoutTest, SlicedCanonicalUuidPreservesTypeAndSharesBigEndianPayload) {
  arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(16));
  ASSERT_TRUE(builder.Append(std::string(16, '\0')).ok());
  ASSERT_TRUE(builder.Append(std::string(16, '\xff')).ok());
  ASSERT_TRUE(builder.AppendNull().ok());
  auto storage = builder.Finish().ValueOrDie();
  auto full = arrow::ExtensionType::WrapArray(arrow::extension::uuid(), storage);
  auto source = full->Slice(1, 2);
  auto input = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", source->type())}), 2, {source});
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(pangrova::test::testLeafPool("sliced-uuid-import"));
  ColumnarImportUsage usage;
  auto converted = normalizeImportLayout(*input, pool, usage).ValueOrDie();
  ASSERT_TRUE(converted->ValidateFull().ok());
  EXPECT_TRUE(converted->column(0)->type()->Equals(arrow::extension::uuid()));
  auto actual = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(
      std::static_pointer_cast<arrow::ExtensionArray>(converted->column(0))->storage());
  EXPECT_EQ(actual->offset(), 0);
  EXPECT_EQ(actual->GetView(0), std::string(16, '\xff'));
  EXPECT_TRUE(actual->IsNull(1));
  EXPECT_EQ(actual->data()->buffers[1]->data(), storage->data()->buffers[1]->data() + 16);
  EXPECT_EQ(usage.allocatedOffsetBytes, 0);
  EXPECT_EQ(usage.copiedBytes, 1); // Only the sliced validity bitmap is copied.
}

template <typename IndexBuilder>
void expectDictionaryImport(const std::shared_ptr<arrow::DataType>& indexType) {
  SCOPED_TRACE(indexType->ToString());
  IndexBuilder indices;
  ASSERT_TRUE(indices.Append(0).ok());
  ASSERT_TRUE(indices.Append(2).ok());
  ASSERT_TRUE(indices.AppendNull().ok());
  ASSERT_TRUE(indices.Append(1).ok());
  arrow::StringBuilder labels;
  for (const std::string label : {"lake", "warehouse", "river"}) {
    ASSERT_TRUE(labels.Append(label).ok());
  }
  auto values = labels.Finish().ValueOrDie();
  auto type = arrow::dictionary(indexType, arrow::utf8(), true);
  auto dictionary = arrow::DictionaryArray::FromArrays(type, indices.Finish().ValueOrDie(), values).ValueOrDie();
  auto input = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("label", type, true,
          arrow::key_value_metadata({"source"}, {"dictionary-fixture"}))}), 3, {dictionary->Slice(1, 3)});
  auto task = pangrova::test::testLeafPool("dictionary-import-" + indexType->ToString());
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(task);
  ColumnarImportUsage usage;
  auto normalized = normalizeImportLayout(*input, pool, usage).ValueOrDie();
  ASSERT_TRUE(normalized->ValidateFull().ok());
  auto actual = std::static_pointer_cast<arrow::DictionaryArray>(normalized->column(0));
  EXPECT_EQ(actual->indices()->type_id(), arrow::Type::INT32);
  EXPECT_EQ(actual->dictionary()->data()->buffers.at(2), values->data()->buffers.at(2));
  EXPECT_TRUE(static_cast<const arrow::DictionaryType&>(*actual->type()).ordered());
  EXPECT_EQ(normalized->schema()->field(0)->metadata()->Get("source").ValueOrDie(), "dictionary-fixture");
  EXPECT_EQ(usage.allocatedOffsetBytes, 0);
  EXPECT_GE(usage.copiedBytes, 3 * sizeof(int32_t));

  // This is the actual Velox bridge used by LanceBatchReader, after the
  // shared physical import layout has normalized the Arrow index width.
  ArrowCData exported;
  ASSERT_TRUE(arrow::ExportRecordBatch(*normalized, &exported.array, &exported.schema).ok());
  auto row = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::importFromArrowAsOwner(exported.schema, exported.array, task.get()));
  ASSERT_NE(row, nullptr);
  facebook::velox::DecodedVector decoded(*row->childAt(0));
  EXPECT_EQ(decoded.valueAt<facebook::velox::StringView>(0).str(), "river");
  EXPECT_TRUE(decoded.isNullAt(1));
  EXPECT_EQ(decoded.valueAt<facebook::velox::StringView>(2).str(), "warehouse");
}

TEST(ColumnarImportLayoutTest, NarrowDictionaryIndicesImportAsOrdinaryNativeLabels) {
  expectDictionaryImport<arrow::Int8Builder>(arrow::int8());
  expectDictionaryImport<arrow::UInt8Builder>(arrow::uint8());
  expectDictionaryImport<arrow::Int16Builder>(arrow::int16());
  expectDictionaryImport<arrow::UInt16Builder>(arrow::uint16());
  expectDictionaryImport<arrow::UInt32Builder>(arrow::uint32());
  expectDictionaryImport<arrow::Int64Builder>(arrow::int64());
  expectDictionaryImport<arrow::UInt64Builder>(arrow::uint64());
}

TEST(ColumnarImportLayoutTest, LargeListImportsOnlyVisibleLogicalSequenceWithNulls) {
  auto values = std::make_shared<arrow::StringBuilder>();
  auto element = arrow::field("token", arrow::utf8(), true,
      arrow::key_value_metadata({"logical"}, {"token-sequence"}));
  auto type = arrow::large_list(element);
  arrow::LargeListBuilder builder(arrow::default_memory_pool(), values, type);
  ASSERT_TRUE(builder.Append().ok());
  ASSERT_TRUE(values->Append("prefix").ok());
  ASSERT_TRUE(values->Append("prefix-2").ok());
  ASSERT_TRUE(builder.AppendNull().ok());
  ASSERT_TRUE(builder.Append().ok());
  ASSERT_TRUE(values->Append("lake").ok());
  ASSERT_TRUE(values->AppendNull().ok());
  ASSERT_TRUE(values->Append("river").ok());
  ASSERT_TRUE(builder.Append().ok());
  ASSERT_TRUE(builder.Append().ok());
  ASSERT_TRUE(values->Append("suffix").ok());
  auto full = std::static_pointer_cast<arrow::LargeListArray>(builder.Finish().ValueOrDie());
  auto input = arrow::RecordBatch::Make(arrow::schema({arrow::field("sequence", type, true,
      arrow::key_value_metadata({"source"}, {"large-list-fixture"}))}), 3, {full->Slice(1, 3)});
  auto task = pangrova::test::testLeafPool("large-list-import");
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(task);
  ColumnarImportUsage usage;
  auto normalized = normalizeImportLayout(*input, pool, usage).ValueOrDie();
  ASSERT_TRUE(normalized->ValidateFull().ok());
  auto actual = std::static_pointer_cast<arrow::ListArray>(normalized->column(0));
  ASSERT_EQ(actual->type_id(), arrow::Type::LIST);
  EXPECT_TRUE(actual->type()->field(0)->Equals(*element, true));
  EXPECT_EQ(normalized->schema()->field(0)->metadata()->Get("source").ValueOrDie(), "large-list-fixture");
  EXPECT_EQ(actual->value_offset(0), 0);
  EXPECT_TRUE(actual->IsNull(0));
  EXPECT_EQ(actual->value_length(1), 3);
  EXPECT_EQ(actual->value_length(2), 0);
  auto visible = std::static_pointer_cast<arrow::StringArray>(actual->values());
  ASSERT_EQ(visible->length(), 3);
  EXPECT_EQ(visible->GetString(0), "lake");
  EXPECT_TRUE(visible->IsNull(1));
  EXPECT_EQ(visible->GetString(2), "river");
  auto originalValues = std::static_pointer_cast<arrow::StringArray>(full->values());
  EXPECT_EQ(visible->value_data()->data(),
      originalValues->value_data()->data() + originalValues->value_offset(2));
  EXPECT_EQ(visible->value_data()->size(), 9);
  EXPECT_EQ(usage.allocatedOffsetBytes,
      actual->data()->buffers.at(1)->capacity() + visible->value_offsets()->capacity());

  ArrowCData exported;
  ASSERT_TRUE(arrow::ExportRecordBatch(*normalized, &exported.array, &exported.schema).ok());
  auto row = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::importFromArrowAsOwner(exported.schema, exported.array, task.get()));
  ASSERT_NE(row, nullptr);
  auto arrays = row->childAt(0)->as<facebook::velox::ArrayVector>();
  ASSERT_NE(arrays, nullptr);
  EXPECT_TRUE(arrays->isNullAt(0));
  ASSERT_EQ(arrays->sizeAt(1), 3);
  EXPECT_EQ(arrays->sizeAt(2), 0);
  facebook::velox::DecodedVector decoded(*arrays->elements());
  const auto start = arrays->offsetAt(1);
  EXPECT_EQ(decoded.valueAt<facebook::velox::StringView>(start).str(), "lake");
  EXPECT_TRUE(decoded.isNullAt(start + 1));
  EXPECT_EQ(decoded.valueAt<facebook::velox::StringView>(start + 2).str(), "river");
}

TEST(ColumnarImportLayoutTest, SlicedListAndMapImportOnlyTheirVisibleChildren) {
  auto values = std::make_shared<arrow::StringBuilder>();
  auto listType = arrow::list(arrow::field("token", arrow::utf8(), true,
      arrow::key_value_metadata({"logical"}, {"token-sequence"})));
  arrow::ListBuilder lists(arrow::default_memory_pool(), values, listType);
  auto keys = std::make_shared<arrow::StringBuilder>();
  auto items = std::make_shared<arrow::Int64Builder>();
  auto mapType = arrow::map(arrow::utf8(), arrow::int64(), true);
  arrow::MapBuilder maps(arrow::default_memory_pool(), keys, items, mapType);
  ASSERT_TRUE(lists.Append().ok());
  ASSERT_TRUE(maps.Append().ok());
  for (int i = 0; i < 50000; ++i) {
    ASSERT_TRUE(values->Append("prefix").ok());
    ASSERT_TRUE(keys->Append("prefix-" + std::to_string(100000 + i)).ok());
    ASSERT_TRUE(items->Append(i).ok());
  }
  ASSERT_TRUE(lists.AppendNull().ok());
  ASSERT_TRUE(maps.AppendNull().ok());
  ASSERT_TRUE(lists.Append().ok());
  ASSERT_TRUE(values->Append("lake").ok());
  ASSERT_TRUE(values->AppendNull().ok());
  ASSERT_TRUE(values->Append("river").ok());
  ASSERT_TRUE(maps.Append().ok());
  ASSERT_TRUE(keys->Append("camera").ok());
  ASSERT_TRUE(items->Append(17).ok());
  ASSERT_TRUE(keys->Append("depth").ok());
  ASSERT_TRUE(items->AppendNull().ok());
  ASSERT_TRUE(lists.Append().ok());
  ASSERT_TRUE(maps.Append().ok());
  ASSERT_TRUE(lists.Append().ok());
  ASSERT_TRUE(values->Append("suffix").ok());
  ASSERT_TRUE(maps.Append().ok());
  ASSERT_TRUE(keys->Append("suffix").ok());
  ASSERT_TRUE(items->Append(99).ok());
  auto fullList = lists.Finish().ValueOrDie();
  auto fullMap = maps.Finish().ValueOrDie();
  auto schema = arrow::schema({arrow::field("sequence", listType), arrow::field("sensors", mapType)},
      arrow::key_value_metadata({"dataset"}, {"visible-window"}));
  auto input = arrow::RecordBatch::Make(schema, 3, {fullList->Slice(1, 3), fullMap->Slice(1, 3)});
  auto task = pangrova::test::testLeafPool("sliced-list-map-import");
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(task);
  ColumnarImportUsage usage;
  auto normalized = normalizeImportLayout(*input, pool, usage).ValueOrDie();
  ASSERT_TRUE(normalized->ValidateFull().ok());
  EXPECT_TRUE(normalized->schema()->Equals(*schema, true));
  EXPECT_TRUE(normalized->Equals(*input));
  auto list = std::static_pointer_cast<arrow::ListArray>(normalized->column(0));
  auto map = std::static_pointer_cast<arrow::MapArray>(normalized->column(1));
  EXPECT_EQ(list->values()->length(), 3);
  EXPECT_EQ(map->keys()->length(), 2);
  EXPECT_EQ(map->items()->length(), 2);
  auto listValues = std::static_pointer_cast<arrow::StringArray>(list->values());
  auto mapKeys = std::static_pointer_cast<arrow::StringArray>(map->keys());
  EXPECT_EQ(usage.allocatedOffsetBytes,
      list->value_offsets()->capacity() + map->value_offsets()->capacity() +
      listValues->value_offsets()->capacity() + mapKeys->value_offsets()->capacity());
  auto fullValues = std::static_pointer_cast<arrow::StringArray>(
      std::static_pointer_cast<arrow::ListArray>(fullList)->values());
  EXPECT_EQ(listValues->value_data()->data(),
      fullValues->value_data()->data() + fullValues->value_offset(50000));
  EXPECT_EQ(listValues->value_data()->size(), 9);
  auto fullKeys = std::static_pointer_cast<arrow::StringArray>(
      std::static_pointer_cast<arrow::MapArray>(fullMap)->keys());
  EXPECT_EQ(mapKeys->value_data()->data(), fullKeys->value_data()->data() + fullKeys->value_offset(50000));
  EXPECT_EQ(mapKeys->value_data()->size(), 11);

  ArrowCData exported;
  ASSERT_TRUE(arrow::ExportRecordBatch(*normalized, &exported.array, &exported.schema).ok());
  auto row = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::importFromArrowAsOwner(exported.schema, exported.array, task.get()));
  ASSERT_NE(row, nullptr);
  auto array = row->childAt(0)->as<facebook::velox::ArrayVector>();
  auto nativeMap = row->childAt(1)->as<facebook::velox::MapVector>();
  ASSERT_NE(array, nullptr);
  ASSERT_NE(nativeMap, nullptr);
  EXPECT_TRUE(array->isNullAt(0));
  EXPECT_TRUE(nativeMap->isNullAt(0));
  EXPECT_EQ(array->offsetAt(1), 0);
  EXPECT_EQ(nativeMap->offsetAt(1), 0);
  EXPECT_EQ(array->sizeAt(1), 3);
  EXPECT_EQ(nativeMap->sizeAt(1), 2);
  EXPECT_EQ(array->sizeAt(2), 0);
  EXPECT_EQ(nativeMap->sizeAt(2), 0);
  EXPECT_EQ(array->elements()->size(), 3);
  EXPECT_EQ(nativeMap->mapKeys()->size(), 2);
  EXPECT_EQ(nativeMap->mapValues()->size(), 2);
  facebook::velox::DecodedVector tokens(*array->elements());
  facebook::velox::DecodedVector sensorNames(*nativeMap->mapKeys());
  facebook::velox::DecodedVector sensorValues(*nativeMap->mapValues());
  EXPECT_EQ(tokens.valueAt<facebook::velox::StringView>(0).str(), "lake");
  EXPECT_TRUE(tokens.isNullAt(1));
  EXPECT_EQ(tokens.valueAt<facebook::velox::StringView>(2).str(), "river");
  EXPECT_EQ(sensorNames.valueAt<facebook::velox::StringView>(0).str(), "camera");
  EXPECT_EQ(sensorNames.valueAt<facebook::velox::StringView>(1).str(), "depth");
  EXPECT_EQ(sensorValues.valueAt<int64_t>(0), 17);
  EXPECT_TRUE(sensorValues.isNullAt(1));
}

std::shared_ptr<arrow::Array> fixedVectors() {
  arrow::DoubleBuilder builder;
  for (const auto value : {1.0000000001, 0.0, -4.0, 7.0, 0.0, 9.0, 3.0, 4.0, 5.0}) {
    EXPECT_TRUE(builder.Append(value).ok());
  }
  auto values = builder.Finish().ValueOrDie();
  auto data = values->data()->Copy();
  data->buffers[0] = arrow::Buffer::FromString(std::string(1, static_cast<char>(0xed)) + std::string(1, '\1'));
  data->SetNullCount(2);
  values = arrow::MakeArray(data);
  auto type = arrow::fixed_size_list(arrow::field("element", arrow::float64(), true,
      arrow::key_value_metadata({"element-metadata"}, {"preserved"})), 3);
  return arrow::FixedSizeListArray::FromArrays(values, type,
      arrow::Buffer::FromString(std::string(1, '\5')), 1).ValueOrDie();
}

std::shared_ptr<arrow::RecordBatch> batch(const std::shared_ptr<arrow::Array>& vectors) {
  auto field = arrow::field("embedding", vectors->type(), true,
      arrow::key_value_metadata({"PARQUET:field_id"}, {"9"}));
  return arrow::RecordBatch::Make(arrow::schema({field}), vectors->length(), {vectors});
}

TEST(ColumnarImportLayoutTest, FixedVectorSharesDoublePayloadAndBothNullKinds) {
  auto source = fixedVectors();
  auto task = pangrova::test::testLeafPool("fixed-list-import");
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(task);
  ColumnarImportUsage usage;
  auto converted = normalizeImportLayout(*batch(source), pool, usage).ValueOrDie();
  auto actual = std::static_pointer_cast<arrow::ListArray>(converted->column(0));
  auto values = std::static_pointer_cast<arrow::DoubleArray>(actual->values());
  EXPECT_EQ(actual->type_id(), arrow::Type::LIST);
  EXPECT_EQ(actual->data()->buffers[0], source->data()->buffers[0]);
  EXPECT_EQ(values->data()->buffers[1]->data(), source->data()->child_data[0]->buffers[1]->data());
  EXPECT_EQ(values->data()->buffers[0], source->data()->child_data[0]->buffers[0]);
  EXPECT_DOUBLE_EQ(values->Value(0), 1.0000000001);
  EXPECT_TRUE(values->IsNull(1));
  EXPECT_FALSE(actual->IsNull(0));
  EXPECT_TRUE(actual->IsNull(1));
  EXPECT_EQ(actual->value_length(1), 3); // NULL parent still owns three physical slots.
  EXPECT_EQ(actual->value_offset(2), 6);
  EXPECT_EQ(usage.copiedBytes, 0);
  EXPECT_EQ(usage.allocatedOffsetBytes, actual->data()->buffers[1]->capacity());
  EXPECT_GE(usage.allocatedOffsetBytes, 4 * sizeof(int32_t));
  EXPECT_EQ(pool->total_bytes_allocated(), usage.allocatedOffsetBytes);
  EXPECT_EQ(converted->schema()->field(0)->metadata()->Get("PARQUET:field_id").ValueOrDie(), "9");
  EXPECT_TRUE(static_cast<const arrow::ListType&>(*actual->type()).value_field()->nullable());
  auto allocator = std::weak_ptr<memory::ColumnarMemoryPool>(pool);
  pool.reset();
  EXPECT_FALSE(allocator.expired()); // Offset buffer retains allocator and actual task pool.
  converted.reset();
  actual.reset();
  values.reset();
  EXPECT_TRUE(allocator.expired());
  EXPECT_EQ(task->usedBytes(), 0);
}

TEST(ColumnarImportLayoutTest, SlicedVectorUsesRealPayloadOffsetAndCountsOnlyBitmapCopies) {
  auto full = fixedVectors();
  auto source = full->Slice(1, 2);
  auto task = pangrova::test::testLeafPool("sliced-fixed-list-import");
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(task);
  ColumnarImportUsage usage;
  auto converted = normalizeImportLayout(*batch(source), pool, usage).ValueOrDie();
  auto actual = std::static_pointer_cast<arrow::ListArray>(converted->column(0));
  auto values = std::static_pointer_cast<arrow::DoubleArray>(actual->values());
  EXPECT_EQ(actual->offset(), 0);
  EXPECT_EQ(values->offset(), 0);
  EXPECT_EQ(values->data()->buffers[1]->data(),
      full->data()->child_data[0]->buffers[1]->data() + 3 * sizeof(double));
  EXPECT_TRUE(actual->IsNull(0));
  EXPECT_FALSE(actual->IsNull(1));
  EXPECT_TRUE(values->IsNull(1));
  EXPECT_DOUBLE_EQ(values->Value(3), 3.0);
  EXPECT_DOUBLE_EQ(values->Value(5), 5.0);
  EXPECT_EQ(actual->value_offset(1), 3);
  EXPECT_EQ(usage.allocatedOffsetBytes, actual->data()->buffers[1]->capacity());
  EXPECT_GE(usage.allocatedOffsetBytes, 3 * sizeof(int32_t));
  EXPECT_EQ(usage.copiedBytes, 2); // Two actual one-byte CopyBitmap outputs, not values.
  EXPECT_EQ(pool->total_bytes_allocated(), usage.allocatedOffsetBytes +
      actual->data()->buffers[0]->capacity() + values->data()->buffers[0]->capacity());
}

TEST(ColumnarImportLayoutTest, NormalizedSchemaSharesItsNestedTypeTreeWithData) {
  auto source = fixedVectors();
  auto episode = arrow::StructArray::Make({source},
      {arrow::field("embedding", source->type(), true)}).ValueOrDie();
  auto records = arrow::StructArray::Make({episode},
      {arrow::field("episode", episode->type(), true)}).ValueOrDie();
  auto pool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  ColumnarImportUsage usage;
  auto converted = normalizeImportLayout(*batch(records->Slice(1, 2)), pool, usage).ValueOrDie();
  ASSERT_TRUE(converted->ValidateFull().ok());
  auto outer = std::static_pointer_cast<arrow::StructArray>(converted->column(0));
  auto inner = std::static_pointer_cast<arrow::StructArray>(outer->field(0));
  auto vectors = std::static_pointer_cast<arrow::ListArray>(inner->field(0));
  EXPECT_EQ(outer->type(), converted->schema()->field(0)->type());
  EXPECT_EQ(inner->type(), outer->type()->field(0)->type());
  EXPECT_EQ(vectors->type(), inner->type()->field(0)->type());
  EXPECT_EQ(vectors->values()->type(), vectors->type()->field(0)->type());
  EXPECT_TRUE(vectors->IsNull(0));
  EXPECT_FALSE(vectors->IsNull(1));
  auto values = std::static_pointer_cast<arrow::DoubleArray>(vectors->values());
  EXPECT_DOUBLE_EQ(values->Value(5), 5.0);
  EXPECT_EQ(values->data()->buffers[1]->data(),
      source->data()->child_data[0]->buffers[1]->data() + 3 * sizeof(double));
}

TEST(ColumnarImportLayoutTest, NestedStructSlicePreservesFieldIdentityAndOffsets) {
  auto source = fixedVectors();
  auto rows = arrow::StructArray::Make({source}, {arrow::field("vector-field", source->type(), true)}).ValueOrDie();
  auto sliced = rows->Slice(1, 2);
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(pangrova::test::testLeafPool("nested-fixed-list-import"));
  ColumnarImportUsage usage;
  auto converted = normalizeImportLayout(*batch(sliced), pool, usage).ValueOrDie();
  auto actual = std::static_pointer_cast<arrow::StructArray>(converted->column(0));
  auto vectors = std::static_pointer_cast<arrow::ListArray>(actual->field(0));
  EXPECT_EQ(actual->offset(), 0);
  EXPECT_EQ(actual->type()->field(0)->name(), "vector-field");
  EXPECT_TRUE(vectors->IsNull(0));
  EXPECT_FALSE(vectors->IsNull(1));
  auto values = std::static_pointer_cast<arrow::DoubleArray>(vectors->values());
  EXPECT_DOUBLE_EQ(values->Value(5), 5.0);
  EXPECT_EQ(values->data()->buffers[1]->data(),
      source->data()->child_data[0]->buffers[1]->data() + 3 * sizeof(double));
}

TEST(ColumnarImportLayoutTest, MalformedFixedVectorRefusesBeforeConversionAndZeroColumnsRetainRows) {
  auto vectors = fixedVectors();
  auto malformed = vectors->data()->Copy();
  malformed->length = 4; // Actual nine-value child cannot hold four dimension-three rows.
  auto invalid = arrow::MakeArray(malformed);
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(pangrova::test::testLeafPool("invalid-fixed-list-import"));
  ColumnarImportUsage usage;
  EXPECT_FALSE(normalizeImportLayout(*batch(invalid), pool, usage).ok());
  EXPECT_EQ(usage.allocatedOffsetBytes, 0);
  EXPECT_EQ(usage.copiedBytes, 0);
  auto empty = arrow::RecordBatch::Make(arrow::schema({}), 3, arrow::ArrayVector{});
  auto converted = normalizeImportLayout(*empty, pool, usage).ValueOrDie();
  EXPECT_EQ(converted->num_columns(), 0);
  EXPECT_EQ(converted->num_rows(), 3);
}

/// Domain extension type over variable-length storage, standing in for a packed vector or geoshape
/// carried over list storage rather than Arrow's canonical fixed-size-binary uuid layout.
class ListStorageExtension final : public arrow::ExtensionType {
 public:
  ListStorageExtension() : ExtensionType(arrow::list(arrow::int32())) {}

  std::string extension_name() const override { return "pangrova.test.list_storage"; }

  bool ExtensionEquals(const arrow::ExtensionType& other) const override {
    return other.extension_name() == extension_name();
  }

  std::shared_ptr<arrow::Array> MakeArray(std::shared_ptr<arrow::ArrayData> data) const override {
    return std::make_shared<arrow::ExtensionArray>(std::move(data));
  }

  arrow::Result<std::shared_ptr<arrow::DataType>> Deserialize(
      std::shared_ptr<arrow::DataType>, const std::string&) const override {
    return std::make_shared<ListStorageExtension>();
  }

  std::string Serialize() const override { return {}; }
};

std::shared_ptr<arrow::ListArray> listStorage() {
  arrow::Int32Builder values;
  for (int32_t value : {1, 2, 3, 4, 5}) EXPECT_TRUE(values.Append(value).ok());
  arrow::TypedBufferBuilder<int32_t> offsets;
  for (int32_t offset : {0, 3, 5}) EXPECT_TRUE(offsets.Append(offset).ok());
  std::shared_ptr<arrow::Buffer> offsetBuffer;
  EXPECT_TRUE(offsets.Finish(&offsetBuffer).ok());
  return std::make_shared<arrow::ListArray>(arrow::list(arrow::int32()), 2,
      std::move(offsetBuffer), values.Finish().ValueOrDie());
}

// The data pass dispatches on the extension wrapper, so nested storage would keep its original
// child offsets and a native importer would read the window that follows the visible rows.
TEST(ColumnarImportLayoutTest, ExtensionOverNestedStorageRefusesInsteadOfImportingWrongWindow) {
  auto source = arrow::ExtensionType::WrapArray(std::make_shared<ListStorageExtension>(),
      listStorage())->Slice(1, 1);
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(
      pangrova::test::testLeafPool("extension-nested-storage"));
  ColumnarImportUsage usage;
  auto refused = normalizeImportLayout(*batch(source), pool, usage).status();
  EXPECT_TRUE(refused.IsNotImplemented()) << refused.ToString();
  EXPECT_EQ(usage.allocatedOffsetBytes, 0);
  EXPECT_EQ(usage.copiedBytes, 0);
}

// A null offset buffer is Arrow's encoding of "nothing selected"; visible rows without one have no
// representable window, and reading through the null pointer would take down the whole Worker.
TEST(ColumnarImportLayoutTest, ListWindowSynthesizesEmptyOffsetsAndRefusesVisibleRows) {
  auto pool = std::make_shared<memory::ColumnarMemoryPool>(
      pangrova::test::testLeafPool("list-window-null-offsets"));
  auto emptyData = listStorage()->data()->Copy();
  emptyData->length = 0;
  emptyData->buffers[1] = nullptr;
  auto empty = std::static_pointer_cast<arrow::ListArray>(arrow::MakeArray(emptyData));
  auto window = listOffsetWindow32(*empty, pool.get());
  ASSERT_TRUE(window.ok()) << window.status().ToString();
  auto taken = window.ValueOrDie();
  ASSERT_NE(taken.offsets, nullptr);
  EXPECT_EQ(taken.offsets->size(), sizeof(int32_t));
  EXPECT_EQ(*reinterpret_cast<const int32_t*>(taken.offsets->data()), 0);
  EXPECT_EQ(taken.childStart, 0);
  EXPECT_EQ(taken.childLength, 0);
  EXPECT_TRUE(taken.allocatedOffsets);

  auto visible = listStorage()->data()->Copy();
  visible->buffers[1] = nullptr;
  auto malformed = std::static_pointer_cast<arrow::ListArray>(arrow::MakeArray(visible));
  auto refused = listOffsetWindow32(*malformed, pool.get()).status();
  EXPECT_TRUE(refused.IsInvalid()) << refused.ToString();
}
}  // namespace
}  // namespace pangrova::columnar
