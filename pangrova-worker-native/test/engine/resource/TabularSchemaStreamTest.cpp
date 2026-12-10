#include "engine/resource/TabularSchemaStream.h"

#include <arrow/ipc/reader.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>

namespace pangrova::resource {
namespace {

TEST(TabularSchemaStreamTest, OfficialReaderReopensExactPhysicalSchemaWithoutAnyBatch) {
  const auto schema = arrow::schema({
      arrow::field("时刻", arrow::time32(arrow::TimeUnit::MILLI), false),
      arrow::field("micros", arrow::time64(arrow::TimeUnit::MICRO)),
      arrow::field("timestamp", arrow::timestamp(arrow::TimeUnit::NANO)),
      arrow::field("frames", arrow::list(arrow::field("point", arrow::float32(), false))),
  }, arrow::key_value_metadata({"origin"}, {"native"}));
  const auto encoded = tabularSchemaStream(schema, arrow::default_memory_pool());
  ASSERT_TRUE(encoded.ok()) << encoded.status().ToString();
  const auto same = tabularSchemaStream(schema, arrow::default_memory_pool());
  ASSERT_TRUE(same.ok());
  EXPECT_TRUE((*encoded)->Equals(**same));
  auto source = std::make_shared<arrow::io::BufferReader>(*encoded);
  const auto reader = arrow::ipc::RecordBatchStreamReader::Open(source);
  ASSERT_TRUE(reader.ok()) << reader.status().ToString();
  EXPECT_TRUE((*reader)->schema()->Equals(*schema, true));
  const auto next = (*reader)->Next();
  ASSERT_TRUE(next.ok());
  EXPECT_EQ(*next, nullptr);
  EXPECT_EQ(*source->Tell(), (*encoded)->size());
}

TEST(TabularSchemaStreamTest, SerializationLimitIncludesFramingAndMetadata) {
  auto schema = arrow::schema({arrow::field("v", arrow::int64())},
      arrow::key_value_metadata({"note"}, {std::string(kMaximumTabularSchemaStreamBytes, 'x')}));
  EXPECT_TRUE(tabularSchemaStream(schema, arrow::default_memory_pool()).status().IsCapacityError());
}

}  // namespace
}  // namespace pangrova::resource
