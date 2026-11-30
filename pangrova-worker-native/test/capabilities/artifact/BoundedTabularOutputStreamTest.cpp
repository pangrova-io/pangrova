#include "capabilities/artifact/BoundedTabularOutputStream.h"

#include <arrow/array/builder_primitive.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>
#include <arrow/record_batch.h>
#include <gtest/gtest.h>

namespace pangrova::artifact {
namespace {

TEST(BoundedTabularOutputStreamTest, ExactGrantDoesNotWriteBeyondBoundary) {
  auto output = arrow::io::BufferOutputStream::Create();
  ASSERT_TRUE(output.ok());
  BoundedTabularOutputStream stream(*output, 4);
  EXPECT_TRUE(stream.Write("four", 4).ok());
  EXPECT_EQ(*stream.Tell(), 4);
  EXPECT_TRUE(stream.Write("x", 1).IsCapacityError());
  EXPECT_EQ(*(*output)->Tell(), 4);
  EXPECT_FALSE(stream.Write("", 0).ok());
  EXPECT_TRUE(stream.Close().ok());
}

TEST(BoundedTabularOutputStreamTest, ArrowIpcFramingIsIncludedAndOversizedBatchFailsWithoutTruncationReceipt) {
  auto output = arrow::io::BufferOutputStream::Create();
  ASSERT_TRUE(output.ok());
  auto sink = std::make_shared<BoundedTabularOutputStream>(*output, 256);
  auto schema = arrow::schema({arrow::field("value", arrow::int64())});
  auto writer = arrow::ipc::MakeStreamWriter(sink, schema);
  ASSERT_TRUE(writer.ok());
  arrow::Int64Builder values;
  for (int i = 0; i < 1024; ++i) ASSERT_TRUE(values.Append(i).ok());
  auto array = values.Finish();
  ASSERT_TRUE(array.ok());
  auto batch = arrow::RecordBatch::Make(schema, 1024, {*array});
  EXPECT_TRUE((*writer)->WriteRecordBatch(*batch).IsCapacityError());
  EXPECT_LE(*sink->Tell(), 256);
  EXPECT_LE(*(*output)->Tell(), 256);
  EXPECT_FALSE((*writer)->Close().ok());
}

}  // namespace
}  // namespace pangrova::artifact
