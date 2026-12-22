#include "capabilities/artifact/TabularExportWriter.h"
#include "engine/resource/VerifiedTabularRangeReader.h"
#include "TestMemoryHelper.h"
#include "TestTempDirectory.h"

#include <arrow/array.h>
#include <arrow/memory_pool.h>
#include <openssl/evp.h>
#include <gtest/gtest.h>
#include "velox/vector/FlatVector.h"

#include <array>
#include <filesystem>
#include <fstream>
#include <iterator>

namespace pangrova::artifact {
namespace {

TEST(TabularExportRoundTripTest, NativeWriterAndVerifiedReaderAgreeOnPhysicalSchemaAndNulls) {
  using namespace facebook::velox;
  auto pool = pangrova::test::testLeafPool("tabular-export-roundtrip");
  pangrova::test::TestTempDirectory directory;
  auto type = ROW({"id", "value"}, {BIGINT(), BIGINT()});
  auto rows = BaseVector::create<RowVector>(type, 3, pool.get());
  auto* ids = rows->childAt(0)->asFlatVector<int64_t>();
  auto* values = rows->childAt(1)->asFlatVector<int64_t>();
  for (int i = 0; i < 3; ++i) { ids->set(i, i + 1); values->set(i, i * 10); }
  values->setNull(1, true);

  auto path = directory.path() / "output.arrow";
  constexpr uint64_t budget = 1024 * 1024;
  {
    TabularExportWriter writer(path.string(), pool.get(), type, budget);
    writer.write(rows);
    writer.finish();
    EXPECT_EQ(writer.rowsWritten(), 3);
  }
  std::ifstream file(path, std::ios::binary);
  std::string data((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  ASSERT_EQ(EVP_Digest(data.data(), data.size(), digest.data(), &size, EVP_sha256(), nullptr), 1);
  ASSERT_EQ(size, 32);
  auto result = resource::VerifiedTabularRangeReader::open({
      {path.string(), data.size(), std::string(reinterpret_cast<char*>(digest.data()), size), 3, 1, 3}},
      tabularExportPhysicalSchema(type, pool.get()), {"value", "id"}, 2,
      budget, budget, arrow::default_memory_pool(), [] { return false; });
  ASSERT_TRUE(result.ok()) << result.status();
  auto next = (*result)->next(2);
  ASSERT_TRUE(next.ok()) << next.status();
  ASSERT_TRUE(*next);
  EXPECT_EQ((*next)->num_rows(), 2);
  EXPECT_TRUE((*next)->column(0)->IsNull(0));
  EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>((*next)->column(0))->Value(1), 20);
  EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>((*next)->column(1))->Value(0), 2);
  auto eof = (*result)->next(2);
  ASSERT_TRUE(eof.ok());
  EXPECT_FALSE(*eof);
}

}  // namespace
}  // namespace pangrova::artifact
