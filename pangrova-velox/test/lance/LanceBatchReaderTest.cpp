// LanceBatchReaderTest: local component checks for LanceBatchReader.
//
// Managed catalog reads require the Meta-native authority and are covered by
// the Java/Meta integration tests, not by a local test broker.

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <folly/ScopeGuard.h>
#include <openssl/evp.h>

#include "TestMemoryHelper.h"
#include "TestTempDirectory.h"
#include "lance/LanceBatchReader.h"
#include "LanceTestDataset.h"
#include "lance/LanceBatchWriter.h"
#include "engine/delete/PaimonSnapshotDeletionFilter.h"
#include "engine/resource/OrdinaryObjectRangeReader.h"
#include "engine/resource/TaskObjectReadBudget.h"

#include "lance_c_ffi.h"
#include "pangrova/protocol/v2/result.pb.h"
#include "pangrova/protocol/v2/task.pb.h"

#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::lance::test {
namespace {

using namespace facebook::velox;

class LanceBatchReaderTest : public ::testing::Test {
 protected:
  void SetUp() override {
    pool_ = pangrova::test::testLeafPool("LanceBatchReaderTest");
    tmpDir_ = directory_.path();
  }

  void TearDown() override { pool_.reset(); }

  std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  pangrova::test::TestTempDirectory directory_;
  std::filesystem::path tmpDir_;
};

TEST_F(LanceBatchReaderTest, RejectsNullMemoryPool) {
  auto outputType = ROW({"id"}, {BIGINT()});
  EXPECT_THROW(
      LanceBatchReader(nullptr, outputType, "/tmp/not-opened.lance", 1, {}, {}, "", 0),
      std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, RejectsNullOutputType) {
  EXPECT_THROW(
      LanceBatchReader(pool_.get(), nullptr, "/tmp/not-opened.lance", 1, {}, {}, "", 0),
      std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, RejectsEmptyFilePath) {
  auto outputType = ROW({"id"}, {BIGINT()});
  EXPECT_THROW(
      LanceBatchReader(pool_.get(), outputType, "", 1, {}, {}, "", 0),
      std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, RejectsNonexistentFile) {
  auto outputType = ROW({"id"}, {BIGINT()});
  const std::string path = "/nonexistent/path/data.lance";
  protocol::v2::ScanPartitionDetail detail;
  EXPECT_THROW(
      LanceBatchReader(pool_.get(), outputType, path, 1, {},
          pangrova::test::testStorageBinding(path),
          pangrova::test::testReadDetail(detail), 0),
      std::runtime_error);
}

TEST_F(LanceBatchReaderTest, RejectsUnpinnedOrMissingVersion) {
  auto outputType = ROW({"id", "name"}, {BIGINT(), VARCHAR()});
  const std::string path = "/nonexistent/path/data.lance";
  protocol::v2::ScanPartitionDetail detail;
  const auto storage = pangrova::test::testStorageBinding(path);
  const auto readDetail = pangrova::test::testReadDetail(detail);
  EXPECT_THROW(
      LanceBatchReader(pool_.get(), outputType, path, 0, {}, storage, readDetail, 0),
      std::invalid_argument);
  EXPECT_THROW(
      LanceBatchReader(pool_.get(), outputType, path, 2, {}, storage, readDetail, 0),
      std::runtime_error);
}

TEST_F(LanceBatchReaderTest, RequiredFfiAbiAndRuntimeAreReady) {
  EXPECT_EQ(
      lance_ffi_abi_version(),
      static_cast<uint32_t>(PANGROVA_LANCE_C_FFI_ABI_VERSION));
  EXPECT_EQ(lance_ffi_runtime_init(), 0);
}

TEST_F(LanceBatchReaderTest, SdkDeletionContainerUsesOrdinarySharedRangeCrcAndCardinality) {
  roaring::Roaring bitmap;
  bitmap.add(1);
  bitmap.add(3);
  std::string portable(bitmap.getSizeInBytes(), '\0');
  bitmap.write(portable.data());
  const auto integer = [](uint32_t value) {
    std::string bytes(4, '\0');
    for (size_t index = 0; index < 4; ++index) bytes[index] = static_cast<char>(value >> ((3 - index) * 8));
    return bytes;
  };
  std::string body = integer(1581511376u) + portable;
  boost::crc_32_type crc;
  crc.process_bytes(body.data(), body.size());
  const std::string payload = integer(body.size()) + body + integer(crc.checksum());
  const auto file = (tmpDir_ / "shared-deletion-index.bin").string();
  {
    std::ofstream output(file, std::ios::binary);
    output << std::string(13, 'p') << payload << std::string(9, 's');
  }
  protocol::v2::DeletionVectorReference reference;
  reference.set_opaque_location(file);
  reference.set_byte_offset(13);
  reference.set_byte_length(body.size());
  reference.set_cardinality(2);
  reference.set_physical_rows(5);
  const auto storage = pangrova::test::testStorageBinding(file);
  const uint64_t deadline = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60000;
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(8 + payload.size(), "tenant-a");
  resource::OrdinaryObjectRangeReader::Task task{storage, deadline, budget, pool_, {}};
  const auto before = pool_->usedBytes();
  delete_filter::PaimonSnapshotDeletionFilter filter(reference, task);
  EXPECT_EQ(pool_->usedBytes(), before);
  EXPECT_EQ(budget->snapshot().metadata_calls, 1);
  EXPECT_EQ(budget->snapshot().payload_calls, 2);
  EXPECT_EQ(budget->requestedBytes(), 8 + payload.size());
  EXPECT_EQ(budget->completedReturnedBytes(), 8 + payload.size());
  EXPECT_EQ(budget->activeReads(), 0);
  auto row = std::make_shared<RowVector>(pool_.get(), ROW({"id"}, {BIGINT()}), nullptr, 5,
      std::vector<VectorPtr>{BaseVector::create(BIGINT(), 5, pool_.get())});
  SelectivityVector selected(5);
  filter.apply(*row, selected, 0);
  EXPECT_EQ(selected.countSelected(), 3);
  EXPECT_FALSE(selected.isValid(1));
  EXPECT_FALSE(selected.isValid(3));
  reference.mutable_exact_revision();
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::invalid_argument);
  EXPECT_EQ(budget->snapshot().metadata_calls, 1);
  reference.clear_exact_revision();
  const auto withRow = pool_->usedBytes();
  task.budget = std::make_shared<resource::TaskObjectReadBudget>(7 + payload.size());
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), resource::ObjectReadRejected);
  EXPECT_EQ(task.budget->completedReturnedBytes(), 8);
  EXPECT_EQ(task.budget->activeReads(), 0);
  EXPECT_EQ(pool_->usedBytes(), withRow);
  task.budget = std::make_shared<resource::TaskObjectReadBudget>(1024);
  task.deadline_epoch_ms = 1;
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::runtime_error);
  EXPECT_EQ(task.budget->snapshot().metadata_calls, 0);
  task.deadline_epoch_ms = deadline;
  task.budget = std::make_shared<resource::TaskObjectReadBudget>(1024);
  folly::CancellationSource cancel;
  task.cancellation = cancel.getToken();
  cancel.requestCancellation();
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), resource::ObjectReadRejected);
  EXPECT_EQ(task.budget->snapshot().metadata_calls, 0);
  task.cancellation = folly::CancellationToken{};
  reference.set_cardinality(3);
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::invalid_argument);
  reference.set_cardinality(2);
  reference.set_physical_rows(3);
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::invalid_argument);
  reference.set_physical_rows(5);
  {
    std::fstream output(file, std::ios::binary | std::ios::in | std::ios::out);
    output.seekp(13 + payload.size() - 1);
    output.put(static_cast<char>(payload.back() ^ 1));
  }
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, OrdinaryReaderJoinsBoundedWindowsInOneTaskBuffer) {
  constexpr uint64_t size = 8 * 1024 * 1024 + 7;
  const auto file = (tmpDir_ / "ordinary-vector.bin").string();
  {
    std::ofstream output(file, std::ios::binary);
    output.put('a');
    output.seekp(size - 1);
    output.put('z');
    ASSERT_TRUE(output.good());
  }
  const auto storage = pangrova::test::testStorageBinding(file);
  const uint64_t deadline = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60000;
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(size);
  auto taskRoot = pangrova::test::testRootPool("ordinary-range-task");
  auto taskPool = taskRoot->addLeafChild("deletion-vector");
  const auto before = taskPool->usedBytes();
  bool consumed = false;
  {
    resource::OrdinaryObjectRangeReader reader({storage, deadline, budget, taskPool, {}}, file);
    reader.read(0, size, [&](std::string_view bytes) {
      ASSERT_EQ(bytes.size(), size);
      EXPECT_EQ(bytes.front(), 'a');
      EXPECT_EQ(bytes.back(), 'z');
      EXPECT_GE(taskPool->usedBytes(), before + size);
      consumed = true;
    });
  }
  EXPECT_TRUE(consumed);
  EXPECT_EQ(taskPool->usedBytes(), before);
  EXPECT_EQ(budget->snapshot().metadata_calls, 1);
  EXPECT_EQ(budget->snapshot().payload_calls, 2);
  EXPECT_EQ(budget->completedReturnedBytes(), size);
  EXPECT_EQ(budget->activeReads(), 0);
}

}  // namespace
}  // namespace pangrova::lance::test
