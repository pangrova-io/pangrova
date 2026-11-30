#include "ExactSourceIdentityFixture.h"
#include "TestMemoryHelper.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/ExactSourceReadFile.h"

#include <gtest/gtest.h>
#include <array>
#include <stdexcept>

namespace pangrova::resource::test {
namespace {
using namespace fixture;
using namespace protocol::v2;

ObjectStoreExecutionBinding authority(const DataSplit& split) {
  ObjectStoreExecutionBinding storage;
  *storage.mutable_catalog() = split.catalog();
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("s3://bucket/warehouse");
  auto* s3 = storage.mutable_s3();
  s3->set_endpoint("http://127.0.0.1:9000");
  s3->set_region("test-region");
  s3->set_path_style_access(true);
  s3->set_tls_enabled(false);
  s3->set_access_key("fixture");
  s3->set_secret_key("fixture-secret");
  return storage;
}

TEST(ExactSourceReadFileTest, PrivateLeaseExposesExactIdentityAndRejectsInvalidReadsBeforeIo) {
  auto split = qualified();
  auto storage = authority(split);
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  auto pool = pangrova::test::testLeafPool("exact-source-read-file");
  folly::CancellationSource cancelled;
  // Opens a real scoped Native provider lease, but not an object or latest
  // metadata. No server is needed for the rejected admissions below.
  auto reader = ExactSourceReadFile::open(split, storage.SerializeAsString(), "tenant",
      budget, pool, cancelled.getToken());
  EXPECT_EQ(reader->size(), kSize);
  EXPECT_EQ(reader->getName(), kOriginal);
  EXPECT_FALSE(reader->hasPreadvAsync());
  EXPECT_FALSE(reader->shouldCoalesce());
  EXPECT_EQ(reader->getNaturalReadSize(), kExactReadRangeBytes);
  std::array<char, 9> bytes{};
  EXPECT_THROW(reader->pread(kSize - 1, 2, bytes.data()), std::invalid_argument);
  EXPECT_THROW(reader->pread(0, bytes.size(), bytes.data()), std::runtime_error);
  EXPECT_THROW(reader->pread(0, kExactReadRangeBytes + 1), std::invalid_argument);
  EXPECT_EQ(reader->pread(kSize, 0, nullptr).size(), 0);
  EXPECT_EQ(budget->snapshot().requested_bytes, 0);
  EXPECT_EQ(budget->snapshot().payload_calls, 0);
  EXPECT_EQ(budget->activeReads(), 0);
  cancelled.requestCancellation();
  EXPECT_THROW(reader->pread(0, 1, bytes.data()), std::runtime_error);
  EXPECT_EQ(budget->snapshot().requested_bytes, 0);
  budget->stopAndDrain();
}

TEST(ExactSourceReadFileTest, NativeAuthorityCannotSubstituteTenantStorageRouteOrProvider) {
  auto split = qualified();
  auto storage = authority(split);
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  auto pool = pangrova::test::testLeafPool("exact-source-route");
  folly::CancellationSource cancelled;
  auto open = [&](const ObjectStoreExecutionBinding& local, const std::string& tenant) {
    return ExactSourceReadFile::open(split, local.SerializeAsString(), tenant,
        budget, pool, cancelled.getToken());
  };
  EXPECT_THROW(open(storage, "other"), std::runtime_error);
  auto changed = storage;
  changed.mutable_s3()->set_region("other-region");
  EXPECT_THROW(open(changed, "tenant"), std::runtime_error);
  changed = storage;
  changed.mutable_s3()->set_path_style_access(false);
  EXPECT_THROW(open(changed, "tenant"), std::runtime_error);
  changed = storage;
  changed.set_warehouse_uri("s3://bucket/other");
  EXPECT_THROW(open(changed, "tenant"), std::runtime_error);
  changed = storage;
  changed.mutable_oss();
  EXPECT_THROW(open(changed, "tenant"), std::invalid_argument);
  EXPECT_EQ(budget->snapshot().payload_calls, 0);
  EXPECT_EQ(budget->snapshot().metadata_calls, 0);
  EXPECT_EQ(budget->activeReads(), 0);
}

}  // namespace
}  // namespace pangrova::resource::test
