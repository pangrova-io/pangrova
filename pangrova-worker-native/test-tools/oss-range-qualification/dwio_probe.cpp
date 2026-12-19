#include "OrdinaryOssReadFixture.h"
#include "TestMemoryHelper.h"
#include "engine/resource/oss/OssScopedVersionReader.h"
#include "engine/split/ExactSourceIdentity.h"
#include "engine/velox/connector/PangrovaTableHandle.h"
#include "engine/velox/connector/PangrovaVeloxConnector.h"
#include "engine/velox/runtime/NativeEngineLifecycle.h"

#include <folly/futures/Future.h>
#include <folly/init/Init.h>
#include <google/protobuf/stubs/common.h>
#include <velox/dwio/common/FileSink.h>
#include <velox/dwio/parquet/writer/Writer.h>
#include <velox/vector/BaseVector.h>
#include <velox/vector/ComplexVector.h>
#include <velox/vector/DecodedVector.h>
#include <velox/vector/FlatVector.h>

#include <charconv>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <unordered_map>
#include <vector>

namespace {
namespace sdk = facebook::velox;
namespace pg = pangrova;
namespace resource = pg::resource;

const std::vector<int64_t> originalRows{10, 11, 12, 20, 21, 22};
const auto type = [] { return sdk::ROW({"id"}, {sdk::BIGINT()}); };

void writeGeneration(const std::string& path, int64_t delta) {
  auto root = pg::test::testRootPool("oss-dwio-writer");
  auto pool = root->addLeafChild("writer");
  const auto rowType = type();
  const auto count = static_cast<sdk::vector_size_t>(originalRows.size());
  auto ids = sdk::BaseVector::create(sdk::BIGINT(), count, pool.get());
  auto flat = ids->asFlatVector<int64_t>();
  for (sdk::vector_size_t row = 0; row < count; ++row) {
    flat->set(row, originalRows[row] + delta);
  }
  auto batch = std::make_shared<sdk::RowVector>(
      pool.get(), rowType, nullptr, count, std::vector<sdk::VectorPtr>{ids});
  auto config = std::make_shared<const sdk::config::ConfigBase>(
      std::unordered_map<std::string, std::string>{});
  sdk::parquet::WriterOptions options;
  options.memoryPool = root.get();
  options.compressionKind = sdk::common::CompressionKind_NONE;
  options.enableDictionary = false;
  options.flushPolicyFactory = [] {
    return std::make_unique<sdk::parquet::DefaultFlushPolicy>(3, std::numeric_limits<int64_t>::max());
  };
  sdk::dwio::common::FileSink::Options sinkOptions{.connectorProperties = config, .pool = pool.get()};
  sdk::parquet::Writer writer(
      std::make_unique<sdk::dwio::common::LocalFileSink>(path, sinkOptions), options, rowType);
  writer.write(batch);
  writer.close();
}

void scanGeneration(const std::string& endpoint, const std::string& ca, uint64_t size, bool paimon) {
  const auto task = resource::test::oss::retainedFormatInput(endpoint, paimon, size, originalRows.size());
  const auto& original = task.splits(0);
  const auto& storage = task.worker_local_storage_bindings(0);
  auto root = pg::test::testRootPool("oss-dwio-reader");
  auto pool = root->addLeafChild("reader");
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(size * 64);
  unsigned opens = 0;
  // The TLS trust file is supplied only by this local qualification process,
  // not by a task, and the official SDK reader owns the exact receipt route.
  resource::ScopedSourceReaderFactory provider =
      [&](const pg::protocol::v2::DataSplit& split,
          const pg::protocol::v2::ObjectStoreExecutionBinding& authority, const std::string& tenant) {
        if (budget->activeReads() != 1) throw std::logic_error("Expected joined reader opening");
        ++opens;
        return resource::openPrivateOssSourceReader(split, authority, tenant, ca);
      };
  std::vector<int64_t> rows;
  {
    const auto scanType = type();
    const auto outputType = sdk::ROW({"selected_id"}, {sdk::BIGINT()});
    auto config = std::make_shared<const sdk::config::ConfigBase>(
        std::unordered_map<std::string, std::string>{});
    pg::velox::PangrovaVeloxConnector connector(
        pg::velox::PangrovaVeloxConnector::kConnectorId, config, provider);
    auto table = std::make_shared<const pg::velox::PangrovaTableHandle>(
        connector.connectorId(), original.source_id(), "oss-read", scanType, nullptr, budget);
    sdk::connector::ColumnHandleMap columns{
        {"selected_id", std::make_shared<const pg::velox::PangrovaColumnHandle>("id")}};
    // The pinned Velox context supplies the actual task budget/cancellation and
    // source assignment path used by ordinary connector-created readers.
    sdk::connector::ConnectorQueryCtx query(pool.get(), root.get(), config.get(), nullptr,
        sdk::common::PrefixSortConfig{}, nullptr, nullptr, "oss-query", "oss-task", "oss-read", 0, "UTC");
    auto source = connector.createDataSource(outputType, table, columns, &query);
    pg::split::SplitConfig selected;
    selected.connector_id = original.connector_id();
    selected.split_id = original.split_id();
    selected.table_name = original.source_id();
    selected.source_snapshot = original.source_snapshot();
    selected.data_object_id = original.data_object_id();
    selected.file_path = original.opaque_location();
    selected.file_format = pg::split::FileFormatType::PARQUET;
    selected.length = static_cast<int64_t>(size);
    selected.exact_source = std::make_shared<const pg::split::ExactSourceReadContext>(
        original, std::make_shared<const pg::protocol::v2::ObjectStoreExecutionBinding>(storage),
        task.deadline_epoch_ms());
    if (paimon) {
      selected.paimon.emplace().snapshot_id = 1;
    } else {
      selected.iceberg.emplace().snapshot_id = 1;
      selected.iceberg->data_file_size_bytes = selected.length;
    }
    source->addSplit(std::make_shared<pg::velox::PangrovaConnectorSplit>(
        pg::velox::PangrovaVeloxConnector::kConnectorId, selected));
    sdk::ContinueFuture future = folly::makeSemiFuture();
    for (auto batch = source->next(2, future); batch && *batch; batch = source->next(2, future)) {
      if ((*batch)->type()->toString() != outputType->toString()) {
        throw std::runtime_error("Retained OSS scan lost its connector column assignment");
      }
      sdk::DecodedVector decoded(*(*batch)->childAt(0));
      for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) {
        rows.push_back(decoded.valueAt<int64_t>(row));
      }
    }
  }
  const auto read = budget->snapshot();
  if (rows != originalRows || opens != 1 || read.payload_calls == 0 || read.failed_calls != 0
      || read.requested_bytes != read.returned_bytes || budget->activeReads() != 0) {
    throw std::runtime_error("Retained OSS format scan differs from its original rows or joined accounting");
  }
  budget->stopAndDrain();
  std::cout << "OSS_DWIO_RESULT " << (paimon ? "paimon" : "iceberg") << " " << rows.size()
            << " " << read.payload_calls << " " << read.returned_bytes << std::endl;
}

uint64_t parseSize(const std::string& value) {
  uint64_t size = 0;
  const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), size);
  if (error != std::errc{} || end != value.data() + value.size() || size == 0 || size > 8ULL * 1024 * 1024) {
    throw std::invalid_argument("Invalid small qualification fixture size");
  }
  return size;
}

}  // namespace

int main(int argc, char** argv) {
  folly::Init init{&argc, &argv, false};
  int status = 0;
  try {
    if (argc == 4 && std::string_view(argv[1]) == "write") {
      writeGeneration(argv[2], 0);
      writeGeneration(argv[3], 1000);
    } else if (argc == 5 && std::string_view(argv[1]) == "scan") {
      const auto size = parseSize(argv[4]);
      scanGeneration(argv[2], argv[3], size, false);
      scanGeneration(argv[2], argv[3], size, true);
    } else {
      throw std::invalid_argument("Expected write ORIGINAL CURRENT or scan ENDPOINT CA SIZE");
    }
  } catch (const std::exception&) {
    // No signed URL, storage credentials or backend diagnostic leaves the probe.
    std::cerr << "OSS DWIO qualification failed" << std::endl;
    status = 1;
  }
  pg::jni::shutdownVeloxRuntime();
  pg::jni::NativeEngineLifecycle::instance().finalizeProcess();
  google::protobuf::ShutdownProtobufLibrary();
  return status;
}
