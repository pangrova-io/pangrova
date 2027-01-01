#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>

#include "engine/resource/ScopedObjectVersionReader.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::split {
class ExactPaimonMorReadContext;
class ExactIcebergEqualityReadContext;
struct ExactSourceReadContext;
}

namespace pangrova::resource {

// The caller selects one validated Worker-local authority before invoking a
// provider. Opening is local, with no network I/O or detached work.
using ScopedSourceReaderFactory = std::function<std::unique_ptr<ScopedObjectVersionReader>(
    const protocol::v2::DataSplit&, const protocol::v2::ObjectStoreExecutionBinding&, const std::string&)>;

// Select a provider for an already admitted immutable source. This does not
// admit a public task, authorize an artifact mutation, or open an ambient filesystem.
std::unique_ptr<ScopedObjectVersionReader> openScopedSourceReader(
    const protocol::v2::DataSplit& selected, const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const ScopedSourceReaderFactory& ossProvider = {});

// Borrow one immutable split for its synchronous pruning pass. Each ordinal
// still opens an independent version reader under the caller's live lease.
class ScopedScalarIndexReaders final {
 public:
  ScopedScalarIndexReaders(const split::ExactSourceReadContext& context, std::string tenant);
  ~ScopedScalarIndexReaders();
  ScopedScalarIndexReaders(const ScopedScalarIndexReaders&) = delete;
  ScopedScalarIndexReaders& operator=(const ScopedScalarIndexReaders&) = delete;

  std::unique_ptr<ScopedObjectVersionReader> open(int ordinal);

 private:
  struct Session;
  const split::ExactSourceReadContext& context_;
  const std::string tenant_;
  std::unique_ptr<Session> session_;
};

// The only source of a retained MOR member is the previously validated
// original group. The normal whole-file injected factory is unchanged.
std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonMorSourceReader(
    const split::ExactPaimonMorReadContext& group, size_t ordinal);

std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonMorVector(
    const split::ExactPaimonMorReadContext& group, size_t ordinal,
    const protocol::v2::DeletionVectorReference& reference);

// An accepted Paimon manifest retains its own original version under the table read lease.
std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonManifestReader(
    const split::ExactSourceReadContext& context);

// Fixed MOW sidecar of the same admitted logical source and S3 owner.
std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonDeletionVectorReader(
    const split::ExactSourceReadContext& context);

// No standalone URI open: reads use either the validated original data member
// or a dependency of that same admitted Iceberg equality group.
std::unique_ptr<ScopedObjectVersionReader> openScopedIcebergEqualityMember(
    const split::ExactIcebergEqualityReadContext& group, std::optional<size_t> dependency);

using ScopedLanceOssReaderFactory = std::function<std::unique_ptr<ScopedObjectVersionReader>(
    const protocol::v2::LanceReadObjectReceipt&)>;

ScopedLanceOssReaderFactory makeScopedLanceOssScalarReader(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted, const protocol::v2::LanceReadObjectReceipt& manifest,
    std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage, bool metadata);

// Build a task-local provider session from the already admitted selected route.
ScopedLanceOssReaderFactory makeScopedLanceOssSelectedReader(
    const protocol::v2::ScanPartitionDetail& partition,
    std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage);

}  // namespace pangrova::resource
