#pragma once

#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <type_traits>
#include <variant>
#include <unordered_set>

#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/s3/S3ExactObjectSession.h"
#include "engine/resource/ScopedSourceReaderFactory.h"
#include "lance/LanceRetainedS3Reader.h"
#include "lance/LanceSelectedReadOwners.h"
#include "lance/LanceStorageContext.h"

namespace pangrova::lance {

// Process-local qualified original read only. A wire FileSplitDetail cannot
// create its owner. Original partition and private scalar selections share
// the same admitted task lease; neither variant grants a source capability.
struct SelectedLanceReadUnit final {
  using Partition = protocol::v2::ScanPartitionDetail;
  using Scalar = protocol::v2::LanceScalarIndexReadSelection;
  using Official = protocol::v2::LanceOfficialIndexReadSelection;
  using History = protocol::v2::LanceRealtimeHistoryReadSelection;
  using Selection = std::variant<Partition, Scalar, Official, History>;

  const Selection selection;
  const std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage;
  const LanceSelectedReadOwners::Factory retainedFactory;

  bool isScalar() const noexcept { return std::holds_alternative<Scalar>(selection); }
  bool isOfficial() const noexcept { return std::holds_alternative<Official>(selection); }
  bool isIndexedRead() const noexcept { return isScalar() || isOfficial(); }
  bool isRetainedHistory() const noexcept { return std::holds_alternative<History>(selection); }
  const protocol::v2::ExternalLanceReadRegistration* observed() const {
    const auto* p = std::get_if<Partition>(&selection);
    return p && p->has_external_lance() ? &p->external_lance() : nullptr;
  }
  const std::string& tenant() const { return observed() ? observed()->tenant_id() : accepted().tenant_id(); }
  const std::string& datasetUri() const { return observed() ? observed()->dataset_uri() : accepted().dataset_uri(); }
  uint64_t version() const { return observed() ? observed()->version() : accepted().version(); }
  bool hasOriginalReceipts() const {
    if (observed()) {
      const auto& part = std::get<Partition>(selection);
      return !part.has_accepted_snapshot() && part.has_exact_read_receipts() && storage
          && storage->has_qualified_external_lance_read();
    }
    return originalReceipts(selection);
  }
  const protocol::v2::AcceptedSourceSnapshotRef& accepted() const { return originalSnapshot(selection); }
  const protocol::v2::LancePartitionReadReceipts& receipts() const {
    return std::visit([](const auto& value) -> const protocol::v2::LancePartitionReadReceipts& {
      if constexpr (std::is_same_v<std::decay_t<decltype(value)>, History>) {
        throw std::logic_error("Retained event history owns its independent physical receipt roster");
      } else {
        return value.exact_read_receipts();
      }
    }, selection);
  }

  // True scalar identities are whole-snapshot typed selections, never
  // invented partition numbers. This map-free canonical protobuf uses the
  // same original wire bytes as NativeScalarIndexReadCodec.dataObjectId.
  std::string dataObjectId() const {
    const auto& id = observed() ? observed()->registration_id() : accepted().table_id();
    const auto prefix = id + ":" + std::to_string(version()) + ":";
    if (const auto* partition = std::get_if<Partition>(&selection)) {
      if (partition->has_protected_lance_scalar_read()) return partition->protected_lance_scalar_read().physical_id();
      return prefix + std::to_string(partition->partition_id());
    }
    resource::FileContentDigest digest;
    std::visit([&](const auto& selected) { digest.append(selected.SerializeAsString()); }, selection);
    const auto bytes = digest.finish().sha256;
    constexpr char digits[] = "0123456789abcdef";
    std::string hex;
    hex.reserve(bytes.size() * 2);
    for (unsigned char value : bytes) {
      hex.push_back(digits[value >> 4]);
      hex.push_back(digits[value & 0x0f]);
    }
    return prefix + (isRetainedHistory() ? "realtime-history:" : isOfficial() ? "official:" : "scalar:") + hex;
  }

  bool matches(const protocol::v2::FileSplitDetail& original) const {
    if (const auto* partition = std::get_if<Partition>(&selection)) {
      return original.has_scan_partition() &&
          original.scan_partition().SerializeAsString() == partition->SerializeAsString();
    }
    if (const auto* scalar = std::get_if<Scalar>(&selection)) {
      return original.has_lance_scalar_index() &&
          original.lance_scalar_index().SerializeAsString() == scalar->SerializeAsString();
    }
    if (const auto* history = std::get_if<History>(&selection)) {
      return original.has_lance_realtime_history() &&
          original.lance_realtime_history().SerializeAsString() == history->SerializeAsString();
    }
    return original.has_lance_official_index() &&
        original.lance_official_index().SerializeAsString() == std::get<Official>(selection).SerializeAsString();
  }

  // From the already resolved immutable Worker-local original storage
  // authority; no lookup, credentials refresh, or alternate source route.
  static std::shared_ptr<const SelectedLanceReadUnit> fromOriginalS3(
      Partition partition, std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage,
      std::shared_ptr<const LanceStorageContext> authority) {
    return fromRetainedS3(std::move(partition), std::move(storage), std::move(authority));
  }

  // Original read-only provider capability, limited to the immutable receipts
  // authenticated by this task's enrolled Worker. Never hands the connector
  // a general S3 reader or a current-key callback.
  static std::shared_ptr<const SelectedLanceReadUnit> fromProtectedS3(Partition partition,
      std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage) {
    const auto& proof = partition.protected_lance_scalar_read();
    const auto& head = partition.accepted_snapshot();
    if (!storage || !storage->has_s3() || storage->has_oss() || !partition.has_protected_lance_scalar_read() ||
        partition.protected_lance_sql_pin().size() != 125 || !partition.has_accepted_snapshot() ||
        partition.has_external_lance() || partition.has_exact_read_receipts() || proof.original_data_size() < 1 ||
        proof.original_data_size() > 256 || proof.dataset_uri() != head.dataset_uri() ||
        proof.exact_revision_scope_sha256() != head.exact_revision_scope_sha256() ||
        storage->tenant_id() != head.tenant_id() || storage->catalog().SerializeAsString() != head.catalog().SerializeAsString()) {
      throw std::invalid_argument("Protected read lacks its original immutable provider and selection");
    }
    const std::string root = head.dataset_uri();
    auto session = std::make_shared<const resource::S3ExactObjectSession>(*storage, head.catalog(), root,
        head.exact_revision_scope_sha256(), head.tenant_id(), root + "/" + proof.original_manifest().relative_path());
    auto roster = std::make_shared<std::unordered_set<std::string>>();
    roster->insert(proof.original_manifest().SerializeAsString());
    for (const auto& r : proof.original_data()) {
      if (!r.relative_path().starts_with("data/") || !r.relative_path().ends_with(".lance") ||
          !roster->insert(r.SerializeAsString()).second) throw std::invalid_argument("Different original scalar DATA member");
    }
    auto factory = [root, session, roster](const protocol::v2::LanceReadObjectReceipt& r) {
      if (!roster->contains(r.SerializeAsString())) throw std::invalid_argument("Unselected original DATA member");
      return session->openVersion(root + "/" + r.relative_path(), r.revision());
    };
    return std::make_shared<const SelectedLanceReadUnit>(
        SelectedLanceReadUnit{std::move(partition), std::move(storage), std::move(factory)});
  }

  static std::shared_ptr<const SelectedLanceReadUnit> fromOriginalOss(
      Partition partition, std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage) {
    if (!storage || !partition.has_exact_read_receipts()
        || storage->has_qualified_external_lance_read() != partition.has_external_lance()
        || storage->has_qualified_lance_oss_selected_read() != partition.has_accepted_snapshot()
        || partition.has_accepted_snapshot() == partition.has_external_lance()) {
      throw std::invalid_argument("Selected OSS read requires its original admitted task");
    }
    auto factory = resource::makeScopedLanceOssSelectedReader(partition, storage);
    return std::make_shared<const SelectedLanceReadUnit>(
        SelectedLanceReadUnit{std::move(partition), std::move(storage), std::move(factory)});
  }

  static std::shared_ptr<const SelectedLanceReadUnit> fromOriginalOssScalar(
      Scalar scalar, std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage) {
    if (!storage || !scalar.has_accepted_snapshot() || !scalar.has_exact_read_receipts() ||
        !scalar.has_equals_i64() || scalar.segment_uuid().size() != 16 ||
        !scalar.contributor_uuids().empty() || !scalar.residual_coverage_sha256().empty()) {
      throw std::invalid_argument("OSS scalar read requires one exact original BTree segment");
    }
    auto factory = resource::makeScopedLanceOssScalarReader(
        scalar.accepted_snapshot(), scalar.exact_read_receipts().manifest(), storage, false);
    return std::make_shared<const SelectedLanceReadUnit>(
        SelectedLanceReadUnit{std::move(scalar), std::move(storage), std::move(factory)});
  }

  static std::shared_ptr<const SelectedLanceReadUnit> fromOriginalS3Scalar(
      Scalar scalar, std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage,
      std::shared_ptr<const LanceStorageContext> authority) {
    return fromRetainedS3(std::move(scalar), std::move(storage), std::move(authority));
  }

  // Separate independently qualified private original ranked read owner.
  static std::shared_ptr<const SelectedLanceReadUnit> fromOriginalS3Official(
      Official official, std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage,
      std::shared_ptr<const LanceStorageContext> authority) {
    return fromRetainedS3(std::move(official), std::move(storage), std::move(authority));
  }

  static std::shared_ptr<const SelectedLanceReadUnit> fromOriginalS3History(
      History history, std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage,
      std::shared_ptr<const LanceStorageContext> authority) {
    if (!storage || !storage->has_qualified_lance_realtime_history_read()) {
      throw std::invalid_argument("Retained event history requires its original Dataset read owner");
    }
    return fromRetainedS3(std::move(history), std::move(storage), std::move(authority));
  }

 private:
  static bool originalReceipts(const Selection& selected) {
    return std::visit([](const auto& value) {
      if constexpr (std::is_same_v<std::decay_t<decltype(value)>, History>) {
        return value.has_stage() && value.stage().has_accepted_base()
            && value.stage().has_staged_fragment() && value.has_manifest()
            && value.has_physical_cohort_sha256() && value.members_size() > 0;
      } else if constexpr (std::is_same_v<std::decay_t<decltype(value)>, Partition>) {
        return value.has_accepted_snapshot() && (value.has_exact_read_receipts() ||
            (value.has_protected_lance_scalar_read() && value.protected_lance_sql_pin().size() == 125));
      } else {
        return value.has_accepted_snapshot() && value.has_exact_read_receipts();
      }
    }, selected);
  }

  static const protocol::v2::AcceptedSourceSnapshotRef& originalSnapshot(const Selection& selected) {
    return std::visit([](const auto& value) -> const protocol::v2::AcceptedSourceSnapshotRef& {
      if constexpr (std::is_same_v<std::decay_t<decltype(value)>, History>) {
        return value.stage().accepted_base();
      } else {
        return value.accepted_snapshot();
      }
    }, selected);
  }

  static std::shared_ptr<const SelectedLanceReadUnit> fromRetainedS3(
      Selection selection, std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage,
      std::shared_ptr<const LanceStorageContext> authority) {
    if (!storage || !authority || !storage->has_s3() || !originalReceipts(selection) ||
        (std::holds_alternative<Partition>(selection) && std::get<Partition>(selection).has_protected_lance_scalar_read())) {
      throw std::invalid_argument("Selected source requires its original resolved Worker-local S3 authority");
    }
    auto accepted = originalSnapshot(selection);
    auto factory = [storage, authority, accepted = std::move(accepted)](const auto& original) {
      return openRetainedS3Reader(authority->get(), accepted, original,
          *storage, storage->tenant_id());
    };
    return std::make_shared<const SelectedLanceReadUnit>(
        SelectedLanceReadUnit{std::move(selection), std::move(storage), std::move(factory)});
  }
};

}  // namespace pangrova::lance
