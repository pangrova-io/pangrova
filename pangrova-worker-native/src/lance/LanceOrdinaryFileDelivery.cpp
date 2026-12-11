#include "lance/LanceOrdinaryFileDelivery.h"
#include "lance/LanceOrdinaryFileStage.h"

#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/ScopedTaskReadDeadline.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "engine/resource/oss/OssVersionedPutBody.h"
#include "velox/common/memory/MemoryPool.h"
#endif

#include <algorithm>
#include <sstream>
#include <stdexcept>

namespace pangrova::lance {
namespace pb = protocol::v2;

#ifdef PANGROVA_LINK_OSS_READER
namespace {
using namespace resource;
constexpr auto provider = pb::ExactObjectRevisionRef::PROVIDER_OSS;

std::string hexDigest(const std::string& digest) {
  constexpr char hex[] = "0123456789abcdef";
  std::string result;
  for (unsigned char byte : digest) {
    result += hex[byte >> 4];
    result += hex[byte & 15];
  }
  return result;
}

// One actual original DATA, TRANSACTION or EMPTY_TRANSACTION slot. Exact provider provenance,
// elapsed budget and per-window accounting remain shared with the task.
pb::ExactObjectRevisionRef deliverOriginalObject(
    OrdinaryFileCustody::Role role, std::istream& source, const FileContentIdentity& content,
    const std::string& uri, const std::string& root, const pb::CatalogExecutionBinding& catalog,
    const pb::ObjectStoreExecutionBinding& storage, const std::string& tenant,
    const OssEncryptionPolicy& encryption, const std::shared_ptr<const OssProviderSession>& session,
    resource::OrdinaryFileCustody& receipts, const std::shared_ptr<facebook::velox::memory::MemoryPool>& pool,
    const std::shared_ptr<TaskObjectReadBudget>& readBudget,
    const std::shared_ptr<const ScopedTaskReadDeadline>& deadline,
    const std::function<void()>& requireCurrent) {
  const auto& policy = storage.ordinary_oss_write_policy();
  const auto [bucket, key] = requireExactObjectLocation(provider, uri, false);
  if (bucket != session->bucket()) throw std::invalid_argument("Original output bucket differs");
  (void)requireOrdinaryOssWriteRoute({provider, uri, key, policy.scope_sha256(), catalog.SerializeAsString(),
      root, ExactObjectRouteProfile::ManagedSource}, storage, tenant);

  // Validate the original opened source before requesting START.
  auto body = withRetainedPoolScratch(pool, OssVersionedPutBody::kWindowBytes,
      [&](std::span<char> scratch) {
        return std::make_unique<OssVersionedPutBody>(source, content, scratch, requireCurrent);
      });
  requireCurrent();
  const auto start = receipts.start(role, content);
  auto revision = start.revision;
  switch (start.phase) {
    case OrdinaryFileCustody::Phase::PutOnce:
      requireCurrent();
      revision.set_provider(provider);
      revision.set_scope_sha256(policy.scope_sha256());
      revision.set_object_key(key.data(), key.size());
      revision.set_size_bytes(content.size);
      revision.set_version_id(session->putVersioned(uri, *body, encryption));
      if (!body->complete() || !validExactObjectRevisionEnvelope(revision)) {
        throw std::runtime_error("No complete original provider acknowledgement");
      }
      // Persist actual provider version before independent readback.
      receipts.acknowledge(role, content, revision);
      break;
    case OrdinaryFileCustody::Phase::Acknowledged:
    case OrdinaryFileCustody::Phase::Verified:
      // Reopen only the previously retained original version.
      break;
    case OrdinaryFileCustody::Phase::Uncertain:
      throw std::runtime_error("Original ordinary file has started without a durable version");
  }
  if (!validExactObjectRevisionEnvelope(revision) || revision.provider() != provider
      || revision.scope_sha256() != policy.scope_sha256() || revision.object_key() != key
      || revision.size_bytes() != content.size) {
    throw std::runtime_error("Retained receipt differs from the original ordinary file");
  }
  body.reset();
  requireCurrent();
  auto reader = session->openVersion(uri, revision.version_id(), content.size, encryption);
  const auto callContext = [&](TaskObjectReadBudget::Attempt& attempt) {
    requireCurrent();
    ScopedRangeReadContext context;
    context.deadline = deadline->callDeadline().value();
    context.stopped = [&] { return readBudget->stopped() || !deadline->callDeadline(); };
    context.beforeCall = [&] { requireCurrent(); attempt.startCall(); };
    return context;
  };
  {
    auto attempt = readBudget->begin(0, TaskObjectReadBudget::Operation::METADATA);
    const auto observed = reader->statExact(callContext(attempt));
    attempt.completeCall(0);
    if (observed.version != revision.version_id() || observed.size != content.size) {
      throw std::runtime_error("Independent exact-version stat differs from retained receipt");
    }
  }
  FileContentDigest digest;
  withRetainedPoolScratch(pool, OssVersionedPutBody::kWindowBytes, [&](std::span<char> scratch) {
    for (uint64_t offset = 0; offset < content.size;) {
      const auto count = std::min<uint64_t>(content.size - offset, scratch.size());
      auto attempt = readBudget->begin(count);
      reader->readRange(offset, count, scratch.data(), callContext(attempt));
      attempt.completeCall(count);
      requireCurrent();
      digest.appendExact({scratch.data(), static_cast<size_t>(count)}, count);
      offset += count;
    }
    return true;
  });
  const auto observed = digest.finish();
  if (observed != content) throw std::runtime_error("Independent exact-version readback differs");
  requireCurrent();
  receipts.confirm(role, content, revision, observed.sha256);
  requireCurrent();
  return revision;
}
}  // namespace
#endif

pb::LanceWriteFragment deliverOriginalOrdinaryWrite(
    LanceOrdinaryFileStage& stage, const std::string& serializedOriginalBinding,
    const pb::ObjectStoreExecutionBinding& storage, const std::string& tenant,
    resource::OrdinaryFileCustody& receipts, const std::shared_ptr<facebook::velox::memory::MemoryPool>& pool,
    const std::shared_ptr<resource::TaskObjectReadBudget>& readBudget, uint64_t inputBytes,
    uint64_t writeBytes, uint64_t deadlineEpochMs, const std::function<void()>& checkpoint) {
#ifndef PANGROVA_LINK_OSS_READER
  throw std::logic_error("Original ordinary OSS delivery requires the linked provider owner");
#else
  using namespace resource;
  pb::LanceWriteBinding original;
  if (!stage.matchesOriginalBinding(serializedOriginalBinding)
      || !original.ParseFromString(serializedOriginalBinding)) {
    throw std::invalid_argument("Delivery differs from the original closed SDK stage");
  }
  const auto& file = original.ordinary_file();
  const auto& policy = storage.ordinary_oss_write_policy();
  if (!pool || !readBudget || !checkpoint || !original.has_ordinary_file()
      || !file.has_task_attempt() || !(
          (original.operation() == pb::LANCE_WRITE_OPERATION_CREATE && original.expected_read_version() == 0 &&
              !original.has_base_snapshot() && !file.has_base_manifest()) ||
          (original.operation() == pb::LANCE_WRITE_OPERATION_APPEND && original.expected_read_version() > 0 &&
              original.has_base_snapshot() && file.has_base_manifest() &&
              original.base_snapshot().version() == original.expected_read_version() &&
              file.base_manifest().revision().scope_sha256() == policy.scope_sha256()))
      || !storage.has_ordinary_oss_write_policy() || file.maximum_file_bytes() > writeBytes
      || file.maximum_transaction_bytes() > writeBytes - file.maximum_file_bytes()
      || file.maximum_file_bytes() > OssVersionedPutBody::kMaximumBytes
      || !file.maximum_file_bytes() || !file.maximum_transaction_bytes()
      || file.maximum_transaction_bytes() > 1024 * 1024
      || original.has_original_input_allocation() || original.has_original_input_task() || !original.has_catalog()) {
    throw std::invalid_argument("Delivery requires the original bounded ordinary task and storage lease");
  }
  auto [bucket, key] = requireExactObjectLocation(provider, file.data_uri(), false);
  (void)bucket;
  const auto route = requireOrdinaryOssWriteRoute({provider, file.data_uri(), key,
      policy.scope_sha256(), original.catalog().SerializeAsString(), original.dataset_uri(),
      ExactObjectRouteProfile::ManagedSource}, storage, tenant);
  const auto deadline = readBudget->exactReadDeadline(deadlineEpochMs);
  if (!deadline) throw std::runtime_error("Original ordinary task deadline is unavailable");
  const auto requireCurrent = [&] {
    checkpoint();
    if (readBudget->stopped() || !deadline->callDeadline()) {
      throw std::runtime_error("Original ordinary file delivery is no longer active");
    }
  };
  requireCurrent();
  const auto facts = stage.finish();
  const bool empty = facts.rows == 0;
  if (empty != (facts.bytes == 0) || facts.bytes > file.maximum_file_bytes() || (empty && inputBytes != 0)) {
    throw std::runtime_error("Original ordinary SDK rows differ from its completed physical extent");
  }
  const auto algorithm = policy.server_side_encryption() == pb::OrdinaryOssWritePolicy::AES256 ? "AES256" : "KMS";
  const OssEncryptionPolicy encryption(algorithm, policy.kms_key_id());
  std::shared_ptr<const OssProviderSession> session;
  std::string transaction;
  if (empty) {
    // The official empty writer has no DATA slot to start, acknowledge or verify.
    transaction = stage.prepareEmptyTransaction();
  } else {
    const FileContentIdentity content{
        {reinterpret_cast<const char*>(facts.sha256), sizeof(facts.sha256)}, facts.bytes};
    session = std::make_shared<OssProviderSession>(route, storage);
    const auto data = deliverOriginalObject(OrdinaryFileCustody::Role::Data, stage.stream(), content,
        file.data_uri(), original.dataset_uri(), original.catalog(), storage, tenant,
        encryption, session, receipts, pool, readBudget, deadline, requireCurrent);
    // Only the independently verified original DATA version may form this nonempty transaction.
    transaction = stage.prepareTransaction(data.SerializeAsString(), content.sha256);
  }
  if (transaction.size() > file.maximum_transaction_bytes()) throw std::runtime_error("SDK transaction exceeded grant");
  FileContentDigest transactionDigest;
  transactionDigest.append(transaction);
  const auto metadata = transactionDigest.finish();
  const auto relative = original.transaction_staging_prefix() + "/transaction-" + hexDigest(metadata.sha256) + ".pb";
  const auto uri = original.dataset_uri() + "/" + relative;
  if (empty) {
    const auto [txnBucket, txnKey] = requireExactObjectLocation(provider, uri, false);
    (void)txnBucket;
    const auto txnRoute = requireOrdinaryOssWriteRoute({provider, uri, txnKey, policy.scope_sha256(),
        original.catalog().SerializeAsString(), original.dataset_uri(), ExactObjectRouteProfile::ManagedSource}, storage, tenant);
    session = std::make_shared<OssProviderSession>(txnRoute, storage);
  }
  std::istringstream sidecar(std::move(transaction));
  const auto role = empty ? OrdinaryFileCustody::Role::EmptyTransaction : OrdinaryFileCustody::Role::Transaction;
  const auto version = deliverOriginalObject(role, sidecar, metadata,
      uri, original.dataset_uri(), original.catalog(), storage, tenant,
      encryption, session, receipts, pool, readBudget, deadline, requireCurrent);

  pb::LanceWriteFragment fragment;
  fragment.set_contract_version(2);
  fragment.set_dataset_uri(original.dataset_uri());
  fragment.set_write_id(original.write_id());
  *fragment.mutable_task_attempt() = file.task_attempt();
  fragment.set_operation(original.operation());
  fragment.set_read_version(original.expected_read_version());
  fragment.set_schema_fence_sha256(original.schema_fence_sha256().digest());
  fragment.set_rows_written(facts.rows);
  fragment.set_input_bytes(inputBytes);
  auto* reference = fragment.mutable_transaction();
  reference->set_relative_object_key(relative);
  reference->set_generation(original.generation());
  reference->set_size_bytes(metadata.size);
  reference->mutable_sha256()->set_algorithm(pb::Checksum::ALGORITHM_SHA256);
  reference->mutable_sha256()->set_digest(metadata.sha256);
  reference->set_tenant_id(tenant);
  reference->set_write_id(original.write_id());
  *reference->mutable_task_attempt() = file.task_attempt();
  *reference->mutable_exact_revision() = version;
  if (fragment.ByteSizeLong() > 64 * 1024) throw std::runtime_error("Ordinary write fragment exceeds limit");
  return fragment;
#endif
}
}  // namespace pangrova::lance
