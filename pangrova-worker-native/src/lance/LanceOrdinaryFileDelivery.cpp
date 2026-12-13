#include "lance/LanceOrdinaryFileDelivery.h"
#include "lance/LanceOrdinaryFileStage.h"

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/OrdinaryFileProviderSession.h"
#include "engine/resource/OrdinaryFileAllocation.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/ScopedTaskReadDeadline.h"
#include "engine/resource/TaskObjectReadBudget.h"
#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/oss/OssVersionedPutBody.h"
#endif
#include "velox/common/memory/MemoryPool.h"

#include <algorithm>
#include <sstream>
#include <stdexcept>

namespace pangrova::lance {
namespace pb = protocol::v2;

namespace {
using namespace resource;
constexpr uint64_t kMaximumFileBytes = 64ULL * 1024 * 1024;
constexpr size_t kVerificationWindowBytes = 64 * 1024;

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
    OrdinaryFileCustody::Role role, uint32_t ordinal, std::istream& source, const FileContentIdentity& content,
    const std::string& uri, const OrdinaryFileProviderSession& session,
    resource::OrdinaryFileCustody& receipts, const std::shared_ptr<facebook::velox::memory::MemoryPool>& pool,
    const std::shared_ptr<TaskObjectReadBudget>& readBudget,
    const std::shared_ptr<const ScopedTaskReadDeadline>& deadline,
    const std::function<void()>& requireCurrent) {
  const auto provider = session.provider();
  const auto key = session.requireKey(uri);
  const auto& scope = session.scope();
  // Validate the original opened local body before recording the one actual START.
  std::unique_ptr<S3ExactObjectSession::Buffer> s3Body;
#ifdef PANGROVA_LINK_OSS_READER
  std::unique_ptr<OssVersionedPutBody> ossBody;
#endif
  if (provider == pb::ExactObjectRevisionRef::PROVIDER_S3) {
    s3Body = S3ExactObjectSession::prepare(source, content, pool, requireCurrent);
  } else {
#ifdef PANGROVA_LINK_OSS_READER
    ossBody = withRetainedPoolScratch(pool, std::min<uint64_t>(content.size, OssVersionedPutBody::kWindowBytes),
        [&](std::span<char> scratch) {
          return std::make_unique<OssVersionedPutBody>(source, content, scratch, requireCurrent);
        });
#else
    throw std::logic_error("Original OSS ordinary file requires its linked provider");
#endif
  }
  requireCurrent();
  const auto start = receipts.start(role, ordinal, content);
  auto revision = start.revision;
  switch (start.phase) {
    case OrdinaryFileCustody::Phase::PutOnce:
      requireCurrent();
      revision.set_provider(provider);
      revision.set_scope_sha256(scope);
      revision.set_object_key(key.data(), key.size());
      revision.set_size_bytes(content.size);
      if (provider == pb::ExactObjectRevisionRef::PROVIDER_S3) {
        auto outcome = session.s3().putOnce(uri, content, std::move(s3Body));
        revision.set_version_id(outcome.version);
        if (!validExactObjectRevisionEnvelope(revision)) {
          throw std::runtime_error("No complete original S3 provider acknowledgement");
        }
        // Preserve the actual version even if the SDK body owner has not yet joined.
        receipts.acknowledge(role, ordinal, content, revision);
        if (!outcome.joined) throw std::runtime_error("Original S3 provider body drain is unconfirmed");
      } else {
#ifdef PANGROVA_LINK_OSS_READER
        revision.set_version_id(session.oss().putVersioned(uri, *ossBody, session.encryption()));
        if (!ossBody->complete() || !validExactObjectRevisionEnvelope(revision)) {
          throw std::runtime_error("No complete original OSS provider acknowledgement");
        }
        receipts.acknowledge(role, ordinal, content, revision);
#else
        throw std::logic_error("Original OSS ordinary file requires its linked provider");
#endif
      }
      break;
    case OrdinaryFileCustody::Phase::Acknowledged:
    case OrdinaryFileCustody::Phase::Verified:
      // Reopen only the previously retained original version.
      break;
    case OrdinaryFileCustody::Phase::Uncertain:
      throw std::runtime_error("Original ordinary file has started without a durable version");
  }
  if (!validExactObjectRevisionEnvelope(revision) || revision.provider() != provider
      || revision.scope_sha256() != scope || revision.object_key() != key
      || revision.size_bytes() != content.size) {
    throw std::runtime_error("Retained receipt differs from the original ordinary file");
  }
  s3Body.reset();
#ifdef PANGROVA_LINK_OSS_READER
  ossBody.reset();
#endif
  requireCurrent();
  auto reader = session.openVersion(uri, revision);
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
  const auto verificationBytes = std::min<uint64_t>(content.size, kVerificationWindowBytes);
  withRetainedPoolScratch(pool, verificationBytes, [&](std::span<char> scratch) {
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
  receipts.confirm(role, ordinal, content, revision, observed.sha256);
  requireCurrent();
  return revision;
}
}  // namespace

pb::LanceWriteFragment deliverOriginalOrdinaryWrite(
    LanceOrdinaryFileStage& stage, const std::string& serializedOriginalBinding,
    const pb::ObjectStoreExecutionBinding& storage, const std::string& tenant,
    resource::OrdinaryFileCustody& receipts, const std::shared_ptr<facebook::velox::memory::MemoryPool>& pool,
    const std::shared_ptr<resource::TaskObjectReadBudget>& readBudget, uint64_t inputBytes,
    uint64_t writeBytes, uint64_t deadlineEpochMs, const std::function<void()>& checkpoint) {
  using namespace resource;
  pb::LanceWriteBinding original;
  if (!stage.matchesOriginalBinding(serializedOriginalBinding)
      || !original.ParseFromString(serializedOriginalBinding)) {
    throw std::invalid_argument("Delivery differs from the original closed SDK stage");
  }
  const auto& file = original.ordinary_file();
  const auto scope = originalOrdinaryFileScope(original, storage, tenant);
  if (!pool || !readBudget || !checkpoint || !original.has_ordinary_file()
      || !file.has_task_attempt() || !(
          (original.operation() == pb::LANCE_WRITE_OPERATION_CREATE && original.expected_read_version() == 0 &&
              !original.has_base_snapshot() && !file.has_base_manifest()) ||
          ((original.operation() == pb::LANCE_WRITE_OPERATION_APPEND ||
              (original.operation() == pb::LANCE_WRITE_OPERATION_OVERWRITE &&
               original.dataset_uri().starts_with("s3://") && original.schema_profile() == pb::LANCE_DATASET_SCHEMA_PROFILE_STANDARD)) &&
              original.expected_read_version() > 0 &&
              original.has_base_snapshot() && file.has_base_manifest() &&
              original.base_snapshot().version() == original.expected_read_version() &&
              file.base_manifest().revision().scope_sha256() == scope))
      || file.maximum_file_bytes() > writeBytes
      || file.maximum_transaction_bytes() > writeBytes - file.maximum_file_bytes()
      || file.maximum_file_bytes() > kMaximumFileBytes
      || !file.maximum_file_bytes() || !file.maximum_transaction_bytes()
      || file.maximum_transaction_bytes() > 1024 * 1024
      || original.has_original_input_allocation() || original.has_original_input_task() || !original.has_catalog()) {
    throw std::invalid_argument("Delivery requires the original bounded ordinary task and storage lease");
  }
  FileContentDigest attemptDigest;
  attemptDigest.append(file.task_attempt().SerializeAsString());
  const auto dataUris = requireOrdinaryFileUris(original, "attempt-" + hexDigest(attemptDigest.finish().sha256));
  if (file.maximum_file_bytes() > (writeBytes - file.maximum_transaction_bytes()) / dataUris.size()) {
    throw std::invalid_argument("Original complete roster exceeds the admitted write grant");
  }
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
  if (empty != (facts.bytes == 0) || empty != (facts.file_count == 0) ||
      facts.file_count > dataUris.size() || facts.bytes > writeBytes - file.maximum_transaction_bytes() ||
      (empty && inputBytes != 0)) {
    throw std::runtime_error("Original ordinary SDK rows differ from its completed physical extent");
  }
  const OrdinaryFileProviderSession session(storage, original.catalog(), original.dataset_uri(),
      scope, tenant, file.data_uri());
  std::vector<LanceOrdinaryFileStage::VerifiedData> verified;
  verified.reserve(facts.file_count);
  uint64_t rows = 0, bytes = 0, receiptBytes = 0;
  for (uint32_t ordinal = 0; ordinal < facts.file_count; ++ordinal) {
    requireCurrent();
    const auto fileFacts = stage.fileFacts(ordinal);
    if (fileFacts.bytes > file.maximum_file_bytes() || fileFacts.bytes > facts.bytes - bytes ||
        fileFacts.rows > facts.rows - rows) {
      throw std::runtime_error("Original ordinal exceeds its admitted closed extent");
    }
    const FileContentIdentity content{
        {reinterpret_cast<const char*>(fileFacts.sha256), sizeof(fileFacts.sha256)}, fileFacts.bytes};
    const auto data = deliverOriginalObject(OrdinaryFileCustody::Role::Data, ordinal, stage.stream(ordinal), content,
        dataUris[ordinal], session, receipts, pool, readBudget, deadline, requireCurrent);
    auto revision = data.SerializeAsString();
    const auto receiptSize = revision.size() + content.sha256.size();
    if (receiptSize > file.maximum_transaction_bytes() - receiptBytes) {
      throw std::runtime_error("Original ordered DATA receipt metadata exceeds its bounded grant");
    }
    receiptBytes += receiptSize;
    verified.push_back({std::move(revision), content.sha256});
    rows += fileFacts.rows;
    bytes += fileFacts.bytes;
  }
  if (rows != facts.rows || bytes != facts.bytes) throw std::runtime_error("Original ordinal totals differ");
  // Every actual DATA version has independently joined, in original order.
  // A genuine empty task passes no DATA evidence. Both own one real sidecar.
  auto transaction = stage.prepareTransaction(verified);
  if (transaction.size() > file.maximum_transaction_bytes()) throw std::runtime_error("SDK transaction exceeded grant");
  FileContentDigest transactionDigest;
  transactionDigest.append(transaction);
  const auto metadata = transactionDigest.finish();
  const auto relative = original.transaction_staging_prefix() + "/transaction-" + hexDigest(metadata.sha256) + ".pb";
  const auto uri = original.dataset_uri() + "/" + relative;
  std::istringstream sidecar(std::move(transaction));
  const auto role = empty ? OrdinaryFileCustody::Role::EmptyTransaction : OrdinaryFileCustody::Role::Transaction;
  const auto version = deliverOriginalObject(role, 0, sidecar, metadata,
      uri, session, receipts, pool, readBudget, deadline, requireCurrent);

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
}
}  // namespace pangrova::lance
