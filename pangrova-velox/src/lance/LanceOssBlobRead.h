#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "lance_c_ffi.h"
#include "pangrova/protocol/v2/runtime.pb.h"

namespace pangrova::resource {
class TaskObjectReadBudget;
}

namespace pangrova::lance {

// Only the original qualified read invocation constructs the local storage
// marker and finite immutable receipt roster. No write policy is accepted.
using OssBlobJoinedCall = std::function<int32_t(
    const uint8_t*, size_t, LanceCJoinedReadOwner*, size_t, LanceCBuffer*)>;

std::string runQualifiedOssBlobRead(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const protocol::v2::SecurityContext& security, uint64_t deadlineEpochMs,
    uint64_t readBytes, std::string_view canonicalRequest, std::string_view requestSha256,
    const std::string& localStorage, const OssBlobJoinedCall& call, uint64_t* requestedBytes = nullptr,
    const std::shared_ptr<resource::TaskObjectReadBudget>& originalTaskBudget = {});

// Explicit typed original Blob proof/read routes through the same exact OSS owner.
std::string runQualifiedOssExtentBlobRead(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const protocol::v2::SecurityContext& security, uint64_t deadlineEpochMs, uint64_t readBytes,
    std::string_view canonicalRequest, std::string_view requestSha256, const std::string& localStorage,
    const OssBlobJoinedCall& call, bool proof,
    const std::shared_ptr<resource::TaskObjectReadBudget>& originalTaskBudget = {}, bool retainedResult = false,
    uint64_t* requestedBytes = nullptr);

// Only the admitted direct Native result task may supply its own original cumulative budget.
std::string runQualifiedOssBlobResultRead(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const protocol::v2::SecurityContext& security, uint64_t deadlineEpochMs, uint64_t readBytes,
    std::string_view canonicalRequest, std::string_view requestSha256, const std::string& localStorage,
    const OssBlobJoinedCall& call, const std::shared_ptr<resource::TaskObjectReadBudget>& originalTaskBudget);

std::string runQualifiedOssSelectedMetadata(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const protocol::v2::SecurityContext& security, uint64_t deadlineEpochMs,
    uint64_t readBytes, std::string_view canonicalRequest, std::string_view requestSha256,
    const std::string& localStorage, const OssBlobJoinedCall& call, uint64_t* requestedBytes = nullptr,
    bool typedScalar = false);

// A DELETE command binds every original member to its own exact canonical request.
// The observer additionally owns the two PG-reserved, verified candidate versions.
std::string runQualifiedOssRowDelete(protocol::v2::RuntimeCommandType operation,
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    const protocol::v2::LancePartitionReadReceipts& receipts, const protocol::v2::SecurityContext& security,
    uint64_t deadlineEpochMs, uint64_t readBytes, std::string_view canonicalRequest,
    std::string_view requestSha256, const std::string& localStorage, uint64_t* requestedBytes,
    const protocol::v2::ObserveRowDeletionRequest* observer);

// Separate V330 candidate observer: actual original verified members, not an accepted snapshot.
std::string runQualifiedOssBlobCandidate(const protocol::v2::LanceBlobCandidateObserveRequest& request,
    std::string_view canonicalRequest, const std::string& localStorage);

// Read-only exact parent lease used only by the canonical original APPEND stage.
void withQualifiedOssBlobAppendParent(const protocol::v2::LanceBlobAppendBase& base,
    const protocol::v2::CatalogExecutionBinding& catalog, const std::string& tenant,
    const std::string& datasetUri, const std::string& ownerSha256, uint64_t deadlineEpochMs,
    const std::string& localStorage, const std::function<void(std::span<LanceCJoinedReadOwner>)>& call,
    const protocol::v2::LanceBlobExtentSuccessorWitness* successor = nullptr,
    const protocol::v2::OriginalArrowRetainedMediaInput* retained = nullptr);

// Independent original APPEND observer; separate finite parent/candidate rosters
// share the same original cumulative lease, retaining the existing caps.
std::string runQualifiedOssBlobAppendCandidate(const protocol::v2::LanceBlobCandidateObserveRequest& request,
    std::string_view canonicalRequest, const std::string& localStorage);

}  // namespace pangrova::lance
