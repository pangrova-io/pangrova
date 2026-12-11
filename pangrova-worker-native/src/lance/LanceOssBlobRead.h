#pragma once

#include <cstddef>
#include <functional>
#include <span>
#include <string>
#include <string_view>

#include "lance_c_ffi.h"
#include "pangrova/protocol/v2/runtime.pb.h"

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
    const std::string& localStorage, const OssBlobJoinedCall& call);

// Separate V330 candidate observer: actual original verified members, not an accepted snapshot.
std::string runQualifiedOssBlobCandidate(const protocol::v2::LanceBlobCandidateObserveRequest& request,
    std::string_view canonicalRequest, const std::string& localStorage);

}  // namespace pangrova::lance
