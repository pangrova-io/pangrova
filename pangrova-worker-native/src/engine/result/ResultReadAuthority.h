#pragma once

#include <arrow/result.h>
#include <string_view>
#include "pangrova/protocol/v2/result.pb.h"

namespace pangrova::result {
arrow::Result<protocol::v2::ResultReadGrant> authenticateResultRead(std::string_view ticket);
arrow::Status validateResultRead(
    const protocol::v2::ResultReadGrant& grant,
    const protocol::v2::ExecutionCallbackContext& admitted);

// Detach authority. The producer that owns the attempt mints it for a detached reader and
// verifies it on resume; it never outlives the admitted read authority.
arrow::Result<std::string> mintResultDetach(const protocol::v2::ResultDetachGrant& grant);
arrow::Result<protocol::v2::ResultDetachGrant> authenticateResultDetach(std::string_view ticket);
arrow::Status validateResultDetach(
    const protocol::v2::ResultDetachGrant& grant,
    const protocol::v2::ExecutionCallbackContext& admitted);
}  // namespace pangrova::result
