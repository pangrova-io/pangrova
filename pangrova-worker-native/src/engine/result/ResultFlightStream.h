#pragma once

#include "engine/result/FlightResultServer.h"

#include <optional>

namespace pangrova::result {

arrow::Result<std::unique_ptr<arrow::flight::FlightDataStream>> resultFlightStream(
    FlightResultServer::TaskOutputInfo info, int64_t timeoutSeconds,
    const arrow::flight::ServerCallContext* context,
    std::optional<uint64_t> resumeGeneration = std::nullopt);

}  // namespace pangrova::result
