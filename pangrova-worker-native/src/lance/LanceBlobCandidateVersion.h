#pragma once

#include <cstdint>
#include <limits>

namespace pangrova::lance {

/** The original accepted parent is absent only for CREATE; APPEND always advances exactly once. */
constexpr bool originalBlobCandidateVersionMatches(uint64_t candidate, bool append, uint64_t acceptedBase) {
  if (!append) return acceptedBase == 0 && candidate == 1;
  return acceptedBase > 0 && acceptedBase < std::numeric_limits<uint64_t>::max() &&
      candidate == acceptedBase + 1;
}

}  // namespace pangrova::lance
