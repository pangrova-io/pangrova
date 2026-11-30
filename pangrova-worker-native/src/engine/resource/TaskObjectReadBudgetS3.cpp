#include "engine/resource/TaskObjectReadBudget.h"
#include "velox/common/file/File.h"

namespace pangrova::resource {

facebook::velox::IoStats* TaskObjectReadBudget::s3IoStats() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (!s3_io_stats_) {
    auto stats = std::make_shared<facebook::velox::IoStats>();
    s3_metrics_ = [stats](Counters& result) {
      const auto sample = stats->stats();
      const auto sum = [&sample](const char* key) {
        const auto item = sample.find(key);
        return item == sample.end() ? 0 : item->second.sum;
      };
      result.s3_sdk_attempts = sum("s3SdkReadAttempts");
      result.s3_sdk_retries = sum("s3SdkReadRetries");
      result.s3_response_body_bytes = sum("s3SdkResponseBodyBytes");
    };
    s3_io_stats_ = std::move(stats);
  }
  return s3_io_stats_.get();
}
}  // namespace pangrova::resource
