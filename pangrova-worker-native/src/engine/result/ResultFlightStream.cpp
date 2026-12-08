#include "engine/result/FlightResultServer.h"
#include "engine/result/ResultPayloadQueue.h"
#include "engine/result/ResultFrameCredit.h"
#include "engine/columnar/CanonicalBatchStream.h"

#include <arrow/util/key_value_metadata.h>
#include <folly/ScopeGuard.h>

#include <algorithm>
#include <chrono>
#include <optional>
#include <stdexcept>
#include <utility>

#include "engine/observability/PangrovaLog.h"

namespace pangrova::result {
namespace {
using arrow::flight::FlightPayload;

int64_t epochMillis() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
}

bool sameFieldLayout(const arrow::Field& storage, const arrow::Field& display) {
  if (storage.nullable() != display.nullable()) return false;
  const auto& left = *storage.type();
  const auto& right = *display.type();
  if (left.Equals(right)) return true;
  if (left.id() != right.id() || left.num_fields() == 0 ||
      left.num_fields() != right.num_fields()) return false;
  if (left.id() == arrow::Type::FIXED_SIZE_LIST &&
      static_cast<const arrow::FixedSizeListType&>(left).list_size() !=
          static_cast<const arrow::FixedSizeListType&>(right).list_size()) return false;
  for (int index = 0; index < left.num_fields(); ++index) {
    if (!sameFieldLayout(*left.field(index), *right.field(index))) return false;
  }
  return true;
}

class ResultFlightStream final : public arrow::flight::FlightDataStream {
 public:
  ResultFlightStream(FlightResultServer::TaskOutputInfo info,
      std::shared_ptr<arrow::Schema> display, int64_t timeoutSeconds,
      const arrow::flight::ServerCallContext* context, std::optional<uint64_t> resumeGeneration)
      : info_(std::move(info)), display_(std::move(display)),
        timeout_seconds_(timeoutSeconds), context_(context) {
    // Delivery stats are monotonic offsets of this exact reader, so a resumed leg reports its own
    // frames; the queue alone decides where the resume starts. Seeding a count from the queue would
    // claim batches this reader never surfaced while leaving their first-payload timestamp unset.
    reader_epoch_ = resumeGeneration ? info_.ownership->resumeReader(*resumeGeneration)
                                     : info_.ownership->acquireReader();
    opened_bytes_ = info_.queue->deliveredBytes();
  }

  ~ResultFlightStream() override {
    if (closed_) return;
    try {
      (void)finish(false);
    } catch (const std::exception& error) {
      PANGROVA_LOG(ERROR) << "event=result_flight_close_failed task_id=" << taskId()
                         << " error=" << error.what();
    }
  }

  std::shared_ptr<arrow::Schema> schema() override { return display_; }

  arrow::Result<FlightPayload> GetSchemaPayload() override {
    if (!current()) return arrow::Status::Cancelled("Result stream is no longer the current reader");
    if (!live()) return fail(arrow::Status::Cancelled("Result authority was revoked or expired"));
    if (schema_frame_) return schema_frame_.flightPayload();
    // Schema must precede data, even when every data credit is occupied.
    // Keep its independently bounded owner in the actual task pool; do not
    // charge it against a data queue that the reader has not started draining.
    if (!info_.ownership->tryAcquireBatch()) {
      return fail(arrow::Status::Cancelled("Result schema authority was revoked"));
    }
    const auto preparation = folly::makeGuard([this] { info_.ownership->releaseBatch(); });
    try {
      const auto limit = ResultFrameCredit::limit(info_.queue->windowBytes(), columnar::kMaximumBatchStreamBytes);
      auto frame = ResultPayloadQueue::Frame::encodeSchema(*display_, limit, info_.pool, info_.ownership);
      if (!frame.ok()) return fail(frame.status());
      if (!live()) return fail(arrow::Status::Cancelled("Result schema authority was revoked or expired"));
      schema_frame_ = std::move(*frame);
      return schema_frame_.flightPayload();
    } catch (const std::exception& error) {
      return fail(arrow::Status::IOError("Result schema serialization failed: ", error.what()));
    }
  }

  arrow::Result<FlightPayload> Next() override {
    if (!failure_.ok()) return failure_;
    if (eof_) return FlightPayload{};
    // A detach or a resume supersedes this stream, which ends it cleanly: the reader handed the
    // remainder back to the attempt, so stopping is neither a failure nor a revoked authority.
    if (!current()) return FlightPayload{};
    try {
      auto wait = static_cast<int64_t>(info_.authority.deadline_epoch_ms()) - epochMillis();
      if (timeout_seconds_ > 0) wait = std::min(wait, timeout_seconds_ * 1000);
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait);
      auto result = info_.queue->next(deadline, [this] { return !live(); });
      if (!result.ok()) {
        if (!current()) return FlightPayload{};
        return fail(result.status());
      }
      if (!live()) {
        if (!current()) return FlightPayload{};
        return fail(arrow::Status::Cancelled("Result authority was revoked or expired"));
      }
      if (!*result) {
        eof_ = true;
        delivery_.set_producer_eof_nanos(elapsedNanos());
      } else {
        if (!delivery_.has_first_payload_nanos()) {
          delivery_.set_first_payload_nanos(elapsedNanos());
        }
        delivery_.set_payload_batches(delivery_.payload_batches() + 1);
      }
      return result->flightPayload();
    } catch (const std::exception& error) {
      return fail(arrow::Status::IOError("Result Flight output failed: ", error.what()));
    }
  }

  arrow::Status Close() override {
    // Arrow calls Close after every WriteData and WritesDone succeeds.
    // Destruction can instead follow a failed transport write.
    return finish(eof_ && live());
  }

 private:
  arrow::Status finish(bool committed) {
    if (closed_) return failure_;
    closed_ = true;
    PANGROVA_LOG(INFO) << "event=result_flight_stream_closed task_id=" << taskId()
                       << " committed=" << committed << " eof=" << eof_
                       << " delivered_batches=" << delivery_.payload_batches()
                       << " delivered_bytes=" << (info_.queue->deliveredBytes() - opened_bytes_)
                       << " retained_bytes=" << info_.queue->retainedBytes()
                       << " detached=" << info_.ownership->detached()
                       << " reader_epoch=" << reader_epoch_
                       << " failure=" << (failure_.ok() ? std::string() : failure_.ToString());
    // Retire and revoke in one epoch-checked transition: a detach or resume that superseded this
    // stream in between must keep its successor's authority and queue intact.
    if (!info_.ownership->retireReader(reader_epoch_)) {
      schema_frame_ = ResultPayloadQueue::Frame{};
      return failure_.ok() || failure_.IsCancelled() ? arrow::Status::OK() : failure_;
    }
    if (failure_.ok()) {
      if (!committed) {
        failure_ = arrow::Status::IOError("Result reader closed before committed EOF");
        reportTerminalFailure(failure_);
      } else if (info_.report_stream_finished) {
        try {
          delivery_.set_transport_complete_nanos(elapsedNanos());
          info_.report_stream_finished(delivery_);
        } catch (const std::exception& error) {
          failure_ = arrow::Status::IOError("Cannot commit result delivery: ", error.what());
          reportTerminalFailure(failure_);
        }
      }
    }
    schema_frame_ = ResultPayloadQueue::Frame{};
    info_.queue->abort(arrow::Status::Cancelled("Result Flight reader closed"));
    info_.ownership->revokeAndClearQueue();
    return failure_;
  }

  uint64_t elapsedNanos() const {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - opened_at_).count();
  }

  const std::string& taskId() const { return info_.authority.attempt().task_id(); }

  // True while this stream is the attempt's only reader and its transport is usable.
  bool current() const { return info_.ownership->isCurrentReader(reader_epoch_); }

  bool live() const {
    return current() &&
        !(context_ && context_->is_cancelled()) &&
        !info_.ownership->authorityRevoked() &&
        info_.authority.deadline_epoch_ms() > static_cast<uint64_t>(epochMillis());
  }

  void reportTerminalFailure(const arrow::Status& status) {
    if (!info_.report_stream_failure) return;
    try {
      info_.report_stream_failure(status.ToString());
    } catch (const std::exception& error) {
      logFailure(arrow::Status::IOError("Result stream failure report failed: ", error.what()));
    }
  }

  arrow::Status fail(const arrow::Status& status) {
    failure_ = status;
    if (info_.ownership->revokeAuthorityFor(reader_epoch_) && info_.report_stream_failure) {
      try {
        info_.report_stream_failure(status.ToString());
      } catch (const std::exception& error) {
        logFailure(arrow::Status::IOError("Result stream failure report failed: ", error.what()));
      }
    }
    return status;
  }

  void logFailure(const arrow::Status& status) const {
    PANGROVA_LOG(ERROR) << "event=result_flight_cleanup_failed task_id=" << taskId()
                       << " error=" << status.ToString();
  }

  const FlightResultServer::TaskOutputInfo info_;
  const std::shared_ptr<arrow::Schema> display_;
  const int64_t timeout_seconds_;
  const arrow::flight::ServerCallContext* context_;
  const std::chrono::steady_clock::time_point opened_at_ = std::chrono::steady_clock::now();
  protocol::v2::NativeResultDeliveryStats delivery_;
  uint64_t reader_epoch_ = 0;
  int64_t opened_bytes_ = 0;
  ResultPayloadQueue::Frame schema_frame_;
  bool eof_ = false;
  bool closed_ = false;
  arrow::Status failure_;
};
}  // namespace

arrow::Result<std::unique_ptr<arrow::flight::FlightDataStream>> resultFlightStream(
    FlightResultServer::TaskOutputInfo info, int64_t timeoutSeconds,
    const arrow::flight::ServerCallContext* context, std::optional<uint64_t> resumeGeneration) {
  if (!info.claimed || !info.pool || !info.queue || !info.output_type || !info.wire_schema ||
      !info.ownership || static_cast<size_t>(info.wire_schema->num_fields()) != info.output_type->size() ||
      info.column_labels.size() != info.output_type->size()) {
    return arrow::Status::Invalid("Result registration lacks its exact schema, ownership or byte queue");
  }
  auto storage = info.wire_schema;
  ARROW_ASSIGN_OR_RAISE(auto typed, detail::withResultColumnTypes(
      info.result_schema ? info.result_schema : storage, info.result_column_types));
  if (typed->num_fields() != storage->num_fields()) {
    return arrow::Status::Invalid("Result presentation changes the admitted output arity");
  }
  auto fields = typed->fields();
  for (size_t i = 0; i < fields.size(); ++i) {
    if (!sameFieldLayout(*storage->field(i), *fields[i])) {
      return arrow::Status::TypeError("Result presentation changes the admitted output type at ordinal ", i);
    }
    auto metadata = fields[i]->metadata()
        ? fields[i]->metadata()->Copy() : std::make_shared<arrow::KeyValueMetadata>();
    metadata->Append("pangrova:result:ordinal", std::to_string(i));
    fields[i] = fields[i]->WithMetadata(metadata)->WithName(info.column_labels[i]);
  }
  auto display = arrow::schema(std::move(fields), typed->metadata());
  const auto ownership = info.ownership;
  try {
    return std::make_unique<ResultFlightStream>(
        std::move(info), std::move(display), timeoutSeconds, context, resumeGeneration);
  } catch (const std::runtime_error& error) {
    if (ownership->authorityRevoked()) {
      return arrow::Status::Cancelled("Result reader admission failed: ", error.what());
    }
    return arrow::Status::Invalid("Result reader admission failed: ", error.what());
  }
}
}  // namespace pangrova::result
