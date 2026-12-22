#include "engine/result/FlightResultServer.h"
#include "engine/result/ResultFlightStream.h"
#include "engine/result/ResultPayloadQueue.h"
#include "engine/result/ResultReadAuthority.h"
#include "engine/columnar/StorageLogicalTypeContract.h"
#include <arrow/util/key_value_metadata.h>
#include <algorithm>
#include <chrono>
#include <fstream>
#include <optional>
#include <exception>
#include <stdexcept>
#include <unordered_set>
#include "engine/observability/PangrovaLog.h"

namespace pangrova::result {
namespace {
int64_t epochMillis() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
}

class SingleResultStream final : public arrow::flight::ResultStream {
 public:
  explicit SingleResultStream(std::unique_ptr<arrow::flight::Result> result)
      : result_(std::move(result)) {}
  arrow::Result<std::unique_ptr<arrow::flight::Result>> Next() override {
    return std::move(result_);
  }

 private:
  std::unique_ptr<arrow::flight::Result> result_;
};
}  // namespace

// F-NATIVE-SHUF-08: Singleton instance pointer for per-instance caches.
std::atomic<FlightResultServer*> FlightResultServer::instance_{nullptr};
std::shared_mutex FlightResultServer::instance_mutex_;

FlightResultServer* FlightResultServer::instance() {
  return instance_.load(std::memory_order_acquire);
}

void FlightResultServer::registerTaskOutputType(const std::string& taskId, TaskOutputInfo info) {
  std::shared_lock<std::shared_mutex> service_lock(instance_mutex_);
  auto* server = instance();
  if (!server || !server->isRunning() || !info.output_type || !info.wire_schema || !info.pool || !info.ownership || !info.queue ||
      static_cast<size_t>(info.wire_schema->num_fields()) != info.output_type->size() ||
      info.column_labels.size() != info.output_type->size() || info.authority.attempt().task_id() != taskId ||
      info.authority.security().tenant_id().empty() || info.authority.deadline_epoch_ms() == 0 ||
      info.ready || info.claimed) {
    throw std::invalid_argument("Result task requires live server, exact admitted authority, schema, labels and pool");
  }
  std::lock_guard<std::mutex> lock(server->output_type_mutex_);
  if (!server->isRunning()) throw std::runtime_error("Result server is shutting down");
  if (info.ownership->authorityRevoked()) {
    throw std::invalid_argument("Revoked result authority cannot be registered");
  }
  if (!server->output_type_cache_.emplace(taskId, std::move(info)).second) {
    throw std::invalid_argument("Result task identity is already registered");
  }
}

bool FlightResultServer::markTaskOutputReady(const std::string& taskId) {
  std::shared_lock<std::shared_mutex> service_lock(instance_mutex_);
  auto* server = instance();
  if (!server) return false;
  std::lock_guard<std::mutex> lock(server->output_type_mutex_);
  auto found = server->output_type_cache_.find(taskId);
  if (!server->isRunning() || found == server->output_type_cache_.end()) return false;
  found->second.ready = true;
  return true;
}

ResultRelease FlightResultServer::unregisterTaskOutputType(const std::string& taskId,
    const std::shared_ptr<ResultOwnershipState>& owner) {
  std::optional<TaskOutputInfo> removed;
  std::vector<TaskOutputInfo> displaced;
  ResultRelease release = ResultRelease::kNotRegistered;
  {
    std::shared_lock<std::shared_mutex> service_lock(instance_mutex_);
    auto* server = instance();
    if (!server) return release;
    std::lock_guard<std::mutex> lock(server->output_type_mutex_);
    const auto found = server->output_type_cache_.find(taskId);
    if (found == server->output_type_cache_.end() || found->second.ownership != owner) return release;
    // Producer completion is not result consumption. A sealed queue still attached to a reader,
    // or still holding payloads nobody has taken, moves to retention until it drains, detaches,
    // or its query deadline passes. A cancelled or failed result aborts its queue, which never
    // counts as sealed, so it is still discarded here.
    const auto evidence = found->second.ownership->evidence();
    if (server->isRunning() && found->second.queue->sealed() &&
        (evidence.active_readers > 0 || found->second.queue->retainedBytes() > 0)) {
      auto retained = std::move(found->second);
      retained.producer_released = true;
      retained.detach_expires_at_epoch_ms = retained.authority.deadline_epoch_ms();
      const auto expires = retained.detach_expires_at_epoch_ms;
      const auto existing = server->detached_.find(taskId);
      if (existing != server->detached_.end()) {
        displaced.push_back(std::move(existing->second));
        server->detached_.erase(existing);
      }
      server->output_type_cache_.erase(found);
      server->detached_[taskId] = std::move(retained);
      release = ResultRelease::kRetainedForReader;
      PANGROVA_LOG(INFO) << "event=result_retained_for_reader task_id=" << taskId
                         << " expires_at_epoch_ms=" << expires;
    } else {
      if (found->second.claimed) {
        PANGROVA_LOG(INFO) << "event=result_release_discarded task_id=" << taskId
                           << " sealed=" << found->second.queue->sealed()
                           << " retained_bytes=" << found->second.queue->retainedBytes()
                           << " active_readers=" << evidence.active_readers
                           << " producer_stopped=" << evidence.producer_stopped;
      }
      removed = std::move(found->second);
      server->output_type_cache_.erase(found);
      release = ResultRelease::kDiscarded;
    }
  }
  releaseDetached(std::move(displaced));
  if (!removed) return release;
  removed->ownership->revokeAuthority();
  removed->queue->abort(arrow::Status::Cancelled("Result task registration was revoked"));
  removed->ownership->revokeAndClearQueue();
  return release;
}

std::optional<FlightResultServer::TaskOutputInfo> FlightResultServer::lookupTaskOutputInfo(const std::string& taskId) {
  std::shared_lock<std::shared_mutex> service_lock(instance_mutex_);
  auto* server = instance();
  if (!server) return std::nullopt;
  std::lock_guard<std::mutex> lock(server->output_type_mutex_);
  auto it = server->output_type_cache_.find(taskId);
  return it == server->output_type_cache_.end() ? std::nullopt : std::optional<TaskOutputInfo>(it->second);
}

arrow::Result<std::unique_ptr<arrow::flight::FlightDataStream>> FlightResultServer::openTaskOutput(
    const protocol::v2::ResultReadGrant& grant,
    const arrow::flight::ServerCallContext* context) {
  const auto& taskId = grant.attempt().task_id();
  std::unique_lock<std::mutex> lock(output_type_mutex_);
  if (context && context->is_cancelled()) return arrow::Status::Cancelled("Result reader cancelled while opening");
  const auto found = output_type_cache_.find(taskId);
  if (!isRunning() || found == output_type_cache_.end() || !found->second.ready ||
      !validateResultRead(grant, found->second.authority).ok()) {
    return arrow::flight::MakeFlightError(arrow::flight::FlightStatusCode::Unauthorized,
        "Result authority has no matching live registration");
  }
  auto& info = found->second;
  if (info.claimed || info.ownership->authorityRevoked()) {
    return arrow::Status::Invalid("Result authority is unavailable or already claimed");
  }
  info.claimed = true;
  auto claimed = info;
  lock.unlock();
  return resultFlightStream(std::move(claimed), config_.result_fetch_timeout_seconds, context);
}

arrow::Result<std::unique_ptr<arrow::flight::FlightDataStream>> FlightResultServer::openDetachedTaskOutput(
    const protocol::v2::ResultDetachGrant& grant,
    const arrow::flight::ServerCallContext* context) {
  const std::string taskId = grant.attempt().task_id();
  std::unique_lock<std::mutex> lock(output_type_mutex_);
  if (context && context->is_cancelled()) return arrow::Status::Cancelled("Result reader cancelled while opening");
  const auto found = detached_.find(taskId);
  if (!isRunning() || found == detached_.end() ||
      !validateResultDetach(grant, found->second.authority).ok()) {
    return arrow::flight::MakeFlightError(arrow::flight::FlightStatusCode::Unauthorized,
        "Result detach authority has no matching retained registration");
  }
  auto& info = found->second;
  if (info.claimed || info.ownership->authorityRevoked() || !info.ownership->detached()) {
    PANGROVA_LOG(INFO) << "event=result_detach_resume_refused task_id=" << taskId
                       << " claimed=" << info.claimed
                       << " authority_revoked=" << info.ownership->authorityRevoked()
                       << " detached=" << info.ownership->detached();
    return arrow::Status::Invalid("Result detach authority is unavailable or already resumed");
  }
  // A superseded generation is refused before the registration is claimed. A stream that fails to
  // open would otherwise leave the retained result unresumable for its still-valid token.
  if (grant.detach_generation() != info.ownership->detachGeneration()) {
    return arrow::Status::Invalid("Result resume does not match its detach generation");
  }
  if (grant.expires_at_epoch_ms() <= static_cast<uint64_t>(epochMillis())) {
    return arrow::Status::Invalid("Result detach authority expired");
  }
  info.claimed = true;
  auto claimed = info;
  lock.unlock();
  return resultFlightStream(std::move(claimed), config_.result_fetch_timeout_seconds, context,
      grant.detach_generation());
}

// Commits a reader's detach and returns the grant whose minted token authorizes its exact resume.
arrow::Result<protocol::v2::ResultDetachGrant> FlightResultServer::detachTaskOutput(
    const protocol::v2::ResultReadGrant& grant) {
  const std::string taskId = grant.attempt().task_id();
  std::lock_guard<std::mutex> lock(output_type_mutex_);
  const auto live = output_type_cache_.find(taskId);
  const auto retained = detached_.find(taskId);
  const bool resumed = retained != detached_.end();
  if (!isRunning() || (live == output_type_cache_.end() && !resumed)) {
    return arrow::flight::MakeFlightError(arrow::flight::FlightStatusCode::Unauthorized,
        "Result authority has no matching live registration");
  }
  auto& info = resumed ? retained->second : live->second;
  if (!info.ready || !validateResultRead(grant, info.authority).ok()) {
    return arrow::flight::MakeFlightError(arrow::flight::FlightStatusCode::Unauthorized,
        "Result authority has no matching live registration");
  }
  if (!info.claimed || info.ownership->authorityRevoked()) {
    return arrow::Status::Invalid("Result authority is unavailable or already detached");
  }
  // The budget counts results a reader can still resume. A producer-released result whose stream
  // already finished waits only for the sweeper, so its stale entry must not refuse a detach.
  const auto detachable = static_cast<int64_t>(std::count_if(detached_.begin(), detached_.end(),
      [](const auto& entry) { return !entry.second.ownership->evidence().drained(); }));
  if (!resumed && detachable >= config_.max_detached_results) {
    return arrow::Status::Invalid("Result detach retention budget is exhausted");
  }
  protocol::v2::ResultDetachGrant detach;
  detach.mutable_security()->CopyFrom(grant.security());
  detach.mutable_attempt()->CopyFrom(grant.attempt());
  detach.set_scope(grant.scope());
  const auto retentionMillis = config_.detach_retention_seconds > 0
      ? static_cast<uint64_t>(config_.detach_retention_seconds) * 1000 : 0;
  detach.set_expires_at_epoch_ms(std::min<uint64_t>(info.authority.deadline_epoch_ms(),
      static_cast<uint64_t>(epochMillis()) + retentionMillis));
  // The detach commits while its action is answered, not when the reader's stream closes, so a
  // resume that follows immediately is admitted against the retained registration instead of
  // racing that stream's teardown.
  const auto generation = info.ownership->beginDetach();
  if (!generation) return arrow::Status::Invalid("Result authority is unavailable or already detached");
  detach.set_detach_generation(*generation);
  info.detach_expires_at_epoch_ms = detach.expires_at_epoch_ms();
  info.producer_released = false;
  info.claimed = false;
  if (!resumed) {
    auto registration = std::move(live->second);
    output_type_cache_.erase(live);
    detached_[taskId] = std::move(registration);
  }
  return detach;
}

bool FlightResultServer::retainsDetachedResult(const std::string& taskId,
    const std::shared_ptr<ResultOwnershipState>& owner) {
  std::shared_lock<std::shared_mutex> service_lock(instance_mutex_);
  auto* server = instance();
  if (!server) return false;
  std::lock_guard<std::mutex> lock(server->output_type_mutex_);
  const auto retained = server->detached_.find(taskId);
  return retained != server->detached_.end() && retained->second.ownership == owner;
}

void FlightResultServer::releaseDetached(std::vector<TaskOutputInfo> expired) {
  for (auto& info : expired) {
    info.ownership->revokeAuthority();
    info.queue->abort(arrow::Status::Cancelled("Result detach retention ended"));
    info.ownership->revokeAndClearQueue();
  }
}

void FlightResultServer::sweepDetached() {
  while (sweeping_.load()) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    std::vector<TaskOutputInfo> expired;
    {
      std::lock_guard<std::mutex> lock(output_type_mutex_);
      const auto now = static_cast<uint64_t>(epochMillis());
      for (auto it = detached_.begin(); it != detached_.end();) {
        const auto drained = it->second.ownership->evidence().drained();
        // An explicitly detached result waits for its resume or retention deadline with no
        // reader attached; a producer-released one is held only by its own query deadline.
        const bool unwatched = !it->second.claimed || it->second.producer_released;
        if (drained || (unwatched && it->second.detach_expires_at_epoch_ms <= now)) {
          expired.push_back(std::move(it->second));
          it = detached_.erase(it);
        } else {
          ++it;
        }
      }
    }
    releaseDetached(std::move(expired));
  }
}

// ---------------------------------------------------------------------------
// detail:: implementations (F-NATIVE-SHUF-01 owning-buffer fix).
// ---------------------------------------------------------------------------
namespace detail {

arrow::Result<std::shared_ptr<arrow::Schema>> withResultColumnTypes(
    const std::shared_ptr<arrow::Schema>& schema,
    const std::vector<ResultColumnVectorDimension>& result_column_types) {
  if (!schema) {
    return arrow::Status::Invalid("Result schema is unavailable");
  }
  auto fields = schema->fields();
  std::unordered_set<uint32_t> seen;
  for (const auto& column : result_column_types) {
    if (column.column_index >= fields.size() || column.dimension == 0 ||
        !seen.emplace(column.column_index).second) {
      return arrow::Status::Invalid("Invalid result column logical type index or dimension");
    }
    const auto& field = fields[column.column_index];
    try {
      if (column.dimension != capability::requireStorageVectorDimension(column.logical_type)) {
        return arrow::Status::Invalid("VECTOR dimension differs from admitted logical type");
      }
      capability::validateVectorResultField(column.logical_type, *field);
    } catch (const std::invalid_argument& error) {
      return arrow::Status::TypeError("Invalid VECTOR result field: ", error.what());
    }
    auto metadata = field->metadata()
        ? field->metadata()->Copy()
        : std::make_shared<arrow::KeyValueMetadata>();
    if (metadata->FindKey("ARROW:extension:name") >= 0 ||
        metadata->FindKey("ARROW:extension:metadata") >= 0) {
      return arrow::Status::Invalid(
          "Result column already has extension metadata at index " +
          std::to_string(column.column_index));
    }
    metadata->Append("ARROW:extension:name", "pangrova.vector");
    metadata->Append("ARROW:extension:metadata",
                     std::to_string(column.dimension));
    fields[column.column_index] = field->WithMetadata(metadata);
  }
  return arrow::schema(std::move(fields), schema->metadata());
}

}  // namespace detail

FlightResultServer::FlightResultServer(FlightResultServerConfig config)
    : config_(std::move(config)) {}

FlightResultServer::~FlightResultServer() {
  try {
    stop();
  } catch (const std::exception& error) {
    PANGROVA_LOG(ERROR) << "event=flight_result_destructor_cleanup_failed error=" << error.what();
  }
}

int FlightResultServer::start() {
  std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
  if (running_.load() || initialized_) {
    throw std::logic_error("FlightResultServer already running");
  }

  const bool any_tls_path = !config_.tls_cert_chain_path.empty() ||
      !config_.tls_private_key_path.empty() ||
      !config_.tls_root_ca_path.empty();
  auto location_result = any_tls_path
      ? arrow::flight::Location::ForGrpcTls(config_.bind_host, config_.port)
      : arrow::flight::Location::ForGrpcTcp(config_.bind_host, config_.port);
  if (!location_result.ok()) {
    throw std::runtime_error("Failed to create Flight location: " +
        location_result.status().ToString());
  }

  arrow::flight::FlightServerOptions options(*location_result);

  // Configure mutual TLS if any certificate path is provided. Partial or
  // unreadable security configuration is fatal; plaintext downgrade is never
  // an error-recovery path.
  if (any_tls_path) {
    if (config_.tls_cert_chain_path.empty() ||
        config_.tls_private_key_path.empty() ||
        config_.tls_root_ca_path.empty()) {
      throw std::invalid_argument(
          "Flight result mutual TLS requires certificate chain, private key and root CA");
    }
    std::ifstream cert_file(config_.tls_cert_chain_path);
    std::ifstream key_file(config_.tls_private_key_path);
    if (!cert_file.good() || !key_file.good()) {
      throw std::runtime_error(
          "Failed to read Flight result TLS certificate or private key");
    }
    std::ifstream ca_file(config_.tls_root_ca_path);
    if (!ca_file.good()) {
      throw std::runtime_error("Failed to read Flight result TLS root CA");
    }
    std::string cert_pem((std::istreambuf_iterator<char>(cert_file)),
                          std::istreambuf_iterator<char>());
    std::string key_pem((std::istreambuf_iterator<char>(key_file)),
                         std::istreambuf_iterator<char>());
    std::string ca_pem((std::istreambuf_iterator<char>(ca_file)),
                        std::istreambuf_iterator<char>());
    options.tls_certificates.push_back(
        arrow::flight::CertKeyPair{cert_pem, key_pem});
    options.root_certificates = ca_pem;
    options.verify_client = true;
    PANGROVA_LOG(INFO) << "event=flight_result_server_mtls_enabled"
                      << " port=" << config_.port;
  } else {
    PANGROVA_LOG(WARNING) << "event=flight_result_server_no_tls"
                        << " port=" << config_.port
                        << " detail=binding_without_tls_scoped_ticket_required";
  }

  auto init_status = Init(options);
  if (!init_status.ok()) {
    throw std::runtime_error("Failed to init Flight result server: " + init_status.ToString());
  }
  initialized_ = true;
  transport_stopped_ = false;

  bound_port_ = port();
  running_.store(true);
  sweeping_.store(true);
  detached_sweeper_ = std::thread([this] { sweepDetached(); });
  {
    std::unique_lock<std::shared_mutex> service_lock(instance_mutex_);
    instance_.store(this, std::memory_order_release);
  }

  // Serve in a background thread (Serve() blocks).
  server_thread_ = std::thread([this]() {
    auto status = Serve();
    if (!status.ok()) {
      PANGROVA_LOG(ERROR) << "event=flight_result_serve_error"
                        << " error=" << status.ToString();
    }
    {
      std::lock_guard<std::mutex> lock(output_type_mutex_);
      running_.store(false);
    }
  });

  PANGROVA_LOG(INFO) << "event=flight_result_server_started"
                    << " port=" << bound_port_;
  return bound_port_;
}

void FlightResultServer::stop() {
  std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
  if (!initialized_) return;
  running_.store(false);
  sweeping_.store(false);
  if (detached_sweeper_.joinable()) detached_sweeper_.join();
  std::vector<TaskOutputInfo> retainedResults;
  {
    std::lock_guard<std::mutex> lock(output_type_mutex_);
    for (auto& entry : detached_) retainedResults.push_back(std::move(entry.second));
    detached_.clear();
  }
  releaseDetached(std::move(retainedResults));
  {
    std::unique_lock<std::shared_mutex> service_lock(instance_mutex_);
    auto* expected = this;
    instance_.compare_exchange_strong(expected, nullptr, std::memory_order_acq_rel);
  }
  std::unordered_map<std::string, TaskOutputInfo> revoked;
  std::vector<TaskOutputInfo> retained;
  {
    std::lock_guard<std::mutex> lock(output_type_mutex_);
    revoked.swap(output_type_cache_);
    retained.reserve(detached_.size());
    for (auto& entry : detached_) retained.push_back(std::move(entry.second));
    detached_.clear();
  }
  // Transfer the actual cache nodes, not an unbudgeted deep copy of every
  // schema/security envelope. Admission is sealed; failed nodes are returned
  // to the same authoritative cache for retry without a second registry.
  for (const auto& entry : revoked) entry.second.ownership->revokeAuthority();
  std::exception_ptr cleanup_failure;
  for (auto current = revoked.begin(); current != revoked.end();) {
    try {
      current->second.queue->abort(arrow::Status::Cancelled("Result server is shutting down"));
      current->second.ownership->revokeAndClearQueue();
      current = revoked.erase(current);
    } catch (...) {
      if (!cleanup_failure) cleanup_failure = std::current_exception();
      ++current;
    }
  }
  {
    std::lock_guard<std::mutex> lock(output_type_mutex_);
    output_type_cache_.swap(revoked);
  }
  try {
    releaseDetached(std::move(retained));
  } catch (...) {
    if (!cleanup_failure) cleanup_failure = std::current_exception();
  }

  // Wake the revoked readers before gRPC waits for their exit.
  if (!transport_stopped_) {
    // Revocation has already made every in-flight read invalid. A graceful
    // Flight shutdown can wait forever for an idle client to close its RPC;
    // cancel remaining transport calls after the revocation barrier instead.
    const auto deadline = std::chrono::system_clock::now();
    const auto status = Shutdown(&deadline);
    if (!status.ok()) throw std::runtime_error("Flight result shutdown failed: " + status.ToString());
    if (server_thread_.joinable()) server_thread_.join();
    transport_stopped_ = true;
  }
  if (cleanup_failure) std::rethrow_exception(cleanup_failure);
  initialized_ = false;

  PANGROVA_LOG(INFO) << "event=flight_result_server_stopped"
                    << " port=" << bound_port_;
}

arrow::Status FlightResultServer::DoGet(
    const arrow::flight::ServerCallContext& context, const arrow::flight::Ticket& request,
    std::unique_ptr<arrow::flight::FlightDataStream>* stream) {
  auto authenticated = authenticateResultRead(request.ticket);
  if (authenticated.ok()) {
    ARROW_ASSIGN_OR_RAISE(*stream, openTaskOutput(*authenticated, &context));
    return arrow::Status::OK();
  }
  auto detached = authenticateResultDetach(request.ticket);
  if (detached.ok()) {
    ARROW_ASSIGN_OR_RAISE(*stream, openDetachedTaskOutput(*detached, &context));
    return arrow::Status::OK();
  }
  return arrow::flight::MakeFlightError(
      arrow::flight::FlightStatusCode::Unauthenticated, "Invalid result authority");
}

arrow::Status FlightResultServer::DoAction(
    const arrow::flight::ServerCallContext& context, const arrow::flight::Action& action,
    std::unique_ptr<arrow::flight::ResultStream>* result) {
  if (action.type != "pangrova.result.detach") {
    return arrow::Status::Invalid("Unsupported result action");
  }
  if (!action.body) return arrow::Status::Invalid("Result detach requires its read authority");
  const std::string ticket(action.body->ToString());
  auto authenticated = authenticateResultRead(ticket);
  if (!authenticated.ok()) {
    return arrow::flight::MakeFlightError(arrow::flight::FlightStatusCode::Unauthenticated,
        "Invalid result authority");
  }
  const auto& grant = *authenticated;
  ARROW_ASSIGN_OR_RAISE(auto detach, detachTaskOutput(grant));
  ARROW_ASSIGN_OR_RAISE(auto minted, mintResultDetach(detach));
  auto payload = std::make_unique<arrow::flight::Result>();
  payload->body = arrow::Buffer::FromString(std::move(minted));
  *result = std::make_unique<SingleResultStream>(std::move(payload));
  return arrow::Status::OK();
}

}  // namespace pangrova::result
