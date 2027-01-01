#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

struct ArrowSchema;

namespace pangrova::resource { class TaskObjectReadBudget; }

namespace pangrova::protocol::v2 {
class DatasetSchemaFingerprintRequest;
class DatasetSchemaFingerprintResult;
class PrepareDistributedWriteRequest;
class PrepareDistributedWriteResult;
class CleanupSourceObjectsRequest;
class CleanupSourceObjectsResult;
class DatasetScanPartitionsRequest;
class DatasetScanPartitionsResult;
class DatasetPlanPartitionReadRequest;
class DatasetPlanPartitionReadResult;
class PrepareRowDeleteRequest;
class PrepareRowDeleteResult;
class PrepareSchemaEvolutionRequest;
class PrepareSchemaEvolutionResult;
class ObserveSchemaMutationRequest;
class ObserveSchemaMutationResult;
class ObserveRowDeletionRequest;
class ObserveRowDeletionResult;
class LanceBlobExtentProofRequest;
class LanceBlobExtentProofResult;
class LanceBlobPlanRequest;
class LanceBlobPlanResult;
class LanceBlobReadRequest;
class LanceBlobReadResult;
class RetainedBlobReadDetail;
class ExecutionCallbackContext;
class LanceExternalManifestObservationRequest;
class LanceExternalManifestObservationResult;
class LanceBlobCandidateObserveRequest;
class LanceBlobCandidateObserveResult;
}

namespace pangrova::lance {

struct RetainedBlobWindowValue {
  uint64_t size_bytes;
  std::string data;
};

/** Metadata-only validation and publication through the canonical Lance ABI. */
class LanceDatasetPublication final {
 public:
  static void validateSchemaRequest(
      const protocol::v2::DatasetSchemaFingerprintRequest& request);
  static std::array<uint8_t, 32> schemaFingerprint(const ArrowSchema& schema);
  static std::array<uint8_t, 32> realtimeEventTableSchema(
      const ArrowSchema& input, ArrowSchema& exact);
  /** Borrow the normalized event schema and return private v1 metadata without opening storage. */
  static void prepareRealtimeEventGenesis(
      const protocol::v2::DatasetSchemaFingerprintRequest& request, const ArrowSchema& exact,
      protocol::v2::DatasetSchemaFingerprintResult& result);
  static std::array<uint8_t, 32> managedBlobInputSchema(
      const ArrowSchema& input, const std::vector<const char*>& columns, ArrowSchema& logical);
  /** Invalid input throws; an indeterminate FFI publication returns UNKNOWN. */
  static protocol::v2::PrepareDistributedWriteResult prepareWrite(
      const protocol::v2::PrepareDistributedWriteRequest& request, const std::string& storageBinding);
  static protocol::v2::CleanupSourceObjectsResult cleanupObjects(
      const protocol::v2::CleanupSourceObjectsRequest& request, const std::string& storageBinding);
  static protocol::v2::DatasetScanPartitionsResult scanProtectedManifest(
      const protocol::v2::DatasetScanPartitionsRequest& request);
  static protocol::v2::DatasetScanPartitionsResult scanPartitions(
      const protocol::v2::DatasetScanPartitionsRequest& request, const std::string& storageBinding);
  static protocol::v2::DatasetPlanPartitionReadResult planPartitionRead(
      const protocol::v2::DatasetPlanPartitionReadRequest& request, const std::string& storageBinding);
  static protocol::v2::PrepareRowDeleteResult prepareRowDelete(
      const protocol::v2::PrepareRowDeleteRequest& request, const std::string& storageBinding);
  static protocol::v2::PrepareSchemaEvolutionResult prepareSchemaEvolution(
      const protocol::v2::PrepareSchemaEvolutionRequest& request, const std::string& storageBinding);
  static protocol::v2::ObserveSchemaMutationResult observeSchemaMutation(
      const protocol::v2::ObserveSchemaMutationRequest& request, const std::string& storageBinding);
  static protocol::v2::ObserveRowDeletionResult observeRowDeletion(
      const protocol::v2::ObserveRowDeletionRequest& request, const std::string& storageBinding);
  static protocol::v2::LanceBlobExtentProofResult proveBlobExtent(
      const protocol::v2::LanceBlobExtentProofRequest& request, const std::string& storageBinding);
  static protocol::v2::LanceBlobPlanResult planBlob(
      const protocol::v2::LanceBlobPlanRequest& request, const std::string& storageBinding);
  static protocol::v2::LanceBlobReadResult readBlob(
      const protocol::v2::LanceBlobReadRequest& request, const std::string& storageBinding);
  /** One joined read under an existing admitted output task. Nullopt is a verified NULL cell. */
  static std::optional<RetainedBlobWindowValue> readRetainedBlobWindow(
      const protocol::v2::RetainedBlobReadDetail& read,
      const protocol::v2::ExecutionCallbackContext& task, const std::string& storageBinding,
      const std::shared_ptr<resource::TaskObjectReadBudget>& live);
  /** Metadata-only external format observation. No storage or managed membership is opened. */
  static protocol::v2::LanceExternalManifestObservationResult observeExternalManifest(
      const protocol::v2::LanceExternalManifestObservationRequest& request);
  static protocol::v2::LanceBlobCandidateObserveResult observeBlobCandidate(
      const protocol::v2::LanceBlobCandidateObserveRequest& request, const std::string& storageBinding);
};

}  // namespace pangrova::lance
