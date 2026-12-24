#pragma once

namespace pangrova::protocol::v2 {
class RuntimeCommand;
class RuntimeCommandResponse;
}

namespace pangrova::velox {
class VeloxMemoryGovernor;
}

namespace pangrova::jni {

/** Thin metadata-only command boundary; no execution or storage types escape. */
class NativeDatasetControl final {
 public:
  static protocol::v2::RuntimeCommandResponse observeExternalManifest(
      const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse schemaFingerprint(
      const protocol::v2::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor);
  static protocol::v2::RuntimeCommandResponse prepareDistributedWrite(
      const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse cleanupObjects(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse scanPartitions(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse planPartitionRead(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse prepareRowDelete(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse prepareSchemaEvolution(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse observeSchemaMutation(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse observeRowDeletion(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse proveBlobExtent(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse planBlob(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse readBlob(const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse controlBlobStage(
      const protocol::v2::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor);
  static protocol::v2::RuntimeCommandResponse controlBlobStageMember(
      const protocol::v2::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor);
  static protocol::v2::RuntimeCommandResponse observeBlobCandidate(
      const protocol::v2::RuntimeCommand& command);
  static protocol::v2::RuntimeCommandResponse drainBlobStage();
};

}  // namespace pangrova::jni
