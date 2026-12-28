package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Existing Catalog-owner physical data slot; neither a provider grant nor an accepted publication. */
@Internal
public interface LanceOrdinaryFileAuthority extends LanceSourceDefinitions.OrdinaryAppend {
    /** Only the original host supplies its retained connector output and authority, before its Worker submits. */
    Session openOrdinaryFile(Original original);

    /** Reopen the original elected terminal cohort; this neither creates slots nor publishes the source. */
    LanceOrdinaryPublication reopenOrdinaryPublication(
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation);

    /** Read the original Stage expectation; missing is permitted only for non-Stage executions. */
    default Optional<FrozenStagePreparation> frozenStagePreparation(String executionId, String tenant,
            String principal, org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog) {
        return frozenStagePreparation(executionId, tenant, principal, reservation, FrozenStageCatalog.from(catalog));
    }

    /** Catalog persistence receives the original binding without taking a generated-protocol dependency. */
    default Optional<FrozenStagePreparation> frozenStagePreparation(String executionId, String tenant,
            String principal, org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
            FrozenStageCatalog catalog) {
        return Optional.empty();
    }

    record FrozenStageCatalog(String name, String incarnation, long revision) {
        public static FrozenStageCatalog from(org.pangrova.protocol.v2.CatalogExecutionBinding original) {
            return new FrozenStageCatalog(original.getCatalogName(), original.getCatalogIncarnationId(),
                    original.getCatalogRevision());
        }
    }

    record FrozenStagePreparation(org.pangrova.protocol.v2.FrozenStageWriteProjection projection,
            String workerId, org.pangrova.protocol.execution.identity.WorkerExecutionIdentity worker,
            String inventorySha256) {
        public FrozenStagePreparation {
            Sha256Digests.requireSha256(inventorySha256, "frozen Stage registered Worker inventory");
        }

        /** Materialize the persisted projection at the protocol owner, not inside Catalog storage. */
        public static FrozenStagePreparation fromPersisted(String column, int rows, String projectionSha256,
                String workerId, String workerDomain, String workerIncarnation, String inventorySha256) {
            var projection = org.pangrova.protocol.v2.FrozenStageWriteProjection.newBuilder()
                    .setFileColumn(column).setRows(rows)
                    .setPhysicalProjectionSha256(com.google.protobuf.ByteString.copyFrom(
                            java.util.HexFormat.of().parseHex(projectionSha256))).build();
            return new FrozenStagePreparation(projection, workerId,
                    new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                            workerDomain, workerIncarnation), inventorySha256);
        }

        /** Validate the original canonical registered inventory before comparing its identity. */
        public String workerDomain() { return worker.admissionDomainId(); }
        public String workerIncarnation() { return worker.incarnationId(); }

        public boolean matchesRegisteredInventory(String persisted) {
            return matchesInventory(
                    org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(persisted));
        }

        /** Match observed registered capabilities, not just the stable Worker identity. */
        public boolean matchesInventory(org.pangrova.protocol.v2.CapabilityInventory actual) {
            return actual != null && Sha256Digests.equalSha256(inventorySha256,
                    Sha256Digests.sha256Hex(actual.toByteArray()));
        }
    }

    /** Persist the exact original request and its selected registered Worker before dispatch. */
    org.pangrova.connector.api.metadata.SourcePrepareInvocation issueOrdinaryPreparation(
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
            LanceOrdinaryPreparationRequest original, String endpoint);

    default org.pangrova.connector.api.metadata.SourcePrepareInvocation issueOrdinaryPreparation(
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
            org.pangrova.protocol.v2.PrepareDistributedWriteRequest original, String endpoint) {
        return issueOrdinaryPreparation(reservation, LanceOrdinaryPreparationRequest.from(original), endpoint);
    }

    /** Reopen only that actual ISSUED invocation from the authenticated original Worker transport. */
    LanceOrdinaryPublicationInvocation reopenOrdinaryPreparation(
            LanceOrdinaryPreparationRequest.Authenticated original);

    default LanceOrdinaryPublicationInvocation reopenOrdinaryPreparation(
            org.pangrova.protocol.v2.PrepareDistributedWriteRequest original,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity authenticatedWorker) {
        return reopenOrdinaryPreparation(LanceOrdinaryPreparationRequest.from(original)
                .authenticated(authenticatedWorker));
    }

    /** The original publication owner may transfer only its actual joined SDK metadata. */
    LanceOrdinaryFinalObjects.Session openOrdinaryFinalObjects(LanceOrdinaryPreparationRequest.Authenticated original,
            LanceOrdinaryFinalObjects.Candidate candidate);

    default LanceOrdinaryFinalObjects.Session openOrdinaryFinalObjects(
            org.pangrova.protocol.v2.PrepareDistributedWriteRequest original,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity authenticatedWorker,
            org.pangrova.protocol.http.OrdinaryInitialCandidate candidate) {
        return openOrdinaryFinalObjects(
                LanceOrdinaryPreparationRequest.from(original).authenticated(authenticatedWorker),
                LanceOrdinaryFinalObjects.Candidate.from(candidate));
    }

    /** Recover only the existing actual joined output and acknowledged versions under the current original owner. */
    LanceOrdinaryFinalObjects.RecoveryDecision recoverOrdinaryFinalObjects(
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation);

    /** Reopen the complete sealed original preparation, including both final physical receipts. */
    Optional<org.pangrova.connector.api.metadata.PreparedSourcePublication> preparedOrdinaryPublication(
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation);

    /** Canonical original source metadata and existing admitted write observation, retained by its host. */
    record Original(byte[] task, byte[] logicalOutput, SourceTableState source, WriteAuthorizationReceipt authority) {
        public Original {
            task = Objects.requireNonNull(task).clone();
            logicalOutput = Objects.requireNonNull(logicalOutput).clone();
            Objects.requireNonNull(source);
            Objects.requireNonNull(authority);
        }

        @Override public byte[] task() { return task.clone(); }
        @Override public byte[] logicalOutput() { return logicalOutput.clone(); }
    }

    /** The existing original task request, with no new credentials, permissions or data payload. */
    final class Issued {
        private final String principal;
        private final String writeMode;
        private final long maximumFileBytes;
        private final Checksum catalogFingerprint;
        private final TaskAdmissionSealRequest seal;
        private final SourceTableState source;
        private final WriteAuthorizationReceipt authority;
        private final PhysicalWriteIssuance inventory;
        private final Optional<CatalogObjectMembership.ExactReceipt> baseManifest;

        private Issued(TaskRequest request, SourceTableState source, WriteAuthorizationReceipt authority) {
            this.source = source;
            this.authority = authority;
            seal = CanonicalTaskAdmissionSeals.create(request);
            inventory = LanceOrdinaryFilePlan.inventory(request);
            principal = request.getSecurity().getPrincipal();
            writeMode = request.getExecutionOptions().getWrite().getWriteMode();
            maximumFileBytes = LanceOrdinaryFilePlan.require(request).getMaximumFileBytes();
            var lance = request.getExecutionOptions().getWrite().getOutputBinding().getLance();
            catalogFingerprint = lance.getCatalog().getConfigurationFingerprint();
            var base = lance.getOrdinaryFile().getBaseManifest();
            baseManifest = lance.getOrdinaryFile().hasBaseManifest()
                    ? Optional.of(new CatalogObjectMembership.ExactReceipt(
                            lance.getDatasetUri() + "/" + base.getRelativePath(),
                            org.pangrova.protocol.storage.ObjectRevisionCodec.decode(base.getRevision()),
                            java.util.HexFormat.of().formatHex(base.getContentSha256().getDigest().toByteArray())))
                    : Optional.empty();
            requireSource(request);
        }

        /** Reconstruct the exact original bound output. The Catalog independently verifies its durable issuance. */
        public static Issued require(Original original) {
            try {
                var task = TaskRequest.parseFrom(original.task());
                var logical = WriteOutputBinding.parseFrom(original.logicalOutput());
                var write = task.getExecutionOptions().getWrite();
                if (!logical.hasLance() || !logical.getLance().hasOrdinaryFile()
                        || logical.getLance().getOrdinaryFile().hasTaskAttempt()
                        || !logical.getLance().getOrdinaryFile().getDataUri().isEmpty()
                        || logical.getLance().getOrdinaryFile().getDataUrisCount() != 0
                        || !LanceOrdinaryFilePlan.matchesMode(logical.getLance(), write.getWriteMode())
                        || !task.getAttempt().hasWorkerExecutionIdentity()) {
                    throw new IllegalArgumentException("Ordinary file requires the original unbound write and Worker");
                }
                var base = task.toBuilder().setExecutionOptions(task.getExecutionOptions().toBuilder()
                        .setWrite(write.toBuilder().setOutputBinding(logical))).build();
                if (!NativeWriteBinder.bindAttempt(base).equals(task)) {
                    throw new IllegalArgumentException("Ordinary file differs from the original logical output");
                }
                var result = new Issued(task, original.source(), original.authority());
                return result;
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Malformed original ordinary file metadata", malformed);
            }
        }

        private void requireSource(TaskRequest request) {
            var target = new QualifiedTableName(deployment().catalog(), source.key().table().schema(),
                    source.key().table().table());
            var lance = request.getExecutionOptions().getWrite().getOutputBinding().getLance();
            if (!source.key().tenant().equals(inventory.tenantId())
                    || !target.toString().equals(inventory.targetTable())
                    || !source.datasetUri().equals(lance.getDatasetUri())
                    || source.version() != inventory.baseSnapshotId()
                    || !Arrays.equals(source.schemaSha256(), lance.getSchemaFenceSha256().getDigest().toByteArray())
                    || !authority.declaration().table().equals(target)
                    || authority.declaration().hasGeneratedColumns()) {
                throw new IllegalArgumentException("Ordinary file differs from its original source declaration");
            }
        }

        public SourceCatalogDeployment deployment() {
            return new SourceCatalogDeployment(inventory.catalogName(), inventory.catalogIncarnation(),
                    inventory.catalogRevision());
        }
        /** Compare the original catalog seal to the real locked declaration without resolving credentials. */
        public boolean matchesCatalog(SourceCatalogDeclaration declaration) {
            return deployment().equals(declaration.deployment())
                    && catalogFingerprint.equals(CatalogDeploymentFingerprint.checksum(declaration));
        }

        public Optional<CatalogObjectMembership.ExactReceipt> baseManifest() { return baseManifest; }
        public SourceTableState source() { return source; }
        public WriteAuthorizationReceipt authority() { return authority; }
        public PhysicalWriteIssuance inventory() { return inventory; }
        public String principal() { return principal; }
        public String writeMode() { return writeMode; }
        public String executionId() { return seal.getAttempt().getQueryOrJobId(); }
        public String taskId() { return seal.getAttempt().getTaskId(); }
        public String ownerId() { return seal.getAttempt().getExecutionOwner().getOwnerId(); }
        public String ownerIncarnation() { return seal.getAttempt().getExecutionOwner().getOwnerIncarnation(); }
        public long ownerToken() { return seal.getAttempt().getExecutionOwner().getFencingToken(); }
        public String workerDomain() {
            return seal.getAttempt().getWorkerExecutionIdentity().getAdmissionDomainId();
        }
        public String workerIncarnation() {
            return seal.getAttempt().getWorkerExecutionIdentity().getIncarnationId();
        }
        public long deadlineEpochMs() { return seal.getDeadlineEpochMs(); }
        /** Both objects are within the same original task; the transaction path is official SDK content-addressed. */
        public String objectUri(Output output) {
            return switch (output.role()) {
                case DATA -> inventory.locations().get(output.ordinal());
                case TRANSACTION, EMPTY_TRANSACTION -> inventory.ordinaryTransaction().prefix()
                        + "/transaction-" + output.sha256() + ".pb";
            };
        }

        public long maximumBytes(LanceOrdinaryFileRole role) {
            return role == LanceOrdinaryFileRole.DATA ? maximumFileBytes
                    : inventory.ordinaryTransaction().maximumBytes();
        }

        public long maximumFileBytes() { return maximumFileBytes; }
        public byte[] seal() { return seal.toByteArray(); }
        public String fingerprint() { return Sha256Digests.sha256Hex(seal()); }
        public String sourceSha256() { return Sha256Digests.sha256Hex(source.payload()); }
        public String authorizationSha256() { return Sha256Digests.sha256Hex(authority.authorizationScope()); }
    }

    /** Actual SDK-closed file facts, before the original provider submission. */
    record Output(LanceOrdinaryFileRole role, int ordinal, long bytes, String sha256) {
        public Output(LanceOrdinaryFileRole role, long bytes, String sha256) {
            this(role, 0, bytes, sha256);
        }

        public Output {
            if (role == null || bytes <= 0 || !Sha256Digests.isSha256Hex(sha256)
                    || ordinal < 0 || ordinal >= LanceOrdinaryFilePlan.MAXIMUM_FILES
                    || (role != LanceOrdinaryFileRole.DATA && ordinal != 0)) {
                throw new IllegalArgumentException("Ordinary file requires closed positive encoding facts");
            }
        }
    }

    record Slot(UUID id, String ownerFingerprint, Output output, ExactObjectRevision.Target target) {
        public Slot {
            Objects.requireNonNull(id);
            Objects.requireNonNull(output);
            Objects.requireNonNull(target);
            if (!Sha256Digests.isSha256Hex(ownerFingerprint) || target.sizeBytes() != output.bytes()) {
                throw new IllegalArgumentException("Ordinary file differs from its original physical slot");
            }
        }

        public void requireRevision(ExactObjectRevision original) {
            if (!target.acknowledged(original.versionId()).equals(original)) {
                throw new IllegalArgumentException("Ordinary version differs from its original physical slot");
            }
        }
    }

    record Recorded(Slot slot, CatalogWriteObjectState state, Optional<ExactObjectRevision> revision) {
        public Recorded {
            Objects.requireNonNull(slot);
            Objects.requireNonNull(state);
            Objects.requireNonNull(revision);
            if (revision.isPresent() != (state == CatalogWriteObjectState.ACKNOWLEDGED
                    || state == CatalogWriteObjectState.VERIFIED)) {
                throw new IllegalArgumentException("Ordinary physical state and original revision differ");
            }
            revision.ifPresent(slot::requireRevision);
        }
    }

    /** The original task owner retains the same session; no explicit provider credentials or publication authority. */
    interface Session {
        Recorded reserve(Output actual);
        /** Inspect an existing slot without creating a reservation or permitting another submission. */
        Recorded retained(Output actual);
        void start(Slot slot);
        void acknowledge(Slot slot, ExactObjectRevision original);
        ExactObjectRevision acknowledged(Slot slot);
        CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision original, String digest);
    }
}
