package org.pangrova.worker.catalog;

import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.DistributedWriteFragment;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;

import java.net.URI;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.List;

/**
 * A distinct catalog lease for an already issued initial publication. This is not a writer-task lease.
 * The durable invocation and publication must come from the publication owner independently of the request.
 * No generic dataset control or public capability is enabled by this projection.
 */
final class OrdinaryPublicationLease {
    private OrdinaryPublicationLease() {}

    static CatalogControlLease acquire(WorkerCatalogRegistry catalogs, URI localEndpoint,
            SourcePrepareInvocation issued, LanceOrdinaryPublication confirmed, PrepareDistributedWriteRequest call) {
        requireIssued(localEndpoint, issued, confirmed, call);
        var output = call.getOutputBinding().getLance();
        var source = confirmed.reservation().base();
        var entry = catalogs.acquireCatalog(output.getCatalog(), source.key().tenant(), true);
        boolean opened = false;
        try {
            var runtime = WorkerCatalogRegistry.awaitCatalog(entry);
            var handle = WorkerCatalogRuntime.decodeOutput(runtime, output.getOutputHandle());
            requireOutput(call, source, handle);
            var storage = runtime.ordinaryFile().apply(source.datasetUri());
            OrdinaryFileTaskLease.requireBaseStorage(output, storage);
            if (!WorkerStorageRevisionScope.ordinaryScope(source.datasetUri(), storage)
                    .equals(call.getReservation().getExactRevisionScopeSha256())) {
                throw new IllegalArgumentException(
                        "Installed ordinary provider policy differs from the issued publication");
            }
            // Both destinations were reserved by the publication owner, not by a winning write attempt.
            NativeStorageScopeResolver.requireLocation(storage,
                    source.datasetUri() + "/" + confirmed.reservation().manifestRelativePath());
            NativeStorageScopeResolver.requireLocation(storage,
                    source.datasetUri() + "/" + confirmed.transactionRelativePath());
            var lease = new CatalogControlLease(() -> catalogs.releaseCatalog(entry), storage);
            opened = true;
            return lease;
        } finally {
            if (!opened) catalogs.releaseCatalog(entry);
        }
    }

    private static void requireIssued(URI localEndpoint, SourcePrepareInvocation issued,
            LanceOrdinaryPublication confirmed, PrepareDistributedWriteRequest call) {
        var reserved = confirmed.reservation();
        if (!issued.workerEndpoint().equals(localEndpoint.toString())
                || !issued.executionId().equals(call.getExecutionId())
                || !issued.fingerprint().equals(call.getCommitFingerprint())
                || !issued.invocationId().equals(call.getInvocationId())
                || issued.pageIndex() != call.getObjectPageIndex()
                || !issued.afterPath().equals(call.getAfterObjectPath())
                || !MessageDigest.isEqual(issued.requestSha256(), OrdinaryPublicationWire.requestDigest(call))) {
            throw new IllegalArgumentException("Preparation does not match the original invocation at this Worker");
        }
        requireReservation(confirmed, issued, call);
        requireWinnerFragments(reserved.base().datasetUri(), confirmed.winners(), call.getFragmentsList());
    }

    private static void requireReservation(LanceOrdinaryPublication confirmed, SourcePrepareInvocation issued,
            PrepareDistributedWriteRequest call) {
        var reserved = confirmed.reservation();
        var base = reserved.base();
        var target = call.getReservation();
        if (!reserved.executionId().equals(issued.executionId()) || !reserved.fingerprint().equals(issued.fingerprint())
                || !call.getOutputBinding().hasLance() || !(call.hasSecurity() && call.hasReservation())
                || call.getSecurity().getPrincipal().isBlank()
                || !base.key().tenant().equals(call.getSecurity().getTenantId())
                || !target.getTenantId().equals(base.key().tenant()) || !target.getTableId().equals(base.tableId())
                || target.getTableGeneration() != base.generation()
                || target.hasBaseSnapshot() != reserved.baseSnapshot().isPresent()
                || !target.getManifestRelativePath().equals(reserved.manifestRelativePath())
                || !MessageDigest.isEqual(target.getExactRevisionScopeSha256().toByteArray(),
                        HexFormat.of().parseHex(reserved.exactRevisionScopeSha256()))) {
            throw new IllegalArgumentException("Preparation differs from the original publication reservation");
        }
        requireAcceptedBase(confirmed, call);
    }

    private static void requireAcceptedBase(LanceOrdinaryPublication confirmed, PrepareDistributedWriteRequest call) {
        var reserved = confirmed.reservation();
        var target = call.getReservation();
        var output = call.getOutputBinding().getLance();
        OrdinaryFileTaskLease.requireOrdinaryOperation(output);
        if (confirmed.operation() != output.getOperation()
                || confirmed.baseManifest().isPresent() != reserved.baseSnapshot().isPresent()
                || output.hasBaseSnapshot() != reserved.baseSnapshot().isPresent()
                || output.getOrdinaryFile().hasBaseManifest() != confirmed.baseManifest().isPresent()) {
            throw new IllegalArgumentException("Original ordinary append is missing its accepted manifest receipt");
        }
        reserved.baseSnapshot().ifPresent(snapshot -> {
            var expected = org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, output.getCatalog());
            var manifest = OrdinaryFileTaskLease.baseManifest(snapshot, confirmed.baseManifest().orElseThrow());
            if (!target.getBaseSnapshot().equals(expected) || !output.getBaseSnapshot().equals(expected)
                    || !output.getOrdinaryFile().getBaseManifest().equals(manifest)) {
                throw new IllegalArgumentException(
                        "Preparation base differs from the authority-confirmed accepted manifest");
            }
        });
    }

    static void requireWinnerFragments(String dataset, List<LanceOrdinaryPublication.Winner> winners,
            List<DistributedWriteFragment> fragments) {
        var remaining = new HashMap<TaskAttemptId, LanceOrdinaryPublication.Winner>();
        for (var winner : winners) remaining.put(winner.attempt(), winner);
        if (remaining.size() != winners.size() || fragments.size() != winners.size()) {
            throw new IllegalArgumentException("Preparation and original election have different winner counts");
        }
        for (var fragment : fragments) {
            var winner = remaining.remove(fragment.getTaskAttempt());
            if (winner == null || fragment.getCommitMetadata().isEmpty()
                    || fragment.getCommitMetadata().size() > 64 * 1024
                    || !fragment.getSha256().equals(ProtocolChecksums.sha256(fragment.getCommitMetadata()))) {
                throw new IllegalArgumentException("Preparation differs from the originally elected fragment");
            }
            try {
                requireTransaction(dataset, winner, LanceWriteFragment.parseFrom(fragment.getCommitMetadata()));
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Malformed elected preparation fragment", malformed);
            }
        }
    }

    private static void requireTransaction(String dataset, LanceOrdinaryPublication.Winner winner,
            LanceWriteFragment fragment) {
        var txn = fragment.getTransaction();
        var expected = winner.transaction();
        if (!fragment.getTaskAttempt().equals(winner.attempt()) || !fragment.getDatasetUri().equals(dataset)
                || fragment.getRowsWritten() != winner.rows() || fragment.getInputBytes() != winner.inputBytes()
                || !txn.getTaskAttempt().equals(winner.attempt()) || !txn.hasExactRevision()
                || !txn.getS3VersionId().isEmpty() || !expected.uri().equals(dataset + "/" + txn.getRelativeObjectKey())
                || txn.getSizeBytes() != expected.revision().sizeBytes()
                || !ObjectRevisionCodec.encode(expected.revision()).equals(txn.getExactRevision())
                || txn.getSha256().getAlgorithm() != org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256
                || !expected.sha256().equals(HexFormat.of().formatHex(txn.getSha256().getDigest().toByteArray()))) {
            throw new IllegalArgumentException("Preparation differs from the retained exact winner sidecar");
        }
    }

    private static void requireOutput(PrepareDistributedWriteRequest call, SourceTableState base,
            ConnectorOutputTableHandle handle) {
        var output = call.getOutputBinding().getLance();
        requireOriginalAllocation(output, handle);
        var selected = handle.nativeDatasetFileSource().orElseThrow();
        if (!base.key().equals(selected.key()) || !base.tableId().equals(selected.tableId())
                || !base.datasetUri().equals(selected.datasetUri()) || base.generation() != selected.generation()
                || base.rows() != selected.rows() || base.revision() != selected.revision()
                || selected.version() != base.version()
                || !Arrays.equals(base.schemaSha256(), selected.schemaSha256())
                || !Arrays.equals(base.payload(), selected.payload())) {
            throw new IllegalArgumentException("Installed output does not describe the original ordinary publication");
        }
    }

    private static void requireOriginalAllocation(LanceWriteBinding output, ConnectorOutputTableHandle handle) {
        OrdinaryFileTaskLease.requireOrdinaryOperation(output);
        if (output.hasOriginalInputAllocation() || output.hasOriginalInputTask()
                || !output.hasOrdinaryFile() || !output.getOrdinaryFile()
                        .equals(OrdinaryFileTaskLease.template(handle))
                || !output.getTransactionStagingPrefix().equals(output.getAllocationStagingPrefix())) {
            throw new IllegalArgumentException("Publication has no logical original ordinary write allocation");
        }
        NativeOutputAllocationValidation.validateLanceAllocation(output, handle);
    }
}
