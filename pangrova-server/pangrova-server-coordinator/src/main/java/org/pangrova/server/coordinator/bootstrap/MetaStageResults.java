package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess.PredecessorIssuance;
import org.pangrova.file.api.importing.StageImportAccess.Request;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportManifest.CopyReceipt;
import org.pangrova.file.api.importing.StageImportManifest.JoinedExactCopy;
import org.pangrova.file.api.importing.StageImportManifest.VerifiedCopy;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;
import org.pangrova.protocol.rest.copy.preparation.PrepareCopySourceResponse;
import org.pangrova.protocol.storage.ExactManagedPublicationCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.security.api.identity.UserIdentity;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.StageImportAuthorityClient.Copy;
import org.pangrova.metastore.client.StageImportAuthorityClient.Stored;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.pangrova.persistence.file.api.importing.ExactStagePreparation.preparationOwner;

/** Physical verification is read-only. Only a committed Meta task result can advance the child roster. */
final class MetaStageResults {
    private MetaStageResults() {}

    private static Set<String> selected(StageImportManifest manifest, ByteString joined) {
        var bits = BitSet.valueOf(joined.asReadOnlyByteBuffer());
        if (bits.length() > manifest.sources().size()) throw invalid();
        var selected = new HashSet<String>();
        bits.stream().forEach(i -> selected.add(manifest.sources().get(i).sha256()));
        return Set.copyOf(selected);
    }

    static StageImportStore.State read(StageImportPublication store, MetaStageImportIntents.Request row,
            UserIdentity actor, ExecutionAnchor anchor) {
        if (store instanceof MetaStagePublication) return MetaStagePublication.state(row);
        var manifest = row.job().manifest().orElseThrow();
        return confirmed(store.read(manifest.importId(), manifest.sha256(), actor, anchor), row.stored());
    }

    static StageImportStore.State confirmed(StageImportStore.State state, Stored row) {
        return restored(state, row.joinedSources(), row.copies().orElseThrow(MetaStageResults::invalid));
    }

    static StageImportStore.State restored(StageImportStore.State state, ByteString joined, List<Copy> copies) {
        var manifest = state.manifest();
        var selected = selected(manifest, joined);
        if (manifest.publicationMode() == StagePublicationMode.EXACT_VERSIONED) {
            if (!copies.isEmpty()) throw invalid();
            return new StageImportStore.State(manifest, state.prepared(), state.verified(), selected,
                    state.writeBinding(), state.published(), state.aborted());
        }
        var remaining = new HashSet<>(selected);
        var prepared = new ArrayList<CopyReceipt>();
        var verified = new ArrayList<VerifiedCopy>();
        var tenant = Sha256Digests.sha256Hex(manifest.tenantId());
        var hex = HexFormat.of();
        for (var item : copies) {
            if (item.ordinal() >= manifest.sources().size()) throw invalid();
            var source = manifest.sources().get(item.ordinal());
            var checksum = hex.formatHex(item.content().toByteArray());
            var object = new BlobObjectId(tenant, checksum, source.sizeBytes());
            var receipt = new CopyReceipt(source.sha256(), object, manifest.backendSha256(),
                    StageImportManifest.mimeType(source.relativePath()));
            prepared.add(receipt);
            if (item.capability() != null) {
                var capability = hex.formatHex(item.capability().toByteArray());
                var uri = "pangrova-blob://v2/" + tenant + "/" + capability + "/" + checksum;
                verified.add(new VerifiedCopy(receipt, uri));
                remaining.remove(source.sha256());
            }
        }
        if (!remaining.isEmpty()) throw invalid();
        return new StageImportStore.State(manifest, prepared, verified, selected,
                state.writeBinding(), state.published(), state.aborted());
    }

    static List<JoinedExactCopy> confirmedExact(StageImportManifest manifest, List<JoinedExactCopy> copies,
            ByteString joined) {
        if (manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED) throw invalid();
        var selected = selected(manifest, joined);
        var remaining = new HashSet<>(selected);
        var confirmed = copies.stream().filter(copy -> selected.contains(copy.receipt().sourceSha256())).toList();
        for (var copy : confirmed) {
            manifest.requireReceipt(copy.receipt());
            if (!remaining.remove(copy.receipt().sourceSha256())) throw invalid();
        }
        if (!remaining.isEmpty()) throw invalid();
        return confirmed;
    }

    static void verify(StageImportPublication store, Request request, UserIdentity actor, ExecutionAnchor anchor,
            StageImportManifest manifest, PredecessorIssuance issued, ByteString bytes, boolean success,
            MetaStageImportIntents.Request row) {
        var result = requireResult(issued, bytes, success);
        if (!success) return;
        var attempt = request.attempt();
        if (attempt.cleanupOnly()) throw invalid();
        var source = result.getSource();
        var entry = manifest.requireSource(request.sourceSha256());
        if (!entry.immutableVersion().equals(source.getSourceVersionId())
                || !StageImportManifest.mimeType(entry.relativePath()).equals(source.getMimeType())) {
            throw invalid();
        }
        var object = new BlobObjectId(source.getTenantScope(), source.getContentSha256(), source.getContentSize());
        var receipt = new CopyReceipt(request.sourceSha256(), object, manifest.backendSha256(), source.getMimeType());
        manifest.requireReceipt(receipt);
        if (attempt.publicationMode() == StagePublicationMode.EXACT_VERSIONED) {
            verifyExact(store, request, actor, anchor, manifest, object, result);
            return;
        }
        if (source.hasExactManagedPublication()) throw invalid();
        var state = read(store, row, actor, anchor);
        var verified = new VerifiedCopy(receipt, source.getGovernedFileUri());
        if (!manifest.equals(state.manifest()) || state.aborted() || state.published().isPresent()
                || !state.prepared().contains(receipt) || !state.verified().contains(verified)
                || store.pendingMultipart(request.importId(), request.manifestSha256(), actor, anchor).stream()
                        .anyMatch(part -> part.sourceSha256().equals(request.sourceSha256()))) {
            throw invalid();
        }
    }

    private static void verifyExact(StageImportPublication store, Request request, UserIdentity actor,
            ExecutionAnchor anchor, StageImportManifest manifest, BlobObjectId object, SourcePreparationResult result) {
        var reported = ExactManagedPublicationCodec.decode(result.getSource());
        var stored = preparationOwner(store).exactSelection(request, actor, anchor)
                .orElseThrow(MetaStageResults::invalid);
        if (!stored.object().equals(object) || !stored.backendSha256().equals(manifest.backendSha256())
                || !stored.publicationId().equals(reported.publicationId())
                || !stored.revision().equals(reported.revision())) throw invalid();
    }

    private static TaskAdmissionSealRequest seal(PredecessorIssuance issued) {
        try {
            return TaskAdmissionSealRequest.parseFrom(issued.original().admissionSeal());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Malformed Stage admission seal", e);
        }
    }

    static SourcePreparationResult requireResult(PredecessorIssuance issued, ByteString bytes, boolean success) {
        try {
            var original = seal(issued);
            var result = SourcePreparationResult.parseFrom(bytes);
            PrepareCopySourceResponse.from(result);
            if (!result.toByteString().equals(bytes) || !result.getIoJoined() || result.hasSource() != success
                    || !result.getAttempt().equals(original.getAttempt())
                    || !result.getRequestSha256().equals(original.getCanonicalRequestChecksum())) throw invalid();
            return result;
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Malformed Stage I/O receipt", e);
        }
    }

    static void requireDrain(PredecessorIssuance issued, ByteString bytes) {
        var report = CanonicalExecutionDrainReports.decode(bytes.toByteArray(), seal(issued).getAttempt());
        var state = report.getExecutionDrainState();
        if (!report.toByteString().equals(bytes)
                || state != ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER
                && state != ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_INCARNATION_RETIRED) {
            throw invalid();
        }
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Stage result differs from the original admission or physical evidence");
    }
}
