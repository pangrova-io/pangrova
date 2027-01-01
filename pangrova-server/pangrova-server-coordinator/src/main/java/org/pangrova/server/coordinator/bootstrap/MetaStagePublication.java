package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess.Request;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage.MultipartHandle;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage.MultipartResolution;
import org.pangrova.metastore.client.StageImportAuthorityClient.Phase;
import org.pangrova.metastore.client.StageImportAuthorityClient.TicketStep;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Job;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.SourceObservation;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.SourcePage;
import org.pangrova.persistence.file.api.importing.StageImportStore.PendingMultipart;
import org.pangrova.persistence.file.api.importing.StageImportStore.SnapshotPublication;
import org.pangrova.persistence.file.api.importing.StageImportStore.StageWriteIntent;
import org.pangrova.persistence.file.api.importing.StageImportStore.State;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.text;

/** The current Meta owner supplies both the joined FILE roster and its original Lance publication. */
record MetaStagePublication(MetaStageImportIntents requests) implements MetaStageImportJobs.Delivery {
    private static IllegalStateException changed() {
        return new IllegalStateException("Stage publication differs from its original manifest or child");
    }

    private MetaStageImportIntents.Request owned(UUID id, String digest, UserIdentity actor, ExecutionAnchor anchor) {
        var row = requests.owned(id, anchor);
        var manifest = row.job().manifest().orElseThrow(MetaStagePublication::changed);
        MetaStageImportIntents.requireActor(actor, manifest.tenantId(), manifest.principal());
        if (!manifest.sha256().equals(digest)
                || manifest.publicationMode() != StagePublicationMode.GOVERNED_CONTENT) throw changed();
        return row;
    }

    @Override
    public State seal(StageImportManifest manifest, UserIdentity actor, ExecutionAnchor anchor) {
        var state = read(manifest.importId(), manifest.sha256(), actor, anchor);
        if (!manifest.equals(state.manifest())) throw changed();
        return state;
    }

    @Override
    public State read(UUID id, String digest, UserIdentity actor, ExecutionAnchor anchor) {
        return state(owned(id, digest, actor, anchor));
    }

    static State state(MetaStageImportIntents.Request row) {
        var job = row.job();
        Optional<SnapshotPublication> receipt = Optional.empty();
        if (job.terminal().orElse(null) == StageImportTerminal.PUBLISHED) {
            receipt = Optional.of(MetaStageChildCommits.receipt(row).orElseThrow(MetaStagePublication::changed));
        }
        var state = new State(job.manifest().orElseThrow(), List.of(), List.of(), java.util.Set.of(),
                MetaStageChildCommits.binding(row), receipt, row.stored().publication().stopped());
        return MetaStageResults.confirmed(state, row.stored());
    }

    @Override
    public State bindWrite(UUID id, String digest, StageWriteIntent binding, UserIdentity actor,
            ExecutionAnchor anchor) {
        var row = owned(id, digest, actor, anchor);
        var current = state(row);
        var destination = row.job().submission().destination();
        var target = destination.target();
        var plan = StageImportRows.plan(current.manifest(), current.verified(), current.joinedSources(), target);
        var expected = new StageWriteIntent(plan.childExecutionId(), destination.tableId(), target.catalog(),
                target.schema(), target.table(), target.fileColumn(), destination.physicalTableId(),
                destination.catalogIncarnation(), destination.catalogRevision(), binding.baseVersion(),
                plan.rowManifestSha256(), plan.sqlSha256(), plan.expectedRows());
        if (!expected.equals(binding)) throw changed();
        if (current.writeBinding().isEmpty()) {
            var bytes = ByteString.newOutput();
            try (var out = new DataOutputStream(bytes)) {
                text(out, binding.childExecutionId());
                out.writeLong(binding.baseVersion());
                out.write(HexFormat.of().parseHex(binding.rowManifestSha256()));
                out.write(HexFormat.of().parseHex(binding.sqlSha256()));
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            requests.publication(row, anchor, Phase.BIND, bytes.toByteString());
            current = read(id, digest, actor, anchor);
        }
        if (current.writeBinding().filter(expected::equals).isEmpty()) throw changed();
        return current;
    }

    @Override
    public boolean allowChildSubmission(Job sealed, ExecutionAnchor anchor) {
        if (sealed.cancelRequested() || sealed.terminal().isPresent() || sealed.childSubmissionStarted()) return false;
        var row = requests.owned(sealed.submission().importId(), anchor);
        if (!sealed.equals(row.job()) || MetaStageChildCommits.binding(row).isEmpty()) return false;
        requests.publication(row, anchor, Phase.START, ByteString.EMPTY);
        return true;
    }

    @Override
    public State publish(UUID id, String digest, SnapshotPublication publication, UserIdentity actor,
            ExecutionAnchor anchor) {
        var row = owned(id, digest, actor, anchor);
        if (MetaStageChildCommits.receipt(row).filter(publication::equals).isEmpty()) throw changed();
        if (row.job().terminal().isEmpty()) {
            var child = row.stored().publication().child();
            requests.publication(row, anchor, Phase.PUBLISH,
                    child.getCommitFingerprint().concat(child.getSnapshotManifestSha256()));
        }
        var state = read(id, digest, actor, anchor);
        if (state.published().filter(publication::equals).isEmpty()) throw changed();
        return state;
    }

    @Override
    public State abort(UUID id, String digest, UserIdentity actor, ExecutionAnchor anchor) {
        var row = owned(id, digest, actor, anchor);
        if (!row.stored().publication().stopped()) {
            requests.publication(row, anchor, Phase.STOP, ByteString.EMPTY);
        }
        var stopped = read(id, digest, actor, anchor);
        if (!stopped.aborted()) throw changed();
        return stopped;
    }

    @Override
    public List<PendingMultipart> pendingMultipart(UUID id, String digest, UserIdentity actor, ExecutionAnchor anchor) {
        var row = owned(id, digest, actor, anchor);
        var pending = row.stored().publication().transfer();
        if (pending == null) return List.of();
        var state = state(row);
        var source = state.manifest().sources().get(pending.ordinal());
        var copy = state.prepared().stream().filter(p -> p.sourceSha256().equals(source.sha256()))
                .findFirst().orElseThrow(MetaStagePublication::changed);
        return List.of(new PendingMultipart(source.sha256(),
                new MultipartHandle(copy.object(), copy.backendSha256(), pending.uploadId())));
    }

    @Override
    public void openMultipart(Request request, MultipartHandle handle, UserIdentity actor, ExecutionAnchor anchor) {
        transfer(request, handle, null, actor, anchor);
    }

    @Override
    public void resolveMultipart(Request request, MultipartResolution resolution, UserIdentity actor,
            ExecutionAnchor anchor) {
        transfer(request, resolution.handle(), resolution, actor, anchor);
    }

    private void transfer(Request request, MultipartHandle handle, MultipartResolution resolution,
            UserIdentity actor, ExecutionAnchor anchor) {
        var row = owned(request.importId(), request.manifestSha256(), actor, anchor);
        var nonce = MetaStagePreparations.digest(request.ticket());
        var original = requests.preparation(row, anchor, request.attempt().taskId(), nonce);
        var state = state(row);
        var manifest = state.manifest();
        MetaStagePreparations.decode(manifest, request.attempt(), original);
        var source = manifest.requireSource(request.sourceSha256());
        if (state.prepared().stream().noneMatch(p -> p.sourceSha256().equals(source.sha256())
                && p.object().equals(handle.object()) && p.backendSha256().equals(handle.backendSha256()))) {
            throw changed();
        }
        var bytes = ByteString.newOutput();
        try (var out = new DataOutputStream(bytes)) {
            nonce.writeTo(out);
            out.writeShort(manifest.sources().indexOf(source));
            out.write(HexFormat.of().parseHex(handle.object().checksum()));
            text(out, handle.uploadId());
            out.writeByte(resolution == null ? 0 : switch (resolution.disposition()) {
                case OWN_COMPLETED -> 1;
                case EXISTING -> 2;
                case ABORTED -> 3;
            });
            if (resolution == null || resolution.authoredVersion() == null) out.writeShort(0);
            else text(out, resolution.authoredVersion());
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        requests.ticket(row, anchor, TicketStep.TRANSFER, original, bytes.toByteString());
    }

    @Override
    public Optional<SourcePage> sources(Job sealed, int offset, int limit) {
        var s = sealed.submission();
        return requests.current(s.importId(), s.tenantId(), s.principal()).map(row -> page(row, offset, limit));
    }

    static SourcePage page(MetaStageImportIntents.Request row, int offset, int limit) {
        var job = row.job();
        var progress = row.stored().publication().progress();
        var joined = BitSet.valueOf(row.stored().joinedSources().asReadOnlyByteBuffer());
        var observations = new ArrayList<SourceObservation>();
        int next = 0;
        for (int index = 0; index < Math.min(offset + limit, job.discovered().size()); index++) {
            var item = next == progress.size() ? null : progress.get(next);
            if (item != null && (!item.hasOrdinal() || item.getOrdinal() < index)) throw changed();
            var source = job.discovered().get(index);
            var phase = StoredStageSourcePhase.DISCOVERED;
            String hash = null;
            String mime = null;
            if (item != null && item.getOrdinal() == index) {
                next++;
                phase = StoredStageSourcePhase.PREPARED;
                if (item.hasVerifiedContentSha256()) {
                    phase = joined.get(index) ? StoredStageSourcePhase.JOINED : StoredStageSourcePhase.VERIFIED;
                    hash = MetaStageChildCommits.hex(item.getVerifiedContentSha256());
                    mime = StageImportManifest.mimeType(source.relativePath());
                }
            }
            if (joined.get(index) && hash == null) throw changed();
            if (job.terminal().orElse(null) == StageImportTerminal.PUBLISHED) phase = StoredStageSourcePhase.PUBLISHED;
            if (index >= offset) {
                observations.add(new SourceObservation(index, source.relativePath(), phase,
                        source.sha256(), source.sizeBytes(), hash, mime, null));
            }
        }
        return new SourcePage(job, offset, observations);
    }

    @Override
    public Job finish(Job sealed, StageImportTerminal terminal, ExecutionAnchor anchor) {
        var current = requests.owned(sealed.submission().importId(), anchor).job();
        if (current.terminal().orElse(null) != terminal) throw changed();
        return current;
    }
}
