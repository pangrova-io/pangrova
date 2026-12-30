package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.file.api.importing.StageImportAccess.Request;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportManifest.JoinedExactCopy;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metastore.client.StageImportAuthorityClient.Phase;
import org.pangrova.persistence.file.api.importing.StageImportStore.DisplacedVersion;
import org.pangrova.persistence.file.api.importing.StageFrozenNativeOutputs;
import org.pangrova.persistence.file.api.importing.StageImportStore.SnapshotPublication;
import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenNativeClaim;
import org.pangrova.file.api.importing.StageImportAccess.FrozenReadIssue;
import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenReadObservation;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Job;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.SourcePage;
import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenExactIntent;
import org.pangrova.persistence.file.api.importing.StageImportStore.PendingMultipart;
import org.pangrova.persistence.file.api.importing.StageImportStore.StageWriteIntent;
import org.pangrova.persistence.file.api.importing.StageImportStore.State;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.id;
import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.text;
import static org.pangrova.server.coordinator.bootstrap.MetaStageReservation.changed;

/** Owns the private preparation release. A verified freeze grants neither a read issuance nor a child write. */
record MetaExactStagePreparation(MetaStageImportIntents requests, ObjectLocation location,
        ManagedFileCapabilityKeyring keys) implements MetaStageImportJobs.Delivery, StageFrozenNativeOutputs {
    private MetaStageImportIntents.Request owned(UUID id, String hash, UserIdentity actor, ExecutionAnchor anchor) {
        var row = requests.owned(id, anchor);
        var manifest = row.job().manifest().orElseThrow(MetaStageReservation::changed);
        MetaStageImportIntents.requireActor(actor, manifest.tenantId(), manifest.principal());
        if (!manifest.sha256().equals(hash) || manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED
                || !manifest.backendSha256().equals(location.revisionScopeSha256())) throw changed();
        return row;
    }

    private MetaStageExactTransfer transfer(Request request, UserIdentity actor, ExecutionAnchor anchor) {
        return new MetaStageExactTransfer(requests, new MetaStagePreparations(requests, this),
                location, request, actor, anchor);
    }

    @Override
    public MetaStageExactTransfer activeExactSingle(Request request, UserIdentity actor, ExecutionAnchor anchor) {
        return transfer(request, actor, anchor);
    }

    @Override
    public MetaStageExactTransfer activeExactMultipart(Request request, UserIdentity actor, ExecutionAnchor anchor) {
        return transfer(request, actor, anchor);
    }

    @Override
    public Optional<org.pangrova.file.api.importing.StageExactPublication.Selection> exactSelection(
            Request request, UserIdentity actor, ExecutionAnchor anchor) {
        return transfer(request, actor, anchor).selection();
    }

    private MetaStageReservation reservation(MetaStageImportIntents.Request row, int ordinal, ExecutionAnchor anchor) {
        var manifest = row.job().manifest().orElseThrow();
        return MetaStageReservation.read(requests.exact(row, anchor, ordinal, null), manifest, ordinal, location)
                .orElseThrow(MetaStageReservation::changed);
    }

    @Override
    public UUID requireDisplacedCandidate(StageImportManifest manifest, String sourceSha256, UserIdentity actor,
            ExecutionAnchor owner) {
        var row = owned(manifest.importId(), manifest.sha256(), actor, owner);
        if (row.job().terminal().isEmpty() || !manifest.equals(row.job().manifest().orElseThrow())) throw changed();
        int index = manifest.sources().indexOf(manifest.requireSource(sourceSha256));
        if (!BitSet.valueOf(row.stored().joinedSources().asReadOnlyByteBuffer()).get(index)) throw changed();
        return displaced(reservation(row, index, owner)).orElseThrow(MetaStageReservation::changed).candidate();
    }

    private static Optional<DisplacedVersion> displaced(MetaStageReservation slot) {
        var selected = slot.selected().orElseThrow(MetaStageReservation::changed);
        var candidate = slot.original().publicationId();
        if (candidate.equals(selected.publicationId())) return Optional.empty();
        var version = slot.completed().orElseThrow(MetaStageReservation::changed);
        if (version.objectKey().equals(selected.revision().objectKey())) throw changed();
        return Optional.of(new DisplacedVersion(candidate, selected.publicationId(), version,
                slot.original().content().object().checksum()));
    }

    private Optional<DisplacedVersion> displaced(MetaStageImportIntents.Request row, UUID candidate,
            ExecutionAnchor owner) {
        var index = requests.candidate(row, owner, candidate);
        if (index.isEmpty()) return Optional.empty();
        var slot = reservation(row, index.orElseThrow(), owner);
        if (!candidate.equals(slot.original().publicationId())) throw changed();
        return displaced(slot);
    }

    @Override
    public Optional<DisplacedVersion> inspectDisplacedVersion(UUID id, String hash, UUID candidate,
            UserIdentity actor, ExecutionAnchor owner) {
        return displaced(owned(id, hash, actor, owner), candidate, owner);
    }

    @Override
    public boolean reserveDisplacedVersion(UUID id, String hash, DisplacedVersion original,
            UserIdentity actor, ExecutionAnchor owner) {
        var row = owned(id, hash, actor, owner);
        if (row.job().terminal().isEmpty() || displaced(row, original.candidate(), owner)
                .filter(original::equals).isEmpty()) throw changed();
        var bytes = java.nio.ByteBuffer.allocate(48);
        bytes.putLong(original.candidate().getMostSignificantBits());
        bytes.putLong(original.candidate().getLeastSignificantBits());
        bytes.put(MetaObjectCustody.physical(original.revision()).toByteArray());
        requests.publication(row, owner, Phase.RETIRE, ByteString.copyFrom(bytes.array()));
        return true;
    }

    private static JoinedExactCopy joined(MetaStageReservation slot) {
        var winner = slot.selected().orElseThrow(MetaStageReservation::changed);
        var copy = slot.original().content();
        return new JoinedExactCopy(copy, new ManagedFileRevision(winner.publicationId(), winner.object(),
                copy.mimeType(), winner.revision()));
    }

    @Override
    public ManagedFileRevision requireJoinedExactFile(Request request, UserIdentity actor, ExecutionAnchor anchor) {
        var row = owned(request.importId(), request.manifestSha256(), actor, anchor);
        var manifest = row.job().manifest().orElseThrow();
        int index = manifest.sources().indexOf(manifest.requireSource(request.sourceSha256()));
        if (!BitSet.valueOf(row.stored().joinedSources().asReadOnlyByteBuffer()).get(index)) throw changed();
        var slot = reservation(row, index, anchor);
        if (!slot.task().equals(request.attempt().taskId()) || !slot.nonce().equals(HexFormat.of().formatHex(
                MetaStagePreparations.digest(request.ticket()).toByteArray()))) throw changed();
        return joined(slot).revision();
    }

    private List<JoinedExactCopy> joined(MetaStageImportIntents.Request row, ExecutionAnchor anchor) {
        var selected = BitSet.valueOf(row.stored().joinedSources().asReadOnlyByteBuffer());
        var copies = new ArrayList<JoinedExactCopy>();
        selected.stream().forEach(i -> copies.add(joined(reservation(row, i, anchor))));
        return List.copyOf(copies);
    }

    @Override
    public List<JoinedExactCopy> observeJoinedExactFiles(UUID id, String hash, UserIdentity actor,
            ExecutionAnchor anchor) {
        return joined(owned(id, hash, actor, anchor), anchor);
    }

    @Override
    public List<JoinedExactCopy> requireJoinedExactFiles(UUID id, String hash, UserIdentity actor,
            ExecutionAnchor anchor) {
        var row = owned(id, hash, actor, anchor);
        var copies = joined(row, anchor);
        if (copies.size() != row.job().discovered().size()) throw changed();
        return copies;
    }

    private void validate(MetaStageImportIntents.Request row, FrozenExactIntent frozen, List<JoinedExactCopy> copies) {
        var manifest = row.job().manifest().orElseThrow();
        var d = row.job().submission().destination();
        var t = d.target();
        var plan = StageImportRows.replayExactPlan(manifest, copies, frozen.rows(), keys, t);
        var expected = new StageWriteIntent(plan.childExecutionId(), d.tableId(), t.catalog(), t.schema(), t.table(),
                t.fileColumn(), d.physicalTableId(), d.catalogIncarnation(), d.catalogRevision(),
                frozen.write().baseVersion(), plan.rowManifestSha256(), plan.sqlSha256(), plan.expectedRows());
        if (!expected.equals(frozen.write())) throw changed();
    }

    private record Replayed(FrozenExactIntent intent, List<JoinedExactCopy> copies) {}

    private Optional<FrozenExactIntent> retained(MetaStageImportIntents.Request row, ExecutionAnchor anchor) {
        return replay(row, anchor).map(Replayed::intent);
    }

    private Optional<Replayed> replay(MetaStageImportIntents.Request row, ExecutionAnchor anchor) {
        var body = row.stored().publication().frozen();
        var binding = MetaStageChildCommits.binding(row);
        if (body.isEmpty() && binding.isEmpty()) return Optional.empty();
        var b = binding.orElseThrow(MetaStageReservation::changed);
        var frozen = new FrozenExactIntent(b, frozenRows(row.job().manifest().orElseThrow(),
                row.stored().publication().child(), body));
        var copies = joined(row, anchor);
        validate(row, frozen, copies);
        return Optional.of(new Replayed(frozen, copies));
    }

    static StageImportRows.FrozenExactRows frozenRows(StageImportManifest manifest,
            org.pangrova.protocol.meta.v1.StageImportChild child, ByteString body) {
        if (body.isEmpty() || body.size() > 48 * 1024) throw changed();
        try (var in = new DataInputStream(body.newInput())) {
            if (!id(in).equals(manifest.importId()) || !text(in).equals(child.getExecutionId())
                    || in.readLong() != child.getBaseVersion()
                    || !readHash(in).equals(MetaStageChildCommits.hex(child.getRowsSha256()))
                    || !readHash(in).equals(MetaStageChildCommits.hex(child.getSqlSha256()))) throw changed();
            var generation = id(in);
            if (manifest.sources().size() != in.readUnsignedShort()) throw changed();
            var locators = new ArrayList<StageImportRows.ExactLocator>();
            for (var source : manifest.sources()) {
                locators.add(new StageImportRows.ExactLocator(source.sha256(), text(in)));
            }
            if (in.read() != -1) throw changed();
            return new StageImportRows.FrozenExactRows(generation, locators);
        } catch (IOException malformed) {
            throw new IllegalStateException("Invalid frozen Stage reference", malformed);
        }
    }

    private static String readHash(DataInputStream in) throws IOException {
        byte[] hash = new byte[32];
        in.readFully(hash);
        return HexFormat.of().formatHex(hash);
    }

    @Override
    public FrozenExactIntent freezeExactIntent(UUID id, String hash, FrozenExactIntent intent, UserIdentity actor,
            ExecutionAnchor anchor) {
        var row = owned(id, hash, actor, anchor);
        var previous = retained(row, anchor);
        if (previous.isPresent()) return previous.filter(intent::equals).orElseThrow(MetaStageReservation::changed);
        if (!keys.activeGeneration().equals(intent.rows().keyGeneration())) throw changed();
        validate(row, intent, joined(row, anchor));
        var body = ByteString.newOutput();
        var binding = intent.write();
        try (var out = new DataOutputStream(body)) {
            id(out, id);
            text(out, binding.childExecutionId());
            out.writeLong(binding.baseVersion());
            out.write(HexFormat.of().parseHex(binding.rowManifestSha256()));
            out.write(HexFormat.of().parseHex(binding.sqlSha256()));
            id(out, intent.rows().keyGeneration());
            out.writeShort(intent.rows().locators().size());
            for (var locator : intent.rows().locators()) text(out, locator.uri());
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        requests.publication(row, anchor, Phase.FREEZE, body.toByteString());
        return intent;
    }

    // Project only the originally verified locators. A new active key or later version is not the frozen file.
    private static FrozenStageFile file(StageImportManifest manifest, Replayed original, int ordinal) {
        var frozen = original.intent();
        var locator = frozen.rows().locators().get(ordinal);
        var copy = original.copies().get(ordinal);
        var receipt = copy.receipt();
        var source = manifest.sources().get(ordinal).sha256();
        if (!source.equals(receipt.sourceSha256()) || !source.equals(locator.sourceSha256())) throw changed();
        var reference = ExactManagedFileReference.parse(locator.uri(), receipt.mimeType(),
                receipt.object().size(), receipt.object().checksum());
        return new FrozenStageFile(manifest.importId(), manifest.sha256(), frozen.write().childExecutionId(),
                frozen.write().rowManifestSha256(), source, reference, copy.revision());
    }

    @Override
    public List<FrozenStageFile> requireFrozenExactRoster(UUID id, String hash, UserIdentity actor,
            ExecutionAnchor anchor) {
        var row = owned(id, hash, actor, anchor);
        requireReadable(row);
        return roster(row, anchor);
    }

    private static void requireReadable(MetaStageImportIntents.Request row) {
        if (row.job().cancelRequested() || row.job().terminal().isPresent() || row.stored().openTask() != null) {
            throw changed();
        }
    }

    private List<FrozenStageFile> roster(MetaStageImportIntents.Request row, ExecutionAnchor anchor) {
        var manifest = row.job().manifest().orElseThrow();
        var original = replay(row, anchor).orElseThrow(MetaStageReservation::changed);
        var roster = new ArrayList<FrozenStageFile>(manifest.sources().size());
        for (int i = 0; i < manifest.sources().size(); i++) roster.add(file(manifest, original, i));
        return List.copyOf(roster);
    }

    @Override
    public FrozenStageFile requireFrozenExactFile(UUID id, String hash, String source, UserIdentity actor,
            ExecutionAnchor anchor) {
        var row = owned(id, hash, actor, anchor);
        var manifest = row.job().manifest().orElseThrow();
        requireReadable(row);
        int ordinal = manifest.sources().indexOf(manifest.requireSource(source));
        return file(manifest, replay(row, anchor).orElseThrow(MetaStageReservation::changed), ordinal);
    }

    @Override
    public FrozenExactIntent requireFrozenExactIntent(UUID id, String hash, UserIdentity actor, ExecutionAnchor anchor) {
        return retained(owned(id, hash, actor, anchor), anchor).orElseThrow(MetaStageReservation::changed);
    }

    @Override
    public Optional<FrozenExactIntent> observeFrozenExactIntent(StageImportManifest manifest, UserIdentity actor,
            ExecutionAnchor anchor) {
        return retained(owned(manifest.importId(), manifest.sha256(), actor, anchor), anchor);
    }

    @Override
    public Optional<StageImportTerminal> observeFrozenWriteTerminal(StageImportManifest manifest, UserIdentity actor,
            ExecutionAnchor anchor) {
        return owned(manifest.importId(), manifest.sha256(), actor, anchor).job().terminal();
    }

    private MetaStageFrozenReadJournal journal(UUID id, String hash, UserIdentity actor, ExecutionAnchor owner) {
        return new MetaStageFrozenReadJournal(requests, owned(id, hash, actor, owner), owner);
    }

    @Override
    public void issueFrozenRead(UUID id, String hash, String rows, Original original, UserIdentity actor,
            ExecutionAnchor owner) {
        var current = journal(id, hash, actor, owner);
        var retained = retained(current.row(), owner).orElseThrow(MetaStageReservation::changed);
        if (!rows.equals(retained.write().rowManifestSha256())) throw changed();
        current.issue(rows, original);
    }

    @Override
    public FrozenReadObservation observeFrozenRead(UUID id, String hash, UserIdentity actor, ExecutionAnchor owner) {
        return journal(id, hash, actor, owner).observation();
    }

    @Override
    public List<FrozenStageFile> requireIssuedFrozenExactRoster(UUID id, String hash, FrozenReadIssue issue,
            UserIdentity actor, ExecutionAnchor owner) {
        var current = journal(id, hash, actor, owner);
        int phase = current.original(issue).phase();
        if (phase > MetaStageFrozenReadJournal.CLAIMED || !current.row().stored().publication().originalFrozenReadLive()) throw changed();
        return roster(current.row(), owner);
    }

    @Override
    public List<FrozenStageFile> claimIssuedFrozenExactRoster(UUID id, String hash, FrozenReadIssue issue,
            UserIdentity actor, ExecutionAnchor owner) {
        journal(id, hash, actor, owner).transition(issue, MetaStageFrozenReadJournal.CLAIMED, 0);
        var current = journal(id, hash, actor, owner);
        if (current.original(issue).phase() != MetaStageFrozenReadJournal.CLAIMED
                || !current.row().stored().publication().originalFrozenReadLive()) throw changed();
        return roster(current.row(), owner);
    }

    @Override
    public void requireLiveFrozenRead(UUID id, String hash, FrozenReadIssue issue, UserIdentity actor,
            ExecutionAnchor owner) {
        var current = journal(id, hash, actor, owner);
        if (current.original(issue).phase() != MetaStageFrozenReadJournal.CLAIMED
                || !current.row().stored().publication().originalFrozenReadLive()) throw changed();
    }

    @Override
    public void recordFrozenReadback(UUID id, String hash, FrozenReadIssue issue, long bytes,
            UserIdentity actor, ExecutionAnchor owner) {
        journal(id, hash, actor, owner).transition(issue, MetaStageFrozenReadJournal.JOINED, bytes);
    }

    @Override
    public void recordFrozenReadStoppedBeforeStorage(UUID id, String hash, FrozenReadIssue issue,
            UserIdentity actor, ExecutionAnchor owner) {
        journal(id, hash, actor, owner).transition(issue, MetaStageFrozenReadJournal.STOPPED_BEFORE, 0);
    }

    @Override
    public void recordFrozenReadStoppedAfterStorageJoined(UUID id, String hash, FrozenReadIssue issue,
            UserIdentity actor, ExecutionAnchor owner) {
        journal(id, hash, actor, owner).transition(issue, MetaStageFrozenReadJournal.STOPPED_AFTER, 0);
    }

    private FrozenExactIntent nativeInput(MetaStageImportIntents.Request row, ExecutionAnchor owner, boolean started) {
        var child = row.stored().publication().child();
        if (row.job().cancelRequested() || row.job().terminal().isPresent() || row.stored().openTask() != null
                || child == null || !child.hasStarted() || child.getStarted() != started || child.getPublished()
                || !child.hasInspectedTableVersion() || child.getInspectedTableVersion() != child.getBaseVersion()
                || !child.hasWriteState() || child.getWriteState() > (started ? 1 : 0)) throw changed();
        if (started && MetaStageNativePlacement.selected(child).isEmpty()) throw changed();
        return retained(row, owner).orElseThrow(MetaStageReservation::changed);
    }

    @Override
    public FrozenExactIntent requireCurrentFrozenWrite(UUID id, String hash, UserIdentity actor, ExecutionAnchor owner) {
        return nativeInput(owned(id, hash, actor, owner), owner, false);
    }

    @Override
    public FrozenExactIntent requireStartedFrozenWrite(UUID id, String hash, UserIdentity actor, ExecutionAnchor owner) {
        return nativeInput(owned(id, hash, actor, owner), owner, true);
    }

    @Override
    public Optional<FrozenNativeClaim> observeFrozenNativeClaim(UUID id, String hash, UserIdentity actor,
            ExecutionAnchor owner) {
        return MetaStageNativePlacement.selected(owned(id, hash, actor, owner).stored().publication().child());
    }

    @Override
    public FrozenExactIntent requireAuthorizedFrozenWrite(UUID id, String hash, UserIdentity actor, ExecutionAnchor owner) {
        var row = owned(id, hash, actor, owner);
        var input = nativeInput(row, owner, true);
        if (!row.stored().publication().child().getNativeDispatchAuthorized()) throw changed();
        return input;
    }

    @Override
    public boolean authorizeFrozenNativeDispatch(UUID id, String hash, FrozenNativeClaim claim,
            UserIdentity actor, ExecutionAnchor owner) {
        var row = owned(id, hash, actor, owner);
        nativeInput(row, owner, true);
        var child = row.stored().publication().child();
        if (MetaStageNativePlacement.selected(child).filter(claim::equals).isEmpty()) throw changed();
        if (child.getNativeDispatchAuthorized()) return false;
        var digest = org.pangrova.common.crypto.Sha256Digests.sha256()
                .digest(MetaStageNativePlacement.encode(claim).toByteArray());
        requests.publication(row, owner, Phase.AUTHORIZE_NATIVE, ByteString.copyFrom(digest));
        requireAuthorizedFrozenWrite(id, hash, actor, owner);
        return true;
    }

    @Override
    public FrozenNativeClaim claimFrozenNativeWrite(UUID id, String hash, FrozenNativeClaim claim,
            UserIdentity actor, ExecutionAnchor owner) {
        var row = owned(id, hash, actor, owner);
        var previous = MetaStageNativePlacement.selected(row.stored().publication().child());
        var alreadyStarted = row.job().childSubmissionStarted();
        var intent = nativeInput(row, owner, alreadyStarted);
        var read = new MetaStageFrozenReadJournal(requests, row, owner).observation();
        if (!(read instanceof FrozenReadObservation.Joined joined) || !joined.issued().equals(claim.readIssuanceId())
                || !joined.rowManifestSha256().equals(claim.rowManifestSha256())
                || !intent.write().childExecutionId().equals(claim.childExecutionId())) throw changed();
        if (previous.isPresent() && !previous.orElseThrow().equals(claim)) throw changed();
        if (alreadyStarted) return previous.orElseThrow(MetaStageReservation::changed);
        requests.publication(row, owner, Phase.NATIVE_CLAIM, MetaStageNativePlacement.encode(claim));
        return observeFrozenNativeClaim(id, hash, actor, owner).filter(claim::equals)
                .orElseThrow(MetaStageReservation::changed);
    }

    @Override
    public Optional<SnapshotPublication> observeCommittedFrozenWrite(UUID id, String hash, UserIdentity actor,
            ExecutionAnchor owner) {
        var row = owned(id, hash, actor, owner);
        var child = row.stored().publication().child();
        if (child == null) return Optional.empty();
        if (!child.hasWriteState()) throw changed();
        // Missing, pending and aborted are observed states; an unavailable Meta read has already thrown.
        var receipt = MetaStageChildCommits.receipt(row);
        if (receipt.isPresent() && (!child.getStarted() || MetaStageNativePlacement.selected(child).isEmpty())) {
            throw changed();
        }
        return receipt;
    }

    @Override
    public State publishFrozenWrite(UUID id, String hash, SnapshotPublication publication, UserIdentity actor,
            ExecutionAnchor owner) {
        var row = owned(id, hash, actor, owner);
        var child = row.stored().publication().child();
        if (child == null || !child.getStarted() || MetaStageNativePlacement.selected(child).isEmpty()
                || MetaStageChildCommits.receipt(row).filter(publication::equals).isEmpty()) throw changed();
        if (!child.getPublished()) requests.publication(row, owner, Phase.PUBLISH,
                child.getCommitFingerprint().concat(child.getSnapshotManifestSha256()));
        var result = read(id, hash, actor, owner);
        if (result.published().filter(publication::equals).isEmpty()) throw changed();
        return result;
    }

    @Override
    public boolean frozenReadMayRelease(UUID id, String hash, UserIdentity actor, ExecutionAnchor anchor) {
        var row = owned(id, hash, actor, anchor);
        if (row.stored().openTask() != null || row.job().childSubmissionStarted() || retained(row, anchor).isEmpty()
                || MetaStageNativePlacement.selected(row.stored().publication().child()).isPresent()) {
            return false;
        }
        return !(new MetaStageFrozenReadJournal(requests, row, anchor).observation()
                instanceof FrozenReadObservation.Pending);
    }

    @Override
    public State read(UUID id, String hash, UserIdentity actor, ExecutionAnchor anchor) {
        var row = owned(id, hash, actor, anchor);
        var child = row.stored().publication().child();
        var manifest = row.job().manifest().orElseThrow();
        var copies = new ArrayList<StageImportManifest.CopyReceipt>();
        for (int ordinal = 0; ordinal < manifest.sources().size(); ordinal++) {
            var bytes = requests.exact(row, anchor, ordinal, null);
            MetaStageReservation.read(bytes, manifest, ordinal, location)
                    .ifPresent(slot -> copies.add(slot.original().content()));
        }
        return MetaStageResults.confirmed(new State(manifest, copies, List.of(), Set.of(),
                MetaStageChildCommits.binding(row), child != null && child.getPublished()
                        ? Optional.of(MetaStageChildCommits.receipt(row).orElseThrow(MetaStageReservation::changed))
                        : Optional.empty(), row.stored().publication().stopped()), row.stored());
    }

    @Override
    public State seal(StageImportManifest manifest, UserIdentity actor, ExecutionAnchor anchor) {
        var state = read(manifest.importId(), manifest.sha256(), actor, anchor);
        if (!manifest.equals(state.manifest())) throw changed();
        return state;
    }

    @Override
    public State abort(UUID id, String hash, UserIdentity actor, ExecutionAnchor anchor) {
        var row = owned(id, hash, actor, anchor);
        if (!row.stored().publication().stopped()) {
            if (new MetaStageFrozenReadJournal(requests, row, anchor).observation()
                    instanceof FrozenReadObservation.Pending) {
                throw new IllegalStateException("Original frozen FILE read drain is not proved");
            }
            requests.publication(row, anchor, Phase.STOP, ByteString.EMPTY);
        }
        var current = read(id, hash, actor, anchor);
        if (!current.aborted()) throw changed();
        return current;
    }

    @Override
    public Optional<SourcePage> sources(Job sealed, int offset, int limit) {
        var s = sealed.submission();
        return requests.current(s.importId(), s.tenantId(), s.principal())
                .map(row -> MetaStagePublication.page(row, offset, limit));
    }

    @Override
    public Job finish(Job sealed, StageImportTerminal terminal, ExecutionAnchor anchor) {
        var current = requests.owned(sealed.submission().importId(), anchor).job();
        if (current.terminal().orElseThrow() != terminal) throw changed();
        return current;
    }

    // Exact multipart transfers and native child dispatch use their dedicated qualified contracts.
    @Override public boolean allowChildSubmission(Job sealed, ExecutionAnchor anchor) { throw changed(); }
    @Override public State bindWrite(UUID id, String hash, StageWriteIntent binding, UserIdentity actor,
            ExecutionAnchor anchor) { throw changed(); }
    @Override public State publish(UUID id, String hash, SnapshotPublication root, UserIdentity actor,
            ExecutionAnchor anchor) { throw changed(); }
    @Override public void openMultipart(Request request, ManagedBlobStorage.MultipartHandle handle,
            UserIdentity actor, ExecutionAnchor anchor) { throw changed(); }
    @Override public void resolveMultipart(Request request, ManagedBlobStorage.MultipartResolution result,
            UserIdentity actor, ExecutionAnchor anchor) { throw changed(); }
    @Override public List<PendingMultipart> pendingMultipart(UUID id, String hash, UserIdentity actor,
            ExecutionAnchor anchor) { throw changed(); }
}
