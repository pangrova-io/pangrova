package org.pangrova.connector.iceberg;

import org.apache.iceberg.PartitionSpec;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionResult;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;

/** Completed SDK-local drafts for one original Worker stage, before original V306 physical submission. */
final class IcebergCompactionDrafts implements AutoCloseable {
    private record Draft(Path path, MaintenanceStageObjectAuthority.Output output, Runnable release) {}

    private final CompactionStageRequest original;
    private final CatalogObjectMembership.Scope scope;
    private final ObjectLocation location;
    private final IcebergExactObjectScope objects;
    private final ObjectStoreAccessor accessor;
    private final MaintenanceStageObjectAuthority.Session session;
    private final TreeMap<String, Draft> drafts = new TreeMap<>(Utf8Order::compareUnsigned);
    private final String resultUri;
    private final String dataPrefix;
    private long bytes;
    private boolean sealed;
    private boolean transferring;
    private List<CatalogObjectMembership.Receipt> verifiedMembers;

    IcebergCompactionDrafts(CompactionStageRequest original, CatalogObjectMembership.Scope scope,
            ObjectLocation location, IcebergExactObjectScope objects, ObjectStoreAccessor accessor,
            MaintenanceStageObjectAuthority.Session session) {
        this.original = Objects.requireNonNull(original);
        this.scope = Objects.requireNonNull(scope);
        this.location = Objects.requireNonNull(location);
        this.objects = Objects.requireNonNull(objects);
        this.accessor = Objects.requireNonNull(accessor);
        this.session = Objects.requireNonNull(session);
        if (!"ICEBERG".equals(original.attempt().plan().table().format())
                || !scope.tableRoot().equals(original.attempt().plan().table().location())
                || !Sha256Digests.equalSha256(scope.namespaceId(), location.revisionScopeSha256())
                || accessor.storageType() != location.profile().type() || !accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Iceberg stage drafts require the original exact format scope");
        }
        this.resultUri = IcebergCompactionResult.resultUri(scope, original.attempt());
        this.dataPrefix = IcebergCompactionResult.dataPrefix(scope, original.attempt());
        objects.relative(resultUri);
    }

    String resultUri() { return resultUri; }

    /** Transfers local file and existing spool reservation until physical submission or joined close. */
    synchronized void retain(String uri, Path path, long size, String sha256, Runnable release) {
        var budget = original.attempt().plan().budget();
        if ((!uri.equals(resultUri) && !uri.startsWith(dataPrefix))
                || sealed || drafts.size() >= budget.maxOutputFilesPerGroup()
                || size > budget.maxOutputBytesPerGroup() - bytes || drafts.containsKey(uri)) {
            throw new IllegalStateException("Iceberg completed drafts exceed the original stage inventory");
        }
        drafts.put(uri, new Draft(path, new MaintenanceStageObjectAuthority.Output(uri, size, sha256), release));
        bytes += size;
    }

    /** The official SDK descriptor manifest must account for every actual completed data draft. */
    synchronized byte[] requireSdkReceipt(CompactionStage.Receipt sdk, PartitionSpec spec) {
        var expected = original.attempt().identity();
        byte[] result = sdk.receiptReference().getBytes(StandardCharsets.UTF_8);
        var budget = original.attempt().plan().budget();
        boolean deleteAware = org.pangrova.protocol.catalog.IcebergCompactionAdmission
                .isDeleteAwareReference(original.attempt().group());
        if (sealed || !expected.equals(sdk.identity()) || (!deleteAware && sdk.outputFiles() == 0)
                || sdk.outputFiles() != drafts.size() || sdk.outputBytes() != bytes
                || !Sha256Digests.equalSha256(sdk.outputInventorySha256(), Sha256Digests.sha256Hex(result))
                || drafts.size() >= budget.maxOutputFilesPerGroup()
                || result.length > budget.maxOutputBytesPerGroup() - bytes
                || drafts.containsKey(resultUri)) {
            throw new IllegalStateException(
                    "Iceberg SDK result requires its original complete bounded draft inventory");
        }
        IcebergCompactionResult.visitSdkInventory(original.attempt(), sdk.receiptReference(), spec,
                drafts.size(), uri -> {
                    var draft = drafts.get(uri);
                    return draft == null ? null : draft.output().bytes();
                }, ignored -> {}, () -> {});
        return result;
    }

    /** Entire result object plus data files are reserved together before any provider submission. */
    CompactionStage.Receipt transferAll(Runnable active) throws IOException {
        List<Draft> frozen;
        long frozenBytes;
        // Freeze the canonical order and accounting under the draft owner's monitor, not during physical I/O.
        synchronized (this) {
            boolean deleteAware = org.pangrova.protocol.catalog.IcebergCompactionAdmission
                    .isDeleteAwareReference(original.attempt().group());
            if (sealed || !drafts.containsKey(resultUri) || drafts.size() < (deleteAware ? 1 : 2)) {
                throw new IllegalStateException("Iceberg stage requires its complete unsubmitted output and result");
            }
            frozen = List.copyOf(drafts.values());
            frozenBytes = bytes;
            sealed = true;
            transferring = true;
        }
        try {
            return transferFrozen(frozen, frozenBytes, active);
        } finally {
            synchronized (this) {
                transferring = false;
            }
        }
    }

    private CompactionStage.Receipt transferFrozen(List<Draft> frozen, long frozenBytes, Runnable active)
            throws IOException {
        active.run();
        session.requireActive();
        var outputs = frozen.stream().map(Draft::output).toList();
        var slots = session.reserveAll(outputs);
        if (slots.size() != outputs.size()) {
            throw new IllegalStateException("Iceberg V306 stage slots differ from the original complete inventory");
        }
        for (int i = 0; i < slots.size(); i++) {
            var slot = slots.get(i).slot();
            var output = outputs.get(i);
            if (!slot.output().equals(output)
                    || !Sha256Digests.equalSha256(original.attemptSha256(), slot.originalAttemptSha256())
                    || !location.exactTarget(objects.relative(output.uri()), output.bytes()).equals(slot.target())) {
                throw new IllegalStateException("Iceberg V306 slot differs from its original Worker attempt or scope");
            }
        }
        // Validate the entire immutable original reservation before any physical submission.
        var verified = new ArrayList<CatalogObjectMembership.ExactReceipt>(slots.size());
        for (int i = 0; i < slots.size(); i++) {
            verified.add(submit(slots.get(i), frozen.get(i), active));
        }
        active.run();
        if (!verified.equals(session.verifiedOutputs())) {
            throw new IllegalStateException("Iceberg stage physical receipts differ from its complete verification");
        }
        var result = verified.stream().filter(receipt -> resultUri.equals(receipt.uri())).findFirst().orElseThrow();
        var members = verified.stream().map(receipt -> receipt.toMembershipReceipt(scope)).toList();
        String digest = CatalogObjectMembership.retained(scope, members.iterator()).digest(scope);
        var receipt = new CompactionStage.Receipt(original.attempt().identity(), digest,
                MaintenanceStageObjectAuthority.resultReference(result), verified.size(), frozenBytes);
        synchronized (this) {
            verifiedMembers = List.copyOf(members);
        }
        return receipt;
    }

    private CatalogObjectMembership.ExactReceipt submit(MaintenanceStageObjectAuthority.Recorded recorded,
            Draft draft, Runnable active) throws IOException {
        var slot = recorded.slot();
        var output = draft.output();
        var reservation = new StageObjectReservation(session, recorded, active);
        String relative = objects.relative(output.uri());
        ReservedObjectTransfer.Verified verified;
        if (recorded.state() == CatalogWriteObjectState.RESERVED) {
            try (var input = FileChannel.open(draft.path(), StandardOpenOption.READ)) {
                verified = ReservedObjectTransfer.submitPrepared(accessor, location, relative, reservation, input,
                        "application/octet-stream");
            }
        } else if (recorded.state() == CatalogWriteObjectState.ACKNOWLEDGED
                || recorded.state() == CatalogWriteObjectState.VERIFIED) {
            verified = ReservedObjectTransfer.recoverAcknowledged(accessor, location, relative, reservation);
        } else {
            throw new IllegalStateException("Iceberg original physical submission has no confirmed acknowledgment");
        }
        slot.requireRevision(verified.revision());
        return new CatalogObjectMembership.ExactReceipt(output.uri(), verified.revision(), verified.sha256());
    }

    /** Shared filesystem transfer consumes the existing original V306 slot, never a second journal. */
    private record StageObjectReservation(MaintenanceStageObjectAuthority.Session session,
            MaintenanceStageObjectAuthority.Recorded recorded, Runnable active)
            implements ReservedObjectTransfer.OriginalReservation {
        @Override public ReservedObjectTransfer.Intent intent() {
            var slot = recorded.slot();
            return new ReservedObjectTransfer.Intent(slot.target(), slot.output().sha256());
        }
        @Override public void requireCurrent() {
            active.run();
            session.requireActive();
        }
        @Override public void start() { session.start(recorded.slot()); }
        @Override public void acknowledge(ExactObjectRevision original) {
            recorded.slot().requireRevision(original);
            session.acknowledge(recorded.slot(), original);
        }
        @Override public ExactObjectRevision acknowledged() {
            var revision = session.acknowledged(recorded.slot());
            if (recorded.revision().isPresent() && !recorded.revision().orElseThrow().equals(revision)) {
                throw new IllegalStateException("Iceberg original V306 acknowledgment differs on reopen");
            }
            return revision;
        }
        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision original, String digest) {
            var receipt = session.confirm(recorded.slot(), original, digest);
            if (!recorded.slot().output().uri().equals(receipt.uri())) {
                throw new IllegalStateException("Iceberg V306 receipt changed the original URI");
            }
            return new ReservedObjectTransfer.Verified(receipt.revision(), receipt.sha256());
        }
    }

    synchronized boolean completed() { return verifiedMembers != null; }

    synchronized List<CatalogObjectMembership.Receipt> verifiedMembers() {
        if (verifiedMembers == null) throw new IllegalStateException("Iceberg stage is not physically complete");
        return verifiedMembers;
    }

    /** Retires only invocation-local spool files after actual stage work; never deletes provider objects. */
    @Override public synchronized void close() throws IOException {
        if (transferring) throw new IOException("Iceberg stage physical transfer has not joined");
        sealed = true;
        IOException failure = null;
        for (var it = drafts.entrySet().iterator(); it.hasNext();) {
            var draft = it.next().getValue();
            try {
                Files.deleteIfExists(draft.path());
                draft.release().run();
                it.remove();
            } catch (IOException cleanup) {
                if (failure == null) failure = cleanup;
                else failure.addSuppressed(cleanup);
            } catch (UncheckedIOException cleanup) {
                if (failure == null) failure = cleanup.getCause();
                else failure.addSuppressed(cleanup);
            }
        }
        if (failure != null) throw failure;
    }
}
