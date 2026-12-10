package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.RewriteFiles;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

/** Official private SDK REPLACE from the original fully drained Worker settlement; never mutates the catalog. */
@Internal
public final class IcebergRetainedCompactionCandidate {
    private static final String SETTLEMENT = "pangrova.compaction.physical-settlement-sha256";
    private static final int MAX_RESULT_BYTES = 64 * 1024;

    private IcebergRetainedCompactionCandidate() {}

    /** The original host supplies its actual fenced owner and exact original physically verified inventory. */
    public static IcebergCompactionAdmission.FinalCandidate prepare(
            IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements, ObjectStoreAccessorProvider owner,
            Path spool, IcebergReservedFileIO.Limits limits) throws IOException {
        return stage(source, settlements, owner, spool, limits, null);
    }

    /** Read-only verifier installed by the original host; never creates an SDK candidate or new physical slot. */
    public static IcebergCompactionAdmission.FinalCandidate verify(
            IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements, IcebergCatalogPublication.Request candidate,
            ObjectStoreAccessorProvider owner, Path spool, IcebergReservedFileIO.Limits limits) throws IOException {
        return stage(source, settlements, owner, spool, limits, Objects.requireNonNull(candidate));
    }

    private static IcebergCompactionAdmission.FinalCandidate stage(
            IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements, ObjectStoreAccessorProvider owner,
            Path spool, IcebergReservedFileIO.Limits limits, IcebergCatalogPublication.Request expected)
            throws IOException {
        Objects.requireNonNull(owner);
        var plan = source.metadata().plan();
        var active = source.settled().requireActive();
        org.pangrova.filesystem.api.object.ObjectLocation location;
        try {
            active.run();
            location = IcebergReservedWritePlan.location(source.settled().declaration(), plan.scope().tableRoot());
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
        try (var io = IcebergReservedFileIO.open(source.metadata(), location, owner, spool, limits,
                source.admitted())) {
            return prepare(source, settlements, io, expected);
        }
    }

    private static IcebergCompactionAdmission.FinalCandidate prepare(
            IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements,
            IcebergReservedFileIO io, IcebergCatalogPublication.Request expected) throws IOException {
        var settled = source.settled();
        var original = settled.input().original().admission().materialize(source.parent());
        var plan = original.plan();
        var active = settled.requireActive();
        var expectedLive = new HashMap<String, String>();
        var expectedRemoval = new HashMap<String, String>();
        var schema = IcebergPublicationMetadata.read(io, original.parent().metadataUri());
        var base = IcebergCompactionParent.verifyStage(original, io, file -> {
            add(expectedLive, file, schema);
            // SDK scan tasks intentionally omit optional column statistics. Only deleted entries use the core
            // descriptor; inherited and newly produced live files retain their full official descriptors.
            if (file instanceof DataFile data) add(expectedRemoval, data.copyWithoutStats(), schema);
        });
        String candidateUri = IcebergWriteCandidate.candidateUri(plan, base);
        var parent = new BaseTable(new StaticTableOperations(base, io), plan.qualifiedTable());
        var maintenance = IcebergCompactionMaintenance.configuredRetainedPlanning(parent);
        RewriteFiles rewrite = null;
        var request = new IcebergCatalogPublication.Request(original.parent().metadataUri(), candidateUri);
        if (expected != null && (!expected.equals(request) || !io.hasVerified(candidateUri))) {
            throw new IllegalStateException("Iceberg verification requires its exact independently verified candidate");
        }
        if (expected == null && !io.hasVerified(candidateUri)) {
            recoverFinalMetadata(source, io, candidateUri);
        }
        if (!io.hasVerified(candidateUri)) {
            var next = new BaseTable(new IcebergWriteCandidate.CandidateOperations(io, base, candidateUri),
                    plan.qualifiedTable());
            rewrite = next.newRewrite().validateFromSnapshot(base.currentSnapshot().snapshotId())
                    .dataSequenceNumber(base.currentSnapshot().sequenceNumber());
        }
        var inventory = new RewriteInventory(source, maintenance, io, rewrite, base);
        settlements.visit(inventory::accept);
        inventory.finish();
        active.run();
        if (rewrite != null) {
            rewrite.set(IcebergCompactionExecutor.COMPACTION_RUN, original.run().runId().toString());
            rewrite.set(SETTLEMENT, settled.settlementSha256());
            rewrite.commit();
        }
        var next = IcebergPublicationMetadata.read(io, candidateUri);
        IcebergCompactionCandidate.requireCandidate(original.run(), base, next);
        if (!Sha256Digests.equalSha256(settled.settlementSha256(), next.currentSnapshot().summary().get(SETTLEMENT))) {
            throw new IllegalStateException("Iceberg candidate differs from its original physical settlement");
        }
        requireRewrittenFiles(next, io, inventory);
        var selected = new TreeMap<String, CatalogObjectMembership.Required>(Utf8Order::compareUnsigned);
        inventory.input.forEach((uri, descriptor) -> {
            if (!descriptor.equals(expectedRemoval.remove(uri)) || expectedLive.remove(uri) == null) {
                throw new IllegalStateException("Iceberg original REPLACE input differs from its accepted parent");
            }
        });
        inventory.output.forEach((uri, descriptor) -> {
            if (expectedLive.putIfAbsent(uri, descriptor) != null) {
                throw new IllegalStateException("Iceberg REPLACE repeated an inherited member");
            }
        });
        IcebergPublicationProof.verifyClosure(next, io, row -> IcebergPublicationProof.add(selected, row), file -> {
            if (!IcebergWriteFiles.descriptor(file, next.spec(file.specId())).equals(expectedLive.remove(
                    file.location()))) {
                throw new IllegalStateException("Iceberg private REPLACE changed an inherited or verified file");
            }
        });
        if (!expectedLive.isEmpty()) {
            throw new IllegalStateException("Iceberg private REPLACE omitted original expected files");
        }
        var evidence = IcebergPublicationProof.evidence(plan, next, selected, io.freeze());
        var terminal = IcebergCompactionTerminalEvidence.fromCandidate(original, evidence,
                IcebergReadBinder.currentVersion(next).token());
        active.run();
        return new IcebergCompactionAdmission.FinalCandidate(request, evidence, terminal,
                settled.settlementSha256());
    }

    /** The SDK writes its final metadata after all manifests. Only that original durable ACK can resume. */
    private static void recoverFinalMetadata(IcebergCompactionAdmission.FinalMetadataSource source,
            IcebergReservedFileIO io, String candidateUri) throws IOException {
        var authority = source.metadata();
        var originalPlan = authority.plan();
        UUID after = null;
        int seen = 0;
        CatalogWriteObjectReservation candidate = null;
        while (true) {
            source.settled().requireActive().run();
            var page = authority.recoverPage(after, 256);
            if (page.isEmpty()) break;
            seen = Math.addExact(seen, page.size());
            if (seen > IcebergCatalogPublication.MAX_MEMBERS || page.size() > 256) {
                throw new IllegalStateException("Iceberg final metadata recovery exceeds its inventory bound");
            }
            for (var record : page) {
                if (record.state() == CatalogWriteObjectState.VERIFIED) continue;
                if (record.state() != CatalogWriteObjectState.ACKNOWLEDGED || candidate != null
                        || !candidateUri.equals(record.slot().uri())
                        || !originalPlan.equals(record.slot().plan())) {
                    throw new IllegalStateException("Iceberg original final metadata has an unresolved physical slot");
                }
                candidate = record.slot();
            }
            after = page.get(page.size() - 1).slot().id();
        }
        if (candidate != null) {
            source.settled().requireActive().run();
            io.recoverFinalMetadata(candidate);
        }
    }

    private static void requireRewrittenFiles(TableMetadata metadata, IcebergReservedFileIO io,
            RewriteInventory original) {
        var added = new HashMap<String, String>();
        var removed = new HashMap<String, String>();
        for (DataFile file : metadata.currentSnapshot().addedDataFiles(io)) add(added, file, metadata);
        for (DataFile file : metadata.currentSnapshot().removedDataFiles(io)) {
            add(removed, file.copyWithoutStats(), metadata);
        }
        if (!added.equals(original.output) || !removed.equals(original.input)) {
            throw new IllegalStateException("Iceberg private REPLACE changed files outside the original groups");
        }
    }

    private static void add(Map<String, String> files, ContentFile<?> file, TableMetadata metadata) {
        if (files.size() >= IcebergCatalogPublication.MAX_MEMBERS
                || files.putIfAbsent(file.location(),
                        IcebergWriteFiles.descriptor(file, metadata.spec(file.specId()))) != null) {
            throw new IllegalStateException("Iceberg original rewrite inventory repeats or exceeds its bound");
        }
    }

    /** One bounded final SDK rewrite; the result descriptor is read, never selected as a table data object. */
    private static final class RewriteInventory {
        private final IcebergCompactionAdmission.FinalMetadataSource source;
        private final IcebergCompactionMaintenance maintenance;
        private final IcebergReservedFileIO io;
        private final RewriteFiles rewrite;
        private final TableMetadata metadata;
        private final Map<String, String> input = new HashMap<>();
        private final Map<String, String> output = new HashMap<>();
        private Optional<CompactionPlanPage.Cursor> next;

        RewriteInventory(IcebergCompactionAdmission.FinalMetadataSource source,
                IcebergCompactionMaintenance maintenance, IcebergReservedFileIO io, RewriteFiles rewrite,
                TableMetadata metadata) {
            this.source = source;
            this.maintenance = maintenance;
            this.io = io;
            this.rewrite = rewrite;
            this.metadata = metadata;
            this.next = Optional.of(CompactionPlanPage.Cursor.start(source.settled().input().plan()));
        }

        void accept(CompactionMaintenance.Settlement settlement) {
            var page = settlement.page();
            var active = source.settled().requireActive();
            active.run();
            if (next.isEmpty() || !next.orElseThrow().equals(page.cursor())
                    || page.groups().size() != settlement.receipts().size()) {
                throw new IllegalStateException("Iceberg private REPLACE differs from its original page chain");
            }
            for (int i = 0; i < page.groups().size(); i++) {
                var receipt = settlement.receipts().get(i);
                var attempt = new CompactionStage.Attempt(page.cursor().plan(), page.groups().get(i),
                        receipt.identity().attemptId());
                var result = source.settled().groups().require(page.cursor().ordinal(), receipt);
                var group = maintenance.retainedRewriteGroup(attempt, source.metadata().plan().scope(),
                        result, readDescriptor(result.result()), active);
                for (var file : group.input()) {
                    add(input, file.copyWithoutStats(), metadata);
                    if (rewrite != null) rewrite.deleteFile(file);
                }
                for (var file : group.output()) {
                    add(output, file, metadata);
                    if (rewrite != null) rewrite.addFile(file);
                }
            }
            next = page.next();
        }

        private byte[] readDescriptor(CatalogObjectMembership.ExactReceipt result) {
            long bytes = result.revision().sizeBytes();
            if (bytes <= 0 || bytes > MAX_RESULT_BYTES) {
                throw new IllegalStateException("Iceberg settled SDK descriptor exceeds its original finite bound");
            }
            try (var stream = io.newInputFile(result.uri(), bytes).newStream()) {
                byte[] exact = stream.readNBytes(Math.toIntExact(bytes));
                if (exact.length != bytes || stream.read() != -1) {
                    throw new IllegalStateException("Iceberg exact result descriptor length differs");
                }
                return exact;
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot reopen original Iceberg SDK result", failure);
            }
        }

        void finish() {
            if (next.isPresent() || input.isEmpty() || output.isEmpty()
                    || !java.util.Collections.disjoint(input.keySet(), output.keySet())) {
                throw new IllegalStateException("Incomplete original Iceberg private rewrite inventory");
            }
        }
    }
}
