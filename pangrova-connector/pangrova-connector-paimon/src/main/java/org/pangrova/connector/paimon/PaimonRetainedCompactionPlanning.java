package org.pangrova.connector.paimon;

import org.apache.paimon.fs.Path;
import org.apache.paimon.table.FileStoreTableFactory;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Supplier;

/**
 * Reopens the durable original maintenance owner through the official SDK on the same
 * retained filesystem route. This is a planning session, not a physical reservation,
 * dispatch grant, Worker drain, or publication. The caller must retain the host's
 * maintenance lease until all subsequent durable ownership steps complete.
 */
final class PaimonRetainedCompactionPlanning implements AutoCloseable {
    private final PaimonCompactionAuthority authority;
    private final PaimonCompactionAuthority.Recorded recorded;
    private final PaimonCatalogAppendSession.AcceptedInput input;
    private final PaimonCompactionMaintenance maintenance;
    private boolean closed;

    private PaimonRetainedCompactionPlanning(PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, PaimonCatalogAppendSession.AcceptedInput input,
            PaimonCompactionMaintenance maintenance) {
        this.authority = authority;
        this.recorded = recorded;
        this.input = input;
        this.maintenance = maintenance;
    }

    static PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, PaimonCompactionGroupBudget groupBudget,
            PaimonManifestClosure.Budget schemaBudget, Runnable checkpoint) throws IOException {
        checkpoint.run();
        requireRecorded(authority, recorded);
        var admission = recorded.admission();
        var publication = admission.publication();
        var input = PaimonCatalogAppendSession.openAccepted(admission.source(),
                originalMembers(authority, recorded), location, stores, checkpoint);
        try {
            var snapshot = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), publication.root().schemaFingerprint(),
                    snapshot, input.io(), schemaBudget);
            var table = FileStoreTableFactory.create(input.io(), new Path(input.head().tableRoot()),
                    bound.schema(), PaimonCatalogAppendSession.environment(input.loader(), null));
            requireRecorded(authority, recorded);
            checkpoint.run();
            return new PaimonRetainedCompactionPlanning(authority, recorded, input,
                    new PaimonCompactionMaintenance(table, groupBudget, admission));
        } catch (IOException | RuntimeException | Error failure) {
            try {
                input.close();
            } catch (IOException | RuntimeException | Error close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    synchronized CompactionPlan plan(CompactionPlan.Budget budget, Runnable checkpoint) {
        requireActive(checkpoint);
        var admission = recorded.admission();
        var root = admission.publication().root();
        var identity = new TableIdentity("PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
        var result = maintenance.plan(admission.run(), identity, budget, checkpoint);
        requireActive(checkpoint);
        return result;
    }

    synchronized CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable checkpoint) {
        requireActive(checkpoint);
        var result = maintenance.nextPage(cursor, checkpoint);
        requireActive(checkpoint);
        return result;
    }

    synchronized List<CatalogObjectMembership.ExactReceipt> retainedInputs(CompactionPlanPage page,
            CompactionPlan.Group group, Runnable checkpoint) throws IOException {
        requireActive(checkpoint);
        var result = maintenance.retainedInputs(page, group, checkpoint);
        requireActive(checkpoint);
        return result;
    }

    private void requireActive(Runnable checkpoint) {
        if (closed) throw new IllegalStateException("Paimon retained planning session is closed");
        checkpoint.run();
        requireRecorded(authority, recorded);
    }

    private static void requireRecorded(PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded) {
        var original = recorded.admission();
        if (!recorded.equals(authority.reopenRecorded(original.key(), original.principal(), original.run()))) {
            throw new IllegalStateException("Paimon retained plan differs from its durable original owner");
        }
    }

    private static Iterator<CatalogObjectMembership.Receipt> originalMembers(PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded) {
        // Reads at most one durable page at a time. The shared SDK view enforces the
        // existing aggregate inventory budget and validates the complete membership digest.
        return new Iterator<>() {
            private final long count = recorded.admission().publication().memberCount();
            private long start;
            private Iterator<CatalogObjectMembership.Receipt> page = List.<CatalogObjectMembership.Receipt>of().iterator();

            @Override
            public boolean hasNext() {
                if (page.hasNext()) return true;
                if (start == count) return false;
                int limit = (int) Math.min(count - start, PaimonCompactionAuthority.MAX_ORIGINAL_MEMBERS_PER_PAGE);
                var rows = authority.originalMembers(recorded, start, limit);
                if (rows.size() != limit) {
                    throw new IllegalStateException("Paimon original maintenance membership page is incomplete");
                }
                start += rows.size();
                page = rows.iterator();
                return true;
            }

            @Override
            public CatalogObjectMembership.Receipt next() {
                if (!hasNext()) throw new NoSuchElementException();
                return page.next();
            }
        };
    }

    @Override
    public synchronized void close() throws IOException {
        closed = true;
        input.close();
    }
}
