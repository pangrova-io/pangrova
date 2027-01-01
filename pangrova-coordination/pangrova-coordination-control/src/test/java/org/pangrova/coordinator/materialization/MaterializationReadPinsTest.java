package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.coordinator.dynamictable.DurableDynamicTableResolver;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Authority;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Capture;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Ordinary;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Pending;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Pin;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Query;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Released;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Result;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.planner.exception.DynamicTableNotReadyException;
import org.pangrova.planner.metadata.catalog.PlanningCatalog;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests the coordinator's proof checks. Meta transaction and worker authorization require separate process evidence. */
class MaterializationReadPinsTest {
    private static final Instant NOW = Instant.ofEpochSecond(50);
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    private static final String CONTENT = "ab".repeat(32);
    private static final String URI = "s3://fixture/warehouse/candidate/metadata/v1.json";
    private static final ExactObjectRevision METADATA = new ExactObjectRevision(StorageType.S3, "89".repeat(32),
            "warehouse/candidate/metadata/v1.json", "version-1", 10);
    private static final QualifiedTableName LOGICAL = new QualifiedTableName("lake", "sales", "rollup");
    private static final QualifiedTableName PHYSICAL = new QualifiedTableName(
            "lake", "__pangrova_materializations", "__pangrova_mat_" + "11".repeat(16));
    private static final Query OWNER = owner("tenant");
    private static final Pin PIN = pin(OWNER, LOGICAL, NOW.plusSeconds(10));

    @Test
    void resolutionAndTaskBindingReuseOnlyTheSameConfirmedGenerationUntilTerminalDrain() {
        var fixture = new Owner();
        var authority = new Meta(ignored -> PIN);
        var reads = new MaterializationReadPins(fixture, OWNER, authority, CLOCK);
        var resolver = new DurableDynamicTableResolver(reads, "lake", "sales");

        assertEquals(PHYSICAL, resolver.resolve(List.of("rollup")).orElseThrow().physical());
        assertEquals(PHYSICAL, resolver.resolve(List.of("sales", "rollup")).orElseThrow().physical());
        assertEquals(1, authority.acquired);
        assertEquals(PIN, reads.pinForTask(evidence(22, CONTENT)));
        assertTrue(authority.checked >= 4);
        assertEquals(0, fixture.operations);
        assertThrows(AccessDeniedException.class, reads::releaseAfterTerminal);
        assertEquals(0, authority.released);

        fixture.closed = true;
        fixture.operations = 1;
        assertThrows(IllegalStateException.class, reads::releaseAfterTerminal);
        fixture.operations = 0;
        var receipt = reads.releaseAfterTerminal();
        assertEquals(OWNER, receipt.owner());
        assertEquals(receipt, reads.releaseAfterTerminal());
        assertEquals(1, authority.released);
        assertThrows(AccessDeniedException.class, () -> resolver.resolve(List.of("rollup")));
    }

    @Test
    void releasedPinCannotBeRenewedReboundOrReopenedByLateRequests() {
        var fixture = new Owner();
        var authority = new Meta(ignored -> PIN);
        var reads = new MaterializationReadPins(fixture, OWNER, authority, CLOCK);
        assertEquals(PHYSICAL, reads.resolve(LOGICAL).orElseThrow());
        assertTrue(reads.ownsPhysical(PHYSICAL));
        fixture.closed = true;
        fixture.operations = 0;
        var receipt = reads.releaseAfterTerminal();
        assertEquals(OWNER, receipt.owner());
        int checked = authority.checked;
        int acquired = authority.acquired;
        int released = authority.released;

        // A released pin is not renewed or recreated by any late read, task binding, release or reopen.
        assertThrows(AccessDeniedException.class, () -> reads.resolve(LOGICAL));
        assertThrows(AccessDeniedException.class, () -> reads.resolve(PHYSICAL));
        assertThrows(AccessDeniedException.class, () -> reads.selectPhysical(PHYSICAL, OptionalLong.empty()));
        assertThrows(AccessDeniedException.class, () -> reads.pinForTask(evidence(22, CONTENT)));
        assertThrows(AccessDeniedException.class, () -> reads.pinForTask(evidence(23, CONTENT)));
        assertThrows(AccessDeniedException.class, () -> reads.ownsPhysical(PHYSICAL));
        assertThrows(AccessDeniedException.class, () -> reads.physicalNames("lake", "__pangrova_materializations"));
        assertEquals(checked, authority.checked);
        assertEquals(acquired, authority.acquired);
        assertEquals(released, authority.released);
        assertEquals(receipt, reads.releaseAfterTerminal());
        assertEquals(released, authority.released);
        assertThrows(AccessDeniedException.class, () -> new MaterializationReadPins(fixture, OWNER, authority, CLOCK));
        assertEquals(checked, authority.checked);
        assertEquals(acquired, authority.acquired);
        assertEquals(released, authority.released);
    }

    @Test
    void staleOrChangedNativeReadCannotAuthorizeAnotherSnapshotOrMetadataVersion() {
        for (var evidence : List.of(evidence(23, CONTENT), evidence(22, "ad".repeat(32)))) {
            var fixture = new Owner();
            var authority = new Meta(ignored -> PIN);
            var reads = new MaterializationReadPins(fixture, OWNER, authority, CLOCK);
            assertEquals(PHYSICAL, reads.resolve(LOGICAL).orElseThrow());
            assertThrows(AccessDeniedException.class,
                    () -> reads.selectPhysical(PHYSICAL, OptionalLong.of(23)));
            assertThrows(MaterializationException.class, () -> reads.pinForTask(evidence));
            assertThrows(AccessDeniedException.class, () -> reads.resolve(LOGICAL));
            assertEquals(1, authority.acquired);
        }
    }

    @Test
    void authorityFailureIsNotAbsenceAndUnconfirmedPinIsSettledByOriginalOwner() {
        var fixture = new Owner();
        var authority = new Meta(ignored -> {
            throw new IllegalStateException("response lost");
        });
        var reads = new MaterializationReadPins(fixture, OWNER, authority, CLOCK);
        assertThrows(IllegalStateException.class, () -> reads.resolve(LOGICAL));
        assertThrows(AccessDeniedException.class, () -> reads.resolve(LOGICAL));
        assertEquals(1, authority.acquired);
        fixture.closed = true;
        authority.loseRelease = true;
        assertThrows(IllegalStateException.class, reads::releaseAfterTerminal);
        assertEquals(OWNER, reads.releaseAfterTerminal().owner());
        assertEquals(2, authority.released);
    }

    @Test
    void onlyExactOrdinaryResultMayFallThroughAndPendingGenerationNeverDoes() {
        for (var result : List.of(new Ordinary(owner("other"), LOGICAL), new Ordinary(OWNER, PHYSICAL),
                pin(OWNER, LOGICAL, NOW.minusSeconds(1)))) {
            var reads = new MaterializationReadPins(new Owner(), OWNER, new Meta(ignored -> result), CLOCK);
            assertThrows(AccessDeniedException.class, () -> reads.resolve(LOGICAL));
        }
        var ordinary = new MaterializationReadPins(new Owner(), OWNER,
                new Meta(ignored -> new Ordinary(OWNER, LOGICAL)), CLOCK);
        assertTrue(ordinary.resolve(LOGICAL).isEmpty());
        assertThrows(AccessDeniedException.class, () -> ordinary.selectPhysical(PHYSICAL, OptionalLong.empty()));
        var pending = new MaterializationReadPins(new Owner(), OWNER,
                new Meta(ignored -> new Pending(OWNER, LOGICAL)), CLOCK);
        assertThrows(DynamicTableNotReadyException.class, () -> pending.resolve(LOGICAL));
    }

    private static Query owner(String tenant) {
        return new Query(new ExecutionAnchor("query", "coord", "inc", 2, NOW.minusSeconds(10),
                NOW.plusSeconds(30)), "12".repeat(32), tenant, "user", 10, 30);
    }

    private static Pin pin(Query owner, QualifiedTableName logical, Instant expiry) {
        return new Pin(owner, new Capture(logical, new UUID(0, 1), new UUID(0, 2), 24, "catalog-inc",
                3, new UUID(0, 3), 21, 22, "98".repeat(32), "ef".repeat(32), Sha256Digests.sha256Hex(URI),
                METADATA, CONTENT),
                new UUID(0, 4), PHYSICAL, 31, expiry);
    }

    private static SelectedTableRead evidence(long snapshot, String digest) {
        return new SelectedTableRead("tenant", "user", 10, new SourceCatalogDeployment("lake", "catalog-inc", 3),
                PHYSICAL, new TableIdentity("ICEBERG", new UUID(0, 3).toString(), "s3://fixture/warehouse/candidate",
                        "schema"), 21, snapshot, "98".repeat(32),
                new MetadataReceipt(URI, METADATA, digest));
    }

    private static final class Owner implements ConnectorQueryAuthority {
        private boolean closed;
        private int operations;

        @Override public String queryId() { return "query"; }
        @Override public boolean isClosed() { return closed; }
        @Override public void requireDrained() {
            if (!closed || operations != 0) throw new IllegalStateException("Not drained");
        }
        @Override public ConnectorQueryOperation enterOperation() {
            if (closed) throw new IllegalStateException("Closed");
            operations++;
            return () -> operations--;
        }
    }

    private static final class Meta implements Authority {
        private final Function<QualifiedTableName, Result> select;
        private int acquired;
        private int checked;
        private int released;
        private boolean loseRelease;

        private Meta(Function<QualifiedTableName, Result> select) {
            this.select = select;
        }

        @Override public Result acquire(Query owner, QualifiedTableName logical) {
            assertEquals(OWNER, owner);
            acquired++;
            return select.apply(logical);
        }

        @Override public PlanningCatalog.Selection readExact(Pin pin) {
            throw new AssertionError("No Native SDK read is simulated in these unit tests");
        }

        @Override public void requireCurrent(Pin pin) {
            assertEquals(PIN, pin);
            checked++;
        }

        @Override public Released releaseAfterTerminal(Query owner) {
            assertEquals(OWNER, owner);
            released++;
            if (loseRelease) {
                loseRelease = false;
                throw new IllegalStateException("terminal settlement response lost");
            }
            return new Released(owner, new UUID(0, 6), 40);
        }
    }
}
