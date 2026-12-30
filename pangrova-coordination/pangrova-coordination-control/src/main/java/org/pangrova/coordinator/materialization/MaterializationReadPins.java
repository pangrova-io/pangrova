package org.pangrova.coordinator.materialization;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.planner.exception.DynamicTableNotReadyException;
import org.pangrova.planner.metadata.catalog.PlanningCatalog;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Clock;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Query-local directory of confirmed Meta reader pins. A directory observation,
 * SQL alias or generated physical name can never authorize a generation read.
 */
public final class MaterializationReadPins {
    /** These fields come from the original, mutually authenticated query admission. */
    public record Query(ExecutionAnchor anchor, String acceptanceSha256, String tenant, String principal,
            long authorizationRevision, long publicationRevision) {
        public Query {
            Objects.requireNonNull(anchor);
            Sha256Digests.requireSha256(acceptanceSha256, "query acceptance");
            if (tenant.isBlank() || principal.isBlank() || authorizationRevision <= 0 || publicationRevision < 0) {
                throw new IllegalArgumentException("Invalid materialization reader owner");
            }
        }
    }

    /** Exact immutable logical and Native identities committed by the selected generation. */
    public record Capture(QualifiedTableName logical, UUID incarnation, UUID generation, long generationRevision,
            String catalogIncarnation, long catalogRevision, UUID tableUuid, long nativeHeadRevision,
            long nativeSnapshot, String nativeHeadSha256, String commitFingerprint, String metadataLocationSha256,
            ExactObjectRevision metadataRevision, String metadataSha256) {
        public Capture {
            Objects.requireNonNull(logical);
            requireId(incarnation);
            requireId(generation);
            requireId(tableUuid);
            Objects.requireNonNull(metadataRevision);
            if (catalogIncarnation.isBlank() || generationRevision <= 0 || catalogRevision <= 0
                    || nativeHeadRevision <= 0 || nativeSnapshot <= 0 || reserved(logical)) {
                throw new IllegalArgumentException("Invalid materialization capture");
            }
            Sha256Digests.requireSha256(nativeHeadSha256, "native head");
            Sha256Digests.requireSha256(commitFingerprint, "native commit");
            Sha256Digests.requireSha256(metadataLocationSha256, "metadata URI");
            Sha256Digests.requireSha256(metadataSha256, "metadata contents");
        }
    }

    /** Denied, stale and unconfirmed requests must throw instead of returning Ordinary. */
    public sealed interface Result permits Ordinary, Pending, Pin {}

    public record Ordinary(Query owner, QualifiedTableName logical) implements Result {}

    public record Pending(Query owner, QualifiedTableName logical) implements Result {}

    public record Pin(Query owner, Capture capture, UUID pinId, QualifiedTableName physical,
            long pinRevision, Instant expiresAt) implements Result {
        public Pin {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(capture);
            requireId(pinId);
            Objects.requireNonNull(physical);
            Objects.requireNonNull(expiresAt);
            if (!physical.catalog().equals(capture.logical().catalog())
                    || !InternalNamespace.SCHEMA_NAME.equals(physical.schema())
                    || !InternalNamespace.isCandidateTable(physical.table())
                    || capture.generationRevision() > owner.publicationRevision()
                    || pinRevision <= owner.publicationRevision()
                    || expiresAt.isAfter(owner.anchor().expiresAt())) {
                throw new IllegalArgumentException("Invalid confirmed materialization pin");
            }
        }
    }

    /** A confirmed terminal settlement for all reader pins of the original owner, not just known receipts. */
    public record Released(Query owner, UUID terminalEvent, long revision) {
        public Released {
            Objects.requireNonNull(owner);
            requireId(terminalEvent);
            if (revision <= 0) throw new IllegalArgumentException("Missing reader settlement revision");
        }
    }

    public interface Authority {
        /**
         * Atomically recheck the original admission, ACL and publication cut and pin this exact generation.
         * Repeating an identical request may resolve the original result, but never select a newer generation.
         */
        Result acquire(Query owner, QualifiedTableName logical);

        /** Load the exact Native metadata and snapshot of a confirmed pin, never a catalog's current head. */
        PlanningCatalog.Selection readExact(Pin pin);

        /** Recheck the durable original owner and pin before any reuse. */
        void requireCurrent(Pin pin);

        /**
         * Verify the durable terminal event and task/reader drain, then idempotently settle all of that
         * execution's pins, including pins whose acquisition response was lost.
         */
        Released releaseAfterTerminal(Query owner);
    }

    private final ConnectorQueryAuthority lifetime;
    private final Query owner;
    private final Authority authority;
    private final Clock clock;
    private final Map<QualifiedTableName, Result> logical = new HashMap<>();
    private final Map<QualifiedTableName, Pin> physical = new HashMap<>();
    private boolean failed;
    private Released released;

    public MaterializationReadPins(ConnectorQueryAuthority lifetime, Query owner, Authority authority, Clock clock) {
        this.lifetime = Objects.requireNonNull(lifetime);
        this.owner = Objects.requireNonNull(owner);
        this.authority = Objects.requireNonNull(authority);
        this.clock = Objects.requireNonNull(clock);
        if (!lifetime.queryId().equals(owner.anchor().executionId()) || lifetime.isClosed()) throw denied();
    }

    /** Return a private physical name only after a durable pin for this logical reference is confirmed. */
    public synchronized Optional<QualifiedTableName> resolve(QualifiedTableName name) {
        if (reserved(name)) throw denied();
        requireOpen();
        try (var ignored = lifetime.enterOperation()) {
            var selected = logical.get(name);
            if (selected == null) {
                selected = authority.acquire(owner, name);
                requireMatch(name, selected);
                if (selected instanceof Pin pin) {
                    var other = physical.putIfAbsent(pin.physical(), pin);
                    if (other != null && !other.equals(pin)) throw denied();
                }
                logical.put(name, selected);
            }
            requireOpen();
            if (selected instanceof Pending) throw new DynamicTableNotReadyException(name.toString());
            if (selected instanceof Pin pin) {
                requireLive(pin);
                return Optional.of(pin.physical());
            }
            return Optional.empty();
        } catch (RuntimeException failure) {
            // An unconfirmed acquire might have committed. Never retry against a later publication.
            failed = true;
            throw failure;
        }
    }

    /** Internal planner visibility only after a concrete logical resolution acquired its original pin. */
    public synchronized boolean ownsPhysical(QualifiedTableName name) {
        requireOpen();
        return physical.containsKey(name);
    }

    public synchronized java.util.List<String> physicalNames(String catalog, String schema) {
        requireOpen();
        return physical.keySet().stream().filter(n -> n.catalog().equals(catalog) && n.schema().equals(schema))
                .map(QualifiedTableName::table).sorted().toList();
    }

    /**
     * The ordinary planning entry point remains closed to the reserved namespace. A rewritten reference
     * may enter here only if its confirmed pin belongs to this exact compilation.
     */
    public synchronized PlanningCatalog.Selection selectPhysical(QualifiedTableName name, OptionalLong snapshot) {
        requireOpen();
        var pin = physical.get(name);
        if (pin == null || snapshot.isPresent() && snapshot.getAsLong() != pin.capture().nativeSnapshot()) {
            throw denied();
        }
        try (var ignored = lifetime.enterOperation()) {
            requireLive(pin);
            var selected = authority.readExact(pin);
            verifySelection(pin, selected.evidence());
            requireLive(pin);
            return selected;
        } catch (RuntimeException failure) {
            failed = true;
            throw failure;
        }
    }

    /**
     * Rebind the exact selected source to its original pin for the Native task approval. The worker
     * must independently obtain Meta's task authorization under this same pin, not trust this record.
     */
    public synchronized Pin pinForTask(SelectedTableRead selected) {
        requireOpen();
        var pin = physical.get(selected.name());
        if (pin == null) throw denied();
        try (var ignored = lifetime.enterOperation()) {
            requireLive(pin);
            verifySelection(pin, selected);
            requireLive(pin);
            return pin;
        } catch (RuntimeException failure) {
            failed = true;
            throw failure;
        }
    }

    /** On owner cleanup, after task and operation drain; retries retain the original owner. */
    public synchronized Released releaseAfterTerminal() {
        if (released != null) return released;
        if (!lifetime.isClosed()) throw denied();
        lifetime.requireDrained();
        var receipt = authority.releaseAfterTerminal(owner);
        long requiredRevision = physical.values().stream().mapToLong(Pin::pinRevision).max()
                .orElse(owner.publicationRevision());
        if (receipt == null || !owner.equals(receipt.owner()) || receipt.revision() < requiredRevision) {
            throw denied();
        }
        released = receipt;
        logical.clear();
        physical.clear();
        return receipt;
    }

    private void requireMatch(QualifiedTableName name, Result selected) {
        if (selected instanceof Ordinary absent && owner.equals(absent.owner()) && name.equals(absent.logical())) {
            return;
        }
        if (selected instanceof Pending waiting && owner.equals(waiting.owner()) && name.equals(waiting.logical())) {
            return;
        }
        if (selected instanceof Pin pin && owner.equals(pin.owner()) && name.equals(pin.capture().logical())) return;
        throw denied();
    }

    private void requireLive(Pin pin) {
        requireOpen();
        if (!pin.expiresAt().isAfter(clock.instant())) throw denied();
        authority.requireCurrent(pin);
        requireOpen();
        if (!pin.expiresAt().isAfter(clock.instant())) throw denied();
    }

    private void requireOpen() {
        if (failed || released != null || lifetime.isClosed() || !owner.anchor().expiresAt().isAfter(clock.instant())) {
            throw denied();
        }
    }

    private static void verifySelection(Pin pin, SelectedTableRead row) {
        var capture = pin.capture();
        if (!row.name().equals(pin.physical()) || !row.tenant().equals(pin.owner().tenant())
                || !row.principal().equals(pin.owner().principal())
                || row.authorizationRevision() != pin.owner().authorizationRevision()
                || !row.deployment().catalog().equals(capture.logical().catalog())
                || !row.deployment().incarnation().equals(capture.catalogIncarnation())
                || row.deployment().revision() != capture.catalogRevision()
                || !row.identity().format().equals("ICEBERG")
                || !row.identity().formatTableUuid().equals(capture.tableUuid().toString())
                || row.headRevision() != capture.nativeHeadRevision() || row.snapshot() != capture.nativeSnapshot()
                || !row.headSha256().equals(capture.nativeHeadSha256())
                || !row.metadata().revision().equals(capture.metadataRevision())
                || !row.metadata().sha256().equals(capture.metadataSha256())
                || !Sha256Digests.sha256Hex(row.metadata().uri()).equals(capture.metadataLocationSha256())) {
            throw MaterializationException.fenceRejected("Native read differs from the pinned materialization capture");
        }
    }

    private static void requireId(UUID id) {
        Objects.requireNonNull(id);
        if (id.equals(new UUID(0, 0))) throw new IllegalArgumentException("Missing materialization identity");
    }

    private static boolean reserved(QualifiedTableName name) {
        return InternalNamespace.SCHEMA_NAME.equalsIgnoreCase(name.schema())
                || InternalNamespace.isReservedTable(name.table());
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Materialization read requires the original live query and its confirmed pin");
    }
}
