package org.pangrova.query.lifecycle;

import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.metadata.ConnectorMetadataLease;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.ConnectorQueryCleanupResult;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** Binds connector admission to the actual query state and its issued-operation owner. */
@org.pangrova.common.concurrency.ThreadSafe
final class QueryConnectorAuthority implements ConnectorMetadataScope {
    private final QueryStateMachine state;
    private final ConnectorQueryAuthority issued;
    private final Map<String, MetadataBegin> metadata = new LinkedHashMap<>();
    private boolean cleaning;
    private OriginalInputDefinitionScope originalInputDefinition;
    private volatile ProtectedExternalReads protectedExternalReads;

    private record ProtectedExternalReads(ExecutionAnchor journalAnchor,
            Map<QualifiedTableName, ConnectorReadSelection> bindings) {}

    QueryConnectorAuthority(QueryStateMachine state, ConnectorQueryAuthority issued) {
        this.state = state;
        this.issued = issued;
    }

    boolean matches(ConnectorQueryAuthority other) {
        return issued == other;
    }

    synchronized void bindOriginalInputDefinition(OriginalInputDefinitionScope scope) {
        if (isClosed() || !queryId().equals(scope.executionId())
                || (originalInputDefinition != null && !originalInputDefinition.equals(scope))) {
            throw new IllegalStateException("Original input definition differs from this query owner");
        }
        originalInputDefinition = scope;
    }

    @Override public synchronized Optional<OriginalInputDefinitionScope> originalInputDefinition() {
        return Optional.ofNullable(originalInputDefinition);
    }

    synchronized void bindProtectedExternalReads(ExecutionAnchor journalAnchor,
            Map<QualifiedTableName, ConnectorReadSelection> reads) {
        if (isClosed() || protectedExternalReads != null || reads.isEmpty()
                || reads.values().stream().anyMatch(selection -> selection.snapshotId().isEmpty()
                        || (ExternalRegistrationReadDiscovery.isExternalRead(selection)
                                ? selection.schemaIdentity().isPresent()
                                        || selection.declaration().declarationEvidence()
                                        != org.pangrova.connector.api.enums.TableDeclarationEvidence.EXACT
                                : !ExternalIcebergReadSnapshot.isExternalRead(selection)
                                        || selection.schemaIdentity().isEmpty())
                        || selection.physicalOwner().isPresent() || selection.statisticsVersion().isPresent())) {
            throw new SecurityException("Cannot change the original policy-protected external Iceberg selections");
        }
        protectedExternalReads = new ProtectedExternalReads(journalAnchor, Map.copyOf(reads));
    }

    @Override
    public void requireProtectedExternalRead(
            org.pangrova.connector.api.session.ConnectorSession session,
            QualifiedTableName table, ConnectorReadSelection selection) {
        var protectedReads = protectedExternalReads;
        if (protectedReads == null || state.journalGrant() != protectedReads.journalAnchor()
                || isClosed() || !state.hasJournalOwnership() || session.getQueryAuthority().orElse(null) != this
                || !java.util.Objects.equals(state.getTenantId(), session.getProperties().get("tenant_id"))
                || !state.isOwnedBy(session.getUser()) || !selection.equals(protectedReads.bindings().get(table))) {
            throw new SecurityException("Missing original policy-protected external Iceberg selection");
        }
    }

    QualifiedTableName requireIssuedExternalTable(ExecutionAnchor current, String tenant, String principal,
            String catalog, String source, long snapshot, String registrationSha256) {
        var reads = protectedExternalReads;
        var original = reads == null ? null : reads.journalAnchor();
        if (original == null || state.journalGrant() != original || !state.hasJournalOwnership() || isClosed()
                || !queryId().equals(current.executionId()) || !original.ownerId().equals(current.ownerId())
                || !original.ownerIncarnation().equals(current.ownerIncarnation())
                || original.fencingToken() != current.fencingToken()
                || tenant == null || !tenant.equals(state.getTenantId()) || !state.isOwnedBy(principal)) {
            throw new SecurityException("Missing original policy-protected external Iceberg selection");
        }
        var matches = reads.bindings().entrySet().stream()
                .filter(entry -> entry.getKey().catalog().equals(catalog) && entry.getKey().toString().equals(source))
                .limit(2).toList();
        if (matches.size() != 1) {
            throw new SecurityException("Issued external Iceberg source is absent or ambiguous");
        }
        var match = matches.get(0);
        if (snapshot <= 0 || match.getValue().snapshotId().orElse(0) != snapshot
                || (!ExternalIcebergReadSnapshot.hasRegistration(match.getValue(), registrationSha256)
                        && !ExternalRegistrationReadDiscovery.hasRegistration(match.getValue(), registrationSha256))) {
            throw new SecurityException("Issued external Iceberg source changed its snapshot or registration");
        }
        return match.getKey();
    }

    @Override public String queryId() {
        return issued.queryId();
    }

    @Override public boolean isClosed() {
        return state.isTerminal() || issued.isClosed();
    }

    @Override public void requireDrained() {
        issued.requireDrained();
    }

    @Override public ConnectorQueryOperation enterOperation() {
        return state.enterConnectorOperation(issued);
    }

    @Override
    public ConnectorMetadataLease acquireMetadata(String catalog,
            java.util.function.Supplier<ConnectorMetadataLease> lookup) {
        if (catalog == null || catalog.isBlank()) {
            throw new IllegalArgumentException("Resolved catalog is required");
        }
        java.util.Objects.requireNonNull(lookup, "lookup");
        try (var permit = enterOperation()) {
            var candidate = new MetadataBegin();
            MetadataBegin existing;
            synchronized (this) {
                existing = metadata.putIfAbsent(catalog, candidate);
            }
            if (existing != null) {
                return awaitBegin(existing.completed);
            }
            try {
                ConnectorMetadataLease resolved = java.util.Objects.requireNonNull(lookup.get(),
                        "resolved metadata lease");
                synchronized (this) {
                    candidate.owner = resolved;
                }
                resolved.metadata().beginQuery(this);
                candidate.completed.complete(resolved);
                return resolved;
            } catch (RuntimeException | Error failure) {
                candidate.completed.completeExceptionally(failure);
                throw failure;
            }
        }
    }

    @Override
    public Optional<ConnectorMetadataLease> begunMetadata(String catalog) {
        try (var permit = enterOperation()) {
            synchronized (this) {
                var begin = metadata.get(catalog);
                if (cleaning || begin == null || !begin.completed.isDone()) return Optional.empty();
                return Optional.of(awaitBegin(begin.completed));
            }
        }
    }

    private static ConnectorMetadataLease awaitBegin(CompletableFuture<ConnectorMetadataLease> began) {
        try {
            return began.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof Error error) {
                throw error;
            }
            if (failure.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw failure;
        }
    }

    @Override
    public ConnectorQueryCleanupResult cleanupMetadata() {
        if (!isClosed()) {
            throw new IllegalStateException("Metadata cleanup requires closed query admission");
        }
        requireDrained();
        Map<String, MetadataBegin> retained;
        synchronized (this) {
            if (cleaning) {
                throw new IllegalStateException("Metadata cleanup is already active");
            }
            retained = new LinkedHashMap<>(metadata);
            cleaning = true;
        }
        Error error = null;
        var released = new ArrayList<String>();
        Map<String, RuntimeException> failures = new LinkedHashMap<>();
        try {
            for (var entry : retained.entrySet()) {
                try {
                    if (entry.getValue().owner != null) {
                        var begun = entry.getValue();
                        if (!begun.cleaned) {
                            begun.owner.metadata().cleanupQuery(this);
                            begun.cleaned = true;
                        }
                        begun.owner.release();
                    }
                    synchronized (this) {
                        metadata.remove(entry.getKey(), entry.getValue());
                    }
                    released.add(entry.getKey());
                } catch (RuntimeException rejected) {
                    failures.put(entry.getKey(), rejected);
                } catch (Error rejected) {
                    if (error == null) {
                        error = rejected;
                    } else if (error != rejected) {
                        error.addSuppressed(rejected);
                    }
                }
            }
        } finally {
            synchronized (this) {
                cleaning = false;
            }
        }
        if (error != null) {
            for (var failure : failures.values()) {
                error.addSuppressed(failure);
            }
            throw error;
        }
        return new ConnectorQueryCleanupResult(released, failures);
    }

    private static final class MetadataBegin {
        private final CompletableFuture<ConnectorMetadataLease> completed = new CompletableFuture<>();
        private ConnectorMetadataLease owner;
        private boolean cleaned;
    }
}
