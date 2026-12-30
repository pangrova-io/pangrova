package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.EmptyPaimonReadProof;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.metastore.client.PaimonCatalogClient.Schema;
import org.pangrova.metastore.client.PaimonQueryReaderClient;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;

/** Reopen a managed read from its original SDK proposal and the same published member roster. */
final class MetaPaimonRead {
    private final MetaCatalogDeploymentProjection projection;
    private final SecretResolver secrets;
    private final Optional<Path> plugins;
    // Values retain source receipts but never retain their weak query owner. This is not authority:
    // every use rechecks the original Raft pin and current table grant.
    private final Map<ConnectorQueryAuthority, Map<PaimonQueryReaderClient.Request, PaimonQueryReaderClient.Pin>> pins =
            new java.util.WeakHashMap<>();
    private volatile Function<String, QueryStateMachine> queryStates;

    MetaPaimonRead(MetaCatalogDeploymentProjection projection, SecretResolver secrets, Optional<Path> plugins) {
        this.projection = projection; this.secrets = secrets; this.plugins = plugins;
    }

    synchronized void bindQueryStates(Function<String, QueryStateMachine> states) {
        if (queryStates != null) throw new IllegalStateException("Paimon query owner lookup is already installed");
        queryStates = java.util.Objects.requireNonNull(states);
    }

    private record Issued(ConnectorQueryAuthority owner, PaimonQueryReaderClient.Pin pin) implements SelectedTableRead.QueryPin {
        @Override public String queryId() { return owner.queryId(); }
    }

    private QueryStateMachine state(Access access, ConnectorQueryAuthority owner) {
        var states = queryStates;
        var state = states == null ? null : states.apply(owner.queryId());
        if (state == null || owner.isClosed() || state.connectorAuthority() != owner || !state.hasJournalOwnership()
                || !state.isOwnedBy(access.principal()) || !access.tenant().equals(state.getTenantId())) throw denied();
        return state;
    }

    private Issued issue(MetaPaimonTables.Selection target, ConnectorQueryAuthority owner, Schema schema, long snapshot) {
        var access = target.access();
        var state = state(access, owner);
        var initial = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
        var acceptance = state.journalAcceptanceSha256(initial);
        var actor = MetaQueryOwner.from(access.runtime()).requireOwner(state.journalGrant(), owner.queryId(), access.deadline());
        var intent = new PaimonQueryReaderClient.Request(actor, acceptance, access.principal(), access.tenant(),
                access.revision(), schema.catalog(), schema.incarnation(), schema.catalogRevision(), schema.schema(),
                schema.table(), schema.uuid(), snapshot);
        final Map<PaimonQueryReaderClient.Request, PaimonQueryReaderClient.Pin> originals;
        synchronized (pins) { originals = pins.computeIfAbsent(owner, unused -> new java.util.HashMap<>()); }
        final PaimonQueryReaderClient.Pin pin;
        synchronized (originals) {
            if (!originals.containsKey(intent) && originals.size() >= 128) throw denied();
            pin = originals.computeIfAbsent(intent, request -> access.runtime().paimonCatalog().readers()
                    .acquire(request, access.deadline(), access.workflow()));
        }
        state(access, owner);
        return new Issued(owner, pin);
    }

    private Issued issued(Access access, SelectedTableRead selection) {
        var opaque = selection.queryPin().orElseThrow(MetaPaimonRead::denied);
        if (!(opaque instanceof Issued original)) throw denied();
        var state = state(access, original.owner());
        var request = original.pin().request();
        var initial = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
        if (!request.owner().anchor().equals(state.journalGrant()) || !request.acceptance().equals(state.journalAcceptanceSha256(initial))
                || !request.actor().equals(access.principal()) || !request.tenant().equals(access.tenant())
                || request.authorizationRevision() != access.revision() || request.snapshot() != selection.snapshot()) throw denied();
        return original;
    }

    void requireOwner(Access access, SelectedTableRead selection, ConnectorQueryAuthority owner) {
        if (issued(access, selection).owner() != owner) throw denied();
    }

    MetaPaimonTables.Selection target(Access access, QualifiedTableName key) {
        if (!access.canAccessSchema(key.catalog(), key.schema())
                || !access.canSelectTable(key.catalog(), key.schema(), key.table())) throw denied();
        var catalog = access.catalog(key.catalog()).orElseThrow(MetaPaimonRead::denied);
        projection.requireCurrent(access.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(key.catalog()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedPaimon).orElseThrow(MetaPaimonRead::denied);
        return new MetaPaimonTables.Selection(access, access.principal(), key, descriptor, projection,
                projection.requirePaimonNamespace(descriptor));
    }

    private Schema current(MetaPaimonTables.Selection target, SelectedTableRead expected) {
        var access = target.access();
        if (!access.tenant().equals(expected.tenant()) || !access.principal().equals(expected.principal())
                || access.revision() != expected.authorizationRevision()) throw denied();
        var row = access.runtime().paimonCatalog().foreground(issued(access, expected).pin(), access.deadline(), access.workflow());
        target.requireCurrent();
        if (!expected.deployment().incarnation().equals(row.incarnation())
                || expected.deployment().revision() != row.catalogRevision()
                || !expected.identity().formatTableUuid().equals(row.uuid().toString())
                || !expected.identity().location().equals(row.root())
                || !expected.identity().schemaFingerprint().equals(row.fingerprint())
                || expected.headRevision() != row.headRevision() || expected.snapshot() != row.parentSnapshot()
                || !expected.headSha256().equals(row.published().orElseThrow().requestDigest())) throw denied();
        return row;
    }

    Schema current(Access access, SelectedTableRead expected) {
        return current(target(access, expected.name()), expected);
    }

    Selection select(CoordinatorMetaCatalogAuthority catalogs, Access access, QualifiedTableName key,
            OptionalLong snapshot) {
        return select(catalogs, access, key, snapshot, Optional.empty());
    }

    Selection select(CoordinatorMetaCatalogAuthority catalogs, Access access, QualifiedTableName key,
            OptionalLong snapshot, ConnectorQueryAuthority owner) {
        try (var operation = owner.enterOperation()) {
            return select(catalogs, access, key, snapshot, Optional.of(owner));
        }
    }

    private Selection select(CoordinatorMetaCatalogAuthority catalogs, Access access, QualifiedTableName key,
            OptionalLong snapshot, Optional<ConnectorQueryAuthority> owner) {
        var target = target(access, key);
        var cut = target.foreground();
        var row = cut.schema();
        if (row.published().isEmpty()) {
            if (snapshot.isPresent() || owner.isEmpty()) throw denied();
            var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
            var descriptor = target.descriptor();
            var selection = PaimonSchema.installed(plugins, format -> {
                var schema = PaimonSchema.restore(format, properties, row);
                var declaration = new SourceCatalogDeclaration(schema.root().deployment(), descriptor.provider(),
                        descriptor.properties(), descriptor.allowedTenants(), descriptor.storageContract());
                var initial = new PaimonServingCatalog.Initial(schema.root(), row.reference(), schema.seed(), declaration);
                var binding = format.emptySelection(initial);
                var proof = MetaPaimonEmptyRead.capture(owner.orElseThrow(), cut, target, schema, binding);
                return new Selection(binding, proof);
            });
            target.requireCurrent();
            return selection;
        }
        if (owner.isEmpty()) throw denied();
        long version = snapshot.orElse(row.parentSnapshot());
        if (version <= 0 || version > row.parentSnapshot()) throw new SecurityException("No exact accepted Paimon snapshot");
        var held = issue(target, owner.orElseThrow(), row, version);
        var pinned = access.runtime().paimonCatalog().foreground(held.pin(), access.deadline(), access.workflow());
        return bind(catalogs, target, pinned, held);
    }

    Selection reselect(CoordinatorMetaCatalogAuthority catalogs, Access access, SelectedTableRead expected) {
        var target = target(access, expected.name());
        return bind(catalogs, target, current(target, expected), issued(access, expected));
    }

    private Selection bind(CoordinatorMetaCatalogAuthority catalogs, MetaPaimonTables.Selection target, Schema row, Issued held) {
        var access = target.access();
        var key = target.target();
        var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
        var schema = PaimonSchema.installed(plugins, format -> PaimonSchema.restore(format, properties, row));
        var parent = parent(target, schema, row, held);
        var binding = PaimonSchema.installed(plugins, format ->
                format.metadataSelection(parent.publication(), schema.seed()));
        var observation = new PaimonRetainedPublication.ObservedMetadata(parent.publication(), binding);
        var metadata = schemaReceipt(parent, schema, row);
        target.requireCurrent();
        return new Selection(observation.selection(), new SelectedTableRead(access.tenant(), access.principal(), access.revision(),
                schema.root().deployment(), key, binding.schemaIdentity().orElseThrow().tableIdentity(),
                row.headRevision(), row.parentSnapshot(), row.published().orElseThrow().requestDigest(), metadata, Optional.of(held)));
    }

    ConnectorReadSelection requireEmpty(Access access, EmptyPaimonReadProof proof, ConnectorQueryAuthority owner) {
        try (var operation = owner.enterOperation()) {
            var original = MetaPaimonEmptyRead.original(proof, owner);
            var target = target(access, original.declaration().name());
            var binding = original.recheck(target.foreground());
            target.requireCurrent();
            return binding;
        }
    }

    private static MetaPaimonParent parent(MetaPaimonTables.Selection target, PaimonSchema schema, Schema row, Issued held) {
        var access = target.access();
        var original = access.runtime().paimonCatalog().foregroundOriginal(held.pin(), row, access.deadline(), access.workflow());
        return new MetaPaimonParent(original.bind(row.published().orElseThrow().bind(schema.root())),
                original.members());
    }

    private static MetadataReceipt schemaReceipt(MetaPaimonParent parent, PaimonSchema schema, Schema row) {
        var member = parent.member(schema.seed().objectUri()).orElseThrow(MetaPaimonRead::denied);
        var uri = URI.create(member.uri());
        if (!"s3".equals(uri.getScheme()) || !row.schemaSha256().equals(member.sha256())) throw denied();
        var exact = new ExactObjectRevision(StorageType.S3, member.namespaceId(), uri.getRawPath().substring(1),
                member.version(), member.bytes());
        var scope = parent.publication().root().scope();
        if (!member.equals(new CatalogObjectMembership.ExactReceipt(member.uri(), exact, member.sha256())
                .toMembershipReceipt(scope))) throw denied();
        return new MetadataReceipt(member.uri(), exact, member.sha256());
    }

    List<PaimonRetainedFileRead> prepare(CoordinatorMetaCatalogAuthority catalogs, Access access, Selection selected) {
        var expected = selected.evidence();
        var target = target(access, expected.name());
        var row = current(target, expected);
        var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
        // The Meta RPC and its callbacks belong to the host, never the SDK plugin class loader.
        var original = access.runtime().paimonCatalog().foregroundOriginal(issued(access, expected).pin(), row, access.deadline(), access.workflow());
        var host = ConnectorServiceLease.captureHostContext();
        var requireOriginal = host.callback(() -> current(target, expected));
        var checkpoint = host.callback(target::requireCurrent);
        var result = PaimonSchema.installed(plugins, format -> {
            var schema = PaimonSchema.restore(format, properties, row);
            var parent = new MetaPaimonParent(original.bind(row.published().orElseThrow().bind(schema.root())),
                    original.members());
            if (!expected.metadata().equals(schemaReceipt(parent, schema, row))) throw denied();
            var descriptor = target.descriptor();
            var declaration = new SourceCatalogDeclaration(schema.root().deployment(), descriptor.provider(),
                    descriptor.properties(), descriptor.allowedTenants(), descriptor.storageContract());
            return MetaPaimonForegroundMembers.inspect(format, parent, selected, declaration, properties, requireOriginal, checkpoint);
        });
        requireOriginal.run();
        return result;
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Paimon requires its live query grant and the exact selected publication");
    }
}
