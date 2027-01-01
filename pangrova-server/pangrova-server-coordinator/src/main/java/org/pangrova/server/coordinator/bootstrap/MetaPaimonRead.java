package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.EmptyPaimonReadProof;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metastore.client.PaimonCatalogClient.Schema;
import org.pangrova.metastore.client.PaimonQueryReaderClient;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogMetadataReadAuthority.Declaration;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogMetadataReadAuthority.Declarations;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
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
    private volatile java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> logicalQualification;

    synchronized void bindLogicalQualification(java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> original) {
        if (logicalQualification!=null) throw new IllegalStateException("Paimon logical qualification already installed");
        logicalQualification=java.util.Objects.requireNonNull(original);
    }

    MetaPaimonRead(MetaCatalogDeploymentProjection projection, SecretResolver secrets, Optional<Path> plugins) {
        this.projection = projection; this.secrets = secrets; this.plugins = plugins;
    }

    MetaCatalogDeploymentProjection projection() { return projection; }
    SecretResolver secrets() { return secrets; }
    Optional<Path> plugins() { return plugins; }

    synchronized void bindQueryStates(Function<String, QueryStateMachine> states) {
        if (queryStates != null) throw new IllegalStateException("Paimon query owner lookup is already installed");
        queryStates = java.util.Objects.requireNonNull(states);
    }

    private sealed interface Held extends SelectedTableRead.QueryPin permits Issued, QualityIssued {
        ConnectorQueryAuthority owner();
        @Override default String queryId() { return owner().queryId(); }
    }

    private record Issued(ConnectorQueryAuthority owner, PaimonQueryReaderClient.Pin pin, boolean currentMutation) implements Held {}

    private record QualityIssued(ConnectorQueryAuthority owner,
            org.pangrova.metastore.client.PaimonQualityReaderClient.Pin pin,
            org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.ManualSelection proof) implements Held, SelectedTableRead.QualityQueryPin {}

    private Optional<org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.ManualSelection> quality(
            ConnectorQueryAuthority owner) {
        var states = queryStates;
        var child = states == null ? null : states.apply(owner.queryId());
        if (child == null || child.connectorAuthority() != owner || owner.isClosed()) throw denied();
        return MetaQualityRead.current(child, states);
    }

    private QualityIssued issueQuality(MetaPaimonTables.Selection target, ConnectorQueryAuthority owner, Schema row,
            long version, org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.ManualSelection proof) {
        var access = target.access();
        var rule = proof.request();
        if (!proof.child().executionId().equals(owner.queryId()) || version <= 0
                || !rule.tableId().equals(row.uuid()) || !rule.catalog().equals(row.catalog())
                || !rule.schema().equals(row.schema()) || !rule.table().equals(row.table())) throw denied();
        var actor = MetaQueryOwner.from(access.runtime()).requireOwner(proof.parent(), proof.parent().executionId(), access.deadline());
        var original = new PaimonQueryReaderClient.Request(actor, proof.acceptanceSha256(), access.principal(), access.tenant(),
                access.revision(), row.catalog(), row.incarnation(), row.catalogRevision(), row.schema(), row.table(), row.uuid(), version);
        var request = new org.pangrova.metastore.client.PaimonQualityReaderClient.Request(original, owner.queryId(),
                proof.child().fencingToken(), rule.ruleId(), proof.ruleRevision(),
                rule.type() == org.pangrova.governance.api.enums.QualityQueryType.COUNTS
                    ? org.pangrova.metastore.client.PaimonQualityReaderClient.Stage.COUNTS
                    : org.pangrova.metastore.client.PaimonQualityReaderClient.Stage.SAMPLES,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(rule.expression()), proof.writeCommitFingerprint());
        var pin = access.runtime().paimonCatalog().qualityReaders().acquire(request, access.deadline(), access.workflow());
        if (!quality(owner).orElseThrow(MetaPaimonRead::denied).equals(proof)) throw denied();
        return new QualityIssued(owner, pin, proof);
    }

    private static Schema foreground(Access access, Held held) {
        var client=access.runtime().paimonCatalog();
        return held instanceof QualityIssued quality
                ? client.qualityForeground(quality.pin(),access.deadline(),access.workflow())
                : client.foreground(((Issued) held).pin(),access.deadline(),access.workflow());
    }

    private static org.pangrova.metastore.client.PaimonPublicationReader.Original original(
            Access access, Held held, Schema row) {
        var client=access.runtime().paimonCatalog();
        return held instanceof QualityIssued quality
                ? client.qualityForegroundOriginal(quality.pin(),row,access.deadline(),access.workflow())
                : client.foregroundOriginal(((Issued) held).pin(),row,access.deadline(),access.workflow());
    }

    private QueryStateMachine state(Access access, ConnectorQueryAuthority owner) {
        var states = queryStates;
        var state = states == null ? null : states.apply(owner.queryId());
        if (state == null || owner.isClosed() || state.connectorAuthority() != owner || !state.hasJournalOwnership()
                || !state.isOwnedBy(access.principal()) || !access.tenant().equals(state.getTenantId())) throw denied();
        return state;
    }

    private Issued issue(MetaPaimonTables.Selection target, ConnectorQueryAuthority owner, Schema schema, long snapshot, boolean currentMutation) {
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
        return new Issued(owner, pin, currentMutation);
    }

    private Held issued(Access access, SelectedTableRead selection) {
        var opaque = selection.queryPin().orElseThrow(MetaPaimonRead::denied);
        if (opaque instanceof QualityIssued held) {
            var proof = quality(held.owner()).orElseThrow(MetaPaimonRead::denied);
            var request = held.pin().request().original();
            if (!proof.equals(held.proof()) || !proof.acceptanceSha256().equals(request.acceptance())
                    || !request.actor().equals(access.principal()) || !request.tenant().equals(access.tenant())
                    || request.authorizationRevision() != access.revision() || request.snapshot() != selection.snapshot()) throw denied();
            return held;
        }
        if (!(opaque instanceof Issued original)) throw denied();
        var state = state(access, original.owner());
        var request = original.pin().request();
        var initial = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
        if (!request.owner().anchor().equals(state.journalGrant()) || !request.acceptance().equals(state.journalAcceptanceSha256(initial))
                || !request.actor().equals(access.principal()) || !request.tenant().equals(access.tenant())
                || request.authorizationRevision() != access.revision() || request.snapshot() != selection.snapshot()) throw denied();
        return original;
    }

    Optional<org.pangrova.metastore.client.PaimonQualityReaderClient.Pin> qualityPin(Access access, SelectedTableRead selection) {
        var held = issued(access, selection);
        return held instanceof QualityIssued quality ? Optional.of(quality.pin()) : Optional.empty();
    }

    /** A write may borrow only a positive pin already obtained by its own foreground planning operation. */
    MetaPaimonMutationLease mutation(Access access, org.pangrova.query.api.session.QuerySession session,
            QualifiedTableName name) {
        var owner = session.queryAuthority().orElseThrow(MetaPaimonRead::denied);
        var policy = MetaPaimonMutationPolicy.parse(state(access, owner), session, name);
        access.requirePaimonMutation(policy);
        final Map<PaimonQueryReaderClient.Request,PaimonQueryReaderClient.Pin> original;
        synchronized (pins) { original = pins.get(owner); }
        if (original == null) throw denied();
        final PaimonQueryReaderClient.Pin pin;
        synchronized (original) {
            var matches = original.values().stream().filter(candidate -> {
                var request = candidate.request();
                return request.catalog().equals(name.catalog()) && request.schema().equals(name.schema())
                        && request.table().equals(name.table()) && request.tenant().equals(access.tenant())
                        && request.actor().equals(access.principal())
                        && request.authorizationRevision() == access.revision();
            }).toList();
            if (matches.size() != 1) throw denied();
            pin = matches.get(0);
        }
        var held = new MetaPaimonMutationLease(policy, pin, owner, session.sqlSessionAdmission().orElseThrow());
        held.current(access);
        return held;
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

    /** REST reads a Meta schema without issuing a SQL query pin or opening a data object. */
    Declarations declarations(CoordinatorMetaCatalogAuthority catalogs, Access access, String catalog, String schema) {
        if (InternalNamespace.isReservedSchema(schema)) throw metadataDenied();
        var snapshot = access.catalog(catalog).orElseThrow(MetaPaimonRead::metadataDenied);
        var tables = new MetaPaimonTables(catalogs, projection, secrets, plugins);
        return new Declarations() {
            @Override
            public List<String> visibleTables() {
                if (!access.canShowTables(catalog, schema)) throw metadataDenied();
                var visible = new java.util.ArrayList<String>();
                for (var table : access.visibleNames(snapshot, Optional.of(schema))) {
                    try {
                        metadataIdentity(access, new QualifiedTableName(catalog, schema, table));
                        visible.add(table);
                    } catch (AccessDeniedException hidden) {
                        // The caller may see the name only under a current whole-table grant.
                    }
                }
                // A later hidden row can be the first sign of a role revocation. Do not publish the earlier prefix.
                access.requireCurrentTableListing(catalog, schema);
                projection.requireCurrent(access.tenant(), List.of(snapshot));
                access.requireLive();
                return List.copyOf(visible);
            }

            @Override
            public Declaration describe(String table) {
                if (!access.canShowColumns(catalog, schema, table)) throw metadataDenied();
                var key = new QualifiedTableName(catalog, schema, table);
                var selected = target(access, key);
                var row = metadataSchema(selected);
                var metadata = describeSchema(tables, selected, row);
                // SDK restoration can overlap revocation or a same-name replacement.
                var identity = requireSameDeclaration(row, metadataSchema(selected));
                selected.requireCurrent();
                return new Declaration(metadata, identity, Math.toIntExact(row.schemaId()));
            }
        };
    }

    TableIdentity metadataIdentity(Access access, QualifiedTableName key) {
        return wholeTableIdentity(metadataSchema(target(access, key)));
    }

    private static Schema metadataSchema(MetaPaimonTables.Selection selected) {
        var key = selected.target();
        if (InternalNamespace.isReservedSchema(key.schema()) || InternalNamespace.isReservedTable(key.table())) {
            throw metadataDenied();
        }
        try {
            var row = selected.foreground().schema();
            if (row.readPolicy().isPresent()) throw metadataDenied();
            return row;
        } catch (SecurityException denied) {
            throw metadataDenied();
        }
    }

    static TableIdentity requireSameDeclaration(Schema original, Schema current) {
        var identity = wholeTableIdentity(original);
        if (!identity.equals(wholeTableIdentity(current))
                || !original.reference().equals(current.reference())
                || !original.schemaSha256().equals(current.schemaSha256())
                || !original.declarationSha256().equals(current.declarationSha256())
                || original.schemaRevision() != current.schemaRevision()
                || !original.published().equals(current.published())) {
            throw metadataDenied();
        }
        return identity;
    }

    private static TableIdentity wholeTableIdentity(Schema row) {
        if (row.readPolicy().isPresent()) throw metadataDenied();
        return new TableIdentity(ConnectorFormat.PAIMON.formatName(), row.uuid().toString(),
                row.root(), row.fingerprint());
    }

    private static AccessDeniedException metadataDenied() {
        return new AccessDeniedException("Paimon metadata requires a current whole-table grant");
    }

    static ConnectorTableMetadata describeSchema(MetaPaimonTables tables, MetaPaimonTables.Selection selected,
            Schema row) {
        var resolved = tables.resolved(selected);
        var metadata = PaimonSchema.installed(tables.pluginDirectory(), format -> {
            var original = PaimonSchema.restore(format, resolved, row);
            if (row.published().isEmpty()) {
                return format.describeUnpublished(original.root(), original.seed());
            }
            var publication = row.published().orElseThrow().bind(original.root());
            var selection = format.metadataSelection(publication, original.seed());
            return new PaimonRetainedPublication.ObservedMetadata(publication, selection)
                    .selection().declaration().metadata();
        });
        var key = selected.target();
        if (!metadata.table().equals(new SchemaTableName(key.schema(), key.table()))) {
            throw new SecurityException("Paimon descriptor resolved another relation");
        }
        return metadata;
    }

    private Schema current(MetaPaimonTables.Selection target, SelectedTableRead expected) {
        var access = target.access();
        if (!access.tenant().equals(expected.tenant()) || !access.principal().equals(expected.principal())
                || access.revision() != expected.authorizationRevision()) throw denied();
        var row = foreground(access, issued(access, expected));
        target.requireCurrent();
        if (!access.tenant().equals(row.tenant()) || !access.principal().equals(row.actor())
                || access.revision() != row.authorizationRevision()
                || !expected.deployment().incarnation().equals(row.incarnation())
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
        return select(catalogs, access, key, snapshot, Optional.empty(), Optional.empty());
    }

    Selection select(CoordinatorMetaCatalogAuthority catalogs, Access access, QualifiedTableName key,
            OptionalLong snapshot, ConnectorQueryAuthority owner, org.pangrova.connector.api.session.ConnectorSession session) {
        try (var operation = owner.enterOperation()) {
            if (session.getQueryAuthority().orElseThrow()!=owner) throw denied();
            return select(catalogs, access, key, snapshot, Optional.of(owner),Optional.of(session));
        }
    }

    private Selection select(CoordinatorMetaCatalogAuthority catalogs, Access access, QualifiedTableName key,
            OptionalLong snapshot, Optional<ConnectorQueryAuthority> owner, Optional<org.pangrova.connector.api.session.ConnectorSession> session) {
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
        var lifetime = owner.orElseThrow();
        var manual = quality(lifetime);
        Held held = manual.isPresent() ? issueQuality(target, lifetime, row, version, manual.orElseThrow())
                : issue(target, lifetime, row, version, snapshot.isEmpty()
                        && MetaPaimonMutationPolicy.currentTarget(state(access,lifetime).getSql(),key,access,session.orElseThrow()));
        var pinned = foreground(access, held);
        return bind(catalogs, target, pinned, held);
    }

    /** A writer cannot originate a read: only the same SQL owner's existing live positive pin is reusable. */
    Selection reselectMutation(CoordinatorMetaCatalogAuthority catalogs, Access access, QualifiedTableName key,
            OptionalLong snapshot, ConnectorQueryAuthority owner, MetaPaimonMutationLease mutation) {
        try (var operation = owner.enterOperation()) {
            if (mutation.owner() != owner || !key.equals(mutation.policy().target())
                    || snapshot.isPresent() && snapshot.getAsLong() != mutation.pin().request().snapshot()) throw denied();
            var state = state(access, owner);
            var expected = mutation.pin();
            synchronized (pins) {
                var originals = pins.get(owner);
                if (originals == null) throw denied();
                synchronized (originals) {
                    if (originals.get(expected.request()) != expected) throw denied();
                }
            }
            if (!state.hasJournalOwnership()) throw denied();
            // The planning roster carries no single-target authorization decision. Recheck the
            // original writer on its own tenant without switching to a later policy revision.
            access.requirePaimonMutationPlanning(mutation.policy());
            var admission = mutation.admission();
            var current = catalogs.managedTableAccess(admission.foregroundProof().orElseThrow().identity(),
                    admission.tenantId(), key.catalog(), key.schema(), true);
            if (current.runtime() != access.runtime() || !current.tenant().equals(access.tenant())
                    || !current.principal().equals(access.principal()) || current.revision() != access.revision()) {
                throw denied();
            }
            return bind(catalogs, target(current, key), mutation.current(current), new Issued(owner, expected, true));
        }
    }

    record Reselection(Selection selection, Schema observed) {}

    Reselection reselect(CoordinatorMetaCatalogAuthority catalogs, Access access, SelectedTableRead expected) {
        var target = target(access, expected.name());
        var row = current(target, expected);
        return new Reselection(bind(catalogs, target, row, issued(access, expected)), row);
    }

    /** Exact selected serving view plus the original Meta parent retained for receipt and membership RPCs. */
    record Serving(PaimonServingCatalog.Selected selected, Selection selection, MetaPaimonParent parent,
            java.util.Map<String, String> properties, PaimonSchema schema) {}

    private Selection bind(CoordinatorMetaCatalogAuthority catalogs, MetaPaimonTables.Selection target, Schema row, Held held) {
        return bindServing(catalogs, target, row, held).selection();
    }

    private Serving bindServing(CoordinatorMetaCatalogAuthority catalogs, MetaPaimonTables.Selection target, Schema row, Held held) {
        var access = target.access();
        var key = target.target();
        var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
        var schema = PaimonSchema.installed(plugins, format -> PaimonSchema.restore(format, properties, row));
        var parent = parent(target, schema, row, held);
        var binding = PaimonSchema.installed(plugins, format ->
                held instanceof Issued original && original.currentMutation()
                        ? format.mutationMetadata(parent.publication(),schema.seed())
                        : format.metadataSelection(parent.publication(), schema.seed()));
        var observation = new PaimonRetainedPublication.ObservedMetadata(parent.publication(), binding);
        var metadata = schemaReceipt(parent, schema, row);
        var declaration = new SourceCatalogDeclaration(schema.root().deployment(), target.descriptor().provider(),
                target.descriptor().properties(), target.descriptor().allowedTenants(),
                target.descriptor().storageContract());
        var selected = new PaimonServingCatalog.Selected(parent.publication(), schema.seed(), declaration);
        var selection = new Selection(observation.selection(), new SelectedTableRead(access.tenant(), access.principal(), access.revision(),
                schema.root().deployment(), key, binding.schemaIdentity().orElseThrow().tableIdentity(),
                row.headRevision(), row.parentSnapshot(), row.published().orElseThrow().requestDigest(), metadata, Optional.of(held)));
        target.requireCurrent();
        return new Serving(selected, selection, parent, properties, schema);
    }

    /**
     * Select one published serving snapshot under the original live ConnectorSession. The original
     * Meta query pin is still acquired and rechecked here; this never fabricates a publication.
     */
    java.util.Optional<Serving> servingSelect(CoordinatorMetaCatalogAuthority catalogs, Access access,
            QualifiedTableName key, OptionalLong snapshot,
            ConnectorQueryAuthority owner, org.pangrova.connector.api.session.ConnectorSession session) {
        try (var operation = owner.enterOperation()) {
            if (session.getQueryAuthority().orElseThrow(MetaPaimonRead::denied) != owner) throw denied();
            var target = target(access, key);
            var cut = target.foreground();
            var row = cut.schema();
            if (row.published().isEmpty()) {
                if (snapshot.isPresent()) throw denied();
                return java.util.Optional.empty();
            }
            long version = snapshot.orElse(row.parentSnapshot());
            if (version <= 0 || version > row.parentSnapshot()) {
                throw new SecurityException("No exact accepted Paimon snapshot");
            }
            var manual = quality(owner);
            Held held = manual.isPresent() ? issueQuality(target, owner, row, version, manual.orElseThrow())
                    : issue(target, owner, row, version, snapshot.isEmpty()
                            && MetaPaimonMutationPolicy.currentTarget(state(access, owner).getSql(), key, access, session));
            var pinned = foreground(access, held);
            var result = bindServing(catalogs, target, pinned, held);
            target.requireCurrent();
            return java.util.Optional.of(result);
        }
    }

    /** Observe an originally registered empty head under the exact live ConnectorSession. */
    java.util.Optional<PaimonServingCatalog.Initial> servingInitial(CoordinatorMetaCatalogAuthority catalogs,
            Access access, QualifiedTableName key, ConnectorQueryAuthority owner,
            org.pangrova.connector.api.session.ConnectorSession session) {
        try (var operation = owner.enterOperation()) {
            if (session.getQueryAuthority().orElseThrow(MetaPaimonRead::denied) != owner) throw denied();
            var target = target(access, key);
            var cut = target.foreground();
            var row = cut.schema();
            if (row.published().isPresent()) return java.util.Optional.empty();
            // The connector Initial value carries no row or column policy. Restricted SQL reads
            // use the original MetaPaimonEmptyRead proof from select(), never this metadata SPI.
            if (row.readPolicy().isPresent()) throw metadataDenied();
            var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
            var descriptor = target.descriptor();
            var initial = PaimonSchema.installed(plugins, format -> {
                var schema = PaimonSchema.restore(format, properties, row);
                var declaration = new SourceCatalogDeclaration(schema.root().deployment(), descriptor.provider(),
                        descriptor.properties(), descriptor.allowedTenants(), descriptor.storageContract());
                var value = new PaimonServingCatalog.Initial(schema.root(), row.reference(), schema.seed(),
                        declaration);
                var binding = format.emptySelection(value);
                MetaPaimonEmptyRead.capture(owner, cut, target, schema, binding);
                return value;
            });
            target.requireCurrent();
            return java.util.Optional.of(initial);
        }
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

    private static MetaPaimonParent parent(MetaPaimonTables.Selection target, PaimonSchema schema, Schema row, Held held) {
        var access = target.access();
        var original = original(access, held, row);
        return new MetaPaimonParent(original.bind(row.published().orElseThrow().bind(schema.root())),
                original.members());
    }

    private static MetadataReceipt schemaReceipt(MetaPaimonParent parent, PaimonSchema schema, Schema row) {
        var member = parent.member(schema.seed().objectUri()).orElseThrow(MetaPaimonRead::denied);
        return PaimonSchemaReceipt.original(parent.publication().root().scope(), member, row.schemaSha256());
    }

    List<PaimonRetainedFileRead> prepare(CoordinatorMetaCatalogAuthority catalogs, Access access, Selection selected) {
        var expected = selected.evidence();
        var target = target(access, expected.name());
        var row = current(target, expected);
        var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
        // The Meta RPC and its callbacks belong to the host, never the SDK plugin class loader.
        var held=issued(access,expected);
        var original = original(access, held, row);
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
            return MetaPaimonForegroundMembers.inspect(format,parent,selected,declaration,properties,schema.seed(),held instanceof Issued,
                    source->host.call(()->logicalQualification!=null && logicalQualification.test(source)),requireOriginal,checkpoint);
        });
        requireOriginal.run();
        return result;
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Paimon requires its live query grant and the exact selected publication");
    }
}
