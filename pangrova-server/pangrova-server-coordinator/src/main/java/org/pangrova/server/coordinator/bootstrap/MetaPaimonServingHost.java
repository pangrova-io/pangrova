package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadSource;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Meta-owned implementation of the Paimon serving catalog SPI. Every operation is authorized through
 * the original live query owner, Meta catalog authority and Meta Paimon read/dataset owners; this
 * class owns only process-local connector hold bookkeeping and never writes a Meta cell.
 */
final class MetaPaimonServingHost implements PaimonServingCatalog {
    private final CatalogDescriptor descriptor;
    private final MetaNativeDatasetAuthorities.EligibleReads eligible;
    private final Authority authority;
    private final Map<HoldKey, PaimonRetainedPublication> holds = new HashMap<>();

    MetaPaimonServingHost(CatalogDescriptor descriptor, MetaNativeDatasetAuthorities.EligibleReads eligible,
            CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection projection,
            CoordinatorMetaCatalogAuthority authority) {
        this(descriptor, eligible, new MetaAuthority(Objects.requireNonNull(runtime),
                Objects.requireNonNull(projection), Objects.requireNonNull(authority)));
    }

    MetaPaimonServingHost(CatalogDescriptor descriptor, MetaNativeDatasetAuthorities.EligibleReads eligible,
            Authority authority) {
        this.descriptor = Objects.requireNonNull(descriptor);
        this.eligible = Objects.requireNonNull(eligible);
        this.authority = Objects.requireNonNull(authority);
    }

    /** The original Meta owners behind the connector SPI; no second store or fallback is consulted. */
    interface Authority {
        Observation observe(String tenant, String principal);
        Optional<ServingReads> reads();
        DatasetPins datasets();
    }

    record ServingView(PaimonServingCatalog.Selected selected, MetaPaimonParent parent) {}

    interface ServingReads {
        Optional<ServingView> select(Observation observation, QualifiedTableName key, OptionalLong snapshot,
                ConnectorQueryAuthority owner, ConnectorSession session);
        Optional<PaimonServingCatalog.Initial> initial(Observation observation, QualifiedTableName key,
                ConnectorQueryAuthority owner, ConnectorSession session);
    }

    interface DatasetPins {
        void pin(String tenant, String principal, PaimonRetainedPublication publication, SnapshotPinOwner owner);
        void validate(String tenant, String principal, PaimonRetainedPublication publication, SnapshotPinOwner owner);
        void revoke(String tenant, String principal, PaimonRetainedPublication publication, SnapshotPinOwner owner);
    }

    interface Observation {
        String tenant();
        String principal();
        Optional<CatalogSnapshot> catalog(String name);
        boolean canShowSchemas(String catalog);
        boolean canAccessSchema(String catalog, String schema);
        boolean canShowTables(String catalog, String schema);
        List<String> visibleNames(CatalogSnapshot snapshot, Optional<String> schema);
        void requireDeployment(CatalogSnapshot snapshot);
        void requireLive();
    }

    private static final class MetaAuthority implements Authority {
        private final CoordinatorMetaRuntime runtime;
        private final MetaCatalogDeploymentProjection projection;
        private final CoordinatorMetaCatalogAuthority authority;

        MetaAuthority(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection projection,
                CoordinatorMetaCatalogAuthority authority) {
            this.runtime = runtime;
            this.projection = projection;
            this.authority = authority;
        }

        @Override public Observation observe(String tenant, String principal) {
            var access = authority.read(tenant, principal);
            return new MetaObservation() {
                @Override public String tenant() { return access.tenant(); }
                @Override public String principal() { return access.principal(); }
                @Override public Optional<CatalogSnapshot> catalog(String name) { return access.catalog(name); }
                @Override public boolean canShowSchemas(String catalog) { return access.canShowSchemas(catalog); }
                @Override public boolean canAccessSchema(String catalog, String schema) {
                    return access.canAccessSchema(catalog, schema);
                }
                @Override public boolean canShowTables(String catalog, String schema) {
                    return access.canShowTables(catalog, schema);
                }
                @Override public List<String> visibleNames(CatalogSnapshot snapshot, Optional<String> schema) {
                    return access.visibleNames(snapshot, schema);
                }
                @Override public void requireDeployment(CatalogSnapshot snapshot) {
                    var name = descriptorName(snapshot);
                    if (!projection.getCatalogDescriptor(name)
                            .filter(candidate -> candidate.name().equals(name)
                                    && candidate.incarnationId().equals(snapshot.incarnationId())
                                    && candidate.revision() == snapshot.revision()
                                    && snapshot.matches(candidate))
                            .isPresent()) {
                        throw denied("Paimon catalog deployment is no longer current");
                    }
                    projection.requireCurrent(access.tenant(), List.of(snapshot));
                }
                @Override public void requireLive() { access.requireLive(); }
                @Override public Access access() { return access; }
            };
        }

        private static String descriptorName(CatalogSnapshot snapshot) {
            return snapshot.name();
        }

        @Override public Optional<ServingReads> reads() {
            var read = authority.paimon();
            if (read.isEmpty()) return Optional.empty();
            return Optional.of(new ServingReads() {
                @Override public Optional<ServingView> select(Observation observation, QualifiedTableName key,
                        OptionalLong snapshot, ConnectorQueryAuthority owner, ConnectorSession session) {
                    return read.orElseThrow().servingSelect(authority, access(observation), key, snapshot, owner,
                            session).map(value -> new ServingView(value.selected(), value.parent()));
                }
                @Override public Optional<PaimonServingCatalog.Initial> initial(Observation observation,
                        QualifiedTableName key, ConnectorQueryAuthority owner, ConnectorSession session) {
                    return read.orElseThrow().servingInitial(authority, access(observation), key, owner, session);
                }
            });
        }

        private Access access(Observation observation) {
            if (!(observation instanceof MetaObservation meta)) {
                throw denied("Paimon serving requires the original Meta ACL observation");
            }
            return meta.access();
        }

        @Override public DatasetPins datasets() {
            var read = authority.paimon().orElseThrow(() -> new UnsupportedOperationException(
                    "Meta Paimon Dataset owner requires the original Meta Paimon read owner"));
            if (!read.projection().equals(projection)) {
                throw new SecurityException("Meta Paimon Dataset owner differs from the serving deployment");
            }
            return new DatasetPins() {
                private MetaPaimonDatasets owner() {
                    return new MetaPaimonDatasets(runtime, projection, read.secrets(), read.plugins());
                }
                @Override public void pin(String tenant, String principal, PaimonRetainedPublication publication,
                        SnapshotPinOwner pin) {
                    owner().pin(tenant, principal, publication, pin);
                }
                @Override public void validate(String tenant, String principal, PaimonRetainedPublication publication,
                        SnapshotPinOwner pin) {
                    owner().validate(tenant, principal, publication, pin);
                }
                @Override public void revoke(String tenant, String principal, PaimonRetainedPublication publication,
                        SnapshotPinOwner pin) {
                    owner().revoke(tenant, principal, publication, pin);
                }
            };
        }
    }

    private interface MetaObservation extends Observation {
        Access access();
    }

    private SourceCatalogDeployment deployment() {
        return new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(), descriptor.revision());
    }

    @Override public boolean supportsSnapshotHistory(PaimonServingCatalog.Selected boundary) {
        var root = boundary.publication().root();
        return root.deployment().equals(deployment()) && s3(root.scope().tableRoot())
                && eligible.history().test(PaimonSnapshotHistoryQualification.source(boundary));
    }

    @Override public boolean supportsLookupMorRead(PaimonServingCatalog.Selected boundary) {
        var root = boundary.publication().root();
        return root.deployment().equals(deployment()) && "main".equals(root.branch())
                && s3(root.scope().tableRoot())
                && eligible.history().test(PaimonSnapshotHistoryQualification.lookupMorSource(boundary));
    }

    @Override public boolean supportsManifestMetadata(PaimonServingCatalog.Selected boundary, MetadataTableKind kind) {
        var root = boundary.publication().root();
        return (kind == MetadataTableKind.FILES || kind == MetadataTableKind.PARTITIONS)
                && root.deployment().equals(deployment()) && s3(root.scope().tableRoot())
                && eligible.history().test(PaimonSnapshotHistoryQualification.source(boundary, kind));
    }

    @Override public boolean supportsOssLogicalRead(PaimonOssLogicalReadSource source) {
        return source.matches(deployment()) && eligible.logicalRoot().test(source);
    }

    @Override public Optional<PaimonServingCatalog.Selected> select(ConnectorSession session, SourceTableKey key,
            OptionalLong snapshot) {
        var authenticated = session(session, key == null ? null : key.tenant(), true);
        var observation = observe(authenticated);
        var target = new QualifiedTableName(descriptor.name(), key.table().schema(), key.table().table());
        try (var operation = authenticated.owner().enterOperation()) {
            return reads().select(observation, target, snapshot, authenticated.owner(), session)
                    .map(ServingView::selected);
        }
    }

    /** Reopen the elected upper publication on every page under this query's current authorization. */
    @Override public List<PaimonRetainedPublication> historyPage(ConnectorSession session, SourceTableKey table,
            PaimonRetainedPublication boundary, long after, int limit) {
        var caller = session(session, table.tenant(), true);
        requirePublication(caller, boundary);
        if (!table.table().schema().equals(boundary.root().schema())
                || !table.table().table().equals(boundary.root().table())) {
            throw denied("Paimon history belongs to another table");
        }
        if (after < 0 || after > boundary.snapshot() || limit <= 0 || limit > MAX_HISTORY_PAGE) {
            throw new IllegalArgumentException("Invalid Paimon snapshot history interval");
        }
        var observation = observe(caller);
        var selector = reads();
        var name = key(boundary);
        try (var operation = caller.owner().enterOperation()) {
            var upper = selector.select(observation, name, OptionalLong.of(boundary.snapshot()), caller.owner(), session)
                    .orElseThrow(() -> denied("Paimon history boundary is unavailable"));
            if (!boundary.equals(upper.selected().publication()) || !boundary.equals(upper.parent().accepted().accepted())
                    || !supportsSnapshotHistory(upper.selected())) {
                throw denied("Paimon history boundary or placement changed");
            }
            int width = (int) Math.min(limit, boundary.snapshot() - after);
            var page = new ArrayList<PaimonRetainedPublication>(width);
            for (int i = 0; i < width; i++) {
                long version = after + i + 1;
                var row = version == boundary.snapshot() ? upper
                        : selector.select(observation, name, OptionalLong.of(version), caller.owner(), session)
                            .orElseThrow(() -> denied("Paimon history publication is unavailable"));
                var publication = row.selected().publication();
                if (publication.snapshot() != version || !row.parent().accepted().accepted().equals(publication)
                        || !(boundary.root().equals(publication.root())
                                || boundary.root().followsOriginal(publication.root()))) {
                    throw denied("Paimon history differs from the original table or publication");
                }
                page.add(publication);
            }
            if (caller.owner().isClosed()) throw denied("Paimon history lost its query owner");
            observation.requireLive();
            return List.copyOf(page);
        }
    }

    @Override public Optional<PaimonServingCatalog.Initial> initial(ConnectorSession session, SourceTableKey key) {
        var authenticated = session(session, key == null ? null : key.tenant(), true);
        var observation = observe(authenticated);
        var target = new QualifiedTableName(descriptor.name(), key.table().schema(), key.table().table());
        try (var operation = authenticated.owner().enterOperation()) {
            return reads().initial(observation, target, authenticated.owner(), session);
        }
    }

    @Override public List<SchemaTableName> tables(ConnectorSession session, String tenant) {
        var authenticated = session(session, tenant, true);
        var observation = observe(authenticated);
        var snapshot = observation.catalog(descriptor.name()).filter(candidate -> candidate.matches(descriptor))
                .orElseThrow(() -> denied("Paimon catalog deployment or revision is unavailable"));
        try (var operation = authenticated.owner().enterOperation()) {
            if (!observation.canShowSchemas(descriptor.name())) return List.of();
            var result = new ArrayList<SchemaTableName>();
            for (var schema : observation.visibleNames(snapshot, Optional.empty())) {
                if (InternalNamespace.isReservedSchema(schema)
                        || !observation.canAccessSchema(descriptor.name(), schema)
                        || !observation.canShowTables(descriptor.name(), schema)) continue;
                for (var table : observation.visibleNames(snapshot, Optional.of(schema))) {
                    result.add(new SchemaTableName(schema, table));
                }
            }
            if (authenticated.owner().isClosed()) {
                throw denied("Paimon catalog listing lost its live query owner");
            }
            observation.requireDeployment(snapshot);
            observation.requireLive();
            return List.copyOf(result);
        }
    }

    @Override public void pin(ConnectorSession session, PaimonRetainedPublication publication, SnapshotPinOwner owner) {
        Objects.requireNonNull(publication, "publication");
        Objects.requireNonNull(owner, "owner");
        requirePublicationDeployment(publication);
        var authenticated = session(session, publication.root().tenant(), true);
        if (owner.isTrainingDataset()) {
            var observation = observe(authenticated);
            requirePublication(authenticated, publication);
            authority.datasets().pin(authenticated.tenant(), authenticated.user(), publication, owner);
            remember(authenticated, owner, publication);
            return;
        }
        var observation = observe(authenticated);
        requirePublication(authenticated, publication);
        try (var operation = authenticated.owner().enterOperation()) {
            var selected = reads().select(observation, key(publication),
                    OptionalLong.of(publication.snapshot()), authenticated.owner(), session)
                    .orElseThrow(() -> denied("Paimon hold requires an original accepted publication"));
            if (!selected.selected().publication().equals(publication)) {
                throw new SecurityException("Paimon hold differs from the selected publication");
            }
        }
        remember(authenticated, owner, publication);
    }

    @Override public void validate(ConnectorSession session, PaimonRetainedPublication publication, SnapshotPinOwner owner) {
        Objects.requireNonNull(publication, "publication");
        Objects.requireNonNull(owner, "owner");
        requirePublicationDeployment(publication);
        var authenticated = session(session, publication.root().tenant(), true);
        var observation = observe(authenticated);
        requirePublication(authenticated, publication);
        requireHeld(authenticated, owner, publication);
        if (owner.isTrainingDataset()) {
            authority.datasets().validate(authenticated.tenant(), authenticated.user(), publication, owner);
            return;
        }
        try (var operation = authenticated.owner().enterOperation()) {
            var selected = reads().select(observation, key(publication),
                    OptionalLong.of(publication.snapshot()), authenticated.owner(), session)
                    .orElseThrow(() -> denied("Paimon hold lost its original accepted publication"));
            if (!selected.selected().publication().equals(publication)) {
                throw new SecurityException("Paimon held publication changed");
            }
        }
    }

    @Override public void revoke(ConnectorSession session, PaimonRetainedPublication publication, SnapshotPinOwner owner) {
        Objects.requireNonNull(publication, "publication");
        Objects.requireNonNull(owner, "owner");
        requirePublicationDeployment(publication);
        var authenticated = session(session, publication.root().tenant(), false);
        requirePublication(authenticated, publication);
        if (owner.isTrainingDataset()) {
            authority.datasets().revoke(authenticated.tenant(), authenticated.user(), publication, owner);
            forget(authenticated, owner);
            return;
        }
        requireHeld(authenticated, owner, publication);
        forget(authenticated, owner);
    }

    @Override public PaimonAcceptedRequest acceptedRequest(ConnectorSession session, PaimonRetainedPublication publication,
            SnapshotPinOwner owner) {
        return requireServingHold(session, publication, owner).parent().accepted();
    }

    @Override public List<CatalogObjectMembership.Receipt> members(ConnectorSession session, PaimonRetainedPublication publication,
            SnapshotPinOwner owner, long start, int limit) {
        return requireServingHold(session, publication, owner).parent().page(start, limit);
    }

    @Override public List<PaimonRetainedFileRead> requireFiles(ConnectorSession session, PaimonRetainedPublication publication,
            SnapshotPinOwner owner, List<PaimonRetainedFileRead.Candidate> candidates) {
        var serving = requireServingHold(session, publication, owner);
        return resolveFiles(publication, serving.selected().declaration(),
                serving.parent().members(), candidates);
    }

    static List<PaimonRetainedFileRead> resolveFiles(PaimonRetainedPublication publication,
            SourceCatalogDeclaration declaration, List<CatalogObjectMembership.Receipt> members,
            List<PaimonRetainedFileRead.Candidate> candidates) {
        var batch = List.copyOf(Objects.requireNonNull(candidates, "candidates"));
        if (batch.isEmpty() || batch.size() > PaimonRetainedFileRead.MAX_BATCH) {
            throw new IllegalArgumentException("Paimon selected file batch exceeds its bounded membership lookup");
        }
        var ordinals = new HashSet<Long>();
        for (var candidate : batch) {
            for (long ordinal : candidate.ordinals()) {
                if (ordinal >= publication.memberCount() || !ordinals.add(ordinal)
                        || ordinals.size() > PaimonRetainedFileRead.MAX_BATCH) {
                    throw new IllegalArgumentException(
                            "Paimon selected file ordinal is outside, repeats or exceeds the publication batch");
                }
            }
            if (!candidate.matchesFingerprint(declaration)) {
                throw new SecurityException(
                        "Paimon selected file differs from the current retained catalog declaration");
            }
        }
        if (members.size() != publication.memberCount()) {
            throw new IllegalStateException("Paimon parent membership differs from the accepted publication");
        }
        var resolved = new ArrayList<PaimonRetainedFileRead>(batch.size());
        for (var candidate : batch) {
            var receipts = new ArrayList<CatalogObjectMembership.Receipt>(candidate.ordinals().size());
            for (long ordinal : candidate.ordinals()) {
                receipts.add(members.get(Math.toIntExact(ordinal)));
            }
            resolved.add(new PaimonRetainedFileRead(publication, candidate, receipts));
        }
        return List.copyOf(resolved);
    }

    private ServingView requireServingHold(ConnectorSession session, PaimonRetainedPublication publication,
            SnapshotPinOwner owner) {
        Objects.requireNonNull(publication, "publication");
        Objects.requireNonNull(owner, "owner");
        requirePublicationDeployment(publication);
        var authenticated = session(session, publication.root().tenant(), true);
        var observation = observe(authenticated);
        requirePublication(authenticated, publication);
        requireHeld(authenticated, owner, publication);
        try (var operation = authenticated.owner().enterOperation()) {
            var serving = reads().select(observation, key(publication),
                    OptionalLong.of(publication.snapshot()), authenticated.owner(), session)
                    .orElseThrow(() -> denied("Paimon serving hold lost its original accepted publication"));
            if (!serving.selected().publication().equals(publication)) {
                throw new SecurityException("Paimon serving hold belongs to another original publication");
            }
            return serving;
        }
    }

    private ServingReads reads() {
        return authority.reads().orElseThrow(() -> new UnsupportedOperationException(
                "Meta Paimon serving requires the original Meta Paimon read owner"));
    }

    private QualifiedTableName key(PaimonRetainedPublication publication) {
        var root = publication.root();
        return new QualifiedTableName(descriptor.name(), root.schema(), root.table());
    }

    private void requirePublicationDeployment(PaimonRetainedPublication publication) {
        if (!publication.root().deployment().equals(deployment())) {
            throw new SecurityException("Paimon publication belongs to another serving deployment");
        }
    }

    private void requirePublication(Authenticated authorized, PaimonRetainedPublication publication) {
        var root = publication.root();
        if (!root.deployment().equals(deployment()) || !root.tenant().equals(authorized.tenant())
                || !descriptor.name().equals(root.deployment().catalog()) || !"main".equals(root.branch())) {
            throw new SecurityException("Paimon publication belongs to another serving deployment or tenant");
        }
    }

    private Observation observe(Authenticated authenticated) {
        var observation = authority.observe(authenticated.tenant(), authenticated.user());
        if (!authenticated.tenant().equals(observation.tenant())
                || !authenticated.user().equals(observation.principal())) {
            throw denied("Paimon serving ACL identity changed");
        }
        var snapshot = observation.catalog(descriptor.name()).filter(candidate -> candidate.matches(descriptor))
                .orElseThrow(() -> denied("Paimon catalog deployment or revision is unavailable"));
        observation.requireDeployment(snapshot);
        observation.requireLive();
        return observation;
    }

    private void remember(Authenticated authenticated, SnapshotPinOwner owner, PaimonRetainedPublication publication) {
        var key = new HoldKey(authenticated.identity(), owner);
        synchronized (holds) {
            var prior = holds.putIfAbsent(key, publication);
            if (prior != null && !prior.equals(publication)) {
                throw new SecurityException("Paimon hold owner already pinned another publication");
            }
        }
    }

    private void requireHeld(Authenticated authenticated, SnapshotPinOwner owner,
            PaimonRetainedPublication publication) {
        var key = new HoldKey(authenticated.identity(), owner);
        final PaimonRetainedPublication held;
        synchronized (holds) {
            held = holds.get(key);
        }
        if (held == null || !held.equals(publication)) {
            throw new SecurityException("Paimon operation requires the exact held publication owner");
        }
    }

    private void forget(Authenticated authenticated, SnapshotPinOwner owner) {
        var key = new HoldKey(authenticated.identity(), owner);
        synchronized (holds) {
            holds.remove(key);
        }
    }

    private Authenticated session(ConnectorSession session, String expectedTenant, boolean live) {
        if (session == null) throw denied("Paimon serving requires the original ConnectorSession");
        var tenant = session.getProperties().get("tenant_id");
        var user = session.getUser();
        if (tenant == null || tenant.isBlank() || user == null || user.isBlank()
                || !session.getCatalog().equals(Optional.of(descriptor.name()))
                || !tenant.equals(expectedTenant)) {
            throw denied("Paimon serving requires the authorized tenant, principal and catalog");
        }
        if (!"paimon".equals(descriptor.provider())
                || !MetaCatalogDeploymentProjection.managedPaimon(descriptor)) {
            throw denied("Paimon serving requires a managed serving Paimon deployment");
        }
        var owner = session.getQueryAuthority().orElseThrow(
                () -> denied("Paimon serving requires its admitted query owner"));
        if (owner.queryId() == null || owner.queryId().isBlank() || live && owner.isClosed()) {
            throw denied("Paimon serving requires a live original query owner");
        }
        var property = session.getProperties().get("queryId");
        if (property != null && !property.isBlank() && !property.equals(owner.queryId())) {
            throw denied("Paimon serving session query identity changed");
        }
        return new Authenticated(session, tenant, user, owner,
                new SessionIdentity(tenant, user, owner.queryId()));
    }

    private record SessionIdentity(String tenant, String principal, String queryId) {}

    private record HoldKey(SessionIdentity session, SnapshotPinOwner owner) {}

    private record Authenticated(ConnectorSession session, String tenant, String user,
            ConnectorQueryAuthority owner, SessionIdentity identity) {}

    private static boolean s3(String uri) {
        try {
            return "s3".equals(URI.create(uri).getScheme());
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private static AccessDeniedException denied(String message) {
        return new AccessDeniedException(message);
    }
}
