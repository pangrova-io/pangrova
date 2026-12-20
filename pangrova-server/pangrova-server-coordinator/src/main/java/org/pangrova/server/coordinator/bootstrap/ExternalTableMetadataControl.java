package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.FrozenRead;
import org.pangrova.protocol.catalog.ExternalPaimonReadQualification;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.catalog.postgresql.source.JdbcExternalTableMetadata;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.IcebergMixedReadQualification;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Host-owned fixed-format external metadata registration; separate from the Native data-plane role. */
final class ExternalTableMetadataControl {
    record Cohort(String provider, StorageType storage) {
        Cohort {
            if (provider == null || provider.isBlank() || (storage != StorageType.S3 && storage != StorageType.OSS)) {
                throw new IllegalArgumentException("External metadata requires its exact remote format cohort");
            }
        }
    }

    record Qualification(Cohort cohort, String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String serviceArtifactSha256, String loaderClosureSha256, long totalObservationBytes,
            Optional<ExternalIcebergInventoryFiles.Document> inventory) {
        Qualification(Cohort cohort, String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
                String serviceArtifactSha256, String loaderClosureSha256, long totalObservationBytes) {
            this(cohort, coordinatorArtifactSha256, acceptanceEvidenceSha256, serviceArtifactSha256,
                    loaderClosureSha256, totalObservationBytes, Optional.empty());
        }
        Qualification {
            Objects.requireNonNull(cohort);
            Objects.requireNonNull(inventory);
            if (!Sha256Digests.isSha256Hex(coordinatorArtifactSha256)
                    || !Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                    || !Sha256Digests.isSha256Hex(serviceArtifactSha256)
                    || !Sha256Digests.isSha256Hex(loaderClosureSha256) || totalObservationBytes < 2
                    || totalObservationBytes > 2 * ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
                throw new IllegalArgumentException(
                        "External metadata registration requires independent exact evidence");
            }
        }

        void requireArtifact(ConnectorServiceLease.ArtifactIdentity actual) {
            if (!Sha256Digests.equalSha256(serviceArtifactSha256, actual.serviceArtifactSha256())
                    || !Sha256Digests.equalSha256(loaderClosureSha256, actual.loaderClosureSha256())) {
                throw new IllegalStateException("External metadata format differs from its accepted isolated artifact");
            }
        }
    }

    record Dependencies(Supplier<ConnectorServiceAccess> formats,
            Function<SourceCatalogDeployment, JdbcManagedSourceCatalog> catalogs,
            SecretResolver secrets, ExternalRegistrationQuery queries) {
        Dependencies {
            Objects.requireNonNull(formats);
            Objects.requireNonNull(catalogs);
            Objects.requireNonNull(secrets);
            Objects.requireNonNull(queries);
        }
    }

    private final Map<Cohort, Qualification> qualifications;
    private final Dependencies dependencies;
    private final Optional<TrustedExternalIcebergReadPlanning> readPlanning;

    ExternalTableMetadataControl(String coordinatorArtifact, Map<Cohort, Qualification> qualifications,
            Dependencies dependencies) {
        this(coordinatorArtifact, qualifications, dependencies, Optional.empty());
    }

    ExternalTableMetadataControl(String coordinatorArtifact, Map<Cohort, Qualification> qualifications,
            Dependencies dependencies, Optional<TrustedExternalIcebergReadPlanning> readPlanning) {
        this.readPlanning = Objects.requireNonNull(readPlanning);
        this.qualifications = Map.copyOf(qualifications);
        this.dependencies = Objects.requireNonNull(dependencies);
        this.qualifications.forEach((cohort, role) -> {
            if (!cohort.equals(role.cohort())
                    || !Sha256Digests.equalSha256(coordinatorArtifact, role.coordinatorArtifactSha256())) {
                throw new IllegalArgumentException("External metadata role belongs to another installed release");
            }
        });
    }

    void requireReadPlanning(ExternalIcebergReadSnapshot selected, long budget) {
        try (var lease = acquireFormat("iceberg")) {
            requireReadPlanning(selected, budget, lease.requireIsolatedArtifactIdentity());
        }
    }

    private void requireReadPlanning(ExternalIcebergReadSnapshot selected, long budget,
            ConnectorServiceLease.ArtifactIdentity actual) {
        if (resolvedBudget(selected, actual).planningBytes() != budget) {
            throw new SecurityException("External Iceberg planning differs from its signed V161 bytes");
        }
    }

    private TrustedExternalIcebergReadPlanning.Budget resolvedBudget(ExternalIcebergReadSnapshot selected,
            ConnectorServiceLease.ArtifactIdentity actual) {
        var planning = readPlanning.orElseThrow(() ->
                new IllegalStateException("No independent external Iceberg planning release"));
        var registered = qualifications.get(new Cohort("iceberg", StorageType.OSS));
        if (registered == null || registered.inventory().isEmpty()) {
            throw new IllegalStateException("External Iceberg planning needs its original signed inventory");
        }
        registered.requireArtifact(actual);
        var fingerprint = Sha256Digests.sha256Hex((actual.serviceArtifactSha256()
                + ":" + actual.loaderClosureSha256()).getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        return planning.resolve(selected, fingerprint);
    }

    /** Check all explicitly selected installed artifacts before opening any serving catalog handles. */
    void requireInstalledArtifacts() {
        qualifications.forEach((cohort, role) -> {
            try (var lease = acquireFormat(cohort.provider())) {
                role.requireArtifact(lease.requireIsolatedArtifactIdentity());
            }
        });
    }

    private ConnectorServiceLease<ExternalTableMetadataFormat> acquireFormat(String provider) {
        return dependencies.formats().get().acquireService(provider, ExternalTableMetadataFormat.class).orElseThrow(
                () -> new IllegalStateException("The selected external metadata role has no installed format service"));
    }

    Optional<ExternalIcebergReadDiscovery> forReadDiscovery(
            CatalogDescriptor catalog) {
        if (!"iceberg".equals(catalog.provider())
                || !catalog.properties().containsKey("external_read_root")) return Optional.empty();
        return Optional.of(new FrozenDiscovery(catalog));
    }

    private final class FrozenDiscovery implements ExternalIcebergReadDiscovery {
        private final CatalogDescriptor catalog;

        FrozenDiscovery(CatalogDescriptor catalog) { this.catalog = catalog; }

        @Override
        public Optional<ExternalIcebergReadSnapshot> find(ConnectorSession session, SchemaTableName table,
                ConnectorReadDiscovery.SelectCheck check) {
            try {
                return readIcebergHint(catalog, session, table, check);
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot reselect the original external Iceberg registry", failure);
            }
        }

        @Override
        public ExternalTableMetadataFormat.FrozenRead plan(ConnectorSession session, SchemaTableName table,
                ConnectorReadDiscovery.SelectCheck check, ConnectorReadSelection selection,
                SplitPlanningBudget budget) {
            var frozen = find(session, table, check).orElseThrow(
                    () -> new IllegalStateException("Missing original external Iceberg registration"));
            if (selection.snapshotId().orElse(0) != frozen.snapshot()
                    || !ExternalIcebergReadSnapshot.hasRegistration(selection, frozen.registrationSha256())) {
                throw new SecurityException("External Iceberg registration changed before split planning");
            }
            TrustedExternalIcebergReadPlanning.Budget signed;
            try (var artifact = acquireFormat(catalog.provider())) {
                signed = resolvedBudget(frozen, artifact.requireIsolatedArtifactIdentity());
            }
            return readUnchecked(() -> planFrozenIcebergRead(catalog, session, table, check, frozen,
                    selection.handle(), budget, signed.footerBytes(), signed.planningBytes()));
        }

        @Override
        public ConnectorReadSelection bindDeclaration(ConnectorSession session, SchemaTableName table,
                ConnectorReadDiscovery.SelectCheck check, ExternalIcebergReadSnapshot selected) {
            try {
                return readIcebergDeclaration(catalog, session, table, check, selected);
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot bind the original external Iceberg declaration", failure);
            }
        }
    }

    Optional<ExternalSourceRegistrationService> forCatalog(CatalogDescriptor catalog) {
        if (qualifications.keySet().stream().noneMatch(cohort -> cohort.provider().equals(catalog.provider()))) {
            return Optional.empty();
        }
        var storage = StorageObjectScope.remoteProvider(catalog.properties().get("external_read_root"));
        var role = storage.map(type -> qualifications.get(new Cohort(catalog.provider(), type)));
        return role.map(qualified -> new Registry(catalog, qualified, catalog(catalog)));
    }

    private JdbcManagedSourceCatalog catalog(CatalogDescriptor catalog) {
        return dependencies.catalogs().apply(new SourceCatalogDeployment(
                catalog.name(), catalog.incarnationId(), catalog.revision()));
    }

    private Optional<org.pangrova.protocol.catalog.ExternalLanceReadQualification> lanceRead = Optional.empty();

    void installLanceRead(org.pangrova.protocol.catalog.ExternalLanceReadQualification role) {
        if (lanceRead.isPresent()) throw new IllegalStateException("External Lance read role already installed");
        lanceRead = Optional.of(role);
    }

    Optional<org.pangrova.protocol.catalog.ExternalLanceReadQualification> lanceReader() { return lanceRead; }

    Optional<ExternalRegistrationReadDiscovery> forLanceRead(CatalogDescriptor catalog) {
        return lanceRead.filter(role -> "lance".equals(catalog.provider())
                && catalog.name().equals(role.inventory().deployment().catalog()))
                .map(role -> new ExternalLancePlanning(role, catalog, catalog(catalog), dependencies.queries()));
    }

    private Optional<ExternalPaimonReadQualification> paimonRead = Optional.empty();

    void installPaimonRead(ExternalPaimonReadQualification role) {
        if (paimonRead.isPresent() || !qualifications.containsKey(new Cohort("paimon", StorageType.OSS))) {
            throw new IllegalStateException("External Paimon reads require the signed original OSS format");
        }
        paimonRead = Optional.of(role);
    }

    Optional<ExternalPaimonReadQualification> paimonReader() { return paimonRead; }

    private final class Registry implements ExternalSourceRegistrationService, ExternalRegistrationReadDiscovery {
        private final CatalogDescriptor catalog;
        private final Qualification role;
        private final JdbcManagedSourceCatalog source;

        private Registry(CatalogDescriptor catalog, Qualification role, JdbcManagedSourceCatalog source) {
            this.catalog = catalog;
            this.role = role;
            this.source = source;
        }

        @Override public Optional<ConnectorReadSelection> declaration(ConnectorSession session, SchemaTableName table,
                ConnectorReadDiscovery.SelectCheck check) {
            if (paimonRead.isEmpty() || !role.cohort().equals(new Cohort("paimon", StorageType.OSS))) {
                return Optional.empty();
            }
            var original = paimonRead.orElseThrow().selected().inventory();
            if (!catalog.name().equals(original.deployment().catalog()) || !table.equals(original.key().table())
                    || !original.key().equals(ExternalRegistrationQuery.sessionKey(catalog, session, table))) {
                return Optional.empty();
            }
            check.require(session, original.table());
            if (source.loadExternal(original.key()).isEmpty()) return Optional.empty();
            return Optional.of(readPaimon(session, table, check, SplitPlanningBudget.standard(), true).selection());
        }

        @Override public FrozenRead plan(ConnectorSession session, SchemaTableName table,
                ConnectorReadDiscovery.SelectCheck check, ConnectorReadSelection selection,
                SplitPlanningBudget budget) {
            if (!selection.sourceIdentity().equals(paimonRead.orElseThrow().selected().sourceIdentity())) {
                throw new SecurityException("The selected external Paimon inventory changed");
            }
            var actual = readPaimon(session, table, check, budget, false);
            if (!selection.equals(actual.selection())) {
                throw new SecurityException("External Paimon declaration changed");
            }
            return actual;
        }

        private FrozenRead readPaimon(ConnectorSession session, SchemaTableName table,
                ConnectorReadDiscovery.SelectCheck check, SplitPlanningBudget budget, boolean declaration) {
            var selected = paimonRead.orElseThrow().selected();
            var inventory = selected.inventory();
            var key = ExternalRegistrationQuery.sessionKey(catalog, session, table);
            if (!key.equals(inventory.key()) || !catalog.name().equals(inventory.deployment().catalog())
                    || !role.cohort().equals(new Cohort("paimon", StorageType.OSS))) {
                throw new SecurityException("External Paimon requires its original relation and tenant");
            }
            check.require(session, inventory.table());
            var owner = dependencies.queries().requireReadOwner(catalog, session, key);
            var row = source.loadExternal(key).orElseThrow();
            var definition = readUnchecked(() -> ExternalPaimonPlanning.requireActive(inventory, catalog, row));
            Runnable current = () -> {
                owner.run();
                check.require(session, inventory.table());
                if (source.loadExternal(key).filter(row::sameRegistration).isEmpty()) {
                    throw new SecurityException("External Paimon registration is no longer active");
                }
            };
            current.run();
            var host = ConnectorServiceLease.captureHostContext();
            try (var artifact = acquireFormat("paimon")) {
                role.requireArtifact(artifact.requireIsolatedArtifactIdentity());
                var location = ossRoute(catalog, key, inventory.externalRoot(), inventory.metadata().get(0).uri());
                try (var providers = org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(
                        location.profile())) {
                    var windows = new ExternalPaimonPlanning(inventory, providers.accessor(location.profile()),
                            location, budget, current, declaration);
                    ExternalTableMetadataFormat.MetadataReader reader =
                            (uri, limit) -> host.call(() -> readUnchecked(() -> windows.read(uri, limit)));
                    var result = artifact.call(format -> readUnchecked(() -> declaration
                            ? new FrozenRead(format.bindExternalPaimon(selected, reader), List.of())
                            : format.planExternalPaimon(selected, definition, reader, budget)));
                    role.requireArtifact(artifact.requireIsolatedArtifactIdentity());
                    current.run();
                    if (!selected.sourceIdentity().equals(result.selection().sourceIdentity())
                            || result.selection().snapshotId().orElse(0) != inventory.snapshot()
                            || !result.selection().declaration().requireExactDeclaration().table().equals(table)) {
                        throw new SecurityException("External Paimon selection lost its V161 original");
                    }
                    return result;
                }
            }
        }

        @Override public void register(ConnectorSession session, SchemaTableName table, String location, long version) {
            var key = ExternalRegistrationQuery.sessionKey(catalog, session, table);
            var original = dependencies.queries().open(catalog, session, key);
            original.requireRegister(location, version);
            original.requireCurrent().run();
            var existing = source.loadExternal(key);
            String externalRoot = catalog.properties().get("external_read_root");
            var route = role.cohort().storage() == StorageType.S3 ? s3Route(catalog, key, externalRoot, location)
                    : ossRoute(catalog, key, externalRoot, location);
            var owner = new JdbcExternalTableMetadata.Owner(original.anchor(),
                    original.requireCurrent(), original.requireLocal());
            var registry = source.externalTableMetadata();
            try {
                var inventory = role.inventory();
                var signedId = inventory.isPresent() ? registry.readClosureRegistrationId(key, location, version,
                        inventory.orElseThrow().bytes(), inventory.orElseThrow().sha256()) : Optional.<String>empty();
                String registrationId = signedId.orElseGet(() -> existing.map(value -> value.registrationId())
                        .orElseGet(() -> UUID.randomUUID().toString()));
                var intent = new JdbcExternalTableMetadata.Intent(key, registrationId, catalog.provider(), externalRoot,
                        location, version, route, role.totalObservationBytes(), original.deadline());
                try (var lease = acquireFormat(catalog.provider())) {
                    role.requireArtifact(lease.requireIsolatedArtifactIdentity());
                    var format = observer(lease, role);
                    var registered = signedId.isPresent()
                            ? registry.observeAndRegisterReadClosure(intent, format, owner,
                                    inventory.orElseThrow().bytes(), inventory.orElseThrow().sha256())
                            : registry.observeAndRegister(intent, format, owner);
                    if (!key.equals(registered.key()) || !registrationId.equals(registered.registrationId())
                            || registered.version() != version || registered.originRevision() != catalog.revision()) {
                        throw new IllegalStateException("External metadata returned a different original registration");
                    }
                }
                original.requireCurrent().run();
            } catch (IOException failed) {
                throw new UncheckedIOException("Cannot observe the original external table metadata", failed);
            }
        }

        @Override public void unregister(ConnectorSession session, SchemaTableName table) {
            var key = ExternalRegistrationQuery.sessionKey(catalog, session, table);
            var original = dependencies.queries().open(catalog, session, key);
            original.requireUnregister();
            original.requireCurrent().run();
            var registration = source.loadExternal(key).orElseThrow(
                    () -> new IllegalStateException("External table is not registered"));
            try {
                source.externalTableMetadata().requireRetirement(registration, catalog.provider());
            } catch (IOException failed) {
                throw new UncheckedIOException("Cannot decode the original external table registration", failed);
            }
            source.unregisterExternal(registration, original.anchor(), original.requireLocal());
        }
    }

    private static ExternalTableMetadataFormat observer(ConnectorServiceLease<ExternalTableMetadataFormat> lease,
            Qualification role) {
        return new LeasedObservationFormat(lease, role, ConnectorServiceLease.captureHostContext());
    }

    private record LeasedObservationFormat(ConnectorServiceLease<ExternalTableMetadataFormat> lease,
            Qualification role, ConnectorServiceLease.HostContext host) implements ExternalTableMetadataFormat {
        @Override
        public Observation observe(Selection selection, MetadataReader reader) throws IOException {
            try {
                var result = lease.call(format -> {
                    try {
                        return format.observe(selection, boundedHost(reader));
                    } catch (IOException failed) {
                        throw new UncheckedIOException(failed);
                    }
                });
                role.requireArtifact(lease.requireIsolatedArtifactIdentity());
                return result;
            } catch (UncheckedIOException failed) {
                throw failed.getCause();
            }
        }

        @Override
        public void verifyReadClosure(Selection selection, Observation metadata, long sequence,
                Map<String, MetadataReceipt> roster, MetadataReader reader) throws IOException {
            if (role.inventory().isEmpty()) throw new IOException("No signed external Iceberg read inventory");
            try {
                lease.call(format -> {
                    try {
                        format.verifyReadClosure(selection, metadata, sequence, roster, boundedHost(reader));
                        return null;
                    } catch (IOException failed) {
                        throw new UncheckedIOException(failed);
                    }
                });
                role.requireArtifact(lease.requireIsolatedArtifactIdentity());
            } catch (UncheckedIOException failed) {
                throw failed.getCause();
            }
        }

        private MetadataReader boundedHost(MetadataReader reader) {
            return (uri, limit) -> host.call(() -> {
                try {
                    return reader.read(uri, limit);
                } catch (IOException failed) {
                    throw new UncheckedIOException(failed);
                }
            });
        }
    }

    Optional<org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot> readIcebergHint(
            CatalogDescriptor catalog, ConnectorSession session, SchemaTableName table,
            org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck authorized) throws IOException {
        if (!"iceberg".equals(catalog.provider())) return Optional.empty();
        var key = ExternalRegistrationQuery.sessionKey(catalog, session, table);
        var resolved = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                catalog.name(), table.schema(), table.table());
        Objects.requireNonNull(authorized).require(session, resolved);
        var original = dependencies.queries().requireReadOwner(catalog, session, key);
        var selected = catalog(catalog).externalTableMetadata().selectReadClosure(key);
        original.run();
        return selected;
    }

    private ConnectorReadSelection readIcebergDeclaration(CatalogDescriptor catalog, ConnectorSession session,
            SchemaTableName table, ConnectorReadDiscovery.SelectCheck authorized, ExternalIcebergReadSnapshot selected)
            throws IOException {
        var name = new QualifiedTableName(catalog.name(), table.schema(), table.table());
        Objects.requireNonNull(authorized).require(session, name);
        var key = ExternalRegistrationQuery.sessionKey(catalog, session, table);
        var owner = dependencies.queries().requireReadOwner(catalog, session, key);
        Runnable current = () -> {
            authorized.require(session, name);
            owner.run();
        };
        current.run();
        if (readPlanning.isEmpty()) {
            throw new UnsupportedOperationException("External Iceberg requires its qualified original planning route");
        }
        var host = ConnectorServiceLease.captureHostContext();
        try (var artifact = acquireFormat(catalog.provider())) {
            var actual = artifact.requireIsolatedArtifactIdentity();
            var budget = resolvedBudget(selected, actual);
            var checkCurrent = exactReadFence(catalog, key, selected, current);
            checkCurrent.run();
            try (var objects = openOriginalRead(catalog, key, selected, budget.declarationBytes(), checkCurrent)) {
                var bound = artifact.call(format -> readUnchecked(() -> format.bindFrozenIcebergDeclaration(
                        selected, (uri, limit) -> host.call(() -> readUnchecked(
                                () -> objects.readDeclaration(uri, limit))),
                        identity -> host.callback(checkCurrent).run())));
                if (!budget.equals(resolvedBudget(selected, artifact.requireIsolatedArtifactIdentity()))
                        || bound.snapshotId().orElse(0) != selected.snapshot()
                        || bound.schemaIdentity().isEmpty() || bound.physicalOwner().isPresent()
                        || bound.statisticsVersion().isPresent()) {
                    throw new IllegalStateException("External Iceberg declaration lost its exact original identity");
                }
                checkCurrent.run();
                return bound;
            }
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    /** Internal artifact-scoped planning only. The caller must separately admit the original Native Worker. */
    ExternalTableMetadataFormat.FrozenRead planFrozenIcebergRead(CatalogDescriptor catalog, ConnectorSession session,
            SchemaTableName table, ConnectorReadDiscovery.SelectCheck authorized, ExternalIcebergReadSnapshot selected,
            ConnectorTableHandle selector, SplitPlanningBudget budget, int footerBytes, long readBytes)
            throws IOException {
        if (!"iceberg".equals(catalog.provider())) {
            throw new SecurityException("External Iceberg planning requires its original format");
        }
        var name = new QualifiedTableName(catalog.name(), table.schema(), table.table());
        Objects.requireNonNull(authorized).require(session, name);
        var key = ExternalRegistrationQuery.sessionKey(catalog, session, table);
        var owner = dependencies.queries().requireReadOwner(catalog, session, key);
        Runnable current = () -> {
            authorized.require(session, name);
            owner.run();
        };
        current.run();
        String root = catalog.properties().get("external_read_root");
        var declaration = new SourceCatalogDeclaration(selected.deployment(), catalog.provider(),
                catalog.properties(), catalog.allowedTenants(), catalog.storageContract());
        var host = ConnectorServiceLease.captureHostContext();
        try (var artifact = acquireFormat(catalog.provider())) {
            var signed = resolvedBudget(selected, artifact.requireIsolatedArtifactIdentity());
            if (signed.planningBytes() != readBytes || signed.footerBytes() != footerBytes) {
                throw new SecurityException("External Iceberg split planning differs from its signed V161 budget");
            }
            try (var objects = openReadPlanning(catalog, key, selected, readBytes, current,
                    artifact.requireIsolatedArtifactIdentity())) {
                var result = artifact.call(format -> readUnchecked(() -> format.planFrozenIcebergRead(
                        selected, declaration, selector, root, budget, footerBytes,
                        (receipt, offset, length) -> host.call(() -> readUnchecked(
                                () -> objects.read(receipt, offset, length))),
                        identity -> host.callback(current).run())));
                requireReadPlanning(selected, readBytes, artifact.requireIsolatedArtifactIdentity());
                current.run();
                if (catalog(catalog).externalTableMetadata().selectReadClosure(key, selected.snapshot())
                        .filter(selected::equals).isEmpty()) {
                    throw new IllegalStateException("External Iceberg registration changed before returning the plan");
                }
                var binding = result.selection();
                if (binding.snapshotId().orElse(0) != selected.snapshot()
                        || binding.physicalOwner().isPresent() || binding.statisticsVersion().isPresent()) {
                    throw new IllegalStateException("Planned external Iceberg selection changed its original identity");
                }
                budget.check(result.splits().size());
                requireFrozenSplitReceipts(result.splits(), selected, declaration, root);
                return result;
            }
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    private static <T> T readUnchecked(ExactRead<T> read) {
        try {
            return read.get();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    @FunctionalInterface
    private interface ExactRead<T> {
        T get() throws IOException;
    }

    /**
     * Checks the current V161 row against the original issued task, without opening a connector or storage.
     * The key must be taken from the protected, post-policy SELECT relation, not parsed from a wire source name.
     */
    void requireCurrentIssuedIcebergRead(CatalogRegistry catalogs, ExecutionAnchor anchor, TaskRequest issued)
            throws IOException {
        if (issued.getSplitsList().stream().anyMatch(split ->
                split.getFileDetail().getScanPartition().hasExternalLance())) {
            var proof = lanceRead.orElseThrow();
            var selected = proof.inventory();
            var source = proof.requireTask(issued, proof.worker());
            var security = issued.getSecurity();
            var name = selected.deployment().catalog();
            long version = selected.registration().version();
            var scope = requireOriginalIssuedTable(anchor, security, name, source.getSourceId(),
                    version, selected.registrationSha256());
            if (!selected.table().equals(scope)) throw new SecurityException("External Lance relation changed");
            var descriptor = catalogs.requireVisibleDescriptor(name, security.getTenantId());
            new ExternalLancePlanning(proof, descriptor, catalog(descriptor), dependencies.queries()).requireActive();
            if (!scope.equals(requireOriginalIssuedTable(anchor, security, name, source.getSourceId(),
                    version, selected.registrationSha256()))) {
                throw new SecurityException("Original external Lance policy binding changed");
            }
            return;
        }
        if (issued.getSplitsList().stream().anyMatch(DataSplit::hasExternalPaimonRead)) {
            var proof = paimonRead.orElseThrow();
            var selected = proof.selected().inventory();
            var source = proof.requireTask(issued, proof.worker());
            var security = issued.getSecurity();
            var name = selected.deployment().catalog();
            var scope = requireOriginalIssuedTable(anchor, security, name, source.getSourceId(),
                    selected.snapshot(), selected.registrationSha256());
            if (!selected.table().equals(scope)) throw new SecurityException("External Paimon relation changed");
            var descriptor = catalogs.requireVisibleDescriptor(name, security.getTenantId());
            ExternalPaimonPlanning.requireActive(selected, descriptor,
                    catalog(descriptor).loadExternal(selected.key()).orElseThrow());
            if (!scope.equals(requireOriginalIssuedTable(anchor, security, name, source.getSourceId(),
                    selected.snapshot(), selected.registrationSha256()))) {
                throw new SecurityException("Original external Paimon policy binding changed");
            }
            return;
        }
        var source = IcebergMixedReadQualification.requireExternalAdmissionShape(issued);
        var security = issued.getSecurity();
        var marker = source.getExternalIcebergRead();
        var catalog = source.getCatalog().getCatalogName();
        var snapshot = source.getFileDetail().getIceberg().getSnapshotId();
        var registrationSha256 = HexFormat.of().formatHex(marker.getRegistrationSha256().toByteArray());
        var scope = requireOriginalIssuedTable(anchor, security, catalog, source.getSourceId(),
                snapshot, registrationSha256);
        var descriptor = catalogs.requireVisibleDescriptor(scope.catalog(), security.getTenantId());
        var key = new SourceTableKey(security.getTenantId(), new SchemaTableName(scope.schema(), scope.table()));
        requireCurrentIssuedIcebergRead(descriptor, key, issued, source);
        if (!scope.equals(requireOriginalIssuedTable(anchor, security, catalog, source.getSourceId(),
                snapshot, registrationSha256))) {
            throw new SecurityException("Original policy-protected external Iceberg relation changed");
        }
    }

    private QualifiedTableName requireOriginalIssuedTable(ExecutionAnchor anchor,
            org.pangrova.protocol.v2.SecurityContext security, String catalog, String source,
            long snapshot, String registrationSha256) {
        return dependencies.queries().requireIssuedReadTable(anchor, security.getTenantId(), security.getPrincipal(),
                catalog, source, snapshot, registrationSha256);
    }

    private void requireCurrentIssuedIcebergRead(CatalogDescriptor catalog, SourceTableKey originalKey,
            TaskRequest issued, DataSplit source) throws IOException {
        if (!"iceberg".equals(catalog.provider()) || !catalog.allowedTenants().isEmpty()
                && !catalog.allowedTenants().contains(originalKey.tenant())) {
            throw new SecurityException("External Iceberg issuance requires its original authorized catalog");
        }
        var declaration = new SourceCatalogDeclaration(
                new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision()),
                catalog.provider(), catalog.properties(), catalog.allowedTenants(), catalog.storageContract());
        long snapshot = requireOriginalExternalSelection(originalKey, declaration, issued, source);
        var current = catalog(catalog).externalTableMetadata().selectReadClosure(originalKey, snapshot)
                .orElseThrow(() -> new IllegalStateException("Original external Iceberg registration is unavailable"));
        requireIssuedIcebergReceipts(issued.getSplitsList(), originalKey, current, declaration);
    }

    private static long requireOriginalExternalSelection(SourceTableKey originalKey,
            SourceCatalogDeclaration catalog, TaskRequest issued, DataSplit source) {
        var deployment = catalog.deployment();
        var key = originalKey.table();
        var bound = source.getCatalog();
        long snapshot = source.getFileDetail().getIceberg().getSnapshotId();
        if (!originalKey.tenant().equals(issued.getSecurity().getTenantId())
                || !(deployment.catalog() + "." + key.schema() + "." + key.table()).equals(source.getSourceId())
                || snapshot <= 0 || !Long.toString(snapshot).equals(source.getSourceSnapshot())
                || !deployment.catalog().equals(bound.getCatalogName())
                || !deployment.incarnation().equals(bound.getCatalogIncarnationId())
                || deployment.revision() != bound.getCatalogRevision()
                || !catalog.provider().equals(bound.getConnectorProvider())
                || !CatalogDeploymentFingerprint.matches(bound.getConfigurationFingerprint(), catalog)) {
            throw new SecurityException("External Iceberg issuance differs from its original authorized relation");
        }
        return snapshot;
    }

    static void requireIssuedIcebergReceipts(List<DataSplit> splits, SourceTableKey originalKey,
            ExternalIcebergReadSnapshot stored, SourceCatalogDeclaration catalog) {
        var root = catalog.properties().get("external_read_root");
        if (splits.isEmpty() || !"iceberg".equals(catalog.provider()) || root == null || root.isBlank()
                || !originalKey.equals(stored.key()) || !catalog.deployment().equals(stored.deployment())) {
            throw new IllegalStateException("External Iceberg issuance differs from its current registration");
        }
        requireFrozenDataSplitReceipts(splits, stored, catalog, root);
    }

    static void requireFrozenSplitReceipts(List<ConnectorSplit> splits, ExternalIcebergReadSnapshot selected,
            SourceCatalogDeclaration catalog, String root) {
        requireFrozenDataSplitReceipts(splits.stream().map(CanonicalConnectorSplit::from).toList(),
                selected, catalog, root);
    }

    private static void requireFrozenDataSplitReceipts(List<DataSplit> splits, ExternalIcebergReadSnapshot selected,
            SourceCatalogDeclaration catalog, String root) {
        var originals = selected.members().stream().collect(Collectors.toUnmodifiableMap(
                ExternalTableMetadataFormat.MetadataReceipt::uri, Function.identity()));
        var deployment = selected.deployment();
        var table = selected.key().table();
        String source = deployment.catalog() + "." + table.schema() + "." + table.table();
        String snapshot = Long.toString(selected.snapshot());
        var rows = new HashSet<String>();
        for (var data : splits) {
            var revision = ExactSourceReadContract.inspectExternalIcebergMixedCandidate(data);
            var marker = data.getExternalIcebergRead();
            var bound = data.getCatalog();
            var exact = originals.get(data.getOpaqueLocation());
            if (!root.equals(marker.getExternalRoot())
                    || !selected.registrationId().equals(marker.getRegistrationId())
                    || !Sha256Digests.equalSha256(selected.registrationSha256(),
                            HexFormat.of().formatHex(marker.getRegistrationSha256().toByteArray()))
                    || !source.equals(data.getSourceId()) || !snapshot.equals(data.getSourceSnapshot())
                    || !selected.tableRoot().equals(data.getIcebergExactTableRoot())
                    || !deployment.catalog().equals(bound.getCatalogName())
                    || !deployment.incarnation().equals(bound.getCatalogIncarnationId())
                    || deployment.revision() != bound.getCatalogRevision()
                    || !catalog.provider().equals(bound.getConnectorProvider())
                    || !CatalogDeploymentFingerprint.matches(bound.getConfigurationFingerprint(), catalog)
                    || revision.provider() != StorageType.OSS
                    || !selected.storageScopeSha256().equals(revision.scopeSha256())
                    || exact == null || !exact.revision().equals(revision)
                    || !rows.add(data.getOpaqueLocation())) {
                throw new IllegalStateException("External Iceberg data split differs from its frozen registration");
            }
            for (var delete : data.getFileDetail().getIceberg().getDeleteFilesList()) {
                var expected = originals.get(delete.getOpaqueLocation());
                var original = delete.hasPositionDependency() ? delete.getPositionDependency().getOriginalRevision()
                        : delete.getEqualityDependency().getOriginalRevision();
                var sha = delete.hasPositionDependency() ? delete.getPositionDependency().getContentSha256()
                        : delete.getEqualityDependency().getContentSha256();
                if (expected == null || !expected.revision().equals(ObjectRevisionCodec.decode(original))
                        || !Sha256Digests.equalSha256(expected.sha256(),
                                HexFormat.of().formatHex(sha.toByteArray()))) {
                    throw new IllegalStateException("External Iceberg delete differs from its original roster receipt");
                }
            }
        }
    }

    ExternalIcebergPlanningLease openReadPlanning(CatalogDescriptor catalog, SourceTableKey key,
            ExternalIcebergReadSnapshot selected, long budget, Runnable requireOriginalRead) throws IOException {
        Objects.requireNonNull(requireOriginalRead).run();
        try (var artifact = acquireFormat("iceberg")) {
            return openReadPlanning(catalog, key, selected, budget, requireOriginalRead,
                    artifact.requireIsolatedArtifactIdentity());
        }
    }

    private ExternalIcebergPlanningLease openReadPlanning(CatalogDescriptor catalog, SourceTableKey key,
            ExternalIcebergReadSnapshot selected, long budget, Runnable requireOriginalRead,
            ConnectorServiceLease.ArtifactIdentity artifact) throws IOException {
        var current = exactReadFence(catalog, key, selected, requireOriginalRead);
        current.run();
        requireReadPlanning(selected, budget, artifact);
        return openOriginalRead(catalog, key, selected, budget, current);
    }

    private Runnable exactReadFence(CatalogDescriptor catalog, SourceTableKey key,
            ExternalIcebergReadSnapshot selected, Runnable requireOriginalRead) throws IOException {
        Objects.requireNonNull(requireOriginalRead).run();
        var deployment = new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision());
        if (!selected.key().equals(key) || !selected.deployment().equals(deployment)) {
            throw new SecurityException("External Iceberg planning no longer matches its original read selection");
        }
        var registry = catalog(catalog).externalTableMetadata();
        return () -> {
            requireOriginalRead.run();
            try {
                if (registry.selectReadClosure(key, selected.snapshot()).filter(selected::equals).isEmpty()) {
                    throw new IllegalStateException("External Iceberg read registration changed before object access");
                }
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        };
    }

    private ExternalIcebergPlanningLease openOriginalRead(CatalogDescriptor catalog, SourceTableKey key,
            ExternalIcebergReadSnapshot selected, long budget, Runnable current) {
        current.run();
        String root = catalog.properties().get("external_read_root");
        var location = ossRoute(catalog, key, root, selected.metadataUri());
        var owner = org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(location.profile());
        try {
            return new ExternalIcebergPlanningLease(selected, root, location, owner, budget, current);
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    private ObjectLocation s3Route(CatalogDescriptor catalog, SourceTableKey key, String externalRoot,
            String metadataUri) {
        var properties = catalog.properties();
        StorageObjectScope.object("s3", externalRoot, metadataUri);
        CatalogStorageRoutingContract.requireS3Routing(properties);
        String prefix = "native.storage.s3.";
        String tenant = key.tenant();
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", secret(properties.get(prefix + "access-key"), tenant));
        credentials.put("secret-access-key", secret(properties.get(prefix + "secret-key"), tenant));
        String token = properties.getOrDefault(prefix + "security-token", "");
        if (!token.isEmpty()) credentials.put("session-token", secret(token, tenant));
        return ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.S3, externalRoot,
                properties.get(prefix + "endpoint"), properties.get(prefix + "region"), credentials,
                Map.of("path-style-access", properties.get(prefix + "path-style-access")));
    }

    private ObjectLocation ossRoute(CatalogDescriptor catalog, SourceTableKey key, String externalRoot,
            String metadataUri) {
        StorageObjectScope.object("oss", externalRoot, metadataUri);
        return ExternalOssMetadataLocation.forRoot(catalog.properties(), dependencies.secrets(), key.tenant(),
                externalRoot, JdbcExternalTableMetadata.PROFILE);
    }

    private String secret(String template, String tenant) {
        String value = SecretTemplates.resolve(dependencies.secrets(), template, tenant);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("External metadata requires its original configured credentials");
        }
        return value;
    }
}
