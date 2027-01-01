package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.ExternalRegistrationClient;
import org.pangrova.metastore.client.ExternalRegistrationClient.Purpose;
import org.pangrova.metastore.client.ExternalRegistrationClient.Registration;
import org.pangrova.metastore.client.ExternalRegistrationClient.Scope;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Applied;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Missing;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.ExternalSnapshot;
import org.pangrova.parser.api.ast.statement.ExternalTableStatement;
import org.pangrova.protocol.catalog.LanceExternalManifestCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.LanceExternalManifestObservationRequest;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.ExternalLanceRegistry.ExternalLanceRegistration;
import org.pangrova.server.coordinator.bootstrap.ExternalLanceRegistry.OriginalOwner;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/** Metadata-only external registration. Worker qualification grants neither SELECT nor object ownership. */
record MetaExternalRegistrationTask(CoordinatorMetaCatalogAuthority catalogs,
        MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Deployment deployment) implements MetadataTask<ExternalTableStatement> {
    @FunctionalInterface
    interface Metadata {
        ExternalTableMetadataControl bind(ExternalMetadataObservation observation);
    }

    record Deployment(Map<StorageType, ExternalLanceReleaseAuthority> roles,
            Supplier<List<WorkerInfo>> workers, Supplier<NativeDatasetControlClient> client,
            Optional<Metadata> metadata) {
        Deployment {
            roles = Map.copyOf(roles);
        }

        static Deployment enroll(List<TrustedExternalLanceRegistration.Enrollment> roles, Duration timeout,
                ExternalLanceReleaseAuthority.Dependencies dependencies, Supplier<List<WorkerInfo>> workers,
                Supplier<NativeDatasetControlClient> client) {
            var byProvider = new EnumMap<StorageType, ExternalLanceReleaseAuthority>(StorageType.class);
            for (var role : roles) {
                var release = role.authority(timeout, dependencies, Clock.systemUTC());
                if (byProvider.putIfAbsent(role.qualification().storage(), release) != null) {
                    throw new IllegalStateException("Duplicate external Lance provider release");
                }
            }
            return new Deployment(byProvider, workers, client, Optional.empty());
        }

        Deployment withMetadata(Metadata control) {
            return new Deployment(roles, workers, client, Optional.of(control));
        }

        Optional<ExternalLanceReleaseAuthority> role(CatalogDescriptor descriptor) {
            if (!"lance".equals(descriptor.provider())) return Optional.empty();
            return StorageObjectScope.remoteProvider(descriptor.properties().get("external_read_root")).map(roles::get);
        }
    }

    @Override
    public StatementResult execute(ExternalTableStatement statement, StatementExecutionContext context) {
        var parts = statement.tableName().parts();
        var session = context.session();
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var actor = binding.subject();
        var access = catalogs.read(session.userIdentity());
        if (!access.tenant().equals(actor.tenant())) throw new SecurityException("External catalog tenant changed");
        var catalog = access.catalog(parts.get(0)).orElseThrow();
        projection.requireCurrent(actor.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(catalog.name()).orElseThrow();
        var scope = new Scope(actor.principal(), access.revision(), actor.tenant(), catalog.name(),
                catalog.incarnationId(), catalog.revision(), parts.get(1), parts.get(2));
        var connector = SessionContextConverter.toConnectorSession(session, catalog.name(), scope.schema());
        var table = new SchemaTableName(scope.schema(), scope.table());
        var key = ExternalRegistrationQuery.sessionKey(descriptor, connector, table);
        var purpose = statement instanceof ExternalTableStatement.Register ? Purpose.REGISTER : Purpose.UNREGISTER;
        Runnable guard = () -> {
            access.requireLive();
            if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
                throw new SecurityException("External registration admission changed");
            }
        };
        try (var ignored = connector.getQueryAuthority().orElseThrow().enterOperation()) {
            var current = new Selection(scope, access, context, guard, purpose);
            if (!"lance".equals(descriptor.provider())) {
                var observation = current.observation(descriptor, key);
                var control = deployment.metadata().orElseThrow(MetaExternalMetadata::denied).bind(observation);
                var registry = control.forCatalog(descriptor).orElseThrow(MetaExternalMetadata::denied);
                if (statement instanceof ExternalTableStatement.Register register) {
                    registry.register(connector, table, register.location(), register.version());
                } else {
                    registry.unregister(connector, table);
                }
                guard.run();
                return new StatementResult(List.of(), List.of(), null, StatementCategory.DDL);
            }
            var role = deployment.role(descriptor).orElseThrow(
                    () -> new SecurityException("No external Lance release for the selected catalog"));
            var previous = current.selected();
            var registry = new ExternalLanceRegistry(descriptor, requested -> {
                if (!key.equals(requested)) throw new SecurityException("Changed external table");
                return previous.map(ExternalLanceObservation::registration);
            }, role, (selected, ownerSession, request, owner) -> {
                var observed = observe(selected, ownerSession, request, owner, previous,
                        () -> current.requireSame(previous));
                if (previous.isEmpty()) {
                    current.commit(observed, true, owner);
                } else if (!current.selected().map(row -> row.registration().sameRegistration(observed.registration())
                        && row.objects().equals(observed.objects())).orElse(false)) {
                    throw new SecurityException("External registration changed during replay");
                }
                return observed.registration();
            }, (row, owner) -> {
                var original = previous.orElseThrow();
                if (!row.sameRegistration(original.registration())) throw new SecurityException("Changed registration");
                current.commit(original, false, owner);
            }, guard);
            if (statement instanceof ExternalTableStatement.Register register) {
                registry.register(connector, table, register.location(), register.version());
            } else {
                registry.unregister(connector, table);
            }
            guard.run();
            return new StatementResult(List.of(), List.of(), null, StatementCategory.DDL);
        }
    }

    private record Selection(Scope scope, CoordinatorMetaCatalogAuthority.Access access,
            StatementExecutionContext context, Runnable guard, Purpose purpose) {
        private ExternalRegistrationClient client() {
            return access.runtime().fileRegistryAuthority().externalRegistrations();
        }

        ExternalMetadataObservation observation(CatalogDescriptor descriptor, SourceTableKey key) {
            return new ExternalMetadataObservation(MetaExternalMetadata.deployment(descriptor), requested -> {
                if (!requested.equals(key)) throw MetaExternalMetadata.denied();
                return original().map(value -> MetaExternalMetadata.decode(descriptor, key, value));
            }, Optional.of((row, register, anchor, local) -> {
                var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
                if (!binding.owner().anchor().equals(anchor) || !row.key().equals(key)
                        || register != (purpose == Purpose.REGISTER)) throw MetaExternalMetadata.denied();
                commit(MetaExternalMetadata.encode(descriptor, row), register, () -> {
                    local.run();
                    guard.run();
                });
            }));
        }

        Optional<ExternalLanceObservation> selected() {
            return original().map(value -> decode(scope, value));
        }

        Optional<Registration> original() {
            var result = client().read(scope, purpose, access.deadline(), access.workflow(), guard);
            if (result instanceof Missing<Registration>) return Optional.empty();
            if (!(result instanceof Found<Registration> found)) {
                throw new CatalogBackendException("Cannot select authorized external registration");
            }
            return Optional.of(found.value());
        }

        void requireSame(Optional<ExternalLanceObservation> previous) {
            var current = selected();
            if (!current.map(MetaExternalRegistrationTask::encode)
                    .equals(previous.map(MetaExternalRegistrationTask::encode))) {
                throw new SecurityException("External registration changed before Worker dispatch");
            }
        }

        void commit(ExternalLanceObservation observed, boolean register, OriginalOwner owner) {
            commit(encode(observed), register, owner.requireCurrent());
        }

        void commit(Registration row, boolean register, Runnable current) {
            current.run();
            var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
            var deadline = access.deadline();
            if (binding.admissionExpiry().isBefore(deadline)) deadline = binding.admissionExpiry();
            var expires = binding.owner().anchor().expiresAt();
            if (expires.isBefore(deadline)) deadline = expires;
            var intent = new ExternalRegistrationClient.Intent(binding.owner(), binding.acceptanceSha256(),
                    scope, row, register);
            CoordinatorMetaSqlSessionAdmission.attestExternal(context.session().sqlSessionAdmission().orElseThrow(),
                    access.runtime().sourceIssuerAuthority(), intent, deadline, access.workflow());
            var committed = client().publish(intent, deadline, access.workflow(), current);
            if (!(committed instanceof Applied<Long>)) {
                throw new CatalogBackendException("External registration was not confirmed");
            }
        }
    }

    static ExternalLanceObservation decode(Scope scope, Registration stored) {
        try {
            var value = JsonMapperFactory.shared().readValue(stored.evidence().toByteArray(),
                    ExternalLanceObservation.class);
            var deployment = new SourceCatalogDeployment(scope.catalog(), scope.incarnation(), scope.revision());
            var key = new SourceTableKey(scope.tenant(), new SchemaTableName(scope.schema(), scope.table()));
            if (!deployment.equals(value.deployment()) || !key.equals(value.registration().key())
                    || !stored.equals(encode(value))) {
                throw new SecurityException("External evidence differs from the committed registration");
            }
            return value;
        } catch (IOException malformed) {
            throw new CatalogBackendException("Malformed external observation", malformed);
        }
    }

    static Registration encode(ExternalLanceObservation value) {
        var row = value.registration();
        String relative = value.manifestUri().substring(row.datasetUri().length() + 1);
        var snapshot = new ExternalSnapshot(row.key().tenant(), row.datasetUri(), row.version(), relative,
                ByteString.copyFrom(row.manifestSha256()), ByteString.copyFrom(row.schemaSha256()));
        try {
            return new Registration(UUID.fromString(row.registrationId()), snapshot,
                    ByteString.copyFrom(JsonMapperFactory.shared().writeValueAsBytes(value)));
        } catch (IOException malformed) {
            throw new CatalogBackendException("Cannot encode external registration", malformed);
        }
    }

    static void requireSeparateRoots(String warehouse, String external) {
        var managed = StorageObjectScope.remoteProvider(warehouse);
        var selected = StorageObjectScope.requireRemoteProvider(external);
        String right = StorageObjectScope.directory(selected.name().toLowerCase(java.util.Locale.ROOT),
                external, external);
        if (managed.isEmpty()) {
            var uri = java.net.URI.create(warehouse);
            var path = uri.getScheme() == null ? java.nio.file.Path.of(warehouse) : java.nio.file.Path.of(uri);
            if (!path.isAbsolute() || !path.normalize().equals(path)
                    || uri.getScheme() != null && !warehouse.startsWith("file:///")) {
                throw new SecurityException("Invalid managed warehouse");
            }
            return;
        }
        String left = StorageObjectScope.directory(managed.get().name().toLowerCase(java.util.Locale.ROOT),
                warehouse, warehouse);
        if (left.startsWith(right) || right.startsWith(left)) {
            throw new SecurityException("External root overlaps the managed warehouse");
        }
    }

    private ExternalLanceObservation observe(CatalogDescriptor catalog, ConnectorSession session,
            ExternalLanceRegistration request, OriginalOwner owner, Optional<ExternalLanceObservation> previous,
            Runnable beforeSend) throws IOException {
        var properties = catalog.properties();
        String root = properties.get("external_read_root");
        String tenant = request.key().tenant();
        String uri = request.datasetUri();
        requireSeparateRoots(properties.get("warehouse"), root);
        var storage = StorageObjectScope.requireRemoteProvider(root);
        var profile = ExternalLanceObservation.PROFILE;
        StorageObjectScope.object(storage == StorageType.OSS ? "oss" : "s3", root, uri);
        var route = storage == StorageType.OSS
                ? CatalogMetadataLocation.oss(properties, secrets, tenant, uri, profile)
                : CatalogMetadataLocation.s3(properties, secrets, tenant, uri, profile);
        var security = SecurityContext.newBuilder().setTenantId(tenant).setPrincipal(session.getUser())
                .setPolicyContextHash(session.getProperties().getOrDefault("pangrova.policy_context_hash", "")).build();
        var intent = new ExternalLanceInventory.ObservationIntent(request.key(), request.registrationId(),
                uri, request.version(), route, request.byteBudget(), request.deadlineEpochMs());
        var inventory = new ExternalLanceInventory(new SourceCatalogDeployment(
                catalog.name(), catalog.incarnationId(), catalog.revision()));
        return inventory.observe(intent, (path, bytes, version, deadline) -> {
            var payload = LanceExternalManifestObservationRequest.newBuilder()
                    .setCatalog(CatalogExecutionBindingFactory.from(catalog)).setSecurity(security)
                    .setVersion(version).setManifestRelativePath(path).setManifestBytes(ByteString.copyFrom(bytes))
                    .setManifestSha256(ProtocolChecksums.sha256(bytes)).setMetadataBudgetBytes(bytes.length)
                    .setDeadlineEpochMs(deadline).build();
            try (var control = deployment.client().get()) {
                beforeSend.run();
                owner.requireCurrent().run();
                var result = WorkerNativeDatasetControl.observeExternalManifest(control, deployment.workers(),
                        payload, request.workerId(), request.workerIdentity());
                owner.requireCurrent().run();
                return LanceExternalManifestCodec.observed(payload, result);
            }
        }, owner.requireCurrent(), previous);
    }
}
