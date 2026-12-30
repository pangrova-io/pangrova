package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.EmptyPaimonReadProof;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.governance.runtime.classification.TagBasedSecurityPolicy;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IcebergInputReader.Column;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.TableColumnMasks;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

/** One synchronous plan pass. A name alone cannot authorize a relation or supply its policies. */
final class MetaTableReadAuthorization implements AccessControl.ReadAuthorization {
    private final UserIdentity user;
    private final CoordinatorMetaCatalogAuthority catalogs;
    private final Map<QualifiedTableName, Policy> selected = new HashMap<>();
    private final Map<QualifiedTableName, EmptyPolicy> empty = new HashMap<>();
    private final Map<QualifiedTableName, MetaReadPolicyScopes.ScopedPolicyReader> metadata;
    private CoordinatorMetaCatalogAuthority.Access access;

    MetaTableReadAuthorization(UserIdentity user, CoordinatorMetaCatalogAuthority catalogs) {
        this(user, catalogs, Map.of());
    }

    MetaTableReadAuthorization(UserIdentity user, CoordinatorMetaCatalogAuthority catalogs,
            Map<QualifiedTableName, MetaReadPolicyScopes.ScopedPolicyReader> metadata) {
        this.metadata = Map.copyOf(metadata);
        this.user = user;
        this.catalogs = catalogs;
    }

    @Override
    public void requireSelected(SelectedTableRead read) {
        var key = read.name();
        if (metadata.containsKey(key) || empty.containsKey(key)) throw denied();
        var previous = selected.get(key);
        if (previous != null) {
            if (!previous.read().equals(read)) throw denied();
            access.requireLive();
            return;
        }
        if (user == null || !read.principal().equals(user.principal())
                || !read.tenant().equals(user.attributes().getOrDefault("tenant_id", read.tenant()))) {
            throw denied();
        }
        if (access == null) {
            access = catalogs.read(read.tenant(), user.principal());
        }
        if (ConnectorFormat.PAIMON.formatName().equals(read.identity().format())) {
            var current = catalogs.paimon().orElseThrow(MetaTableReadAuthorization::denied)
                    .select(catalogs, access, key, java.util.OptionalLong.of(read.snapshot()));
            if (!read.equals(current.evidence())) throw denied();
            // Raw reads require a separate signed grant bound to this subject, table UUID and schema digest.
            var decision = current.binding().schemaIdentity().orElseThrow().fields().stream()
                    .map(field -> new Column(field.fieldId().orElseThrow(MetaTableReadAuthorization::denied),
                            field.name(), true, Optional.empty(), Map.of()))
                    .collect(Collectors.toUnmodifiableMap(Column::name, Function.identity()));
            selected.put(key, new Policy(read, Optional.empty(), decision));
            return;
        }
        if (ConnectorFormat.LANCE.formatName().equals(read.identity().format())) {
            var current = catalogs.externalLance().orElseThrow(MetaTableReadAuthorization::denied)
                    .require(access, read);
            // Only an explicit whole-table GRANT bound to this exact signed registration
            // authorizes every field. No metadata grant or imported name can select this branch.
            var decision = current.role().declaration().getReadDeclaration().getFieldsList().stream()
                    .map(field -> new Column(field.getFieldId(), field.getName(), true, Optional.empty(), Map.of()))
                    .collect(Collectors.toUnmodifiableMap(Column::name, Function.identity()));
            selected.put(key, new Policy(read, Optional.empty(), decision));
            return;
        }
        selected.put(key, load(read, access).policy());
    }

    private record EmptyPolicy(EmptyPaimonReadProof proof, ConnectorQueryAuthority owner,
            Map<String, Column> columns) {}

    @Override
    public void requireEmpty(EmptyPaimonReadProof proof, ConnectorQueryAuthority owner) {
        var identity = proof.declaration();
        var key = identity.name();
        if (metadata.containsKey(key) || selected.containsKey(key) || user == null
                || !identity.principal().equals(user.principal())
                || !identity.tenant().equals(user.attributes().getOrDefault("tenant_id", identity.tenant()))) {
            throw denied();
        }
        if (access == null) access = catalogs.read(identity.tenant(), user.principal());
        var previous = empty.get(key);
        if (previous != null && (previous.proof() != proof || previous.owner() != owner)) throw denied();
        var binding = catalogs.paimon().orElseThrow(MetaTableReadAuthorization::denied)
                .requireEmpty(access, proof, owner);
        proof.requireBinding(binding);
        var columns = binding.schemaIdentity().orElseThrow().fields().stream()
                .map(field -> new Column(field.fieldId().orElseThrow(MetaTableReadAuthorization::denied),
                        field.name(), true, Optional.empty(), Map.of()))
                .collect(Collectors.toUnmodifiableMap(Column::name, Function.identity()));
        empty.put(key, new EmptyPolicy(proof, owner, columns));
        access.requireLive();
    }

    private EmptyPolicy emptyPolicy(QualifiedTableName name) {
        var original = empty.get(name);
        if (original != null) requireEmpty(original.proof(), original.owner());
        return original;
    }

    record Authorized(CatalogSnapshot catalog, IcebergInputReader.Target target, Input input, Policy policy) {}

    static Authorized load(SelectedTableRead read, CoordinatorMetaCatalogAuthority.Access access) {
        return load(read, access, Optional.empty());
    }

    static Authorized load(SelectedTableRead read, CoordinatorMetaCatalogAuthority.Access access,
            Optional<IcebergInputReader.Child> child) {
        var key = read.name();
        var deployment = read.deployment();
        var catalog = access.catalog(key.catalog()).orElseThrow(MetaTableReadAuthorization::denied);
        if (!read.tenant().equals(access.tenant()) || read.authorizationRevision() != access.revision()
                || !deployment.incarnation().equals(catalog.incarnationId())
                || deployment.revision() != catalog.revision() || !access.canAccessSchema(key.catalog(), key.schema())
                || !access.canSelectTable(key.catalog(), key.schema(), key.table())) {
            throw denied();
        }
        var target = new IcebergInputReader.Target(read.tenant(), read.principal(), read.authorizationRevision(),
                key.catalog(), deployment.incarnation(), deployment.revision(), key.schema(), key.table());
        var snapshot = new IcebergInputReader.Snapshot(read.headRevision(), read.snapshot(), read.headSha256());
        var result = access.runtime().managedIcebergCatalogAuthority().inputs().read(target,
                Optional.of(UUID.fromString(read.identity().formatTableUuid())), Optional.of(snapshot),
                child, access.deadline(), access.workflow());
        if (!(result instanceof Input input)) throw denied();
        var policy = Policy.require(read, input);
        access.requireLive();
        return new Authorized(catalog, target, input, policy);
    }

    record Policy(SelectedTableRead read, Optional<String> rowFilter, Map<String, Column> columns) {
        static Policy require(SelectedTableRead read, Input input) {
            var original = read.metadata();
            if (!ConnectorFormat.ICEBERG.formatName().equals(read.identity().format())
                    || !read.identity().formatTableUuid().equals(input.uuid().toString())
                    || !read.identity().location().equals(input.table().location())
                    || read.headRevision() != input.snapshot().headRevision()
                    || read.snapshot() != input.snapshot().snapshotId()
                    || !read.headSha256().equals(input.snapshot().headSha256())
                    || !original.uri().equals(input.table().metadataLocation())
                    || !original.revision().equals(input.metadata())
                    || !original.sha256().equals(input.metadataSha256())
                    || input.columns().isEmpty() || input.columns().stream().anyMatch(column -> !column.readable())) {
                throw denied();
            }
            return new Policy(read, input.rowFilter(), input.columns().stream()
                    .collect(Collectors.toUnmodifiableMap(Column::name, Function.identity())));
        }

        Optional<String> mask(String name) {
            var column = columns.get(name);
            if (column == null) throw denied();
            var pii = column.tags().get("pii_type");
            if (pii == null) return column.mask();
            var derived = TagBasedSecurityPolicy.piiTypeToMaskExpression(pii);
            if (derived == null || column.mask().isPresent() && !column.mask().get().equals(derived)) {
                throw denied();
            }
            return Optional.of(derived);
        }
    }

    private Policy policy(String catalog, String schema, String table) {
        var result = selected.get(new QualifiedTableName(catalog, schema, table));
        if (result == null) throw denied();
        access.requireLive();
        return result;
    }

    @Override public Optional<String> rowFilter(String catalog, String schema, String table) {
        if (emptyPolicy(new QualifiedTableName(catalog, schema, table)) != null) return Optional.empty();
        return policy(catalog, schema, table).rowFilter();
    }

    @Override public TableColumnMasks columnMasks(String catalog, String schema, String table) {
        var key = new QualifiedTableName(catalog, schema, table);
        var emptyRead = emptyPolicy(key);
        if (emptyRead != null) return column -> {
            if (!emptyRead.columns().containsKey(column) || emptyPolicy(key) == null) throw denied();
            return Optional.empty();
        };
        var current = policy(catalog, schema, table);
        return column -> {
            access.requireLive();
            return current.mask(column);
        };
    }

    @Override public void requireSelect(String catalog, String schema, String table) {
        var key = new QualifiedTableName(catalog, schema, table);
        var binding = metadata.get(key);
        if (user == null || binding == null || empty.containsKey(key)) throw denied();
        if (access == null) access = catalogs.read(user);
        access.requireLive();
        selected.computeIfAbsent(key, name -> binding.select(user.principal(), name, access));
        access.requireLive();
    }

    @Override public void requireUnfilteredMetadata(String catalog, String schema, String table) {
        throw denied();
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("Managed read requires a current authorized physical selection");
    }
}
