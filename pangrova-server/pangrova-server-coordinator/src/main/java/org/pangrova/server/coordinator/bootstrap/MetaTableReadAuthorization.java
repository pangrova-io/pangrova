package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.EmptyPaimonReadProof;
import org.pangrova.connector.api.metadata.EmptySelectedRead;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.governance.runtime.classification.TagBasedSecurityPolicy;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.metastore.client.IcebergInputReader.Column;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.TableColumnMasks;

import java.util.HashMap;
import java.util.List;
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
    private final Map<QualifiedTableName,SelectedTableRead> protectedLance = new HashMap<>();
    private final Map<QualifiedTableName, EmptyPolicy> empty = new HashMap<>();
    private final Map<QualifiedTableName, SelectedTableRead> pinnedReads = new HashMap<>();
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

    MetaTableReadAuthorization(UserIdentity user, CoordinatorMetaCatalogAuthority catalogs,
            CoordinatorMetaCatalogAuthority.Access access,
            Map<QualifiedTableName, MetaReadPolicyScopes.ScopedPolicyReader> metadata) {
        this(user, catalogs, metadata);
        this.access = java.util.Objects.requireNonNull(access, "access");
    }

    @Override
    public void requireSelected(SelectedTableRead read) {
        var key = read.name();
        if (metadata.containsKey(key) || empty.containsKey(key)) throw denied();
        var history = pinnedReads.get(key);
        if (history != null) {
            if (history != read) throw denied();
            requirePinnedColumns(history);
            return;
        }
        var restricted = protectedLance.get(key);
        if(restricted!=null) {
            if(!restricted.equals(read))throw denied();
            catalogs.protectedLance().orElseThrow(MetaTableReadAuthorization::denied).require(access,read);return;
        }
        var previous = selected.get(key);
        if (previous != null) {
            if (!previous.read().equals(read)) throw denied();
            catalogs.protectedLance().filter(role->role.ordinary.owns(read)).ifPresent(role->role.ordinary.require(access,read));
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
        if (read.queryPin().orElse(null) instanceof MetaEventHistoryPin
                || read.queryPin().orElse(null) instanceof MetaRetainedFilePin
                || catalogs.protectedLance().filter(role -> role.quality.owns(read)).isPresent()) {
            requirePinnedColumns(read);
            pinnedReads.put(key, read);
            return;
        }
        if (ConnectorFormat.PAIMON.formatName().equals(read.identity().format())) {
            var current = catalogs.paimon().orElseThrow(MetaTableReadAuthorization::denied)
                    .reselect(catalogs, access, read);
            if (!read.equals(current.selection().evidence())) throw denied();
            // Raw reads require a separate signed grant bound to this subject, table UUID and schema digest.
            var decision = current.selection().binding().schemaIdentity().orElseThrow(MetaTableReadAuthorization::denied);
            var observed = current.observed();
            var policy = observed.readPolicy().isPresent()
                    ? Policy.paimonRestricted(read, observed, decision.fields())
                    : Policy.wholeTable(read, Owner.PAIMON, ConnectorFormat.PAIMON.formatName(),
                            declared(decision.fields()));
            access.requireLive();
            selected.put(key, policy);
            return;
        }
        if (ConnectorFormat.LANCE.formatName().equals(read.identity().format())) {
            var ordinary=catalogs.protectedLance().filter(role->role.ordinary.owns(read));
            if(ordinary.isPresent()){
                var physical=ordinary.get().ordinary.require(access,read);
                var fields=physical.fields().entrySet().stream()
                        .map(f->new Column(f.getValue(),f.getKey(),true,Optional.empty(),Map.of())).toList();
                var policy=Policy.wholeTable(read,Owner.ORDINARY_LANCE,ConnectorFormat.LANCE.formatName(),fields);
                access.requireLive();
                selected.put(key,policy);return;
            }
            var restrictedReader=catalogs.protectedLance().filter(role->role.owns(read));
            if(restrictedReader.isPresent()){
                restrictedReader.orElseThrow().require(access,read);protectedLance.put(key,read);return;
            }
            var current = catalogs.externalLance().orElseThrow(MetaTableReadAuthorization::denied)
                    .require(access, read);
            // Only an explicit whole-table GRANT bound to this exact signed registration
            // authorizes every field. No metadata grant or imported name can select this branch.
            var decision = current.role().declaration().getReadDeclaration().getFieldsList().stream()
                    .map(field -> new Column(field.getFieldId(), field.getName(), true, Optional.empty(), Map.of()))
                    .toList();
            var policy = Policy.wholeTable(read, Owner.EXTERNAL_LANCE, ConnectorFormat.LANCE.formatName(), decision);
            access.requireLive();
            selected.put(key, policy);
            return;
        }
        selected.put(key, load(read, access).policy());
    }

    /** A proven empty relation retains the same policy as the owner's physical declaration. */
    private record EmptyPolicy(EmptySelectedRead proof, ConnectorQueryAuthority issuer,
            Optional<String> rowFilter, Map<String, Column> columns) {}

    @Override
    public void requireEmpty(EmptySelectedRead proof, ConnectorQueryAuthority owner) {
        var identity = proof;
        var key = identity.name();
        if (metadata.containsKey(key) || selected.containsKey(key) || protectedLance.containsKey(key)
                || pinnedReads.containsKey(key) || user == null
                || !identity.principal().equals(user.principal())
                || !identity.tenant().equals(user.attributes().getOrDefault("tenant_id", identity.tenant()))) {
            throw denied();
        }
        if (access == null) access = catalogs.read(identity.tenant(), user.principal());
        var previous = empty.get(key);
        if (previous != null && (previous.proof() != proof || previous.issuer() != owner)) throw denied();
        org.pangrova.connector.api.metadata.table.ConnectorReadSelection binding;
        Optional<PaimonCatalogClient.ReadPolicy> restriction = Optional.empty();
        if (proof instanceof EmptyPaimonReadProof paimon) {
            binding = catalogs.paimon().orElseThrow(MetaTableReadAuthorization::denied)
                    .requireEmpty(access, paimon, owner);
            restriction = MetaPaimonEmptyRead.original(paimon, owner).policy();
        } else if (proof instanceof MetaIcebergEmptyRead iceberg) {
            binding=iceberg.recheck(access,owner);
        } else {
            throw denied();
        }
        proof.requireBinding(binding);
        var fields = binding.schemaIdentity().orElseThrow(MetaTableReadAuthorization::denied).fields();
        var columns = restriction.map(policy -> Policy.paimonColumns(policy, fields))
                .orElseGet(() -> roster(declared(fields)));
        empty.put(key, new EmptyPolicy(proof, owner,
                restriction.flatMap(PaimonCatalogClient.ReadPolicy::rowFilter), columns));
        access.requireLive();
    }

    private EmptyPolicy emptyPolicy(QualifiedTableName name) {
        var original = empty.get(name);
        if (original != null) requireEmpty(original.proof(), original.issuer());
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
        var client = access.runtime().managedIcebergCatalogAuthority().inputs();
        var uuid = UUID.fromString(read.identity().formatTableUuid());
        IcebergInputReader.Result result;
        if (read.queryPin().orElse(null) instanceof MetaOrdinaryDatasetSnapshots.Pin pin) {
            if (child.isPresent()) throw denied(); // A Dataset lease is never a Quality-child grant.
            result = client.readDatasetSnapshot(target, uuid, snapshot, pin.dataset(), pin.source(), pin.lease(),
                    pin.manifest(), pin.queryId(), pin.acceptance(), pin.columns(), access.deadline(), access.workflow());
        } else {
            result = client.read(target, Optional.of(uuid), Optional.of(snapshot), child, access.deadline(), access.workflow());
        }
        if (!(result instanceof Input input)) throw denied();
        var policy = Policy.require(read, input);
        access.requireLive();
        return new Authorized(catalog, target, input, policy);
    }

    /**
     * The Meta owner whose contract states one read's policy. A whole-table owner states the
     * complete unrestricted surface of its exact table identity and cannot represent a filter
     * or a mask, so a policy from it is admitted only as that whole surface. Typed Iceberg
     * and restricted Paimon observations carry row filters and per-column masks.
     */
    enum Owner {
        ICEBERG_INPUT,
        /** A Paimon projection is unrestricted unless its exact Meta observation supplies a policy. */
        PAIMON,
        /** Ordinary Lance scalar decision for one exact Dataset version; it carries no restriction. */
        ORDINARY_LANCE,
        /** Explicit whole-table grant bound to one signed external Lance registration. */
        EXTERNAL_LANCE
    }

    record Policy(SelectedTableRead read, Optional<String> rowFilter, Map<String, Column> columns, Owner owner,
            boolean metaProvenPaimon) {
        Policy(SelectedTableRead read, Optional<String> rowFilter, Map<String, Column> columns, Owner owner) {
            this(read, rowFilter, columns, owner, false);
        }

        Policy {
            java.util.Objects.requireNonNull(read, "read");
            java.util.Objects.requireNonNull(rowFilter, "rowFilter");
            java.util.Objects.requireNonNull(owner, "owner");
            if (columns == null || columns.isEmpty()) throw denied();
            columns = Map.copyOf(columns);
            if (owner == Owner.ICEBERG_INPUT) {
                // The typed Iceberg input owns its filter and column roster.
            } else if (owner == Owner.PAIMON && metaProvenPaimon) {
                if (!ConnectorFormat.PAIMON.formatName().equals(read.identity().format())
                        || !read.identity().hasFormatUuid() || read.identity().formatTableUuid().isBlank()
                        || read.identity().schemaFingerprint() == null
                        || read.identity().schemaFingerprint().isBlank()) {
                    throw denied();
                }
                for (var column : columns.values()) {
                    if (column == null || !column.readable() || column.tags() == null
                            || !column.tags().isEmpty()) {
                        throw denied();
                    }
                }
            } else {
                // Only a whole-table owner states an unfiltered, unmasked roster.
                if (rowFilter.isPresent()) throw denied();
                for (var column : columns.values()) {
                    if (column == null || !column.readable() || column.mask().isPresent()
                            || column.tags() == null || !column.tags().isEmpty()) {
                        throw denied();
                    }
                }
            }
            if (metaProvenPaimon && owner != Owner.PAIMON) throw denied();
        }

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
                    .collect(Collectors.toUnmodifiableMap(Column::name, Function.identity())), Owner.ICEBERG_INPUT);
        }

        /**
         * Bind one owner-stated whole-table policy to this exact read. The owner must be the one
         * named by the read format, the read must carry its stable table identity, and the roster
         * must be complete, addressable and free of any restriction the owner cannot express.
         */
        static Policy wholeTable(SelectedTableRead read, Owner owner, String format, List<Column> fields) {
            if (read == null || owner == null || owner == Owner.ICEBERG_INPUT || format == null
                    || read.identity() == null || !format.equals(read.identity().format())
                    || !read.identity().hasFormatUuid() || read.identity().formatTableUuid().isBlank()
                    || read.identity().schemaFingerprint() == null
                    || read.identity().schemaFingerprint().isBlank()) {
                throw denied();
            }
            return new Policy(read, Optional.empty(), roster(fields), owner);
        }

        /**
         * Admit only a Meta-proven restricted Paimon observation bound to this exact read,
         * deployment, subject, revision, table identity, schema digest, publication and
         * complete column roster. Any drift fails closed.
         */
        static Policy paimonRestricted(SelectedTableRead read, PaimonCatalogClient.Schema observed,
                List<ConnectorTableMetadata.Column> fields) {
            if (read == null || observed == null || fields == null
                    || !ConnectorFormat.PAIMON.formatName().equals(read.identity().format())
                    || !read.identity().hasFormatUuid() || read.identity().formatTableUuid().isBlank()
                    || read.identity().schemaFingerprint() == null
                    || read.identity().schemaFingerprint().isBlank()) {
                throw denied();
            }
            var restriction = observed.readPolicy().orElseThrow(MetaTableReadAuthorization::denied);
            if (!read.tenant().equals(observed.tenant())
                    || !read.principal().equals(observed.actor())
                    || read.authorizationRevision() != observed.authorizationRevision()
                    || !read.deployment().catalog().equals(observed.catalog())
                    || !read.deployment().incarnation().equals(observed.incarnation())
                    || read.deployment().revision() != observed.catalogRevision()
                    || !read.name().catalog().equals(observed.catalog())
                    || !read.name().schema().equals(observed.schema())
                    || !read.name().table().equals(observed.table())
                    || !read.identity().formatTableUuid().equals(observed.uuid().toString())
                    || !read.identity().location().equals(observed.root())
                    || !read.identity().schemaFingerprint().equals(observed.fingerprint())
                    || observed.schemaSha256() == null
                    || !read.metadata().sha256().equals(observed.schemaSha256())
                    || observed.published().isEmpty()
                    || read.headRevision() != observed.headRevision()
                    || read.snapshot() != observed.parentSnapshot()
                    || !read.headSha256().equals(observed.published().get().requestDigest())) {
                throw denied();
            }
            return new Policy(read, restriction.rowFilter(), paimonColumns(restriction, fields), Owner.PAIMON, true);
        }

        static Map<String, Column> paimonColumns(PaimonCatalogClient.ReadPolicy restriction,
                List<ConnectorTableMetadata.Column> fields) {
            if (fields.size() > MAX_READ_COLUMNS || restriction.columns().size() != fields.size()) {
                throw denied();
            }
            var byId = new HashMap<Integer, PaimonCatalogClient.ReadColumn>();
            for (var column : restriction.columns()) {
                if (byId.put(column.fieldId(), column) != null) throw denied();
                if (!column.readable() || column.name().isBlank()
                        || column.mask().isPresent() && column.mask().get().isBlank()) throw denied();
            }
            var columns = new HashMap<String, Column>();
            for (var field : fields) {
                int id = field.fieldId().orElseThrow(MetaTableReadAuthorization::denied);
                var column = byId.get(id);
                if (column == null || field.name() == null || field.name().isBlank()
                        || !field.name().equals(column.name())) {
                    throw denied();
                }
                if (columns.put(column.name(), new Column(column.fieldId(), column.name(), true,
                        column.mask(), Map.of())) != null) {
                    throw denied();
                }
            }
            if (columns.size() != byId.size()) throw denied();
            return Map.copyOf(columns);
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

        /** Full base-table SELECT plus no row filter and no applicable mask, including derived PII masks. */
        void requireUnfilteredMetadata() {
            if (rowFilter.isPresent() || columns.isEmpty()
                    || columns.values().stream().anyMatch(column -> !column.readable())) {
                throw denied();
            }
            for (String name : columns.keySet()) {
                if (mask(name).isPresent()) throw denied();
            }
        }

        /**
         * The reader that consumes this policy must still be the same subject at the same
         * authorization revision; an owner-declared whole table never widens after revocation.
         */
        void requireCurrent(CoordinatorMetaCatalogAuthority.Access current) {
            if (!read.tenant().equals(current.tenant()) || !read.principal().equals(current.principal())
                    || read.authorizationRevision() != current.revision()) {
                throw denied();
            }
            current.requireLive();
        }
    }

    /** Bound on the exact column roster a whole-table owner may declare for one read. */
    private static final int MAX_READ_COLUMNS = 1024;

    /** Exact SDK columns as an unrestricted roster; the owner-stated policy decides readability. */
    private static List<Column> declared(List<ConnectorTableMetadata.Column> fields) {
        return fields.stream()
                .map(field -> new Column(field.fieldId().orElseThrow(MetaTableReadAuthorization::denied),
                        field.name(), true, Optional.empty(), Map.of()))
                .toList();
    }

    /** Complete, unique and addressable roster. A restriction the owner cannot express is refused. */
    private static Map<String, Column> roster(List<Column> fields) {
        if (fields == null || fields.isEmpty() || fields.size() > MAX_READ_COLUMNS) throw denied();
        Map<String, Column> columns = new HashMap<>();
        java.util.Set<Integer> ids = new java.util.HashSet<>();
        for (var field : fields) {
            if (field == null || field.name() == null || field.name().isBlank() || field.id() < 0
                    || !field.readable() || field.mask().isPresent() || field.tags() == null
                    || !field.tags().isEmpty() || !ids.add(field.id()) || columns.put(field.name(), field) != null) {
                throw denied();
            }
        }
        return Map.copyOf(columns);
    }

    private Policy policy(String catalog, String schema, String table) {
        var result = selected.get(new QualifiedTableName(catalog, schema, table));
        if (result == null || access == null) throw denied();
        result.requireCurrent(access);
        return result;
    }

    private MetaProtectedLanceRead.Rules restricted(QualifiedTableName key){
        var issued=protectedLance.get(key);
        return issued==null?null:catalogs.protectedLance().orElseThrow(MetaTableReadAuthorization::denied).require(access,issued);
    }

    /** These original authorities only accept untransformed reads of their explicitly admitted columns. */
    private java.util.Set<String> requirePinnedColumns(SelectedTableRead read) {
        if (access == null) throw denied();
        var pin = read.queryPin().orElseThrow(MetaTableReadAuthorization::denied);
        if (pin instanceof MetaRetainedFilePin file) return file.require(access, read);
        if (pin instanceof SelectedTableRead.QualityQueryPin) {
            return catalogs.protectedLance().filter(role -> role.quality.owns(read))
                    .orElseThrow(MetaTableReadAuthorization::denied).quality.require(access, read).fields().keySet();
        }
        if (pin instanceof MetaEventHistoryPin history) return history.require(access, read);
        throw denied();
    }

    @Override public Optional<String> rowFilter(String catalog, String schema, String table) {
        var key = new QualifiedTableName(catalog, schema, table);
        var history = pinnedReads.get(key);
        if (history != null) {
            requirePinnedColumns(history);
            return Optional.empty();
        }
        var restricted=restricted(key);
        if(restricted!=null)return Optional.of(restricted.row());
        var emptyRead = emptyPolicy(new QualifiedTableName(catalog, schema, table));
        if (emptyRead != null) return emptyRead.rowFilter();
        return policy(catalog, schema, table).rowFilter();
    }

    @Override public TableColumnMasks columnMasks(String catalog, String schema, String table) {
        var key = new QualifiedTableName(catalog, schema, table);
        var history = pinnedReads.get(key);
        if (history != null) return column -> {
            if (!requirePinnedColumns(history).contains(column)) throw denied();
            return Optional.empty();
        };
        var protectedRead=restricted(key);
        if(protectedRead!=null)return column->{
            var actual=restricted(key);if(actual==null || !actual.names().contains(column))throw denied();
            return actual.replacement().filter(v->v.name().equals(column)).map(v->Long.toString(v.constant()));
        };
        var emptyRead = emptyPolicy(key);
        if (emptyRead != null) return column -> {
            var current = emptyPolicy(key);
            if (current == null || !current.columns().containsKey(column)) throw denied();
            return current.columns().get(column).mask();
        };
        var current = policy(catalog, schema, table);
        return column -> {
            current.requireCurrent(access);
            return current.mask(column);
        };
    }

    @Override public void requireSelect(String catalog, String schema, String table) {
        var key = new QualifiedTableName(catalog, schema, table);
        var binding = metadata.get(key);
        if (user == null || binding == null || empty.containsKey(key) || protectedLance.containsKey(key)
                || pinnedReads.containsKey(key)) throw denied();
        if (access == null) access = catalogs.read(user);
        access.requireLive();
        selected.computeIfAbsent(key, name -> binding.select(user.principal(), name, access));
        access.requireLive();
    }

    @Override public void requireUnfilteredMetadata(String catalog, String schema, String table) {
        var key = new QualifiedTableName(catalog, schema, table);
        if (metadata.containsKey(key)) {
            requireSelect(catalog, schema, table);
        }
        var current = selected.get(key);
        if (current == null || access == null) throw denied();
        current.requireUnfilteredMetadata();
        current.requireCurrent(access);
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("Managed read requires a current authorized physical selection");
    }
}
