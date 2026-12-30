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
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.PaimonCatalogClient.Schema;
import org.pangrova.metastore.client.PaimonCatalogClient.SchemaPurpose;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/** Reopen a managed read from its original SDK proposal and the same published member roster. */
record MetaPaimonRead(MetaCatalogDeploymentProjection projection, SecretResolver secrets, Optional<Path> plugins) {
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

    private static Schema current(MetaPaimonTables.Selection target, SelectedTableRead expected) {
        var access = target.access();
        if (!access.tenant().equals(expected.tenant()) || !access.principal().equals(expected.principal())
                || access.revision() != expected.authorizationRevision()) throw denied();
        var row = target.read(SchemaPurpose.READ, access.deadline());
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
        if (snapshot.isPresent() && snapshot.getAsLong() != row.parentSnapshot()) throw denied();
        var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
        var schema = PaimonSchema.installed(plugins, format -> PaimonSchema.restore(format, properties, row));
        var parent = parent(target, schema, row);
        var binding = PaimonSchema.installed(plugins, format ->
                format.metadataSelection(parent.publication(), schema.seed()));
        var observation = new PaimonRetainedPublication.ObservedMetadata(parent.publication(), binding);
        var metadata = schemaReceipt(parent, schema, row);
        target.requireCurrent();
        return new Selection(observation.selection(), new SelectedTableRead(access.tenant(), access.principal(), access.revision(),
                schema.root().deployment(), key, binding.schemaIdentity().orElseThrow().tableIdentity(),
                row.headRevision(), row.parentSnapshot(), row.published().orElseThrow().requestDigest(), metadata));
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

    private static MetaPaimonParent parent(MetaPaimonTables.Selection target, PaimonSchema schema, Schema row) {
        var access = target.access();
        var original = access.runtime().paimonCatalog().retained(row, access.deadline(), access.workflow());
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

    PaimonRetainedFileRead prepare(CoordinatorMetaCatalogAuthority catalogs, Access access, Selection selected) {
        var expected = selected.evidence();
        var target = target(access, expected.name());
        var row = current(target, expected);
        var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
        // The Meta RPC and its callbacks belong to the host, never the SDK plugin class loader.
        var original = access.runtime().paimonCatalog().retained(row, access.deadline(), access.workflow());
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
            return inspect(format, parent, selected, declaration, properties, requireOriginal, checkpoint);
        });
        requireOriginal.run();
        return result;
    }

    private static PaimonRetainedFileRead inspect(org.pangrova.protocol.catalog.PaimonCatalogFormat format,
            MetaPaimonParent parent, Selection selected, SourceCatalogDeclaration declaration,
            Map<String, String> properties, Runnable requireOriginal, Runnable checkpoint) {
        var files = new ArrayList<PaimonRetainedFileRead>(1);
        try {
            var actual = format.inspectPaged(parent.accepted(), parent.members().iterator(), parent::member,
                    properties, declaration, publication -> {
                        if (!parent.publication().equals(publication)) throw denied();
                        requireOriginal.run();
                    }, checkpoint, candidates -> {
                        for (var candidate : candidates) {
                            // A single-output window must never silently skip a second split.
                            if (!files.isEmpty() || candidate.ordinals().size() != 1
                                    || !candidate.matchesFingerprint(declaration)) throw denied();
                            var member = parent.members().get(Math.toIntExact(candidate.ordinal()));
                            files.add(new PaimonRetainedFileRead(parent.publication(), candidate, member));
                        }
                    });
            var expected = selected.binding();
            if (files.size() != 1 || !actual.sourceIdentity().equals(expected.sourceIdentity())
                    || !actual.schemaIdentity().equals(expected.schemaIdentity())
                    || !actual.snapshotId().equals(expected.snapshotId())
                    || !actual.declaration().equals(expected.declaration())) throw denied();
            return files.get(0);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CatalogBackendException("Interrupted while reading the exact Paimon snapshot", interrupted);
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new CatalogBackendException("Cannot inspect the exact Paimon snapshot", failure);
        }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Paimon requires a current unrestricted grant and one exact append file");
    }
}
