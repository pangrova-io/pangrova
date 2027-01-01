// SPDX-License-Identifier: Apache-2.0
package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.NativeReadMembers;
import org.pangrova.connector.api.metadata.ManagedScalarInput;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.security.api.secret.SecretResolver;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** The OSS scalar source needs both its whole, positive SQL read and the separate installed native archive reader. */
final class MetaNativeScalarOriginal {
    private MetaNativeScalarOriginal() {}

    static Optional<MetaScalarOriginal> select(CoordinatorMetaCatalogAuthority.Access access,
            IndexAuthorityClient.Directory directory, CatalogDescriptor catalog, QualifiedTableName name,
            SecretResolver secrets, ConnectorReadSelection selection, IcebergInputReader.Input lookup,
            Optional<MetaIcebergNativeMembership> installed) {
        if (installed.isEmpty() || lookup.metadata().provider() != StorageType.OSS
                || lookup.membershipSha256().isEmpty() || lookup.signedRosterSha256().isPresent()
                || !lookup.members().isEmpty() || lookup.rowFilter().isPresent() || lookup.columns().isEmpty()
                || lookup.columns().stream().anyMatch(c -> !c.readable() || c.requiresMask())) return Optional.empty();
        var scope = directory.scope();
        var target = new IcebergInputReader.Target(scope.tenant(),scope.principal(),scope.authorizationRevision(),
                scope.catalog(),scope.incarnation(),scope.catalogRevision(),scope.schema(),scope.table());
        if (!lookup.uuid().equals(directory.tableUuid()) || !scope.catalog().equals(catalog.name())
                || scope.catalogRevision() != catalog.revision() || !scope.incarnation().equals(catalog.incarnationId())
                || !name.equals(new QualifiedTableName(scope.catalog(),scope.schema(),scope.table()))
                || lookup.snapshot().snapshotId() <= 0 || selection.snapshotId().orElseThrow() != lookup.snapshot().snapshotId()) throw denied();
        Supplier<IcebergInputReader.Input> pinned = () -> {
            var result = access.runtime().managedIcebergCatalogAuthority().inputs().read(target,
                    Optional.of(lookup.uuid()),Optional.of(lookup.snapshot()),Optional.empty(),access.deadline(),access.workflow());
            if (!(result instanceof IcebergInputReader.Input exact) || exact.nativeEvidence().isEmpty()
                    || !exact.uuid().equals(lookup.uuid()) || !exact.table().equals(lookup.table())
                    || !exact.snapshot().equals(lookup.snapshot()) || !exact.metadata().equals(lookup.metadata())
                    || !exact.metadataSha256().equals(lookup.metadataSha256()) || !exact.columns().equals(lookup.columns())
                    || exact.tagRevision()!=lookup.tagRevision() || exact.rowFilter().isPresent()
                    || !exact.membershipSha256().equals(lookup.membershipSha256())) throw denied();
            access.requireLive();
            return exact;
        };
        var input = pinned.get();
        var objects = MetaIcebergOriginals.open(catalog.properties(), secrets, access,input);
        var selected = new SelectedTableRead(scope.tenant(),scope.principal(),scope.authorizationRevision(),
                new SourceCatalogDeployment(scope.catalog(),scope.incarnation(),scope.catalogRevision()),name,
                selection.schemaIdentity().orElseThrow().tableIdentity(),input.snapshot().headRevision(),
                input.snapshot().snapshotId(),input.snapshot().headSha256(),objects.metadata());
        if (!(MetaIcebergOriginals.decoder() instanceof ManagedScalarInput sdk)) return Optional.empty();
        var archive = installed.orElseThrow();
        var members = new NativeReadMembers() {
            @Override public long memberCount() {return input.nativeEvidence().orElseThrow().originalMemberCount();}
            @Override public MetadataReceipt member(String uri) throws IOException {
                var leaf = archive.find(input,uri,pinned,access.workflow()).orElseThrow(MetaNativeScalarOriginal::denied);
                var actual = StorageObjectScope.object("oss",input.table().location(),leaf.uri());
                if (!actual.equals(uri) || !leaf.namespaceId().equals(input.metadata().scopeSha256())) throw denied();
                var key = StorageObjectScope.canonical("oss",actual).getRawPath().substring(1);
                var receipt = new MetadataReceipt(actual,new ExactObjectRevision(StorageType.OSS,leaf.namespaceId(),
                        key,leaf.version(),leaf.bytes()),leaf.sha256());
                MetaIcebergOriginals.requireReceipt(objects.directory(),objects.route(),receipt);
                return receipt;
            }
            @Override public MetadataObject metadata(MetadataReceipt receipt,long remaining) {
                if (receipt.revision().sizeBytes()>remaining) throw denied();
                MetaIcebergNativeMembership.requireSameCut(input,pinned.get(),access.workflow());
                return objects.read(List.of(receipt)).get(0);
            }
        };
        try {
            var nativeFiles = sdk.selectNativeScalarFiles(catalog.sourceDeclaration(),selected,selection,objects.primary(),members);
            var files = nativeFiles.files().stream().collect(Collectors.toUnmodifiableMap(f -> f.file().path(),f -> f));
            var data = nativeFiles.data().stream().collect(Collectors.toUnmodifiableMap(MetadataReceipt::uri,r -> r));
            var all = new java.util.ArrayList<>(nativeFiles.metadata());
            all.addAll(nativeFiles.data());
            if (!files.keySet().equals(data.keySet()) || !nativeFiles.metadata().get(0).equals(objects.metadata())
                    || new HashSet<>(all.stream().map(MetadataReceipt::uri).toList()).size()!=all.size()
                    || all.size()!=members.memberCount()) throw denied();
            MetaIcebergNativeMembership.requireSameCut(input,pinned.get(),access.workflow());
            return Optional.of(new MetaScalarOriginal(target,input,selection,objects,files,data,List.copyOf(all)));
        } catch (IOException e) {
            throw new CatalogBackendException("Could not prove the complete original OSS index source",e);
        }
    }

    private static SecurityException denied() { return new SecurityException("Original native OSS scalar source changed"); }
}
