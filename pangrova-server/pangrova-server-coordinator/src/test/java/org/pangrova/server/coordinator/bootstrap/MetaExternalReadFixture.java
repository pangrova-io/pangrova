package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.ExternalRegistrationClient.Registration;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.ExternalSnapshot;

import java.io.DataInput;
import java.io.IOException;
import java.util.Optional;
import java.util.UUID;

/** Decode a complete authorized registration with the same deployment checks used by the Coordinator. */
public final class MetaExternalReadFixture {
    private final Registration registration;

    private MetaExternalReadFixture(Registration registration) {
        this.registration = registration;
    }

    public static MetaExternalReadFixture receive(DataInput input, int bytes) throws IOException {
        var evidence = read(input, bytes);
        var id = UUID.fromString(input.readUTF());
        var snapshot = new ExternalSnapshot(input.readUTF(), input.readUTF(), input.readLong(), input.readUTF(),
                read(input, 32), read(input, 32));
        return new MetaExternalReadFixture(new Registration(id, snapshot, evidence));
    }

    private static ByteString read(DataInput input, int size) throws IOException {
        var bytes = new byte[size];
        input.readFully(bytes);
        return ByteString.copyFrom(bytes);
    }

    public byte[] evidence() {
        return registration.evidence().toByteArray();
    }

    public ExternalSourceRegistration decode(SourceCatalogDeclaration declaration, SourceTableKey key) {
        var deployed = declaration.deployment();
        var catalog = new CatalogDescriptor(deployed.catalog(), CatalogType.CONNECTOR, declaration.provider(),
                CatalogState.ACTIVE, declaration.properties(), "", declaration.allowedTenants(),
                deployed.incarnation(), deployed.revision(), CatalogDeploymentUse.SERVING, declaration.storageContract());
        return MetaExternalMetadata.decode(catalog, key, registration);
    }

    public ExternalIcebergReadSnapshot iceberg(SourceCatalogDeclaration declaration, SourceTableKey key, long version)
            throws IOException {
        return ExternalMetadataObservation.projectReadClosure(decode(declaration, key), declaration.deployment(),
                Optional.of(version)).orElseThrow();
    }
}
