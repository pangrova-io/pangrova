package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonRetainedPhysicalOwnersTest {
    @Test
    void acceptedIncarnationIdentityIsIndependentOfItsImmutableSnapshotSchemaRevision() {
        var deployment = new SourceCatalogDeployment("lake", "original-catalog", 1);
        var uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        var scope = new CatalogObjectMembership.Scope("retained-storage", "s3://fixture/wh/db/docs");
        var first = new PaimonRetainedPublication.Root(deployment, "tenant", uuid, "main",
                "db", "docs", scope, 0, "original-schema");
        var later = new PaimonRetainedPublication.Root(deployment, "tenant", uuid, "main",
                "db", "docs", scope, 1, "later-schema");
        assertThat(PaimonRetainedPhysicalOwners.owner(first)).isEqualTo(PaimonRetainedPhysicalOwners.owner(later));
        assertThat(PaimonRetainedPhysicalOwners.owner(first).identity()).hasSize(64);
    }
}
