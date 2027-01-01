package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.metastore.client.PaimonPublicationReader;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorMetaAccessControlTest {
    @Test
    void catalogChangesRequireExactNamesBeforeReadingRoles() {
        var access = new CoordinatorMetaAccessControl(new CoordinatorMetaCatalogAuthority(() -> {
            throw new AssertionError("Invalid targets cannot select an ACL");
        }));
        var user = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"), Instant.EPOCH);
        for (String name : new String[] {null, "", " ", "*", "bad\0name"}) {
            assertThatThrownBy(() -> access.checkCanAlterCatalog(user, name))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }

    @Test
    void metadataRequiresTheSamePaimonTableAndWholeTablePermissionAfterSchemaResolution() {
        var uuid = UUID.randomUUID();
        var before = schema(uuid, 6, Optional.empty());
        var identity = MetaPaimonRead.requireSameDeclaration(before, schema(uuid, 6, Optional.empty()));
        assertThat(identity.formatTableUuid()).isEqualTo(uuid.toString());
        assertThat(identity.location()).isEqualTo(before.root());
        assertThat(identity.schemaFingerprint()).isEqualTo(before.fingerprint());
        var restricted = new PaimonCatalogClient.ReadPolicy(Optional.of("id > 0"), List.of(
                new PaimonCatalogClient.ReadColumn(0, "id", true, Optional.empty())));
        var masked = new PaimonCatalogClient.ReadPolicy(Optional.empty(), List.of(
                new PaimonCatalogClient.ReadColumn(0, "id", true, Optional.of("NULL"))));
        for (var changed : List.of(schema(UUID.randomUUID(), 6, Optional.empty()),
                schema(uuid, 7, Optional.empty()), schema(uuid, 6, Optional.of(restricted)),
                schema(uuid, 6, Optional.of(masked)))) {
            assertThatThrownBy(() -> MetaPaimonRead.requireSameDeclaration(before, changed))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> MetaPaimonRead.requireSameDeclaration(changed, before))
                    .isInstanceOf(AccessDeniedException.class);
        }
    }

    private static PaimonCatalogClient.Schema schema(UUID uuid, long revision,
            Optional<PaimonCatalogClient.ReadPolicy> policy) {
        var reference = UUID.fromString("50414e47-524f-8000-8000-000000000009");
        var published = UUID.fromString("50414e47-524f-8000-8000-00000000000b");
        var head = new PaimonPublicationReader.Head(published, reference, 3, revision,
                "11".repeat(32), "22".repeat(32), "33".repeat(32), 1, 1, false);
        byte[] schema = "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        return new PaimonCatalogClient.Schema("tenant", "alice", "lake", "inc", 2, "sales", "orders",
                uuid, "s3://bucket/pg-" + uuid, "66".repeat(32), ByteString.copyFromUtf8("ns"), 0,
                "77".repeat(32), Sha256Digests.sha256Hex(schema), schema, "88".repeat(32), 7, reference, 5,
                Optional.of(head), policy);
    }
}
