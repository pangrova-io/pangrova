package org.pangrova.security.codec.authorization;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.OriginalRealtimeCreateWrite;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OriginalRealtimeCreateWriteCodecTest {
    private static final String ZERO = "0".repeat(64);
    private static final String G = "1".repeat(64);
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "dbo", "events");
    private static final String OLD_CANONICAL = "{\"permissions\":[{\"catalog\":\"lake\",\"schema\":\"dbo\","
            + "\"table\":\"events\",\"columns\":[],\"privilege\":\"INSERT\",\"readMode\":\"NONE\","
            + "\"rowFilter\":null,\"columnMasks\":{}}],\"definition\":{\"catalog\":\"lake\",\"schema\":\"dbo\","
            + "\"table\":\"events\",\"schemaSha256\":\"" + ZERO + "\",\"generatedColumnsSha256\":\"" + G
            + "\",\"hasGeneratedColumns\":false,\"models\":[]}}";

    @Test
    void ordinaryWriteRetainsTheIdenticalAuthorizationBytesAndNoTypedProvenance() {
        var original = DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope(Privilege.INSERT));
        assertThat(original.authorizationScope()).containsExactly(OLD_CANONICAL.getBytes(StandardCharsets.UTF_8));
        var decoded = DeferredAuthorizationScopeCodec.decodeWriteReceipt(original.authorizationScope());
        assertThat(decoded).isEqualTo(original);
        assertThat(DeferredAuthorizationScopeCodec.originalRealtimeCreate(decoded)).isEmpty();
    }

    @Test
    void protectedReceiptAddsOnlyProvenanceAndReopensIdempotently() {
        var original = DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope(Privilege.INSERT));
        var proof = evidence("original-create");
        var retained = DeferredAuthorizationScopeCodec.withOriginalRealtimeCreate(original, proof);
        assertThat(retained.declaration()).isEqualTo(original.declaration());
        var reopened = DeferredAuthorizationScopeCodec.decodeWriteReceipt(retained.authorizationScope());
        assertThat(reopened).isEqualTo(retained);
        assertThat(DeferredAuthorizationScopeCodec.originalRealtimeCreate(reopened)).contains(proof);
        assertThat(DeferredAuthorizationScopeCodec.decode(reopened.authorizationScope()).permissions())
                .containsExactlyElementsOf(scope(Privilege.INSERT).permissions());
        assertThat(DeferredAuthorizationScopeCodec.withOriginalRealtimeCreate(reopened, proof)).isEqualTo(reopened);
        assertThatThrownBy(() -> DeferredAuthorizationScopeCodec.withOriginalRealtimeCreate(
                reopened, evidence("different-create"))).hasMessageContaining("differs from the retained");
    }

    @Test
    void evidenceDoesNotTurnAnotherWritePermissionIntoOriginalCreateAuthority() {
        var update = DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope(Privilege.UPDATE));
        assertThatThrownBy(() -> DeferredAuthorizationScopeCodec.withOriginalRealtimeCreate(
                update, evidence("original-create"))).hasMessageContaining("sole original INSERT permission");
        assertThat(DeferredAuthorizationScopeCodec.originalRealtimeCreate(update)).isEmpty();
    }

    private static DeferredAuthorizationScope scope(Privilege privilege) {
        var permission = new DeferredAuthorizationScope.TablePermission(TABLE, Set.of(), privilege,
                AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        var definition = new DeferredAuthorizationScope.DefinitionSnapshot(
                new WriteDeclarationSnapshot(TABLE, ZERO, G, false), List.of());
        return new DeferredAuthorizationScope(List.of(permission), Optional.of(definition));
    }

    private static OriginalRealtimeCreateWrite evidence(String execution) {
        return new OriginalRealtimeCreateWrite(execution, "alice", "tenant",
                "360aed51-6edd-4956-872e-d1b12599e518", "s3://fixture/warehouse/events.lance",
                "catalog-incarnation", 1, 1, 1, 0, ZERO, G);
    }
}
