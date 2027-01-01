package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Intent;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Publish;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.PublishVersion;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceSemanticOutcome;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SemanticDefinitionIntentCodecTest {
    private static final Instant DEADLINE = Instant.ofEpochSecond(100);

    @Test
    void publicationBindsTheOriginalStatementAndOnlyTheNextEpoch() {
        var intent = publish(4);
        var action = new PublishVersion();
        var route = ReadRoute.getDefaultInstance();
        var request = SemanticDefinitionIntentCodec.request(route, intent, action, DEADLINE);
        var other = SemanticDefinitionIntentCodec.request(route, publish(5), action, DEADLINE);
        assertThat(other.getOperationId()).isEqualTo(request.getOperationId());
        assertThat(other.getIntentSha256()).isNotEqualTo(request.getIntentSha256());
        assertThat(SemanticDefinitionIntentCodec.statementSha256(intent))
                .isNotEqualTo(SemanticDefinitionIntentCodec.statementSha256(publish(5)));
        var result = SourceSemanticOutcome.newBuilder().setAction(action.tag()).setVersion(intent.version())
                .setDefinitionSha256(ByteString.copyFrom(HexFormat.of().parseHex(intent.definitionSha256())))
                .setPublicationEpoch(5).setCommittedAt(MetaWireCodec.encodeInstant(DEADLINE)).build();
        var receipt = SourceAuthorityMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                .setAppliedRevision(12).setSemantic(result).build();
        assertThat(SemanticDefinitionIntentCodec.checked(request, intent, action, receipt)).isEqualTo(receipt);
        for (var wrong : List.of(result.toBuilder().clearPublicationEpoch(), result.toBuilder().setPublicationEpoch(4),
                result.toBuilder().setPublicationEpoch(6), result.toBuilder().setVersion(3),
                result.toBuilder().setDefinitionSha256(request.getIntentSha256()), result.toBuilder().setExisting(true),
                result.toBuilder().setStartSha256(request.getIntentSha256()), result.toBuilder().clearCommittedAt(),
                result.toBuilder().setCommittedAt(MetaWireCodec.encodeInstant(DEADLINE.plusSeconds(1))),
                result.toBuilder().setCommittedAt(MetaWireCodec.encodeInstant(DEADLINE.minusNanos(1))))) {
            var changed = receipt.toBuilder().setSemantic(wrong).build();
            assertThatThrownBy(() -> SemanticDefinitionIntentCodec.checked(request, intent, action, changed))
                    .isInstanceOfSatisfying(StatusRuntimeException.class,
                            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.DATA_LOSS));
        }
    }

    private static Intent publish(long epoch) {
        var owner = new DdlOwner(new ExecutionAnchor("publish", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
        return new Intent("publish", owner, "21".repeat(32), new Scope("tenant", "alice", "lake", "sales", 1),
                "totals", 2, "26".repeat(32), List.of(), new Publish(OptionalLong.of(epoch)));
    }
}
