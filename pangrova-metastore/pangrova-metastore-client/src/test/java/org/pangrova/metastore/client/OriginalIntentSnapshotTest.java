package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnsafeByteOperations;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OriginalIntentSnapshotTest {
    @Test
    void originalIdentityAndPayloadSurviveCallerBufferReuse() {
        byte[] buffer = {1, 2, 3};
        ByteString original = ByteString.copyFrom(buffer);
        ByteString shared = UnsafeByteOperations.unsafeWrap(buffer);
        var intent = new SourceIssuerIntentCodec.EncodedIssuerIntent(1, shared, shared, shared, Instant.EPOCH);
        buffer[1] = 42;
        assertEquals(original, intent.operationId());
        assertEquals(original, intent.intentSha256());
        assertEquals(original, intent.canonicalOriginalBody());
    }

    @Test
    void originalReceiptDetachesByteFieldsInsideGeneratedMessages() {
        byte[] buffer = {5, 6, 7};
        ByteString original = ByteString.copyFrom(buffer);
        var receipt = SourceAuthorityMutationReceipt.newBuilder()
                .setOperationId(UnsafeByteOperations.unsafeWrap(buffer)).build();
        var committed = new SourcePublicationAuthorityClient.Known(receipt);
        buffer[1] = 42;
        assertEquals(original, committed.receipt().getOperationId());
    }

    @Test
    void snapshotRejectsAChangedExecutionIdentity() {
        var request = ExecutionOwnerMutationRequest.newBuilder()
                .setExecutionId("query" + Character.MIN_HIGH_SURROGATE).build();
        assertThrows(IllegalArgumentException.class,
                () -> MetaWireCodec.snapshot(request, ExecutionOwnerMutationRequest.parser()));
    }

    @Test
    void oversizedMessagesCannotWrapTheirEncodedSizeIntoTheChannelBudget() {
        var chunk = ByteString.copyFrom(new byte[1024 * 1024]);
        // The values share the same immutable backing storage. Only their wire representation is huge.
        for (int count : new int[]{2048, 4096}) {
            var field = UnknownFieldSet.Field.newBuilder();
            for (int i = 0; i < count; i++) field.addLengthDelimited(chunk);
            var request = ExecutionOwnerMutationRequest.newBuilder()
                    .setUnknownFields(UnknownFieldSet.newBuilder().addField(200, field.build()).build()).build();
            assertThrows(IllegalArgumentException.class,
                    () -> MetaWireCodec.snapshot(request, ExecutionOwnerMutationRequest.parser()));
        }
    }

    @Test
    void snapshotPreservesSeparateUnknownFieldsAndRejectsFieldCollisions() {
        var field = UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.copyFromUtf8("other")).build();
        var request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId("query")
                .setUnknownFields(UnknownFieldSet.newBuilder().addField(200, field).build()).build();
        assertEquals(request, MetaWireCodec.snapshot(request, ExecutionOwnerMutationRequest.parser()));
        var overlapping = request.toBuilder().setUnknownFields(UnknownFieldSet.newBuilder()
                .addField(ExecutionOwnerMutationRequest.EXECUTION_ID_FIELD_NUMBER, field).build()).build();
        assertThrows(IllegalArgumentException.class,
                () -> MetaWireCodec.snapshot(overlapping, ExecutionOwnerMutationRequest.parser()));
    }
}
