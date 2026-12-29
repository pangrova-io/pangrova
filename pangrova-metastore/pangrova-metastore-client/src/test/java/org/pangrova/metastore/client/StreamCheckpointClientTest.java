package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;
import org.pangrova.protocol.meta.v1.StreamWatermarkPolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamCheckpointClientTest {
    private static final StreamInitialOffset FIRST = StreamInitialOffset.newBuilder()
            .setTopic("orders").setPartition(0).setOrigin(1).setBegin(0).setEnd(3).setNext(0).build();

    private static final StreamEnrollment VALUE = StreamEnrollment.newBuilder()
            .setProvider("kafka").setIncarnation("cluster/topic").addPartitions(FIRST).build();

    @Test
    void enrollmentIsExactOnlyAndRequiresUniqueOrderedPartitionsWithQualifiedPositions() {
        assertThat(StreamCheckpointClient.enrollment(true, VALUE)).contains(VALUE);
        assertThat(StreamCheckpointClient.enrollment(false, null)).isEmpty();
        assertThatThrownBy(() -> StreamCheckpointClient.enrollment(false, VALUE)).isInstanceOf(RuntimeException.class);
        invalid(VALUE.toBuilder().clearPartitions().build());
        invalid(VALUE.toBuilder().addPartitions(FIRST).build());
        invalid(VALUE.toBuilder().setPartitions(0, FIRST.toBuilder().setPartition(1)).addPartitions(FIRST).build());
        invalid(VALUE.toBuilder().setPartitions(0, FIRST.toBuilder().setNext(1)).build());
        invalid(VALUE.toBuilder().setPartitions(0, FIRST.toBuilder().setOrigin(2)).build());
    }

    @Test
    void watermarkRequiresAnExplicitIdentityAndCompleteZeroVector() {
        var policy = StreamWatermarkPolicy.newBuilder().setSeconds(3).setNanos(123)
                .setPolicyId(ByteString.copyFromUtf8("0123456789abcdef")).build();
        var qualified = VALUE.toBuilder().setWatermark(policy).build();
        assertThat(StreamCheckpointClient.enrollment(true, qualified)).contains(qualified);
        invalid(qualified.toBuilder().setPartitions(0, FIRST.toBuilder().setOrigin(3).setNext(2)).build());
        invalid(qualified.toBuilder().setWatermark(policy.toBuilder().setNanos(1_000_000_000)).build());
        invalid(qualified.toBuilder().setWatermark(policy.toBuilder().clearPolicyId()).build());
    }

    private static void invalid(StreamEnrollment enrollment) {
        assertThatThrownBy(() -> StreamCheckpointClient.enrollment(true, enrollment))
                .isInstanceOf(RuntimeException.class).hasMessageContaining("Invalid stream checkpoint");
    }
}
