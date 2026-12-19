package org.pangrova.common.net;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.Flow;

import static org.assertj.core.api.Assertions.assertThat;

class BoundedHttpBodySubscriberTest {
    @Test
    void observersCannotCompleteTheTransportBody() {
        var subscriber = new BoundedHttpBodySubscriber(8);
        var original = subscriber.getBody().toCompletableFuture();
        var independentObserver = subscriber.getBody().toCompletableFuture();
        assertThat(independentObserver.complete(new byte[]{9})).isTrue();
        assertThat(original).isNotDone();

        subscriber.onSubscribe(new Flow.Subscription() {
            @Override public void request(long count) {}
            @Override public void cancel() { throw new AssertionError("Small response must not be cancelled"); }
        });
        subscriber.onNext(List.of(ByteBuffer.wrap(new byte[]{1, 2, 3})));
        subscriber.onComplete();

        assertThat(original.join()).containsExactly(1, 2, 3);
        assertThat(subscriber.getBody().toCompletableFuture().join()).containsExactly(1, 2, 3);
    }
}
