package org.pangrova.metastore.client;

import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CurrentAnchorAbsent;
import org.pangrova.protocol.meta.v1.CurrentAnchorObservation;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorResponse;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.Arrays;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class CurrentAnchorClientTest {
    @Test
    void actualGrpcBoundedResponseAndDeadline() throws Exception {
        String name = InProcessServerBuilder.generateName();
        var generated = ExecutionOwnerServiceGrpc.getReadCurrentExecutionAnchorMethod();
        var raw = generated.toBuilder(generated.getRequestMarshaller(), new MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                try {
                    return stream.readAllBytes();
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            }
        }).build();
        AtomicBoolean unknown = new AtomicBoolean();
        AtomicBoolean malformed = new AtomicBoolean();
        AtomicBoolean late = new AtomicBoolean();
        var service = ServerServiceDefinition.builder(ExecutionOwnerServiceGrpc.SERVICE_NAME)
                .addMethod(raw, ServerCalls.asyncUnaryCall((request, observer) -> {
                    if (late.get()) {
                        try {
                            // A deliberately withheld server response must exceed the actual client deadline.
                            new CountDownLatch(1).await(100, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                    Instant now = Instant.now();
                    var response = ReadCurrentExecutionAnchorResponse.newBuilder()
                            .setObservation(CurrentAnchorObservation.newBuilder().setRoute(request.getRoute())
                                    .setExecutionId(request.getExecutionId()).setAppliedRevision(3)
                                    .setObservedAt(AnchorInstant.newBuilder().setEpochSecond(now.getEpochSecond())
                                            .setNano(now.getNano()))
                                    .setAbsent(CurrentAnchorAbsent.getDefaultInstance())).build().toByteArray();
                    if (unknown.get()) {
                        byte[] changed = Arrays.copyOf(response, response.length + 3);
                        changed[response.length] = (byte) 0xa0;
                        changed[response.length + 1] = 6;
                        changed[response.length + 2] = 1;
                        response = changed;
                    }
                    if (malformed.get()) {
                        response = new byte[] {0x08};
                    }
                    observer.onNext(response);
                    observer.onCompleted();
                })).build();
        var server = InProcessServerBuilder.forName(name).addService(service).build().start();
        var channel = InProcessChannelBuilder.forName(name).build();
        try {
            var client = new CurrentAnchorClient(channel);
            var route = new MetaRoute(new byte[] {1}, new byte[] {2}, new byte[] {3}, 1, 1, 1);
            assertTrue(client.read(route, "query", Instant.now().plusSeconds(2), OptionalLong.of(2)).isEmpty());
            unknown.set(true);
            assertTrue(client.read(route, "query", Instant.now().plusSeconds(2), OptionalLong.of(2)).isEmpty());
            unknown.set(false);
            malformed.set(true);
            assertThrows(RuntimeException.class, () ->
                    client.read(route, "query", Instant.now().plusSeconds(2), OptionalLong.of(2)));
            malformed.set(false);
            late.set(true);
            assertThrows(RuntimeException.class, () ->
                    client.read(route, "query", Instant.now().plusMillis(10), OptionalLong.of(2)));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
