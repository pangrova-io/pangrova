package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonStageExchange;
import org.pangrova.protocol.catalog.PaimonStageMessages;
import org.pangrova.protocol.catalog.PaimonStageOutputCommitment;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Worker-only stage control client. No JDBC connection, publisher, namespace deletion, or client-selected SQL. */
@Internal
public final class PaimonStageControlClient {
    private static final Duration TIMEOUT = Duration.ofSeconds(12);
    private final URI endpoint;
    private final String peerCredential;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(TIMEOUT)
            .followRedirects(HttpClient.Redirect.NEVER).build();

    public PaimonStageControlClient(URI coordinator, String peerCredential) {
        this(coordinator, peerCredential, false);
    }
    public static PaimonStageControlClient forLoopbackTest(URI coordinator, String peerCredential) {
        return new PaimonStageControlClient(coordinator, peerCredential, true);
    }
    private PaimonStageControlClient(URI coordinator, String credential, boolean loopback) {
        var scheme = coordinator.getScheme();
        if (coordinator.getRawUserInfo() != null || coordinator.getRawQuery() != null
                || coordinator.getRawFragment() != null || coordinator.getHost() == null
                || !("https".equals(scheme) || (loopback && "http".equals(scheme)
                        && List.of("127.0.0.1", "[::1]", "::1").contains(coordinator.getHost())))) {
            throw new IllegalArgumentException("Stage control requires an authenticated Coordinator HTTPS origin");
        }
        if (credential == null || credential.isBlank()) throw new IllegalArgumentException("Missing peer credential");
        this.endpoint = coordinator.resolve(PaimonStageExchange.PATH);
        this.peerCredential = credential;
    }

    /** The unresolved exact catalog has already passed the role's tenant/deployment/installed-capability checks. */
    public PaimonCompactionAuthority.WorkerAccess access(SourceCatalogDeclaration declaration) {
        Objects.requireNonNull(declaration);
        return request -> new RemoteStage(declaration, request);
    }

    private final class RemoteStage implements PaimonCompactionAuthority.StageReservations {
        private final CompactionStageCodec.Work work;
        private final PaimonStageExchange.Ref ref;
        private final PaimonCompactionAuthority.Recorded original;

        private RemoteStage(SourceCatalogDeclaration declaration, TaskRequest request) {
            work = CompactionStageCodec.decodeTask(request);
            ref = PaimonStageExchange.Ref.of(request);
            original = exchange(PaimonStageExchange.Operation.OPEN, null, PaimonStageExchange.Source.class)
                    .reopen(request, declaration);
        }

        @Override public CompactionStage.Attempt attempt() { return work.attempt(); }
        @Override public PaimonCompactionAuthority.Recorded recorded() { return original; }
        @Override public void requireActive() { action(PaimonStageExchange.Operation.ACTIVE, null); }
        @Override public void beginStage() { action(PaimonStageExchange.Operation.BEGIN, null); }
        @Override public List<CatalogObjectMembership.Receipt> originalMembers(long start, int limit) {
            var response = exchange(PaimonStageExchange.Operation.MEMBERS, new PaimonStageExchange.Page(start, limit),
                    CatalogObjectMembership.Receipt[].class);
            if (response.length > limit) throw new IllegalStateException("Original membership reply exceeded its page");
            return List.of(response);
        }
        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String hash) {
            return exchange(PaimonStageExchange.Operation.RESERVE, new PaimonStageExchange.Reserve(plan, uri, bytes,
                    hash), PaimonStagedObject.class);
        }
        @Override public void start(PaimonStagedObject slot) { action(PaimonStageExchange.Operation.START, slot); }
        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
            action(PaimonStageExchange.Operation.ACKNOWLEDGE, new PaimonStageExchange.Acknowledged(slot, revision));
        }
        @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
            return exchange(PaimonStageExchange.Operation.OBSERVED, slot, ExactObjectRevision.class);
        }
        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision rev,
                String digest) {
            return exchange(PaimonStageExchange.Operation.CONFIRM, new PaimonStageExchange.Confirmed(slot, rev,
                    digest), CatalogObjectMembership.Receipt.class);
        }
        @Override public void sealOutputs(CompactionStage.Receipt receipt,
                PaimonStageOutputCommitment out) {
            action(PaimonStageExchange.Operation.SEAL, new PaimonStageExchange.Seal(
                    CompactionStageCodec.encodeReceipt(receipt).toByteArray(), out));
        }
        private void action(PaimonStageExchange.Operation operation, Object input) {
            if (!exchange(operation, input, Boolean.class)) throw new IllegalStateException("Stage operation rejected");
        }
        private <T> T exchange(PaimonStageExchange.Operation op, Object input, Class<T> type) {
            try {
                var call = new PaimonStageMessages.Call(ref, op, PaimonStageMessages.value(input));
                var bytes = PaimonStageMessages.write(call, PaimonStageExchange.MAX_COMMAND_BYTES);
                var response = post(bytes);
                return PaimonStageMessages.read(new ByteArrayInputStream(response), PaimonStageExchange.MAX_REPLY_BYTES,
                        type);
            } catch (IOException failure) {
                throw new IllegalStateException("Invalid compaction stage control exchange: " + op, failure);
            }
        }
    }

    /** Join the bounded body before the deadline, including a peer that stops producing after headers. */
    private byte[] post(byte[] bytes) {
        var request = HttpRequest.newBuilder(endpoint).timeout(TIMEOUT).header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + peerCredential)
                .POST(HttpRequest.BodyPublishers.ofByteArray(bytes)).build();
        var buffer = new ByteArrayOutputStream();
        var pending = client.sendAsync(request, info -> {
            if (info.statusCode() != HttpURLConnection.HTTP_OK) return HttpResponse.BodySubscribers.discarding();
            if (info.headers().firstValueAsLong("Content-Length").orElse(-1) > PaimonStageExchange.MAX_REPLY_BYTES) {
                throw new IllegalStateException("Stage reply exceeds control limit");
            }
            return HttpResponse.BodySubscribers.ofByteArrayConsumer(next -> next.ifPresent(chunk -> {
                if (chunk.length > PaimonStageExchange.MAX_REPLY_BYTES - buffer.size()) {
                    throw new IllegalStateException("Stage reply exceeds control limit");
                }
                buffer.writeBytes(chunk);
            }));
        });
        try {
            var reply = pending.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (reply.statusCode() != HttpURLConnection.HTTP_OK) {
                throw new IllegalStateException("Coordinator did not accept the exact original stage operation");
            }
            return buffer.toByteArray();
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted compaction stage operation", interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            pending.cancel(true);
            throw new IllegalStateException("Compaction stage outcome is unknown; do not replay writes", failure);
        }
    }
}
