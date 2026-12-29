package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ProvisionRootScope;
import org.pangrova.protocol.meta.v1.QueryJournalAction;
import org.pangrova.protocol.meta.v1.QueryJournalMutationRequest;
import org.pangrova.protocol.meta.v1.QueryJournalServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCurrentJournalProviderActorRequest;
import org.pangrova.protocol.meta.v1.RootQueryJournalProviderPolicy;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.security.KeyPair;
import java.security.Signature;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Signed journal provider evidence for the test's pending execution scope. */
final class LiveJournalQualification {
    private LiveJournalQualification() {}

    static void requireUnreleased(MetaClient admin, MetaRoute execution) {
        requireActorFailure(admin, execution, SourceAuthorityUnavailable.Reason.UNAVAILABLE, Status.Code.UNAVAILABLE);
    }

    static void requireReleasedProvider(MetaRoute execution, MetaClient provider, byte[] leaf, MetaClient admin) {
        var limit = Duration.ofSeconds(5);
        var deadline = MetaCallDeadline.absoluteAfter(limit);
        var workflow = MetaCallDeadline.start(deadline, limit);
        var journal = provider.queryJournalAuthority(execution);
        var actor = journal.requireProviderActor(journal.currentProviderActor(deadline, workflow), workflow);
        assertEquals(HexFormat.of().formatHex(leaf), actor.certificateSha256());
        // The enrolled root administrator has a trusted certificate but no provider role on this same route.
        requireActorFailure(admin, execution, SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                Status.Code.PERMISSION_DENIED);
    }

    private static void requireActorFailure(MetaClient admin, MetaRoute execution,
            SourceAuthorityUnavailable.Reason reason, Status.Code status) {
        var limit = Duration.ofSeconds(5);
        var deadline = MetaCallDeadline.absoluteAfter(limit);
        var workflow = MetaCallDeadline.start(deadline, limit);
        var request = ReadCurrentJournalProviderActorRequest.newBuilder()
                .setExecutionRoute(MetaWireCodec.encodeRoute(execution))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var wire = QueryJournalServiceGrpc.newBlockingStub(admin.channel())
                .withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS)
                .readCurrentJournalProviderActor(request);
        assertTrue(wire.hasUnavailable(), wire::toString);
        assertEquals(reason, wire.getUnavailable().getReason(), wire::toString);
        var journal = admin.queryJournalAuthority(execution);
        var denied = assertThrows(StatusRuntimeException.class, () -> journal.currentProviderActor(deadline, workflow));
        assertEquals(status, denied.getStatus().getCode(), denied::toString);
    }

    static void qualify(MetaClientConfig tls, ProvisionRootScope spec, RootRecoveryAuthorityClient.PendingScope pending,
            KeyPair signer, byte[] administrator, long revision) throws Exception {
        var journal = spec.getExecutionOwner().getJournalProvider();
        byte[] provider = encode(out -> {
            out.writeBytes("PANGROVA-META-ORIGINAL-QUERY-JOURNAL-PROVIDER-POLICY-V17\0");
            policy(out, journal);
        });
        byte[] role = encode(out -> {
            for (String field : new String[] {"pangrova-independent-role-acceptance-v1", "META_QUERY_JOURNAL_PROVIDER",
                    "e".repeat(40), "fixture", "linux-x86_64", "49", "1", "01".repeat(32), "02".repeat(32),
                    "03".repeat(32), "04".repeat(32), "fixture-role", "09".repeat(32)}) {
                frame(out, ByteString.copyFromUtf8(field));
            }
            out.writeInt(1);
            frame(out, ByteString.copyFromUtf8("META_QUERY_JOURNAL_V17:" + Sha256Digests.sha256Hex(provider)));
        });
        var signature = Signature.getInstance("Ed25519");
        signature.initSign(signer.getPrivate());
        signature.update(role);
        byte[] signed = signature.sign();
        byte[] publicKey = signer.getPublic().getEncoded();
        var created = pending.created();
        var scope = scopeHash(spec);
        var action = QueryJournalAction.QUERY_JOURNAL_ACTION_QUALIFY_PROVIDER;
        byte[] selection = encode(out -> {
            out.writeByte(action.getNumber());
            out.write(scope);
            frame(out, envelope(1, created.getIndex(), 0,
                    longs(created.getTerm(), created.getNodeId(), created.getIndex())));
        });
        byte[] body = encode(out -> {
            out.write(selection);
            out.write(administrator);
            out.writeLong(revision);
            out.write(publicKey, publicKey.length - 32, 32);
            frame(out, ByteString.copyFrom(role));
            out.write(signed);
        });
        var operation = digest(encode(out -> {
            out.writeBytes("PANGROVA-META-QUERY-JOURNAL-ACTION-V17\0");
            out.write(selection);
        }));
        Instant deadline = Instant.now().plusSeconds(4).truncatedTo(ChronoUnit.MICROS);
        var intent = digest(encode(out -> {
            out.writeBytes("PANGROVA-META-QUERY-JOURNAL-INTENT-V17\0");
            frame(out, operation);
            out.writeLong(deadline.getEpochSecond());
            out.writeInt(deadline.getNano());
            frame(out, ByteString.copyFrom(body));
        }));
        var request = QueryJournalMutationRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(pending.route()))
                .setOperationId(operation).setIntentSha256(intent)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setQualifyProvider(IntentEnvelopeCodec.journal(action, ByteString.copyFrom(body))).build();
        IntentEnvelopeAssertions.assertEnvelope(request.getQualifyProvider(), 1, ByteString.copyFrom(body), intent);
        var channel = LiveTaskWindowRecovery.setupChannel(tls);
        try {
            var result = QueryJournalServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(4, TimeUnit.SECONDS).mutateQueryJournal(request);
            assertTrue(result.getReceipt().hasQualified(), result::toString);
            var receipt = result.getReceipt();
            assertEquals(operation, receipt.getOperationId());
            assertEquals(intent, receipt.getIntentSha256());
            assertEquals(ByteString.copyFrom(scope), receipt.getQualified().getScopePolicySha256());
        } finally {
            assertTrue(channel.shutdown().awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static byte[] scopeHash(ProvisionRootScope spec) throws IOException {
        var execution = spec.getExecutionOwner();
        var journal = execution.getJournalProvider();
        var receipt = spec.getReceipt();
        var archive = spec.getArchive();
        return digest(encode(out -> {
            out.writeBytes("PANGROVA-META-ORIGINAL-ROOT-SCOPE-POLICY-V17\0");
            out.writeByte(3);
            // Kind 59 has feature bits RenewOwned, TaskWindow and QueryJournal.
            // Provisioning starts with no live quota usage, retained task rows or table terms.
            frame(out, envelope(59, 0, 1 | 512 | 1024, longs(execution.getMaxAnchors(),
                    execution.getMaxProtections(), execution.getMaxWindows(), execution.getMaxWindowsPerExecution(),
                    execution.getMaxBytes(), execution.getMaxLeaseMillis(), 0, 0, 0, 0, execution.getMaxJournalRecords(),
                    execution.getMaxJournalBytes(), journal.getMaximumEventBytes(), 0, 0, 0, execution.getMaxTaskWindows(),
                    execution.getMaxTaskWindowSlots(), execution.getMaxTaskWindowCredits(), 0, 0, 0, 0, 0)));
            policy(out, journal);
            frame(out, envelope(17, 0, 0, encode(data -> {
                data.writeInt(receipt.getMaxRosterAnchors());
                data.writeInt(receipt.getMaxReceiptPayload());
                data.write(longs(receipt.getMaxCount(), receipt.getMaxBytes(), 0, 0, 0, 0));
            })));
            out.writeByte(archive.getProviderValue());
            archive.getProviderScopeSha256().writeTo(out);
            frame(out, archive.getExactKeyPrefixBytes());
            out.write(longs(archive.getMinHotReplayMillis(), archive.getMinArchiveProtectionMillis(),
                    archive.getMaxObjectBytes()));
            out.writeInt(archive.getMaxLeafBytes());
        })).toByteArray();
    }

    private static void policy(DataOutputStream out, RootQueryJournalProviderPolicy provider) throws IOException {
        out.writeByte(provider.getProviderValue());
        provider.getProviderScopeSha256().writeTo(out);
        frame(out, provider.getExactKeyPrefixBytes());
        provider.getSignerSha256().writeTo(out);
        out.writeLong(provider.getMaximumEventBytes());
    }

    private static ByteString envelope(int kind, long revision, long features, byte[] payload) throws IOException {
        byte[] raw = encode(out -> {
            out.writeShort(kind);
            out.writeShort(0);
            out.writeLong(features);
            out.writeLong(revision);
            out.writeInt(payload.length);
            out.write(payload);
        });
        return ByteString.copyFrom(raw).concat(digest(encode(out -> {
            out.writeBytes("PANGROVA-META-STORAGE-V1\0");
            out.write(raw);
        })));
    }

    private static ByteString digest(byte[] value) {
        return ByteString.copyFrom(Sha256Digests.sha256().digest(value));
    }

    private static byte[] longs(long... values) throws IOException {
        return encode(out -> {
            for (long value : values) out.writeLong(value);
        });
    }

    private static void frame(DataOutputStream out, ByteString value) throws IOException {
        out.writeShort(value.size());
        value.writeTo(out);
    }

    private interface Encoder { void write(DataOutputStream out) throws IOException; }

    private static byte[] encode(Encoder encoder) throws IOException {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            encoder.write(out);
        }
        return buffer.toByteArray();
    }
}
