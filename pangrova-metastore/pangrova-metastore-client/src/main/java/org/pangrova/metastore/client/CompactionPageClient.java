package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadCompactionPageRequest;
import org.pangrova.protocol.meta.v1.ReadCompactionPageResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** An original maintenance page and its per-attempt stage evidence, selected by exact identity. */
@Internal
public final class CompactionPageClient {
    private static final int MAX_FRAME = 64 * 1024;
    private static final int DRAIN_GROUPS = 128;
    private static final UUID NIL = new UUID(0, 0);
    private static final byte[] DOMAIN = ascii("PANGROVA-META-COMPACTION-PAGE-V17\0");
    private static final MethodDescriptor<ReadCompactionPageRequest, ReadCompactionPageResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadCompactionPageMethod(),
                    ReadCompactionPageResponse.parser(), MAX_FRAME);
    private final Channel channel;
    private final ReadRoute route;
    private final ByteString certificate;

    CompactionPageClient(Channel channel, MetaRoute route, ByteString certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = Objects.requireNonNull(certificate);
        SourceAuthorityChecks.requireNonzeroDigest(certificate.toByteArray(), "Coordinator certificate");
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Invalid compaction source route");
        }
    }

    public record Key(UUID table, UUID run, long epoch, long ordinal) {
        public Key {
            if (epoch <= 0 || ordinal < 0 || Objects.requireNonNull(table).equals(NIL)
                    || Objects.requireNonNull(run).equals(NIL)) throw invalid("Invalid compaction identity");
        }
    }

    public record Page(Key key, String plan, String cursor, Optional<String> next,
            List<UUID> attempts, List<String> inventories, ObjectRef original, Optional<String> settlement) {
        public Page {
            Objects.requireNonNull(key);
            digestBytes(plan);
            digestBytes(cursor);
            next.ifPresent(SourceCatalogIntentCodec::digestBytes);
            settlement.ifPresent(SourceCatalogIntentCodec::digestBytes);
            original.requireLimit(16 * 1024 * 1024);
            attempts = List.copyOf(attempts);
            inventories = List.copyOf(inventories);
            inventories.forEach(SourceCatalogIntentCodec::digestBytes);
            if (attempts.size() != inventories.size() || inventories.size() != new HashSet<>(inventories).size()
                    || attempts.size() > 256 || attempts.contains(NIL)
                    || attempts.size() != new HashSet<>(attempts).size()
                    || key.ordinal() > Long.MAX_VALUE - attempts.size()
                    || next.filter(cursor::equals).isPresent()
                    || (attempts.isEmpty() && (next.isPresent() || key.ordinal() != 0))) {
                throw invalid("Invalid original compaction page");
            }
        }
    }

    public record Prepared(Key key, String plan, String cursor, Optional<String> next, List<String> inventories,
            ObjectRef original) {
        public Prepared {
            Objects.requireNonNull(key);
            digestBytes(plan); digestBytes(cursor); next.ifPresent(SourceCatalogIntentCodec::digestBytes);
            inventories = List.copyOf(inventories); inventories.forEach(SourceCatalogIntentCodec::digestBytes);
            if (inventories.size() > 256 || new HashSet<>(inventories).size() != inventories.size()
                    || inventories.isEmpty() && (key.ordinal() != 0 || next.isPresent()) || next.equals(Optional.of(cursor))
                    || key.ordinal() > Long.MAX_VALUE - inventories.size()) throw invalid("Invalid prepared Paimon page");
            original.requireLimit(16 * 1024 * 1024);
        }
    }

    public record Prefix(Key first, String plan, long count, long lastOrdinal, long nextOrdinal, Optional<String> next, long issued) {
        public Prefix {
            digestBytes(plan); next.ifPresent(SourceCatalogIntentCodec::digestBytes);
            if (first.ordinal() != 0 || count <= 0 || lastOrdinal < 0 || nextOrdinal < lastOrdinal || nextOrdinal - lastOrdinal > 256
                    || (count == 1) != (lastOrdinal == 0) || count - 1 > lastOrdinal || issued < 0 || issued > count
                    || next.isPresent() && (issued != 0 || nextOrdinal == 0)) throw invalid("Invalid original Paimon prefix");
        }
    }

    public Optional<Prefix> prefix(Key first, Instant deadline, MetaCallDeadline workflow) {
        return read(first, null, false, null, 1, deadline, workflow).map(raw -> CompactionPageCodec.prefix(raw,first));
    }

    public Optional<Prepared> prepared(Key key, Instant deadline, MetaCallDeadline workflow) {
        return read(key, null, false, null, 2, deadline, workflow).map(raw -> CompactionPageCodec.prepared(raw,key));
    }

    public void prepare(DdlOwner owner, Prepared page, Instant deadline, MetaCallDeadline workflow) {
        commit(owner,page.key(),encode(out -> { out.writeByte(10); CompactionPageCodec.prepared(out,page); }),deadline,workflow);
    }

    public record Stage(long group, UUID attempt, long sequence, long timestampMs, ObjectRef original) {
        public Stage {
            original.requireLimit(16 * 1024 * 1024);
            if (group < 0 || Objects.requireNonNull(attempt).equals(NIL) || sequence < 0 || timestampMs <= 0) {
                throw invalid("Invalid compaction stage");
            }
        }
    }

    public Optional<Page> page(Key key, Instant deadline, MetaCallDeadline workflow) {
        return read(key, null, false, deadline, workflow).map(bytes -> CompactionPageCodec.page(bytes, key));
    }

    public Optional<Stage> stage(Key key, long group, UUID attempt, Instant deadline, MetaCallDeadline workflow) {
        return read(key, group, false, deadline, workflow).map(bytes -> CompactionPageCodec.stage(bytes, key, group, attempt));
    }

    Optional<ByteString> read(Key key, Long group, boolean objects, Instant deadline, MetaCallDeadline workflow) {
        return read(key, group, objects, null, deadline, workflow);
    }

    Optional<ByteString> read(Key key, Long group, boolean objects, Integer part, Instant deadline,
            MetaCallDeadline workflow) {
        return read(key,group,objects,part,0,deadline,workflow);
    }

    private Optional<ByteString> read(Key key, Long group, boolean objects, Integer part, int preparation,
            Instant deadline, MetaCallDeadline workflow) {
        return read(key, group, objects, part, preparation, null, deadline, workflow);
    }

    public LanceCompactionJournal lance(Key key) {
        return new LanceCompactionJournal(this, key);
    }

    Optional<ByteString> lance(Key key, int part, Instant deadline, MetaCallDeadline workflow) {
        return read(key, null, false, null, 0, part, deadline, workflow);
    }

    private Optional<ByteString> read(Key key, Long group, boolean objects, Integer part, int preparation,
            Integer lancePart, Instant deadline, MetaCallDeadline workflow) {
        var builder = ReadCompactionPageRequest.newBuilder().setRoute(route).setObjectLedger(objects).setPreparationKind(preparation)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setTableId(CompactionPageCodec.id(key.table())).setRunId(CompactionPageCodec.id(key.run()))
                .setEpoch(key.epoch()).setPageOrdinal(key.ordinal());
        if (group != null) builder.setGroupOrdinal(group);
        if (part != null) builder.setPaimonPart(part);
        if (lancePart != null) builder.setLancePart(lancePart);
        var request = builder.build();
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
            throw new IllegalStateException("Compaction page unavailable: " + reason);
        }
        var page = response.getObservation();
        if (!request.equals(page.getSelection()) || !page.hasApplied() || !page.hasObservedAt()
                || !page.hasObservationExpiresAt()) throw invalid("Invalid compaction selection");
        var observed = ReadObservationChecks.requireReadCut(route, page.getSelection().getRoute(),
                page.getApplied(), page.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(
                observed, page.getObservationExpiresAt(), deadline, "Expired compaction observation"));
        return page.hasOriginal() ? Optional.of(page.getOriginal()) : Optional.empty();
    }

    /** Commits the immutable page, its inventory index and its complete group roster before dispatch. */
    public void issue(DdlOwner owner, Page page, Instant deadline, MetaCallDeadline workflow) {
        if (page.settlement().isPresent()) throw invalid("Cannot issue an already settled page");
        commit(owner, page.key(), encode(out -> {
            out.writeByte(1);
            CompactionPageCodec.writePage(out, page);
        }), deadline, workflow);
    }

    /** Original Paimon task inventory and verified Worker output count are part of the same Stage transaction. */
    public void reportPaimon(DdlOwner owner,Key key,Stage stage,String inputInventory,int inputs,int outputs,
            Instant deadline,MetaCallDeadline workflow){
        if(inputs<=0 || outputs<0)throw invalid("Invalid Paimon stage counts");
        commit(owner,key,encode(out->{
            out.writeByte(11);CompactionPageCodec.writeStage(out,key,stage);
            CompactionPageCodec.writeKey(out,key);out.writeLong(stage.group());CompactionPageCodec.id(stage.attempt()).writeTo(out);
            out.write(digestBytes(inputInventory));out.write(digestBytes(stage.original().contentSha256()));
            out.writeInt(inputs);out.writeInt(outputs);
        }),deadline,workflow);
    }

    /** Records one exact stage result while its original Worker still owns the dispatch. */
    public void report(DdlOwner owner, Key key, Stage stage, Instant deadline, MetaCallDeadline workflow) {
        commit(owner, key, encode(out -> {
            out.writeByte(2);
            CompactionPageCodec.writeStage(out, key, stage);
        }), deadline, workflow);
    }

    /** Advances the cursor only when every bound stage has an independent physical drain. */
    public void settle(DdlOwner owner, Page page, String digest, Instant deadline, MetaCallDeadline workflow) {
        settle(owner, page, digest, Optional.empty(), deadline, workflow);
    }

    /** A newer execution and table lease can seal only the already issued final page. */
    public void settle(DdlOwner owner, Page page, String digest, Optional<CompactionObjectLedger.Successor> successor,
            Instant deadline, MetaCallDeadline workflow) {
        if (successor.isPresent() && page.next().isPresent()) throw invalid("Cannot advance a successor cursor");
        var key = page.key();
        if (page.settlement().isEmpty() && page.attempts().size() > DRAIN_GROUPS) {
            for (int i = 0; i < page.attempts().size(); i += DRAIN_GROUPS) {
                int chunk = i / DRAIN_GROUPS;
                commit(owner, key, encode(out -> {
                    out.writeByte(successor.isPresent() ? 7 : 4);
                    CompactionPageCodec.writeKey(out, key);
                    if (successor.isPresent()) CompactionObjectLedger.claim(out, successor);
                    out.writeByte(chunk);
                }), deadline, workflow);
            }
        }
        commit(owner, key, encode(out -> {
            out.writeByte(successor.isPresent() ? 8 : 3);
            CompactionPageCodec.writeKey(out, key);
            if (successor.isPresent()) CompactionObjectLedger.claim(out, successor);
            out.write(digestBytes(digest));
        }), deadline, workflow);
    }

    void commit(DdlOwner owner, Key key, byte[] action, Instant deadline, MetaCallDeadline workflow) {
        commit(owner, key, action, false, deadline, workflow);
    }

    void commit(DdlOwner owner, Key key, byte[] action, boolean enter, Instant deadline, MetaCallDeadline workflow) {
        if (!SourceAuthorityChecks.digestMatches(owner.coordinatorCertificate(), certificate)
                || !owner.anchor().executionId().equals(key.run().toString())) {
            throw invalid("Foreign compaction owner");
        }
        byte[] body = encode(out -> {
            SourceCatalogIntentCodec.writeOwner(out, owner);
            out.write(action);
        });
        var operation = CompactionPageCodec.id(UUID.randomUUID());
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_COMPACTION_PAGE_VALUE, operation, body, deadline);
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                .setCompactionPage(command.envelope()).build();
        var expected = ByteString.copyFrom(hash(DOMAIN, body));
        if (enter) {
            var mutation = new SourceMutationCall<>(channel, request, receipt -> {
                SourceAuthorityChecks.requireReceipt(request, receipt);
                if (!receipt.getCompactionPageSha256().equals(expected)) throw invalid("Foreign Lance issuance");
                return true;
            }, reason -> { throw new SourceMutation.Declined(reason); }, false);
            SourceEffectPermit.enter(mutation, org.pangrova.protocol.meta.v1.SourceAuthorityEntered.Kind.NATIVE_PROVIDER,
                    deadline, workflow);
            return;
        }
        var receipt = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!receipt.getCompactionPageSha256().equals(expected)) {
            throw invalid("Compaction receipt did not bind the submitted page");
        }
    }
}
