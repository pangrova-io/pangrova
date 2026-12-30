package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;

import org.pangrova.common.json.CanonicalJsonMapper;

import java.io.*;
import java.time.*;
import java.util.*;

/**
 * Test-only read of original Index SQL -> exact immutable job -> actual per-rank Meta accepted
 * Native reports.
 */
public final class NativeIndexAcceptance {
    private NativeIndexAcceptance() {}

    public record Header(
            IndexAuthorityClient.Scope scope,
            UUID table,
            IndexAuthorityClient.Row row,
            Optional<IndexAuthorityClient.NativeGeneration> publication) {}

    public record Cut(
            Header header,
            Optional<GenerationClient.Submission> original,
            List<GenerationClient.Completion> ranks) {
        public Cut {
            ranks = List.copyOf(ranks);
            if (header.publication().isPresent() != original.isPresent()
                    || original.isEmpty() && !ranks.isEmpty()
                    || ranks.size() > 64)
                throw new IllegalArgumentException("Invalid Native acceptance cut");
        }
    }

    public static Cut observe(
            SourceCatalogAuthorityClient catalogs,
            IndexAuthorityClient indices,
            GenerationClient jobs,
            String tenant,
            String user,
            String catalog,
            String schema,
            String table,
            String name,
            Optional<Expected> expected) {
        var budget = Duration.ofSeconds(10);
        var end = MetaCallDeadline.absoluteAfter(budget);
        var wf = MetaCallDeadline.start(end, budget);
        var check =
                new SourceCatalogAclView.Check(
                        SourceCatalogAclView.Privilege.SELECT, catalog, schema, table);
        var permission =
                catalogs.readCatalogAcl(
                        tenant, user, Optional.of(check), OptionalLong.empty(), end, wf);
        if (!(permission instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl acl)
                || !acl.observation().authorized()
                || !acl.observation().canAlterAllTables(catalog, schema))
            throw new IllegalStateException("Unqualified Native index observer");
        var dep = acl.observation().findCatalog(catalog).orElseThrow();
        var scope =
                new IndexAuthorityClient.Scope(
                        tenant,
                        user,
                        acl.observation().authorizationRevision(),
                        catalog,
                        dep.incarnation(),
                        dep.revision(),
                        schema,
                        table);
        if (!(indices.read(scope, end, wf) instanceof IndexAuthorityClient.Directory d))
            throw new IllegalStateException("Missing original index directory");
        var rows = d.rows().stream().filter(r -> r.definition().name().equals(name)).toList();
        if (rows.size() != 1 || !List.of(2, 11).contains(rows.get(0).definition().type()))
            throw new IllegalStateException("Missing unique Native declaration");
        var row = rows.get(0);
        if (expected.filter(
                        e ->
                                !e.incarnation().equals(dep.incarnation())
                                        || e.catalogRevision() != dep.revision()
                                        || !e.table().equals(d.tableUuid())
                                        || !row.definition().snapshot().equals(e.snapshot()))
                .isPresent()) throw new IllegalStateException("Wrong original process snapshot");
        var generation = new IndexAuthorityClient.Generation(row.id(), row.generation());
        var pointer = indices.readNative(scope, generation, end, wf);
        var header = new Header(scope, d.tableUuid(), row, pointer);
        if (pointer.isEmpty()) return new Cut(header, Optional.empty(), List.of());
        var p = pointer.orElseThrow();
        if (!p.tableId().equals(d.tableUuid()) || !p.row().equals(row))
            throw new IllegalStateException("Native head changed");
        var work = jobs.work(tenant, p.job(), end, wf).orElseThrow();
        if (work.cancelled().isPresent()
                || !work.publication().filter(p.publication()::equals).isPresent()
                || work.initial().size() != work.original().pages().size()
                || work.initial().size() > 64)
            throw new IllegalStateException("Incomplete Native rank set or superseded publication");
        var reports = new ArrayList<GenerationClient.Completion>();
        for (int rank = 0; rank < work.initial().size(); rank++)
            reports.add(jobs.completion(work, rank, end, wf).orElseThrow());
        var sealed = indices.readNative(scope, generation, end, wf);
        if (!pointer.equals(sealed))
            throw new IllegalStateException("Index publication changed during replay");
        return new Cut(header, Optional.of(work.original()), reports);
    }

    public record Expected(
            String incarnation,
            long catalogRevision,
            UUID table,
            IcebergInputReader.Snapshot snapshot) {}

    private record Frame(
            IndexAuthorityClient.Scope scope,
            UUID table,
            UUID index,
            int generation,
            String name,
            int kind,
            List<String> columns,
            Map<String, String> props,
            long head,
            long snapshot,
            String headSha,
            Instant created,
            Instant updated,
            String job,
            String original,
            long issued,
            GenerationClient.Publication publication) {
        static Frame of(Header h) {
            var r = h.row();
            var d = r.definition();
            var p = h.publication().orElse(null);
            if (r.activeRevision().isPresent()
                    || d.snapshot().writePolicy().isPresent()
                    || d.snapshot().ordinaryFirstWrite()
                    || p != null && (!p.row().equals(r) || !p.tableId().equals(h.table())))
                throw new IllegalArgumentException("Wrong Native original row");
            return new Frame(
                    h.scope(),
                    h.table(),
                    r.id(),
                    r.generation(),
                    d.name(),
                    d.type(),
                    d.columns(),
                    d.properties(),
                    d.snapshot().headRevision(),
                    d.snapshot().snapshotId(),
                    d.snapshot().headSha256(),
                    r.created(),
                    r.updated(),
                    p == null ? null : p.job(),
                    p == null ? null : p.originalSha256(),
                    p == null ? 0 : p.declarationRevision(),
                    p == null ? null : p.publication());
        }

        Header header() {
            var r =
                    new IndexAuthorityClient.Row(
                            index,
                            generation,
                            new IndexAuthorityClient.Definition(
                                    name,
                                    kind,
                                    columns,
                                    props,
                                    new IcebergInputReader.Snapshot(head, snapshot, headSha)),
                            created,
                            updated,
                            Optional.empty());
            if ((publication == null) != (job == null)
                    || (job == null) != (original == null)
                    || publication != null && (issued <= 0 || publication.revision() <= issued))
                throw new IllegalStateException("Invalid Native publication receipt");
            return new Header(
                    scope,
                    table,
                    r,
                    publication == null
                            ? Optional.empty()
                            : Optional.of(
                                    new IndexAuthorityClient.NativeGeneration(
                                            table, r, job, original, issued, publication)));
        }
    }

    public static void write(DataOutputStream out, Cut cut) throws IOException {
        byte[] head =
                CanonicalJsonMapper.writeValueAsStringUnchecked(Frame.of(cut.header()))
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        frame(out, head, 64 * 1024);
        if (cut.original().isEmpty()) return;
        frame(out, cut.original().orElseThrow().canonical(), 448 * 1024);
        out.writeByte(cut.ranks().size());
        for (var rank : cut.ranks()) {
            for (var t : List.of(rank.acquired(), rank.issued(), rank.until(), rank.at())) {
                out.writeLong(t.getEpochSecond());
                out.writeInt(t.getNano());
            }
            frame(out, rank.attempt().toByteArray(), 4096);
            frame(out, rank.report().toByteArray(), 48 * 1024);
        }
    }

    public static Cut read(DataInputStream in) throws IOException {
        var header =
                CanonicalJsonMapper.readExactValueUnchecked(
                                new String(
                                        frame(in, 64 * 1024),
                                        java.nio.charset.StandardCharsets.UTF_8),
                                Frame.class)
                        .header();
        if (header.publication().isEmpty()) return new Cut(header, Optional.empty(), List.of());
        var original = GenerationClient.Submission.decode(frame(in, 448 * 1024));
        int count = in.readUnsignedByte();
        if (count < 1 || count > 64 || count != original.pages().size())
            throw new IOException("Invalid Native report count");
        var reports = new ArrayList<GenerationClient.Completion>();
        for (int n = 0; n < count; n++)
            reports.add(
                    new GenerationClient.Completion(
                            time(in),
                            time(in),
                            time(in),
                            time(in),
                            ByteString.copyFrom(frame(in, 4096)),
                            ByteString.copyFrom(frame(in, 48 * 1024))));
        return new Cut(header, Optional.of(original), reports);
    }

    private static Instant time(DataInputStream in) throws IOException {
        long sec = in.readLong();
        int nano = in.readInt();
        if (nano < 0 || nano > 999_999_999)
            throw new IOException("Invalid Native report timestamp");
        return Instant.ofEpochSecond(sec, nano);
    }

    private static void frame(DataOutputStream out, byte[] bytes, int max) throws IOException {
        if (bytes.length == 0 || bytes.length > max)
            throw new IOException("Invalid Native report frame");
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] frame(DataInputStream in, int max) throws IOException {
        int n = in.readInt();
        if (n <= 0 || n > max) throw new IOException("Invalid Native report frame");
        var bytes = new byte[n];
        in.readFully(bytes);
        return bytes;
    }
}
