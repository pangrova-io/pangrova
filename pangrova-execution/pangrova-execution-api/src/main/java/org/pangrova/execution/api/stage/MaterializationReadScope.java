package org.pangrova.execution.api.stage;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/** One immutable admitted INSERT input, independent of client snapshot-read fences. */
@Internal
public record MaterializationReadScope(String planSha256, List<Member> sources) {
    private static final int MAX_SOURCE_NAME_BYTES = 2048;
    private static final int MAX_PHYSICAL_IDENTITY_BYTES = 8192;
    private static final int MAX_READ_SCOPE_BYTES = 65536;

    public MaterializationReadScope {
        requireDigest(planSha256);
        if (sources.isEmpty() || sources.size() > 16) {
            throw new IllegalArgumentException("Invalid selected source count");
        }
        sources = List.copyOf(sources.stream()
                .sorted((a, b) -> Utf8Order.compareUnsigned(a.name(), b.name())).toList());
        long ranges = sources.stream().filter(AppendMember.class::isInstance).count();
        if (ranges != 0 && (ranges != 1 || sources.size() != 2)) {
            throw new IllegalArgumentException("Append read scope requires one exact range and one base snapshot");
        }
        if (sources.stream().map(Member::name).distinct().count() != sources.size()
                || canonical(sources).length > MAX_READ_SCOPE_BYTES) {
            throw new IllegalArgumentException("Duplicate or oversized retained read scope");
        }
    }

    public sealed interface Member permits SnapshotMember, AppendMember {
        SnapshotMember selected();
        default String name() { return selected().name(); }
        default String catalogSha256() { return selected().catalogSha256(); }
    }

    /** Exact complete snapshot selection. */
    public record SnapshotMember(String name, long snapshot, String sourceIdentity, String catalogSha256)
            implements Member {
        public SnapshotMember {
            requireText(name, MAX_SOURCE_NAME_BYTES);
            requireText(sourceIdentity, MAX_PHYSICAL_IDENTITY_BYTES);
            requireDigest(catalogSha256);
            if (snapshot <= 0) throw new IllegalArgumentException("Invalid retained source snapshot");
        }

        @Override public SnapshotMember selected() { return this; }
    }

    /** Source rows added in (before, selected]; before is a proof endpoint, not another scan. */
    public record AppendMember(SnapshotMember selected, long beforeSnapshot, String beforeIdentity)
            implements Member {
        public AppendMember {
            Objects.requireNonNull(selected, "selected");
            requireText(beforeIdentity, MAX_PHYSICAL_IDENTITY_BYTES);
            if (beforeSnapshot <= 0 || beforeSnapshot == selected.snapshot()
                    || beforeIdentity.equals(selected.sourceIdentity())) {
                throw new IllegalArgumentException("Invalid retained append interval");
            }
        }
    }

    public int sourceCount() { return sources.size(); }

    public Member requireSource(String name) {
        return sources.stream().filter(member -> member.name().equals(name)).findFirst()
                .orElseThrow(() -> new IllegalStateException("Unexpected source in admitted materialization"));
    }

    /** Snapshot-only transcripts retain v1 bytes; typed append scopes use v2 with explicit member tags. */
    public byte[] canonicalScope() { return canonical(sources); }

    private static byte[] canonical(List<Member> sources) {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            boolean typed = sources.stream().anyMatch(AppendMember.class::isInstance);
            frame(out, typed ? "materialization-read-scope-v2" : "materialization-read-scope-v1");
            out.writeInt(sources.size());
            for (var source : sources) {
                if (typed) out.writeByte(source instanceof AppendMember ? 1 : 0);
                var selected = source.selected();
                frame(out, selected.name());
                out.writeLong(selected.snapshot());
                frame(out, selected.sourceIdentity());
                frame(out, selected.catalogSha256());
                if (source instanceof AppendMember range) {
                    out.writeLong(range.beforeSnapshot());
                    frame(out, range.beforeIdentity());
                }
            }
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode in-memory read scope", impossible);
        }
    }

    private static void frame(DataOutputStream out, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static void requireDigest(String digest) {
        if (!Sha256Digests.isSha256Hex(digest)) throw new IllegalArgumentException("Invalid canonical digest");
    }

    private static void requireText(String text, int limit) {
        if (text == null || text.isBlank() || text.indexOf(0) >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(text)
                || text.getBytes(StandardCharsets.UTF_8).length > limit) {
            throw new IllegalArgumentException("Invalid bounded admission identity");
        }
    }
}
