package org.pangrova.ai.control.feature;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.DataSplit;

import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/** Internal immutable descriptor pages; this contract supplies no new read or storage authority. */
@Internal
public final class DatasetPhysicalManifest {
    /** In-memory plans and local replay segments retain their original independent bounds. */
    public static final int MAX_MEMBERS = 100_000;
    /** Only the independently staged durable root can address this many members. */
    public static final int MAX_ROOT_MEMBERS = 500_000;
    public static final long MAX_ROOT_BYTES = 1024L * 1024 * 1024;
    public static final int MAX_PAGE_MEMBERS = 256;
    public static final long MAX_PAGE_BYTES = 1024L * 1024;
    public static final long MAX_PLAN_BYTES = 64L * 1024 * 1024;
    public static final int MAX_DESCRIPTOR_BYTES = 256 * 1024;
    private static final int MAX_DESCRIPTOR_DEPTH = 48;
    public static final int MAX_ENCODED_DESCRIPTOR_CHARS = ((MAX_DESCRIPTOR_BYTES + 2) / 3) * 4;
    public static final String ORDER = "physical-locator-asc-v1";

    private DatasetPhysicalManifest() {}

    public record Header(String planSha256, String logicalManifestSha256, String storageScopeSha256,
            int memberCount) {
        public Header {
            for (String digest : List.of(planSha256, logicalManifestSha256, storageScopeSha256)) {
                if (!Sha256Digests.isSha256Hex(digest)) throw new IllegalArgumentException("Invalid manifest digest");
            }
            if (memberCount < 0 || memberCount > MAX_ROOT_MEMBERS) {
                throw new IllegalArgumentException("Invalid manifest member count");
            }
        }
    }

    public record Member(String memberId, GenerationSplit split) {
        public Member {
            if (!Sha256Digests.isSha256Hex(memberId)) throw new IllegalArgumentException("Invalid member identity");
            Objects.requireNonNull(split);
            if (split.canonicalSplitBase64().length() > MAX_ENCODED_DESCRIPTOR_CHARS) {
                throw new IllegalArgumentException("Oversized retained descriptor");
            }
        }
    }

    public record Page(String planSha256, int ordinal, String previousMemberId, List<Member> members,
            String pageSha256) {
        public Page {
            Objects.requireNonNull(members);
            if (!Sha256Digests.isSha256Hex(planSha256) || ordinal < 0 || previousMemberId == null
                    || (ordinal == 0) != previousMemberId.isEmpty()
                    || (!previousMemberId.isEmpty() && !Sha256Digests.isSha256Hex(previousMemberId))
                    || members.isEmpty() || members.size() > MAX_PAGE_MEMBERS) {
                throw new IllegalArgumentException("Invalid exact manifest page");
            }
            members = List.copyOf(members);
            String previous = previousMemberId;
            long bytes = 0;
            for (var member : members) {
                bytes += 2L * member.split().canonicalSplitBase64().length();
                if (previous.compareTo(member.memberId()) >= 0 || bytes > MAX_PAGE_BYTES) {
                    throw new IllegalArgumentException("Manifest page order or byte bound differs");
                }
                previous = member.memberId();
            }
            if (!Sha256Digests.equalSha256(pageDigest(planSha256, ordinal, previousMemberId, members), pageSha256)) {
                throw new IllegalArgumentException("Manifest page commitment differs");
            }
        }

        public String lastMemberId() { return members.get(members.size() - 1).memberId(); }

        public static Page of(String planSha256, int ordinal, String previous, List<Member> members) {
            return new Page(planSha256, ordinal, previous, members,
                    pageDigest(planSha256, ordinal, previous, members));
        }
    }

    /** Indexed page hit and exact immutable header's terminal ordinal fact. */
    public record LocatedPage(Page page, boolean finalPage) {
        public LocatedPage { Objects.requireNonNull(page); }
    }

    @FunctionalInterface
    public interface Pages {
        void visit(Consumer<Page> visitor);
    }

    @FunctionalInterface
    public interface Members {
        void visit(Consumer<Member> visitor);
    }

    /** Durable metadata only; every operation is bound to the existing exact Dataset lifecycle and intent. */
    public interface Store {
        Header seal(TrainingDatasetLifecycleStore.Key key, TrainingDatasetLifecycleStore.Intent intent,
                Header header, Pages pages, java.time.Instant now);

        /** First seal from an unordered bounded stream; storage owns sorting, uniqueness and commitment. */
        Header sealMembers(TrainingDatasetLifecycleStore.Key key, TrainingDatasetLifecycleStore.Intent intent,
                String storageScopeSha256, Members members, java.time.Clock clock);

        Optional<Header> find(TrainingDatasetLifecycleStore.Key key, TrainingDatasetLifecycleStore.Intent intent,
                java.time.Instant now);

        /** Reads the exact successor and its terminal status together under the same sealed owner. */
        Optional<LocatedPage> page(TrainingDatasetLifecycleStore.Key key, TrainingDatasetLifecycleStore.Intent intent,
                String planSha256, String previousMemberId, java.time.Instant now);

        /** Finds only the bounded page containing this exact member; no preceding inventory scan. */
        Optional<LocatedPage> pageContaining(TrainingDatasetLifecycleStore.Key key,
                TrainingDatasetLifecycleStore.Intent intent, String planSha256, String memberId,
                java.time.Instant now);
    }

    /** All immutable logical and physical plan inputs, shared by preparation and durable verification. */
    public record PlanIdentity(String logicalManifestSha256, String schemaSha256, String normalizedPlanSha256,
            String qualifiedSource, String snapshot, String sourceIdentity, String catalogSha256,
            String storageScopeSha256) {
        /** Derives the plan identity from a published Dataset version and selected storage scope. */
        public static PlanIdentity forVersion(TrainingDatasetLifecycleStore.Version version,
                String normalizedPlanSha256, String storageScopeSha256) {
            var snapshot = version.snapshot().orElseThrow();
            var source = version.definition().source();
            return new PlanIdentity(snapshot.manifestSha256(), version.definition().outputSchemaSha256(),
                    normalizedPlanSha256, source.id(), source.snapshot(), snapshot.sourceReadIdentity(),
                    version.definition().sourceCatalogSha256(), storageScopeSha256);
        }

        /** Begin the canonical ordered member commitment without accumulating descriptor inventory. */
        public java.security.MessageDigest begin(int memberCount) {
            var digest = Sha256Digests.sha256();
            frame(digest, "dataset-physical-plan-v2", ORDER, logicalManifestSha256, schemaSha256,
                    normalizedPlanSha256, qualifiedSource, snapshot, sourceIdentity, catalogSha256,
                    storageScopeSha256, Integer.toString(memberCount));
            return digest;
        }
    }

    /** Derive the exact member identity from the shared canonical descriptor bytes and original receipt. */
    public static String memberId(String logicalManifestSha256, ExactObjectRevision revision, GenerationSplit split) {
        return memberId(logicalManifestSha256, revision, split.canonicalSplitBytes());
    }

    /** Internal shared digest; callers already hold these exact canonical descriptor bytes. */
    static String memberId(String logicalManifestSha256, ExactObjectRevision revision, byte[] canonicalSplit) {
        var hash = Sha256Digests.sha256();
        frame(hash, "dataset-physical-member-v2", logicalManifestSha256, revision.provider().name(),
                revision.scopeSha256(), revision.objectKey(), revision.versionId(),
                Long.toString(revision.sizeBytes()));
        hash.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(canonicalSplit.length).array());
        hash.update(canonicalSplit);
        return HexFormat.of().formatHex(hash.digest());
    }

    /** Conservative retained descriptor cost used by both page and total-plan limits. */
    public static long retainedBytes(ExactObjectRevision revision, GenerationSplit split) {
        return (long) split.canonicalSplitBase64().length() * Character.BYTES
                + revision.objectKey().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                + revision.versionId().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    }

    /** Immutable descriptor verification shared by both bounded page replay and streamed first seal. */
    public static final class MemberVerifier {
        private final TrainingDatasetLifecycleStore.Version version;
        private final DatasetPhysicalLocator.Publication publication;

        /** Binds verification to the Dataset version and selected storage scope. */
        public MemberVerifier(TrainingDatasetLifecycleStore.Version version, String storageScopeSha256) {
            this.version = Objects.requireNonNull(version);
            this.publication = DatasetPhysicalLocator.forVersion(version, storageScopeSha256);
        }

        /** Enrolls one descriptor from the already retained source iterator, before any projection hydration. */
        public Member enroll(DataSplit split) {
            var locator = publication.require(split);
            requireSelectedSource(split);
            byte[] descriptor = canonical(split);
            var encoded = GenerationSplit.of(split.getDataObjectId(), descriptor);
            return new Member(locator.memberId(version.snapshot().orElseThrow().manifestSha256(), descriptor), encoded);
        }

        /** Verifies the member descriptor and commitment, returning its typed physical identity. */
        public DatasetPhysicalLocator require(Member member) {
            return verify(member).locator();
        }

        /** One verified immutable descriptor and its typed locator; consumers need not parse it again. */
        public record VerifiedMember(DatasetPhysicalLocator locator, DataSplit descriptor) {
            public VerifiedMember {
                Objects.requireNonNull(locator);
                descriptor = DataSplit.newBuilder(Objects.requireNonNull(descriptor)).build();
            }

            @Override
            public DataSplit descriptor() {
                return DataSplit.newBuilder(descriptor).build();
            }
        }

        /** Performs the same complete verification and retains the decoded descriptor for the current bounded page. */
        public VerifiedMember verify(Member member) {
            byte[] descriptor = member.split().canonicalSplitBytes();
            try {
                var split = DataSplit.parseFrom(descriptor);
                var locator = publication.require(split);
                requireSelectedSource(split);
                if (!java.util.Arrays.equals(canonical(split), descriptor)
                        || !member.split().dataObjectId().equals(split.getDataObjectId())) {
                    throw new IllegalStateException("Physical manifest member differs from its enrolled source");
                }
                if (!Sha256Digests.equalSha256(member.memberId(),
                        locator.memberId(version.snapshot().orElseThrow().manifestSha256(), descriptor))) {
                    throw new IllegalStateException("Physical manifest member commitment differs");
                }
                return new VerifiedMember(locator, split);
            } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
                throw new IllegalArgumentException("Invalid retained physical descriptor", failure);
            }
        }

        private void requireSelectedSource(DataSplit split) {
            var source = version.definition().source();
            if (!source.id().equals(split.getSourceId())
                    || !source.snapshot().equals(split.getSourceSnapshot())
                    || !source.format().equalsIgnoreCase(split.getConnectorId())
                    || !Sha256Digests.matchesSha256(split.getCatalog().toByteArray(),
                            version.definition().sourceCatalogSha256())) {
                throw new IllegalStateException("Physical manifest member differs from its enrolled source");
            }
        }
    }

    /** Replays one complete ordered plan commitment without accumulating its descriptor inventory. */
    public static final class Verification {
        private final Header header;
        private final java.security.MessageDigest hash;
        private final MemberVerifier members;
        private final java.util.HashSet<DatasetPhysicalLocator.Identity> locators = new java.util.HashSet<>();
        private int count;
        private int pages;
        private long bytes;
        private String previous = "";
        private boolean failed;
        private boolean sealed;

        /** Begin verification from immutable logical publication and selected storage scope. */
        public Verification(Header header, TrainingDatasetLifecycleStore.Version version, String normalizedPlanSha256) {
            this.header = Objects.requireNonNull(header);
            if (header.memberCount() > MAX_MEMBERS) {
                throw new IllegalArgumentException("Physical Dataset in-memory verification exceeds its member budget");
            }
            members = new MemberVerifier(version, header.storageScopeSha256());
            if (!Sha256Digests.equalSha256(header.logicalManifestSha256(),
                    version.snapshot().orElseThrow().manifestSha256())) {
                throw new IllegalStateException("Physical manifest differs from the published logical Dataset");
            }
            this.hash = PlanIdentity.forVersion(version, normalizedPlanSha256, header.storageScopeSha256())
                    .begin(header.memberCount());
        }

        /** Verify the exact next bounded descriptor page. */
        public void accept(Page page) {
            try {
                if (failed || sealed || !Sha256Digests.equalSha256(header.planSha256(), page.planSha256())
                        || page.ordinal() != pages
                        || !previous.equals(page.previousMemberId())
                        || page.members().size() > header.memberCount() - count) {
                    throw new IllegalStateException("Physical manifest page sequence differs");
                }
                long before = bytes;
                for (var member : page.members()) {
                    acceptMember(member);
                }
                if (bytes - before > MAX_PAGE_BYTES) {
                    throw new IllegalStateException("Physical manifest page exceeds retained descriptor budget");
                }
                previous = page.lastMemberId();
                pages++;
            } catch (RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        private void acceptMember(Member member) {
            var locator = members.require(member);
            if (!locators.add(locator.identity())) {
                throw new IllegalStateException("Physical manifest repeats a retained physical member");
            }
            bytes += locator.retainedBytes(member.split());
            if (bytes > MAX_PLAN_BYTES) throw new IllegalStateException("Physical manifest exceeds plan budget");
            Sha256Digests.updateUtf8Frame(hash, member.memberId());
            count++;
        }

        /** Return the complete page count only when the original plan commitment is confirmed. */
        public int finish() {
            if (failed || sealed || count != header.memberCount()
                    || !Sha256Digests.equalSha256(header.planSha256(), HexFormat.of().formatHex(hash.digest()))) {
                throw new IllegalStateException("Physical manifest complete commitment differs");
            }
            sealed = true;
            return pages;
        }
    }

    /** Canonical bounded descriptor: no unknown nested fields, stable deterministic bytes. */
    public static byte[] canonical(DataSplit split) {
        if (split.getSerializedSize() > MAX_DESCRIPTOR_BYTES || !known(split, 0)) {
            throw new IllegalArgumentException("Unsupported physical split descriptor bytes");
        }
        byte[] bytes = new byte[split.getSerializedSize()];
        var out = com.google.protobuf.CodedOutputStream.newInstance(bytes);
        out.useDeterministicSerialization();
        try {
            split.writeTo(out);
            out.checkNoSpaceLeft();
            return bytes;
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static boolean known(com.google.protobuf.Message value, int depth) {
        if (depth > MAX_DESCRIPTOR_DEPTH || !value.getUnknownFields().asMap().isEmpty()) return false;
        for (Object field : value.getAllFields().values()) {
            if (field instanceof com.google.protobuf.Message nested && !known(nested, depth + 1)) return false;
            if (field instanceof List<?> entries) {
                for (Object entry : entries) {
                    if (entry instanceof com.google.protobuf.Message nested && !known(nested, depth + 1)) return false;
                }
            }
        }
        return true;
    }

    /** Exact page commitment shared by the in-process manifest and durable store. */
    public static String pageDigest(String planSha, int ordinal, String previous, List<Member> members) {
        var digest = Sha256Digests.sha256();
        frame(digest, "dataset-physical-manifest-page-v1", planSha, Integer.toString(ordinal),
                previous, Integer.toString(members.size()));
        for (var member : members) frame(digest, member.memberId(), member.split().splitSha256());
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void frame(java.security.MessageDigest hash, String... fields) {
        for (String field : fields) Sha256Digests.updateUtf8Frame(hash, field);
    }
}
