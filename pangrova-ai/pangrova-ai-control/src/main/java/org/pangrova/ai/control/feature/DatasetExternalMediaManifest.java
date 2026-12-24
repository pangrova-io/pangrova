package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.text.Utf8Order;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Metadata-only identity of provider-held objects. The Dataset never gains their deletion authority. */
@Internal
public record DatasetExternalMediaManifest(String definitionSha256, Instant retainThrough, List<Member> members) {
    /** Each committed page is checked independently; the inline declaration has a separate bound. */
    public static final int MAX_PAGE_MEMBERS = 8;
    public static final int MAX_PUBLISHED_PAGES = 32;
    public static final int MAX_DECLARED_MEMBERS = MAX_PUBLISHED_PAGES * MAX_PAGE_MEMBERS;
    /** Independent budget on reviewed cohorts and derivation/approval inputs, not the media roster. */
    public static final int MAX_REVIEW_MEMBERS = 128;
    public static final long MAX_TOTAL_PROOF_BYTES = 64L * 1024 * 1024;
    private static final int MAX_SOURCE_ID_BYTES = 2048;

    public DatasetExternalMediaManifest {
        Sha256Digests.requireSha256(definitionSha256, "Dataset external-media definition SHA-256");
        Objects.requireNonNull(retainThrough);
        members = List.copyOf(members).stream()
                .sorted((a, b) -> Utf8Order.compareUnsigned(a.memberId(), b.memberId())).toList();
        if (members.isEmpty() || members.size() > MAX_DECLARED_MEMBERS) {
            throw new IllegalArgumentException("Invalid bounded external Dataset media manifest");
        }
        var ids = new HashSet<String>();
        var revisions = new HashMap<ExactObjectRevision, String>();
        for (var member : members) {
            if (!ids.add(member.memberId()) || member.retainedUntil().isBefore(retainThrough)) {
                throw new IllegalArgumentException("Duplicate media member or insufficient original retention");
            }
            String previously = revisions.putIfAbsent(member.object(), member.objectSha256());
            if (previously != null && !previously.equals(member.objectSha256())) {
                throw new IllegalArgumentException("Shared media revision has conflicting byte identity");
            }
        }
    }

    @Override
    public List<Member> members() {
        return List.copyOf(members);
    }

    /** Exact same Stage/provider authority for sharing a full-object proof within one publication only. */
    public record ProofTarget(UUID stageId, Instant stageRevision, String profileName, UUID profileIncarnation,
            long profileRevision, String path, ExactObjectRevision object, String objectSha256) {
        @Override public String toString() { return "DatasetExternalMediaManifest.ProofTarget[identity=REDACTED]"; }
    }

    /** Frozen Stage and immutable object facts that must match the independent Worker proof. */
    public record DeclaredMember(String memberId, UUID stageId, Instant stageRevision, String profileName,
            UUID profileIncarnation, long profileRevision, String path, ExactObjectRevision object,
            String objectSha256, long offset, long length) {
        private static final int MAX_PROFILE_NAME_LENGTH = 255;

        public DeclaredMember {
            Member.requireText(profileName, MAX_PROFILE_NAME_LENGTH);
            Member.requireText(memberId, 128);
            Member.requireText(path, 1024);
            Objects.requireNonNull(stageId);
            Objects.requireNonNull(stageRevision);
            Objects.requireNonNull(profileIncarnation);
            Objects.requireNonNull(object);
            Sha256Digests.requireSha256(objectSha256, "Declared media checksum");
            if (profileRevision <= 0 || object.provider() != StorageType.S3 || offset < 0
                    || length < 0 || offset > object.sizeBytes() || length > object.sizeBytes() - offset) {
                throw new IllegalArgumentException("Invalid declared Stage media member");
            }
        }

        public ProofTarget proofTarget() {
            return new ProofTarget(stageId, stageRevision, profileName, profileIncarnation, profileRevision, path,
                    object, objectSha256);
        }

        /** Binds independently verified provider evidence to this exact declared object. */
        public Member prove(ExactObjectRevision observed, String digest, Instant retainedUntil) {
            if (!object.equals(observed) || !Sha256Digests.equalSha256(objectSha256, digest)) {
                throw new IllegalArgumentException("Worker retention proof differs from the frozen media declaration");
            }
            return new Member(memberId, stageId, stageRevision, profileIncarnation, profileRevision, path, object,
                    objectSha256, offset, length, retainedUntil);
        }

        @Override public String toString() {
            return "DatasetExternalMediaManifest.DeclaredMember[identity=REDACTED]";
        }
    }

    public record Declaration(List<DeclaredMember> members,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, UUID> managedPublications,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, String> sourceAssociations) {
        public Declaration(List<DeclaredMember> members) {
            this(members, Map.of(), Map.of());
        }

        public Declaration(List<DeclaredMember> members, Map<String, UUID> managedPublications) {
            this(members, managedPublications, Map.of());
        }

        public Declaration {
            managedPublications = managedPublications == null ? Map.of() : Map.copyOf(managedPublications);
            sourceAssociations = sourceAssociations == null ? Map.of() : Map.copyOf(sourceAssociations);
            members = List.copyOf(members).stream()
                    .sorted((a, b) -> Utf8Order.compareUnsigned(a.memberId(), b.memberId())).toList();
            if (members.isEmpty() || members.size() > MAX_DECLARED_MEMBERS) {
                throw new IllegalArgumentException("External media requires a bounded nonempty member manifest");
            }
            var uniqueMembers = new HashSet<String>();
            var verifiedTargets = new HashSet<ProofTarget>();
            long bytes = 0;
            for (var member : members) {
                if (!uniqueMembers.add(member.memberId())) {
                    throw new IllegalArgumentException("Duplicate external Dataset member ID");
                }
                if (!managedPublications.containsKey(member.memberId()) && verifiedTargets.add(member.proofTarget())) {
                    bytes = Math.addExact(bytes, member.object().sizeBytes());
                }
            }
            if (!sourceAssociations.isEmpty() && (!sourceAssociations.keySet().equals(uniqueMembers)
                    || !managedPublications.isEmpty()
                    || sourceAssociations.values().stream().anyMatch(source -> source.isBlank()
                        || !StandardCharsets.UTF_8.newEncoder().canEncode(source)
                        || source.getBytes(StandardCharsets.UTF_8).length > MAX_SOURCE_ID_BYTES
                        || source.split("\\.", -1).length != 3
                        || java.util.Arrays.stream(source.split("\\.", -1)).anyMatch(String::isBlank)))) {
                throw new IllegalArgumentException("Paged media source association must cover every ordinary member");
            }
            if (!uniqueMembers.containsAll(managedPublications.keySet())) {
                throw new IllegalArgumentException("Managed copy claims must identify a declared media member");
            }
            if (bytes > MAX_TOTAL_PROOF_BYTES) {
                throw new IllegalArgumentException("External Dataset media declarations exceed the proof work budget");
            }
        }

        @Override
        public List<DeclaredMember> members() {
            return List.copyOf(members);
        }

        @Override
        public Map<String, UUID> managedPublications() {
            return Map.copyOf(managedPublications);
        }

        @Override
        public Map<String, String> sourceAssociations() {
            return Map.copyOf(sourceAssociations);
        }

        /** Preserve the original empty-map wire form while strictly decoding any managed provenance. */
        public static Declaration readExact(String input) {
            var tree = CanonicalJsonMapper.readExactValueUnchecked(input, ObjectNode.class);
            var managed = tree.get("managedPublications");
            if (managed == null) {
                tree.putObject("managedPublications");
            } else if (!managed.isObject()) {
                throw new IllegalArgumentException("Invalid managed media publication map");
            }
            var associations = tree.get("sourceAssociations");
            if (associations == null) {
                tree.putObject("sourceAssociations");
            } else if (!associations.isObject()) {
                throw new IllegalArgumentException("Invalid paged media source association map");
            }
            return CanonicalJsonMapper.readExactValueUnchecked(
                    CanonicalJsonMapper.writeValueAsStringUnchecked(tree), Declaration.class);
        }

        /** Verifies every retained proof against its original, unchanged Stage declaration. */
        public void require(DatasetExternalMediaManifest observed) {
            if (observed.members().size() != members.size()) {
                throw new IllegalArgumentException("External media proof does not cover the declared members");
            }
            for (int i = 0; i < members.size(); i++) {
                var selected = members.get(i);
                var receipt = observed.members().get(i);
                var matched = selected.prove(receipt.object(), receipt.objectSha256(), receipt.retainedUntil());
                if (!matched.equals(receipt)) {
                    throw new IllegalArgumentException("External media proof changed a declared Stage member");
                }
            }
        }
    }

    /** The protected interval is half-open and independent of the provider's whole-object proof. */
    public record Member(String memberId, UUID stageId, Instant stageRevision, UUID profileIncarnation,
            long profileRevision, String path, ExactObjectRevision object, String objectSha256,
            long offset, long length, Instant retainedUntil) {
        public Member {
            Objects.requireNonNull(stageId);
            Objects.requireNonNull(stageRevision);
            Objects.requireNonNull(profileIncarnation);
            Objects.requireNonNull(object);
            Objects.requireNonNull(retainedUntil);
            requireText(memberId, 128);
            requireText(path, 1024);
            Sha256Digests.requireSha256(objectSha256, "Dataset external-media object SHA-256");
            if (profileRevision <= 0 || object.provider() != StorageType.S3 || offset < 0
                    || length < 0 || offset > object.sizeBytes() || length > object.sizeBytes() - offset) {
                throw new IllegalArgumentException("Invalid retained Stage media member");
            }
        }

        private static void requireText(String value, int maxBytes) {
            if (value == null || value.isBlank() || !StandardCharsets.UTF_8.newEncoder().canEncode(value)
                    || value.getBytes(StandardCharsets.UTF_8).length > maxBytes) {
                throw new IllegalArgumentException("Invalid retained media member identity");
            }
        }

        @Override public String toString() {
            return "DatasetExternalMediaManifest.Member[identity=REDACTED]";
        }
    }

    /** One independently reopened page in the original immutable root; never an access ticket. */
    public record Page(String rootSha256, String definitionSha256, Instant retainThrough, int memberCount,
            int ordinal, List<Member> members, String proofFormat) {
        public Page(String rootSha256, String definitionSha256, Instant retainThrough, int memberCount,
                int ordinal, List<Member> members) {
            this(rootSha256, definitionSha256, retainThrough, memberCount, ordinal, members, null);
        }

        public Page {
            Sha256Digests.requireSha256(rootSha256, "Dataset external-media root");
            Sha256Digests.requireSha256(definitionSha256, "Dataset external-media definition SHA-256");
            Objects.requireNonNull(retainThrough);
            members = List.copyOf(members);
            int maximum = proofFormat == null ? MAX_DECLARED_MEMBERS : DatasetMediaPageDeclaration.MAX_MEMBERS;
            if ((proofFormat != null && !DatasetMediaPagedProof.FORMAT.equals(proofFormat))
                    || memberCount <= 0 || memberCount > maximum || ordinal < 0
                    || ordinal >= (memberCount + MAX_PAGE_MEMBERS - 1) / MAX_PAGE_MEMBERS
                    || members.size() != Math.min(MAX_PAGE_MEMBERS, memberCount - ordinal * MAX_PAGE_MEMBERS)) {
                throw new IllegalArgumentException("Invalid exact external media page");
            }
        }

        public Integer nextPage() {
            return ordinal * MAX_PAGE_MEMBERS + members.size() < memberCount ? ordinal + 1 : null;
        }
    }

    /** Root identity normalizes member order and binds the exact immutable storage and policy inputs. */
    public String sha256() {
        var root = new RootAccumulator(definitionSha256, retainThrough, members.size());
        for (int start = 0; start < members.size(); start += MAX_PAGE_MEMBERS) {
            root.appendPage(members.subList(start, Math.min(members.size(), start + MAX_PAGE_MEMBERS)));
        }
        return root.finish();
    }

    /**
     * Bounded ordered root verification using the original v1 byte framing. This validates the
     * page sequence, not the cross-page physical byte-identity index or publication authority.
     */
    public static final class RootAccumulator {
        private final MessageDigest digest = Sha256Digests.sha256();
        private final Instant retainThrough;
        private final int memberCount;
        private int processed;
        private String previous;
        private boolean finalized;

        /** Start a root using its immutable definition, horizon and exact cardinality. */
        public RootAccumulator(String definitionSha256, Instant retainThrough, int memberCount) {
            Sha256Digests.requireSha256(definitionSha256, "Dataset external-media definition SHA-256");
            this.retainThrough = Objects.requireNonNull(retainThrough);
            if (memberCount <= 0) throw new IllegalArgumentException("Expected a nonempty media root");
            this.memberCount = memberCount;
            frame(digest, "dataset-proof-external-s3-v1");
            frame(digest, definitionSha256);
            frame(digest, retainThrough.toString());
            frame(digest, Integer.toString(memberCount));
        }

        /** Add the next independently verified page; no prior member list is retained. */
        public void appendPage(List<Member> page) {
            int remaining = memberCount - processed;
            if (finalized || remaining <= 0 || page.size() != Math.min(MAX_PAGE_MEMBERS, remaining)) {
                throw new IllegalArgumentException("Invalid ordered media root page length");
            }
            page = List.copyOf(page);
            // Validate a complete page before mutating the digest: a failed append is retryable.
            String last = previous;
            for (var member : page) {
                if ((last != null && Utf8Order.compareUnsigned(last, member.memberId()) >= 0)
                        || member.retainedUntil().isBefore(retainThrough)) {
                    throw new IllegalArgumentException("Duplicate, unordered or insufficiently retained media member");
                }
                last = member.memberId();
            }
            for (var member : page) {
                appendMember(digest, member);
            }
            previous = last;
            processed += page.size();
        }

        /** Finalize once and only after the original exact cardinality is present. */
        public String finish() {
            if (finalized || processed != memberCount) {
                throw new IllegalStateException("Media root requires the complete original ordered page sequence");
            }
            finalized = true;
            return HexFormat.of().formatHex(digest.digest());
        }
    }

    private static void appendMember(MessageDigest digest, Member member) {
        var object = member.object();
        for (var field : List.of(member.memberId(), member.stageId().toString(), member.stageRevision().toString(),
                member.profileIncarnation().toString(), Long.toString(member.profileRevision()), member.path(),
                object.scopeSha256(), object.objectKey(), object.versionId(), Long.toString(object.sizeBytes()),
                member.objectSha256(), Long.toString(member.offset()), Long.toString(member.length()),
                member.retainedUntil().toString())) {
            frame(digest, field);
        }
    }

    private static void frame(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }
}
