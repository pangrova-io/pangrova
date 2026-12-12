package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.LanceIndexObjectRole;
import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;

import java.net.URI;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.UUID;

/**
 * Bounded typed official index-stage facts before durable physical publication.
 * Metadata bytes are small; the actual INDEX contents remain in the original stage owner.
 */
@Internal
public record LanceOfficialIndexCandidate(LanceOfficialIndexProposal proposal, UUID indexId, UUID transactionId,
        int fieldId, long indexedRows, ByteString manifest, ByteString transaction, String indexDetailsSha256,
        List<IndexMember> indexMembers) {
    private static final Set<String> VECTOR_MEMBERS = Set.of("index.idx", "auxiliary.idx");
    private static final Pattern TEXT_PART = Pattern.compile("part_(0|[1-9][0-9]*)_(docs|invert|tokens)\\.lance");

    /** One actual closed SDK index object, not its bytes or authority to write a storage key. */
    public record IndexMember(String relativePath, long bytes, String sha256) {
        public IndexMember {
            AcceptedSourceSnapshot.requireRelativePath(relativePath);
            if (bytes <= 0 || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid original closed SDK index member");
            }
        }
    }

    /** Only exact targets and byte identities enter the existing physical reservation ledger. */
    public record Output(LanceIndexObjectRole role, String relativePath,
            ExactObjectRevision.Target target, String sha256) {
        public Output {
            Objects.requireNonNull(role);
            Objects.requireNonNull(target);
            AcceptedSourceSnapshot.requireRelativePath(relativePath);
            if (target.sizeBytes() <= 0 || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid original official index output");
            }
        }

        /** Observe the original independently verified immutable version. */
        public CatalogObjectMembership.ExactReceipt verified(String root, ExactObjectRevision exact, String digest) {
            if (!target.acknowledged(exact.versionId()).equals(exact)
                    || !Sha256Digests.equalSha256(sha256, digest)) {
                throw new IllegalArgumentException("Index output differs from its independently verified revision");
            }
            return new CatalogObjectMembership.ExactReceipt(root + "/" + relativePath, exact, sha256);
        }
    }

    public LanceOfficialIndexCandidate {
        Objects.requireNonNull(proposal);
        Objects.requireNonNull(manifest);
        Objects.requireNonNull(transaction);
        if (!proposal.indexId().equals(indexId) || !proposal.transactionId().equals(transactionId)
                || proposal.fieldId() != fieldId || indexedRows != proposal.source().table().rows()
                || !Sha256Digests.isSha256Hex(indexDetailsSha256)
                || manifest.isEmpty() || transaction.isEmpty()
                || Math.addExact((long) manifest.size(), transaction.size()) > proposal.budget().metadataBytes()) {
            throw new IllegalArgumentException("SDK candidate differs from its immutable official index proposal");
        }
        indexMembers = List.copyOf(indexMembers).stream().sorted(Comparator.comparing(IndexMember::relativePath))
                .toList();
        if (indexMembers.isEmpty() || indexMembers.size() > proposal.budget().indexMembers()) {
            throw new IllegalArgumentException("SDK index output exceeds the original member grant");
        }
        long bytes = 0;
        var paths = new HashSet<String>();
        for (var member : indexMembers) {
            requireMember(proposal, indexId, member);
            bytes = Math.addExact(bytes, member.bytes());
            if (!paths.add(member.relativePath()) || bytes > proposal.budget().indexBytes()) {
                throw new IllegalArgumentException("SDK index output exceeds its unique bounded original extent");
            }
        }
        requireTypedMembers(proposal, indexMembers);
    }

    /**
     * Actual pinned SDK initial member layout, not a generic extension allowlist.
     * The producer/independent observer still prove the complete SDK index manifest.
     */
    private static void requireTypedMembers(LanceOfficialIndexProposal proposal, List<IndexMember> members) {
        String directory = proposal.indexDirectory() + "/";
        var names = members.stream().map(member -> member.relativePath().substring(directory.length())).toList();
        if (proposal.kindTag() == 1) {
            if (!Set.copyOf(names).equals(VECTOR_MEMBERS)) {
                throw new IllegalArgumentException("Official IVF_FLAT requires the exact two index files");
            }
            return;
        }
        if (!names.contains("metadata.lance")
                || names.stream().anyMatch(name -> !name.equals("metadata.lance") && !TEXT_PART.matcher(name).matches())
                || names.size() < 4) {
            throw new IllegalArgumentException("Official BM25 requires its bounded row index member layout");
        }
        // An initial text index owns one complete documents/inverted/tokens set per SDK partition.
        var parts = new HashSet<String>();
        for (String name : names) {
            if (!name.equals("metadata.lance")) {
                parts.add(name.substring(0, name.lastIndexOf('_')));
            }
        }
        for (String part : parts) {
            if (!names.containsAll(List.of(part + "_docs.lance", part + "_invert.lance", part + "_tokens.lance"))) {
                throw new IllegalArgumentException("Official BM25 partition has an incomplete member set");
            }
        }
    }

    /** Ordered actual index files, followed by the original transaction and final manifest. */
    public List<Output> outputs() {
        var result = new ArrayList<Output>(indexMembers.size() + 2);
        for (var member : indexMembers) {
            result.add(new Output(LanceIndexObjectRole.INDEX, member.relativePath(),
                    indexTarget(proposal, indexId, member), member.sha256()));
        }
        result.add(metadata(LanceIndexObjectRole.TRANSACTION, proposal.transactionRelativePath(), transaction));
        result.add(metadata(LanceIndexObjectRole.MANIFEST, proposal.reservation().manifestRelativePath(), manifest));
        return List.copyOf(result);
    }

    /** The two final metadata bodies are the joined SDK objects; INDEX content stays in the closed Worker stage. */
    public Optional<ByteString> metadataBytes(Output output) {
        if (!outputs().contains(output)) {
            throw new IllegalArgumentException("Output differs from the original joined official index candidate");
        }
        return switch (output.role()) {
            case INDEX -> Optional.empty();
            case MANIFEST -> Optional.of(manifest);
            case TRANSACTION -> Optional.of(transaction);
        };
    }

    private static void requireMember(LanceOfficialIndexProposal proposal, UUID id, IndexMember member) {
        if (!member.relativePath().startsWith("_indices/" + id + "/")
                || member.bytes() > proposal.budget().indexBytes()) {
            throw new IllegalArgumentException("Official index member differs from its original bounded segment");
        }
    }

    private static ExactObjectRevision.Target indexTarget(LanceOfficialIndexProposal proposal, UUID id,
            IndexMember member) {
        requireMember(proposal, id, member);
        String key = URI.create(proposal.source().table().datasetUri() + "/" + member.relativePath())
                .getRawPath().substring(1);
        return new ExactObjectRevision.Target(StorageType.S3,
                proposal.source().reference().exactRevisionScopeSha256(), key, member.bytes());
    }

    private Output metadata(LanceIndexObjectRole role, String path, ByteString body) {
        var root = proposal.source().table().datasetUri();
        String key = URI.create(root + "/" + path).getRawPath().substring(1);
        var target = new ExactObjectRevision.Target(StorageType.S3,
                proposal.source().reference().exactRevisionScopeSha256(), key, body.size());
        return new Output(role, path, target, sha256(body));
    }

    private static String sha256(ByteString contents) {
        MessageDigest digest = Sha256Digests.sha256();
        contents.asReadOnlyByteBufferList().forEach(digest::update);
        return HexFormat.of().formatHex(digest.digest());
    }
}
