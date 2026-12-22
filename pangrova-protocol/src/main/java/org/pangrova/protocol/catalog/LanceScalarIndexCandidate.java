package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.LanceIndexObjectRole;
import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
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
import java.util.UUID;

/**
 * Bounded official index-stage facts before durable physical publication.
 * Metadata bytes are small; the actual INDEX contents remain in the original stage owner.
 */
@Internal
public record LanceScalarIndexCandidate(LanceScalarIndexProposal proposal, UUID indexId, UUID transactionId,
        int fieldId, long indexedRows, ByteString manifest, ByteString transaction, List<IndexMember> indexMembers,
        Optional<LanceSdkScalarIndexRoster.Joined> sdkRoster) {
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
                throw new IllegalArgumentException("Invalid original scalar index output");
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

    public LanceScalarIndexCandidate(LanceScalarIndexProposal proposal, UUID indexId, UUID transactionId,
            int fieldId, long indexedRows, ByteString manifest, ByteString transaction, List<IndexMember> members) {
        this(proposal, indexId, transactionId, fieldId, indexedRows, manifest, transaction, members, Optional.empty());
    }

    public LanceScalarIndexCandidate {
        Objects.requireNonNull(proposal);
        Objects.requireNonNull(manifest);
        Objects.requireNonNull(transaction);
        Objects.requireNonNull(sdkRoster);
        if (sdkRoster.isPresent() != !proposal.sdkFragments().isEmpty()) {
            throw new IllegalArgumentException("SDK BTree stage lacks its original physical roster profile");
        }
        if (!proposal.indexId().equals(indexId) || !proposal.transactionId().equals(transactionId)
                || proposal.fieldId() != fieldId || indexedRows != proposal.indexedRows()
                || manifest.isEmpty() || transaction.isEmpty()
                || Math.addExact((long) manifest.size(), transaction.size()) > proposal.budget().metadataBytes()) {
            throw new IllegalArgumentException("SDK candidate differs from its immutable scalar index proposal");
        }
        indexMembers = List.copyOf(indexMembers).stream().sorted(Comparator.comparing(IndexMember::relativePath))
                .toList();
        if (indexMembers.isEmpty() || indexMembers.size() > proposal.budget().indexMembers()) {
            throw new IllegalArgumentException("SDK index output exceeds the original member grant");
        }
        long bytes = 0;
        var paths = new HashSet<String>();
        var coveredSegments = new HashSet<String>();
        List<String> directories;
        if (sdkRoster.isPresent()) {
            var joined = sdkRoster.orElseThrow();
            var bound = LanceSdkScalarIndexRoster.join(proposal.fingerprint(), indexId, transactionId, indexedRows,
                    proposal.sdkFragments(), joined.segments(), proposal.budget());
            if (!bound.sha256().equals(joined.sha256()) || !indexMembers.equals(bound.indexMembers())) {
                throw new IllegalArgumentException("SDK BTree stage differs from its complete original joined roster");
            }
            directories = bound.segments().stream().map(segment -> "_indices/" + segment.sdkId()).toList();
        } else {
            directories = proposal.segmentDirectories();
        }
        for (var member : indexMembers) {
            coveredSegments.add(requireMember(proposal, directories, member));
            bytes = Math.addExact(bytes, member.bytes());
            if (!paths.add(member.relativePath()) || bytes > proposal.budget().indexBytes()) {
                throw new IllegalArgumentException("SDK index output exceeds its unique bounded original extent");
            }
        }
        if (coveredSegments.size() != directories.size()) {
            throw new IllegalArgumentException("Official index candidate lacks a member of an original segment");
        }
    }

    /** Ordered actual index files, followed by the original transaction and final manifest. */
    public List<Output> outputs() {
        var result = new ArrayList<Output>(indexMembers.size() + 2);
        for (var member : indexMembers) {
            result.add(new Output(LanceIndexObjectRole.INDEX, member.relativePath(),
                    indexTarget(proposal, member), member.sha256()));
        }
        result.add(metadata(LanceIndexObjectRole.TRANSACTION, proposal.transactionRelativePath(), transaction));
        result.add(metadata(LanceIndexObjectRole.MANIFEST, proposal.reservation().manifestRelativePath(), manifest));
        return List.copyOf(result);
    }

    /** The two final metadata bodies are the joined SDK objects; INDEX content stays in the closed Worker stage. */
    public Optional<ByteString> metadataBytes(Output output) {
        if (!outputs().contains(output)) {
            throw new IllegalArgumentException("Output differs from the original joined scalar index candidate");
        }
        return switch (output.role()) {
            case INDEX -> Optional.empty();
            case MANIFEST -> Optional.of(manifest);
            case TRANSACTION -> Optional.of(transaction);
        };
    }

    private static String requireMember(LanceScalarIndexProposal proposal, List<String> directories,
            IndexMember member) {
        if (member.bytes() <= proposal.budget().indexBytes()) {
            for (String directory : directories) {
                if (member.relativePath().startsWith(directory + "/")) {
                    return directory;
                }
            }
        }
        throw new IllegalArgumentException("Official index member differs from its original bounded segments");
    }

    private static ExactObjectRevision.Target indexTarget(LanceScalarIndexProposal proposal, IndexMember member) {
        String root = proposal.source().table().datasetUri();
        String key = URI.create(root + "/" + member.relativePath())
                .getRawPath().substring(1);
        return new ExactObjectRevision.Target(StorageObjectScope.requireRemoteProvider(root),
                proposal.source().reference().exactRevisionScopeSha256(), key, member.bytes());
    }

    private Output metadata(LanceIndexObjectRole role, String path, ByteString body) {
        var root = proposal.source().table().datasetUri();
        String key = URI.create(root + "/" + path).getRawPath().substring(1);
        var target = new ExactObjectRevision.Target(StorageObjectScope.requireRemoteProvider(root),
                proposal.source().reference().exactRevisionScopeSha256(), key, body.size());
        return new Output(role, path, target, sha256(body));
    }

    private static String sha256(ByteString contents) {
        MessageDigest digest = Sha256Digests.sha256();
        contents.asReadOnlyByteBufferList().forEach(digest::update);
        return HexFormat.of().formatHex(digest.digest());
    }
}
