package org.pangrova.server.bootstrap;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient;
import org.pangrova.metastore.client.SourceBootstrapAuthorityClient;
import org.pangrova.metastore.client.SourceBootstrapAuthorityClient.Resolution;
import org.pangrova.metastore.client.SourceBootstrapCodec;
import org.pangrova.metastore.client.SourceBootstrapCodec.Pending;
import org.pangrova.metastore.client.SourceBootstrapCodec.SourcePolicy;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;

/** Submit a signed bootstrap artifact or query its original receipt. Never sign or replay on behalf of an issuer. */
public final class MetaSourceBootstrapCommand {
    private static final Logger LOG = LoggerFactory.getLogger(MetaSourceBootstrapCommand.class);
    private static final int MAX_INPUT_BYTES = 2 * 1024 * 1024;
    private static final Duration CAP = Duration.ofSeconds(10);
    private static final String USAGE = "Expected <admin.yml> <submit|resolve> <qualification|page|completion> "
            + "<original.json>";

    private MetaSourceBootstrapCommand() {}

    /** Execute exactly one bounded administrative command on the selected root channel. */
    public static void main(String[] args) throws IOException {
        if (args.length != 4) throw new IllegalArgumentException(USAGE);
        boolean resolve = switch (args[1]) {
            case "submit" -> false;
            case "resolve" -> true;
            default -> throw new IllegalArgumentException(USAGE);
        };
        var artifact = read(args[2], Path.of(args[3]));
        try (var deployment = MetaAdministrator.open(Path.of(args[0]))) {
            var receipt = execute(deployment, artifact, resolve);
            var hex = HexFormat.of();
            String kind = artifact instanceof Qualification ? "qualification"
                    : artifact instanceof Page ? "page" : "completion";
            LOG.info("event=meta_source_bootstrap_receipt artifact={} action={} operation={} revision={} intent={}",
                    kind, resolve ? "resolve" : "submit", hex.formatHex(receipt.operationId()),
                    receipt.appliedRevision(),
                    hex.formatHex(receipt.intentSha256()));
        }
    }

    static SourceBootstrapAuthorityClient.Receipt execute(MetaClientDeployment deployment, Artifact artifact,
            boolean resolve) {
        var request = artifact.request();
        var original = request.deadline();
        var limit = MetaCallDeadline.absoluteAfter(CAP);
        if (!resolve && original.isAfter(limit)) throw new IllegalArgumentException("Deadline exceeds ten seconds");
        var end = resolve ? limit : original;
        var workflow = MetaCallDeadline.start(end, CAP);
        var root = deployment.client().rootRecoveryAuthority(deployment.route(), request.administratorRevision());
        MetaAdministrator.requireCurrent(root, request.administratorRevision(), end, workflow);
        if (!resolve) request.requirePending(root, end, workflow);
        var source = deployment.client().sourceBootstrapAuthority(deployment.route(), request.administratorRevision());
        var result = artifact.invoke(source, resolve, end, workflow);
        if (result instanceof SourceBootstrapAuthorityClient.Receipt receipt) return receipt;
        throw new IllegalStateException("No confirmed source bootstrap receipt. Resolve only the original artifact");
    }

    static Artifact read(String type, Path file) throws IOException {
        Class<? extends Artifact> target = switch (type) {
            case "qualification" -> Qualification.class;
            case "page" -> Page.class;
            case "completion" -> Completion.class;
            default -> throw new IllegalArgumentException(USAGE);
        };
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Expected a regular source bootstrap artifact");
        }
        try (var input = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
            var data = input.readNBytes(MAX_INPUT_BYTES + 1);
            if (data.length > MAX_INPUT_BYTES) throw new IOException("Source bootstrap artifact exceeds 2 MiB");
            return JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                    .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
                    .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                    .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .readValue(data, target);
        }
    }

    record Original(long administratorRevision, String originalDeadline, Pending pending, SourcePolicy policy) {
        Original {
            if (administratorRevision <= 0 || Instant.parse(originalDeadline).getNano() % 1000 != 0) {
                throw new IllegalArgumentException("Invalid administrator revision or deadline precision");
            }
        }

        Instant deadline() { return Instant.parse(originalDeadline); }

        void requirePending(RootRecoveryAuthorityClient root, Instant end, MetaCallDeadline workflow) {
            var status = root.readScopeStatus(SourceBootstrapCodec.SOURCE_SCOPE, end, workflow);
            if (!(status instanceof RootRecoveryAuthorityClient.PendingScope selected)
                    || !selected.route().equals(pending.route()) || !matches(selected.created(), pending.created())
                    || !matches(selected.membership(), pending.membership())
                    || !MessageDigest.isEqual(selected.groupDescriptorSha256(), pending.groupDescriptorSha256())) {
                throw new IllegalStateException("Original pending source scope unavailable or changed");
            }
        }

        private static boolean matches(RaftLogId id, SourceBootstrapCodec.LogId expected) {
            return id.getTerm() == expected.term() && id.getNodeId() == expected.node()
                    && id.getIndex() == expected.index();
        }
    }

    sealed interface Artifact permits Qualification, Page, Completion {
        Original request();
        Resolution invoke(SourceBootstrapAuthorityClient client, boolean resolve, Instant end,
                MetaCallDeadline workflow);
    }

    private record Qualification(Original request, byte[] operationId, byte[] signerPublicKey, byte[] signature)
            implements Artifact {
        @Override
        public Resolution invoke(SourceBootstrapAuthorityClient client, boolean resolve, Instant end,
                MetaCallDeadline workflow) {
            var route = request.pending().route();
            var body = SourceBootstrapCodec.catalogConfigAcceptanceBody(request.policy());
            return resolve ? client.resolveCatalogConfigQualification(route, operationId, request.policy(),
                    signerPublicKey, body, signature, request.deadline(), end, workflow)
                    : client.installCatalogConfigQualification(route, operationId, request.policy(),
                            signerPublicKey, body, signature, request.deadline(), workflow);
        }
    }

    private record Page(Original request, int ordinal, byte[] signedPage) implements Artifact {
        @Override
        public Resolution invoke(SourceBootstrapAuthorityClient client, boolean resolve, Instant end,
                MetaCallDeadline workflow) {
            var pending = request.pending();
            return resolve ? client.resolveImportPage(pending.route(), pending, request.policy(), ordinal,
                    signedPage, request.deadline(), end, workflow)
                    : client.importPage(pending.route(), pending, request.policy(), ordinal,
                            signedPage, request.deadline(), workflow);
        }
    }

    private record Completion(Original request, byte[] signedEvidence) implements Artifact {
        @Override
        public Resolution invoke(SourceBootstrapAuthorityClient client, boolean resolve, Instant end,
                MetaCallDeadline workflow) {
            var pending = request.pending();
            return resolve ? client.resolveVerifyComplete(pending.route(), pending, request.policy(),
                    signedEvidence, request.deadline(), end, workflow)
                    : client.verifyComplete(pending.route(), pending, request.policy(),
                            signedEvidence, request.deadline(), workflow);
        }
    }
}
