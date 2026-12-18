package org.pangrova.server.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Signed release qualification for retaining the other exact search index across one CREATE CAS. */
public final class OfficialIndexJointRelease {
    private static final String PREFIX = "LANCE15:S3:STABLE_ID:";
    private static final String IVFFLAT = PREFIX + "IVF_FLAT_L2:F32:";
    private static final String BM25 = PREFIX + "UTF8_BM25:SIMPLE_ENGLISH_15";
    private static final String JOINT = PREFIX + "RETAINED_CREATE_PAIR_V1:F32:";
    private static final String WORKER = "[A-Za-z0-9_.-]{1,64}";
    private final Trace trace;

    private OfficialIndexJointRelease(Trace trace) { this.trace = trace; }

    /** Registered process observed during the attested acceptance, distinct from a Worker label alone. */
    public record Process(String worker, UUID admissionDomain, UUID incarnation) {
        public Process {
            if (worker == null || !worker.matches(WORKER) || !nonzero(admissionDomain) || !nonzero(incarnation)) {
                throw new IllegalArgumentException("Invalid jointly observed official index process");
            }
        }

        private static boolean nonzero(UUID value) {
            return value != null && (value.getMostSignificantBits() != 0 || value.getLeastSignificantBits() != 0);
        }

        private String canonical() { return worker + ":" + admissionDomain + ":" + incarnation; }
    }

    /** Exact successful two-index acceptance report. A Trace is not a signed qualification. */
    public record Trace(int dimensions, Process producer, Process observer,
            long sourceVersion, String sourceMembership, String sourceManifestSha256,
            long publishedVersion, String publishedMembership, String publishedManifestSha256,
            String retainedMembersSha256, String joinedObservationSha256, String transactionSha256,
            String casAcceptedMembership, int successfulCas) {
        public Trace {
            Objects.requireNonNull(producer);
            Objects.requireNonNull(observer);
            if (dimensions < 1 || dimensions > 4096 || producer.worker().equals(observer.worker())
                    || producer.admissionDomain().equals(observer.admissionDomain())
                    || producer.incarnation().equals(observer.incarnation())
                    || sourceVersion <= 0 || sourceVersion == Long.MAX_VALUE || publishedVersion != sourceVersion + 1
                    || successfulCas != 1 || Objects.equals(sourceMembership, publishedMembership)
                    || Objects.equals(sourceManifestSha256, publishedManifestSha256)
                    || !Objects.equals(publishedMembership, casAcceptedMembership)) {
                throw new IllegalArgumentException("Joint official CREATE requires one independently observed CAS");
            }
            for (String digest : new String[] {sourceMembership, sourceManifestSha256, publishedMembership,
                    publishedManifestSha256, retainedMembersSha256, joinedObservationSha256, transactionSha256,
                    casAcceptedMembership}) {
                Sha256Digests.requireSha256(digest, "joint official CREATE trace");
            }
        }

        public String cohort() {
            return JOINT + dimensions + ":SIMPLE_ENGLISH_15:" + producer.worker() + ":" + observer.worker();
        }

        /** Exact bytes recorded and signed by the independent release evidence owner. */
        public byte[] reportBytes() {
            return (String.join("\n", cohort(), producer.canonical(), observer.canonical(),
                    Long.toString(sourceVersion), sourceMembership, sourceManifestSha256,
                    Long.toString(publishedVersion), publishedMembership, publishedManifestSha256,
                    retainedMembersSha256, joinedObservationSha256, transactionSha256,
                    casAcceptedMembership, Integer.toString(successfulCas)) + "\n").getBytes(StandardCharsets.US_ASCII);
        }
    }

    static Trace parseReport(byte[] bytes) {
        String[] lines = new String(bytes, StandardCharsets.US_ASCII).split("\n", -1);
        if (lines.length != 15 || !lines[14].isEmpty() || !validCohort(lines[0])) {
            throw new IllegalArgumentException("Invalid joint official CREATE release report");
        }
        int width = Integer.parseInt(lines[0].substring(JOINT.length(), lines[0].indexOf(':', JOINT.length())));
        var trace = new Trace(width, parseProcess(lines[1]), parseProcess(lines[2]),
                Long.parseLong(lines[3]), lines[4], lines[5], Long.parseLong(lines[6]), lines[7], lines[8],
                lines[9], lines[10], lines[11], lines[12], Integer.parseInt(lines[13]));
        if (!Arrays.equals(bytes, trace.reportBytes())) {
            throw new IllegalArgumentException("Noncanonical joint official CREATE release report");
        }
        return trace;
    }

    private static Process parseProcess(String value) {
        String[] fields = value.split(":", -1);
        if (fields.length != 3) throw new IllegalArgumentException("Invalid joint release Worker");
        return new Process(fields[0], UUID.fromString(fields[1]), UUID.fromString(fields[2]));
    }

    static boolean validCohort(String cohort) {
        if (!cohort.matches(JOINT + "[1-9][0-9]{0,3}:SIMPLE_ENGLISH_15:" + WORKER + ":" + WORKER)) return false;
        String[] tail = cohort.substring(JOINT.length()).split(":");
        return Integer.parseInt(tail[0]) <= 4096 && !tail[2].equals(tail[3]);
    }

    /** Missing joint report always closes the role, even if both standalone profiles were signed. */
    public static Optional<OfficialIndexJointRelease> resolve(Map<TrustedReleaseRole, VerifiedRole> grants) {
        var joint = grants.get(TrustedReleaseRole.OFFICIAL_INDEX_RETAINED_CREATE_PAIR);
        if (joint == null) return Optional.empty();
        var trace = joint.officialIndexJointTrace().orElseThrow(() ->
                new IllegalArgumentException("Missing verified joint CREATE trace"));
        var roles = VerifiedDatasetDeployment.signedSearchPair(grants).orElseThrow(() ->
                new IllegalArgumentException("Missing original independent official index roles"));
        var producer = roles.producer();
        var observer = roles.observer();
        var signed = joint.acceptance();
        if (signed.role() != TrustedReleaseRole.OFFICIAL_INDEX_RETAINED_CREATE_PAIR
                || !signed.release().equals(producer.acceptance().release())
                || !joint.observedArtifacts().equals(producer.observedArtifacts())
                || !signed.cohorts().equals(Set.of(trace.cohort()))
                || !VerifiedDatasetDeployment.searchProfiles(producer, trace.producer().worker())
                        .equals(Set.of(IVFFLAT + trace.dimensions(), BM25))
                || !VerifiedDatasetDeployment.searchProfiles(observer, trace.observer().worker())
                        .equals(Set.of(IVFFLAT + trace.dimensions(), BM25))) {
            throw new IllegalArgumentException("Joint official CREATE differs from the exact signed release report");
        }
        return Optional.of(new OfficialIndexJointRelease(trace));
    }

    /** Compare the live registry identity by role; an identical Worker label after restart is insufficient. */
    public boolean matchesProcess(TrustedReleaseRole role, Process actual) {
        return switch (role) {
            case OFFICIAL_INDEX_BUILD -> trace.producer().equals(actual);
            case OFFICIAL_INDEX_INDEPENDENT_OBSERVE -> trace.observer().equals(actual);
            default -> false;
        };
    }
}
