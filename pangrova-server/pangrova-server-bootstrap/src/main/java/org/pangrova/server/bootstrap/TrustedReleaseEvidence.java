package org.pangrova.server.bootstrap;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.server.bootstrap.enums.ExternalMetadataReleaseCohort;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.Signature;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * Offline verification at the trusted deployment boundary. No ordinary runtime configuration or request
 * selects a trust key or supplies qualification. The deployment owner supplies the independently observed
 * installed release and the separately trusted acceptance authority's detached signature.
 *
 * <p>A verified role is only acceptance provenance; the original runtime still owns all qualification,
 * per-task admission, exact inventory, resource, and authorization checks.</p>
 */
public final class TrustedReleaseEvidence {
    private static final String SIGNATURE_DOMAIN = "pangrova-independent-role-acceptance-v1";
    private static final int SHA256_HEX_LENGTH = 64;
    private static final int MESSAGE_LIMIT = 256;
    private static final int MAX_FORMATS = 3;
    private static final int MAX_DATASET_COHORTS = 7;

    private TrustedReleaseEvidence() {}

    /** Release identity observed by the deployment owner, and included in independent acceptance. */
    public record Release(String sourceCommit, String releaseTag, String classifier,
            String ciRunId, String ciRunAttempt) {
        public Release {
            if (sourceCommit == null || !sourceCommit.matches("[0-9a-f]{40}")
                    || !validToken(releaseTag)
                    || classifier == null
                    || !classifier.matches("(linux|osx)-(x86_64|aarch_64|aarch64|arm64)")
                    || ciRunId == null || !ciRunId.matches("[1-9][0-9]*")
                    || ciRunAttempt == null || !ciRunAttempt.matches("[1-9][0-9]*")
                    || ciRunId.length() > MESSAGE_LIMIT || ciRunAttempt.length() > MESSAGE_LIMIT) {
                throw new IllegalArgumentException("Expected exact release provenance");
            }
        }
    }

    /** Exact installed artifacts (including the independent, registered Worker inventory). */
    public record Artifacts(String coordinatorSha256, String workerSha256, String nativeSha256,
            String inventorySha256) {
        public Artifacts {
            requireDigest(coordinatorSha256);
            requireDigest(workerSha256);
            requireDigest(nativeSha256);
            requireDigest(inventorySha256);
        }
    }

    public static final String PHYSICAL_TYPED_SHUFFLE_COHORT = "ICEBERG:LANCE:S3:S3:PHYSICAL_TYPED_SHUFFLE_V1";

    /**
     * Positive acceptance statement by the external independent authority, for one role only.
     * The owner attests the named evidence was a real successful, same-release qualification,
     * not merely a capture of native capabilities. Cohort keys are canonical names in the role's
     * existing typed contract; they never carry data-source or request permissions.
     */
    public record Acceptance(TrustedReleaseRole role, Release release, Artifacts artifacts,
            String acceptanceName, String acceptanceSha256, Set<String> cohorts) {
        public Acceptance {
            Objects.requireNonNull(role);
            Objects.requireNonNull(release);
            Objects.requireNonNull(artifacts);
            if (!validToken(acceptanceName)) {
                throw new IllegalArgumentException("Expected independent named role acceptance");
            }
            requireDigest(acceptanceSha256);
            cohorts = Set.copyOf(cohorts);
            int maximum = switch (role) {
                case SYNCHRONOUS_GENERATED_WRITE -> MAX_FORMATS;
                case DATASET_PHYSICAL_VECTOR, DATASET_PHYSICAL_SINGLETON, DATASET_SINGLETON_TERMINAL_EXPORT,
                        DATASET_TERMINAL_EXPORT, DATASET_COMPUTE_EXPORT,
                        DATASET_PUBLIC_MATERIALIZED, DATASET_PUBLIC_TYPED_MATERIALIZED -> MAX_DATASET_COHORTS;
                case REALTIME_HISTORY_READ, REALTIME_EVENT_INITIALIZATION, REALTIME_EVENT_PUBLICATION,
                        OSS_RETAINED_BLOB_READ, DATASET_PUBLIC_LANCE_S3_BLOB_READ, DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT,
                        DATASET_PUBLIC_LANCE_OSS_BLOB_READ, DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT,
                        LANCE_GENERATED_SOURCE, ICEBERG_OSS_GENERATED_SOURCE, LANCE_BLOB_EXTENT_PACK,
                        META_SOURCE_FRAME_PROVIDER, META_CATALOG_CONFIG_PROVIDER,
                        LANCE_EXTERNAL_REGISTRATION,
                        LANCE_OSS_EXTERNAL_REGISTRATION, FILE_EXACT_STAGE_PREPARATION, FILE_FROZEN_STAGE_READ,
                        FILE_RETAINED_STAGE_QUERY_READ, FILE_STAGE_DISPLACED_RETIREMENT,
                        FILE_FROZEN_NATIVE_CHILD, LANCE_COMPACT_RECORDED_PLANNER, LANCE_COMPACT_FINAL_PRODUCER,
                        LANCE_COMPACT_FINAL_OBSERVER, REMOTE_ORIGINAL_RESULT_CONTINUATION,
                        REMOTE_ORIGINAL_ADAPTIVE_CONTINUATION -> 1;
                case OFFICIAL_INDEX_BUILD, OFFICIAL_INDEX_INDEPENDENT_OBSERVE, OFFICIAL_INDEX_SELECTED_READ -> 2;
                case NATIVE_INDEX_VERSIONED_OUTPUT, NATIVE_INDEX_VERSIONED_READ, NATIVE_INDEX_EXACT_RETIREMENT,
                        GENERATED_INPUT_WITNESS_LOCAL_READ, GENERATED_INPUT_WITNESS_VERSIONED_READ,
                        GENERATED_VALUES_VERSIONED_OUTPUT,
                        GENERATED_VALUES_VERSIONED_READ, GENERATED_ANN_MODEL_ARTIFACT,
                        OFFICIAL_INDEX_RETAINED_CREATE_PAIR, OFFICIAL_SCALAR_INDEX_BUILD,
                        OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE, OFFICIAL_SCALAR_INDEX_SELECTED_READ -> 1;
                case PAIMON_OSS_LOGICAL_READ, PAIMON_SNAPSHOT_HISTORY, PAIMON_ORIGINAL_SDK_WRITE,
                        ICEBERG_ORIGINAL_SDK_WRITE,
                        ICEBERG_RETAINED_EQUALITY_READ,
                        ICEBERG_RETAINED_MIXED_READ, ICEBERG_V161_OSS_READ_PLANNING -> 32;
                case LANCE_OSS_SELECTED_PARTITION_READ, DATASET_PUBLIC_LANCE_OSS_TENSOR_READ,
                        LANCE_OSS_ORDINARY_OVERWRITE,
                        LANCE_OSS_STABLE_ROW_MUTATION -> 32;
                case ICEBERG_EXTERNAL_METADATA, PAIMON_EXTERNAL_METADATA,
                        ICEBERG_OSS_EXTERNAL_METADATA, PAIMON_OSS_EXTERNAL_METADATA,
                        PAIMON_V161_OSS_READ, LANCE_V241_OSS_READ -> 1;
            };
            if (cohorts.isEmpty() || cohorts.size() > maximum || cohorts.stream().anyMatch(
                    cohort -> !validToken(cohort))) {
                throw new IllegalArgumentException("Expected explicit independent accepted cohort");
            }
            if (role == TrustedReleaseRole.REMOTE_ORIGINAL_RESULT_CONTINUATION
                    && cohorts.stream().anyMatch(cohort ->
                            !cohort.matches("REMOTE:ORIGINAL_OUTPUT_V1:[a-z][a-z0-9-]*"))) {
                throw new IllegalArgumentException("Expected the independent Remote original output cohort");
            }
            if (role == TrustedReleaseRole.REMOTE_ORIGINAL_ADAPTIVE_CONTINUATION
                    && cohorts.stream().anyMatch(cohort ->
                            !cohort.matches("REMOTE:ORIGINAL_UNISSUED_COMPUTE_V1:[a-z][a-z0-9-]*"))) {
                throw new IllegalArgumentException("Expected the independent Remote original unissued compute cohort");
            }
            if (role == TrustedReleaseRole.OFFICIAL_INDEX_RETAINED_CREATE_PAIR
                    && cohorts.stream().anyMatch(cohort -> !OfficialIndexJointRelease.validCohort(cohort))) {
                throw new IllegalArgumentException("Expected the exact joint retained official CREATE cohort");
            }
            if (role == TrustedReleaseRole.ICEBERG_OSS_GENERATED_SOURCE && cohorts.stream().anyMatch(
                    cohort -> !IcebergOssGeneratedSourceQualification.validCohort(cohort))) {
                throw new IllegalArgumentException("Expected independent Iceberg OSS local generated source cohort");
            }
            if (role == TrustedReleaseRole.GENERATED_VALUES_VERSIONED_READ && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("GENERATED_VALUES:VERSIONED_READ_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Generated values read requires independent exact storage proof");
            }
            if (role == TrustedReleaseRole.GENERATED_VALUES_VERSIONED_OUTPUT && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("GENERATED_VALUES:VERSIONED_OUTPUT_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Generated values output requires independent exact storage proof");
            }
            if (role == TrustedReleaseRole.NATIVE_INDEX_VERSIONED_OUTPUT && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("NATIVE_INDEX:VERSIONED_OUTPUT_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Native index output requires independent exact storage evidence");
            }
            if (role == TrustedReleaseRole.NATIVE_INDEX_VERSIONED_READ && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("NATIVE_INDEX:VERSIONED_READ_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Native index read requires independent exact storage evidence");
            }
            if (role == TrustedReleaseRole.GENERATED_INPUT_WITNESS_VERSIONED_READ && cohorts.stream()
                    .noneMatch(cohort -> cohort.matches("GENERATED_INPUT_WITNESS:VERSIONED_READ_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Generated input witness requires independent versioned proof");
            }
            if (role == TrustedReleaseRole.GENERATED_INPUT_WITNESS_LOCAL_READ && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("GENERATED_INPUT_WITNESS:LOCAL_READ_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Generated input witness requires independent original local proof");
            }
            if (role == TrustedReleaseRole.NATIVE_INDEX_EXACT_RETIREMENT && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("NATIVE_INDEX:EXACT_RETIREMENT_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException(
                        "Native index retirement requires independent exact storage evidence");
            }
            if (role == TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK && cohorts.stream().anyMatch(
                    cohort -> !cohort.matches("LANCE:(S3|OSS):BLOB_EXTENT_ABI49_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Original Blob extent requires its exact ABI49 source cohort");
            }
            if (role == TrustedReleaseRole.META_SOURCE_FRAME_PROVIDER && cohorts.stream().anyMatch(
                    cohort -> !cohort.matches("META_SOURCE_FRAME_V17:[0-9a-f]{64}:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Meta source frame role requires its exact source/provider policy");
            }
            if (role == TrustedReleaseRole.META_CATALOG_CONFIG_PROVIDER && cohorts.stream().anyMatch(
                    cohort -> !cohort.matches("META_CATALOG_CONFIG_V17:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException(
                        "Meta catalog config role requires its exact private provider policy");
            }
            if (role == TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("LANCE:OSS:SELECTED_PARTITION_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Expected independent Lance OSS selected read cohorts");
            }
            if (role == TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_TENSOR_READ && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("LANCE:OSS:TENSOR_SNAPSHOT_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Public OSS tensor requires independent exact source cohorts");
            }
            if (role == TrustedReleaseRole.LANCE_OSS_STABLE_ROW_MUTATION && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("LANCE:OSS:STABLE_ROW_MUTATION_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Expected independent Lance OSS stable mutation cohorts");
            }
            if (role == TrustedReleaseRole.LANCE_OSS_ORDINARY_OVERWRITE && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("LANCE:OSS:ORDINARY_OVERWRITE_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Expected independent Lance OSS ordinary overwrite cohorts");
            }
            if (role == TrustedReleaseRole.PAIMON_ORIGINAL_SDK_WRITE
                    || role == TrustedReleaseRole.ICEBERG_ORIGINAL_SDK_WRITE) {
                var writer = role == TrustedReleaseRole.PAIMON_ORIGINAL_SDK_WRITE
                        ? OriginalSdkWriter.PAIMON_211 : OriginalSdkWriter.ICEBERG_112;
                if (!cohorts.stream().allMatch(token ->
                        org.pangrova.protocol.catalog.OriginalSdkWriteQualification.valid(writer, token))) {
                    throw new IllegalArgumentException("Unexpected issued write cohorts for " + role);
                }
            }
            if (role == TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches(
                            "PAIMON211:S3:(ACCEPTED_HISTORY_V2|LOOKUP_MOR_READ_V1):[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Expected independent Paimon snapshot history cohorts");
            }
            if (role == TrustedReleaseRole.ICEBERG_V161_OSS_READ_PLANNING && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches(
                            "ICEBERG112:V161_OSS_PLAN_V2:[1-9][0-9]{0,7}:[1-9][0-9]{0,7}:"
                                    + "[1-9][0-9]{0,7}:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Expected independent V161 OSS planning cohorts");
            }
            if (role == TrustedReleaseRole.ICEBERG_RETAINED_EQUALITY_READ && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("ICEBERG112:EQUALITY_READ_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Expected independent retained Iceberg equality cohorts");
            }
            if (role == TrustedReleaseRole.LANCE_V241_OSS_READ
                    && !cohorts.equals(Set.of("LANCE:EXTERNAL_V241_READ_V1:" + acceptanceSha256))) {
                throw new IllegalArgumentException("Expected the independent external Lance OSS read inventory");
            }
            if (role == TrustedReleaseRole.PAIMON_V161_OSS_READ
                    && !cohorts.equals(Set.of("PAIMON:EXTERNAL_V161_READ_V1:" + acceptanceSha256))) {
                throw new IllegalArgumentException("Expected the independent external Paimon OSS read inventory");
            }
            if (role == TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches(
                            "ICEBERG112:(?:MIXED_READ_V2|EXTERNAL_V161_MIXED_READ_V1):[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Expected independent retained Iceberg mixed READ cohorts");
            }
            if ((role == TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON
                    || role == TrustedReleaseRole.DATASET_SINGLETON_TERMINAL_EXPORT) && cohorts.stream()
                    .anyMatch(cohort -> !Set.of("ICEBERG", "PAIMON", "LANCE").contains(cohort))) {
                throw new IllegalArgumentException("Expected independent canonical S3 singleton cohorts");
            }
            if (role == TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED && cohorts.stream()
                    .anyMatch(cohort -> !PHYSICAL_TYPED_SHUFFLE_COHORT.equals(cohort)
                            && !cohort.matches("(?:ICEBERG|PAIMON|LANCE)(?::S3:S3:INDEPENDENT_TARGET_V2"
                            + "|:S3:OSS:INDEPENDENT_TARGET_V2:[A-Za-z0-9._-]{1,128})?"
                            + "|ICEBERG:OSS:S3:INDEPENDENT_TARGET_V2:[A-Za-z0-9._-]{1,128}"))) {
                throw new IllegalArgumentException(
                        "Expected independent canonical S3 singleton or storage-pair cohort");
            }
            if (role == TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ
                    && !cohorts.equals(Set.of("LANCE"))) {
                throw new IllegalArgumentException("Public S3 Blob read requires its exact Lance cohort");
            }
            if (role == TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT
                    && (cohorts.size() != 1 || cohorts.stream().anyMatch(
                            cohort -> !cohort.matches("LANCE:S3:RETAINED_BLOB_FLIGHT_V1:[A-Za-z0-9._-]{1,128}")))) {
                throw new IllegalArgumentException("Public S3 Blob Flight requires its independently verified Worker");
            }
            if (role == TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_READ
                    && cohorts.stream().anyMatch(
                            cohort -> !cohort.matches("LANCE:OSS:RETAINED_BLOB_REST_V1:[A-Za-z0-9._-]{1,128}"))) {
                throw new IllegalArgumentException("Public OSS Blob REST requires its independently verified Worker");
            }
            if (role == TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT
                    && cohorts.stream().anyMatch(
                            cohort -> !cohort.matches("LANCE:OSS:RETAINED_BLOB_FLIGHT_V1:[A-Za-z0-9._-]{1,128}"))) {
                throw new IllegalArgumentException("Public OSS Blob Flight requires its independently verified Worker");
            }
            if (role == TrustedReleaseRole.FILE_FROZEN_STAGE_READ && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("FILE:FROZEN_READ_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Frozen FILE read requires an independent exact storage cohort");
            }
            if (role == TrustedReleaseRole.FILE_RETAINED_STAGE_QUERY_READ && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("FILE:RETAINED_STAGE_QUERY_READ_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Retained FILE query requires an independent exact storage cohort");
            }
            if (role == TrustedReleaseRole.FILE_STAGE_DISPLACED_RETIREMENT && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("FILE:DISPLACED_RETIREMENT_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Displaced FILE retirement requires its independently tested scope");
            }
            if (role == TrustedReleaseRole.FILE_FROZEN_NATIVE_CHILD && cohorts.stream()
                    .anyMatch(cohort -> !cohort.matches("FILE:FROZEN_NATIVE_CHILD_V1:[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Native FILE write requires an independently accepted cohort");
            }
            if (role == TrustedReleaseRole.GENERATED_ANN_MODEL_ARTIFACT
                    && !cohorts.equals(Set.of("GENERATED_ANN:MEASURED_MODEL_V1:" + acceptanceSha256))) {
                throw new IllegalArgumentException("Generated ANN requires a dedicated measured model report");
            }
            var externalCohort = ExternalMetadataReleaseCohort.forRole(role);
            if (externalCohort.isPresent() && !cohorts.equals(Set.of(externalCohort.orElseThrow().name()))) {
                throw new IllegalArgumentException("External metadata role requires its exact storage cohort");
            }
        }

        /**
         * Canonical signed payload for the external acceptance authority. All tokens are restricted
         * to ASCII; the fields are in declaration order, each prefixed by its unsigned 16-bit byte
         * length; cohorts are sorted and preceded by a 32-bit count. The domain denotes a positive
         * independent acceptance statement, not a generic artifact manifest or a request.
         */
        public byte[] canonicalPayload() {
            var bytes = new ByteArrayOutputStream();
            try (var output = new DataOutputStream(bytes)) {
                output.writeUTF(SIGNATURE_DOMAIN);
                output.writeUTF(role.name());
                output.writeUTF(release.sourceCommit());
                output.writeUTF(release.releaseTag());
                output.writeUTF(release.classifier());
                output.writeUTF(release.ciRunId());
                output.writeUTF(release.ciRunAttempt());
                output.writeUTF(artifacts.coordinatorSha256());
                output.writeUTF(artifacts.workerSha256());
                output.writeUTF(artifacts.nativeSha256());
                output.writeUTF(artifacts.inventorySha256());
                output.writeUTF(acceptanceName);
                output.writeUTF(acceptanceSha256);
                output.writeInt(cohorts.size());
                for (String cohort : new TreeSet<>(cohorts)) {
                    output.writeUTF(cohort);
                }
            } catch (IOException e) {
                throw new IllegalStateException("Could not encode role acceptance", e);
            }
            return bytes.toByteArray();
        }
    }

    /**
     * The trusted deployment owner supplies the actual installed/validated role distribution artifacts,
     * identified independently of the signed acceptance; inventory is the actual registered Worker
     * advertisement, not the raw Native capability catalogue. Evidence is the separate acceptance report.
     */
    public record Observation(Release release, Path coordinatorArtifact, Path workerArtifact,
            Path nativeLibrary, Path registeredWorkerInventory, Path acceptanceReport) {
        public Observation {
            Objects.requireNonNull(release);
            Objects.requireNonNull(coordinatorArtifact);
            Objects.requireNonNull(workerArtifact);
            Objects.requireNonNull(nativeLibrary);
            Objects.requireNonNull(registeredWorkerInventory);
            Objects.requireNonNull(acceptanceReport);
        }
    }

    /** Exact independently observed plugin artifact closure from the signed external-format report. */
    public record ExternalMetadataArtifact(String cohort, String serviceArtifactSha256, String loaderClosureSha256,
            String qualificationEvidenceSha256, Optional<String> immutableInventorySha256) {}

    /** A verified, immutable role statement; no public constructor or unchecked conversion. */
    public static final class VerifiedRole {
        private final Acceptance acceptance;
        private final byte[] externalReadReport;
        private final byte[] sourceRoleSignature;
        private final byte[] sourceRoleSignerPublicKey;

        /** Only this independent signed role may provide an external Lance reader inventory. */
        public byte[] externalLanceReadReport() {
            if (acceptance.role() != TrustedReleaseRole.LANCE_V241_OSS_READ) {
                throw new IllegalStateException("No external Lance read role");
            }
            return externalReadReport.clone();
        }

        /** Only this independent signed role may provide an external Paimon reader inventory. */
        public byte[] externalPaimonReadReport() {
            if (acceptance.role() != TrustedReleaseRole.PAIMON_V161_OSS_READ) {
                throw new IllegalStateException("No external Paimon read role");
            }
            return externalReadReport.clone();
        }
        /** Returns only the exact immutable, independently accepted generated ANN measurement report. */
        public byte[] generatedAnnModelReport() {
            if (acceptance.role() != TrustedReleaseRole.GENERATED_ANN_MODEL_ARTIFACT) {
                throw new IllegalStateException("No independently measured generated ANN model role");
            }
            return externalReadReport.clone();
        }

        private final Artifacts observed;
        private final Optional<ExternalMetadataArtifact> externalMetadataArtifact;
        private final Optional<OfficialIndexJointRelease.Trace> officialIndexJointTrace;

        private VerifiedRole(Acceptance acceptance, Artifacts observed,
                Optional<ExternalMetadataArtifact> externalMetadataArtifact) {
            this(acceptance, observed, externalMetadataArtifact, Optional.empty());
        }

        private VerifiedRole(Acceptance acceptance, Artifacts observed,
                Optional<ExternalMetadataArtifact> externalMetadataArtifact,
                Optional<OfficialIndexJointRelease.Trace> officialIndexJointTrace) {
            this(acceptance, observed, externalMetadataArtifact, officialIndexJointTrace, new byte[0]);
        }

        private VerifiedRole(Acceptance acceptance, Artifacts observed,
                Optional<ExternalMetadataArtifact> externalMetadataArtifact,
                Optional<OfficialIndexJointRelease.Trace> officialIndexJointTrace, byte[] report) {
            this(acceptance, observed, externalMetadataArtifact, officialIndexJointTrace, report,
                    new byte[0], new byte[0]);
        }

        private VerifiedRole(Acceptance acceptance, Artifacts observed,
                Optional<ExternalMetadataArtifact> externalMetadataArtifact,
                Optional<OfficialIndexJointRelease.Trace> officialIndexJointTrace, byte[] report,
                byte[] sourceRoleSignature, byte[] sourceRoleSignerPublicKey) {
            this.externalReadReport = report.clone();
            this.sourceRoleSignature = sourceRoleSignature.clone();
            this.sourceRoleSignerPublicKey = sourceRoleSignerPublicKey.clone();
            this.acceptance = acceptance;
            this.observed = observed;
            this.externalMetadataArtifact = externalMetadataArtifact;
            this.officialIndexJointTrace = officialIndexJointTrace;
        }

        Optional<OfficialIndexJointRelease.Trace> officialIndexJointTrace() { return officialIndexJointTrace; }

        public Acceptance acceptance() { return acceptance; }

        /** Exact verified original signed source-role body for independent Meta replay verification. */
        public byte[] sourceRoleCanonicalPayload() {
            requireSourceRoleProof();
            return acceptance.canonicalPayload();
        }

        /** Detached signature retained only after the original verified role acceptance. */
        public byte[] sourceRoleSignature() {
            requireSourceRoleProof();
            return sourceRoleSignature.clone();
        }

        public byte[] sourceRoleSignerPublicKey() {
            requireSourceRoleProof();
            return sourceRoleSignerPublicKey.clone();
        }

        /** The exact independently verified release file, scoped to one named OSS B-tree role.
         * It is evidence for Meta to reverify, never an issuer, Worker lease or source permit. */
        public record OssBtreeEvidence(byte[] signer,byte[] body,byte[] signature) {
            public OssBtreeEvidence {signer=signer.clone();body=body.clone();signature=signature.clone();}
            @Override public byte[] signer(){return signer.clone();}
            @Override public byte[] body(){return body.clone();}
            @Override public byte[] signature(){return signature.clone();}
        }
        public OssBtreeEvidence originalOssBtreeEvidence(TrustedReleaseRole expected,String worker) {
            var cohort=switch(expected){
                case OFFICIAL_SCALAR_INDEX_BUILD,OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE->"LANCE15:OSS:STABLE_ID:BTREE:";
                case OFFICIAL_SCALAR_INDEX_SELECTED_READ->"LANCE15:OSS:STABLE_ID:BTREE:EQUALITY:";
                default->throw new IllegalArgumentException("Not an original OSS B-tree qualification");
            };
            if(worker==null || worker.isEmpty() || worker.length()>128 || acceptance.role()!=expected
                    || !acceptance.cohorts().equals(Set.of(cohort+worker)) || sourceRoleSignature.length!=64 || sourceRoleSignerPublicKey.length!=32)
                throw new IllegalStateException("Missing original signed OSS B-tree role");
            return new OssBtreeEvidence(sourceRoleSignerPublicKey,acceptance.canonicalPayload(),sourceRoleSignature);
        }
        /** Preserve the verified independent retirement proof for replay against Meta's pinned issuer.
         * A versioned reader or writer is not a retirement authority. */
        public byte[] nativeIndexRetirementPayload(String configurationSha256) {
            requireNativeIndexRetirement(configurationSha256); requireRetirementSignature();
            return acceptance.canonicalPayload();
        }
        public byte[] nativeIndexRetirementSignature(String configurationSha256) {
            requireNativeIndexRetirement(configurationSha256); requireRetirementSignature();
            return sourceRoleSignature.clone();
        }
        public byte[] nativeIndexRetirementSigner(String configurationSha256) {
            requireNativeIndexRetirement(configurationSha256); requireRetirementSignature();
            return sourceRoleSignerPublicKey.clone();
        }
        private void requireRetirementSignature() {
            if(sourceRoleSignature.length != 64 || sourceRoleSignerPublicKey.length != 32)
                throw new IllegalStateException("No independent exact-version retirement release proof");
        }
        private void requireSourceRoleProof() {
            if ((acceptance.role() != TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK
                    && acceptance.role() != TrustedReleaseRole.META_SOURCE_FRAME_PROVIDER
                    && acceptance.role() != TrustedReleaseRole.META_CATALOG_CONFIG_PROVIDER)
                    || sourceRoleSignature.length != 64 || sourceRoleSignerPublicKey.length != 32) {
                throw new IllegalStateException("No exact independently verified Meta source-role signature");
            }
        }

        /** One signed exact destination scope. It neither selects storage nor grants access to any source. */
        public String exactStageBackendSha256() {
            if (acceptance.role() != TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION) {
                throw new IllegalArgumentException("Expected independent exact FILE preparation acceptance");
            }
            var backend = acceptance.cohorts().iterator().next();
            requireDigest(backend);
            return backend;
        }

        /** Projects the independently attested frozen read. An accepted preparation role cannot be used here. */
        public String frozenStageReadBackendSha256() {
            if (acceptance.role() != TrustedReleaseRole.FILE_FROZEN_STAGE_READ) {
                throw new IllegalArgumentException("Expected independent frozen FILE read acceptance");
            }
            String cohort = acceptance.cohorts().iterator().next();
            String backend = cohort.substring("FILE:FROZEN_READ_V1:".length());
            requireDigest(backend);
            return backend;
        }

        /** Returns only the separately signed retained FILE query role. */
        public String retainedStageFileBackendSha256() {
            if (acceptance.role() != TrustedReleaseRole.FILE_RETAINED_STAGE_QUERY_READ) {
                throw new IllegalArgumentException("Expected independent retained FILE query acceptance");
            }
            String scope = acceptance.cohorts().iterator().next()
                    .substring("FILE:RETAINED_STAGE_QUERY_READ_V1:".length());
            requireDigest(scope);
            return scope;
        }

        /** A signed destination scope only; the live source owner still supplies authority for any exact object. */
        public String displacedStageRetirementBackendSha256() {
            if (acceptance.role() != TrustedReleaseRole.FILE_STAGE_DISPLACED_RETIREMENT) {
                throw new IllegalArgumentException("Expected independent displaced FILE retirement acceptance");
            }
            String scope = acceptance.cohorts().iterator().next()
                    .substring("FILE:DISPLACED_RETIREMENT_V1:".length());
            requireDigest(scope);
            return scope;
        }

        /** An independently witnessed Native target scope; ordinary FILE read evidence cannot supply it. */
        public String frozenNativeChildScopeSha256() {
            if (acceptance.role() != TrustedReleaseRole.FILE_FROZEN_NATIVE_CHILD) {
                throw new IllegalArgumentException("Expected independent frozen FILE Native write acceptance");
            }
            String scope = acceptance.cohorts().iterator().next().substring("FILE:FROZEN_NATIVE_CHILD_V1:".length());
            requireDigest(scope);
            return scope;
        }

        /** Independent ordinary generated-value reader; does not authorize its writer or private input proof. */
        public void requireGeneratedValuesRead(String configurationSha256) {
            requireDigest(configurationSha256);
            if (acceptance.role() != TrustedReleaseRole.GENERATED_VALUES_VERSIONED_READ
                    || !acceptance.cohorts().equals(Set.of(
                            "GENERATED_VALUES:VERSIONED_READ_V1:" + configurationSha256))) {
                throw new IllegalArgumentException("Generated values read lacks independent storage qualification");
            }
        }

        /** Only an independent versioned generated-value writer can authorize this frozen storage configuration. */
        public void requireGeneratedValuesOutput(String configurationSha256) {
            requireDigest(configurationSha256);
            if (acceptance.role() != TrustedReleaseRole.GENERATED_VALUES_VERSIONED_OUTPUT
                    || !acceptance.cohorts().equals(Set.of(
                            "GENERATED_VALUES:VERSIONED_OUTPUT_V1:" + configurationSha256))) {
                throw new IllegalArgumentException("Generated values output lacks independent storage qualification");
            }
        }

        /** Qualification for the Native index writer only, never a serving or format-SDK role. */
        public void requireNativeIndexOutput(String originalConfigurationSha256) {
            requireDigest(originalConfigurationSha256);
            if (acceptance.role() != TrustedReleaseRole.NATIVE_INDEX_VERSIONED_OUTPUT
                    || !acceptance.cohorts().equals(Set.of(
                            "NATIVE_INDEX:VERSIONED_OUTPUT_V1:" + originalConfigurationSha256))) {
                throw new IllegalArgumentException("Native index output lacks independent storage qualification");
            }
        }

        /** Qualification for the read-only consumer, never the writer or the retirement owner. */
        public void requireNativeIndexRead(String readConfigurationSha256) {
            requireDigest(readConfigurationSha256);
            if (acceptance.role() != TrustedReleaseRole.NATIVE_INDEX_VERSIONED_READ
                    || !acceptance.cohorts().equals(Set.of(
                            "NATIVE_INDEX:VERSIONED_READ_V1:" + readConfigurationSha256))) {
                throw new IllegalArgumentException("Native index read lacks independent storage qualification");
            }
        }

        /** Independent private remote proof; never authorizes ordinary generated reads or local qualification. */
        public void requireGeneratedInputWitnessVersionedRead(String configurationSha256) {
            requireDigest(configurationSha256);
            if (acceptance.role() != TrustedReleaseRole.GENERATED_INPUT_WITNESS_VERSIONED_READ
                    || !acceptance.cohorts().equals(Set.of(
                            "GENERATED_INPUT_WITNESS:VERSIONED_READ_V1:" + configurationSha256))) {
                throw new IllegalArgumentException("Generated witness lacks independent versioned qualification");
            }
        }

        /** The original generated witness read, not an index, FILE, model provider or remote storage role. */
        public void requireGeneratedInputWitnessLocalRead(String configurationSha256) {
            requireDigest(configurationSha256);
            if (acceptance.role() != TrustedReleaseRole.GENERATED_INPUT_WITNESS_LOCAL_READ
                    || !acceptance.cohorts().equals(Set.of(
                            "GENERATED_INPUT_WITNESS:LOCAL_READ_V1:" + configurationSha256))) {
                throw new IllegalArgumentException(
                        "Generated witness read lacks independent original local qualification");
            }
        }

        /** Qualification for retirement only, never the index writer or reader. */
        public void requireNativeIndexRetirement(String configurationSha256) {
            requireDigest(configurationSha256);
            if (acceptance.role() != TrustedReleaseRole.NATIVE_INDEX_EXACT_RETIREMENT
                    || !acceptance.cohorts().equals(Set.of(
                            "NATIVE_INDEX:EXACT_RETIREMENT_V1:" + configurationSha256))) {
                throw new IllegalArgumentException("Native index retirement lacks independent storage qualification");
            }
        }

        public Artifacts observedArtifacts() { return observed; }
        public Optional<ExternalMetadataArtifact> externalMetadataArtifact() { return externalMetadataArtifact; }
    }

    /**
     * The trusted deployment owner supplies a key it trusts independently; this component never loads
     * a trust key from the signed report, creates a signer, or changes deployment credentials.
     */
    public static VerifiedRole verify(PublicKey trustedAcceptanceKey, Acceptance acceptance,
            byte[] detachedSignature, Observation observation) throws IOException, GeneralSecurityException {
        Objects.requireNonNull(acceptance);
        Objects.requireNonNull(observation);
        Signature verifier = Signature.getInstance("Ed25519");
        verifier.initVerify(Objects.requireNonNull(trustedAcceptanceKey));
        verifier.update(acceptance.canonicalPayload());
        if (!verifier.verify(Objects.requireNonNull(detachedSignature))) {
            throw new GeneralSecurityException("Independent role acceptance signature did not verify");
        }
        if (!acceptance.release().equals(observation.release())) {
            throw new GeneralSecurityException("Independent role acceptance belongs to another release");
        }
        var observed = new Artifacts(digest(observation.coordinatorArtifact()), digest(observation.workerArtifact()),
                digest(observation.nativeLibrary()), digest(observation.registeredWorkerInventory()));
        var expected = acceptance.artifacts();
        if (!equalDigest(observed.coordinatorSha256(), expected.coordinatorSha256())
                || !equalDigest(observed.workerSha256(), expected.workerSha256())
                || !equalDigest(observed.nativeSha256(), expected.nativeSha256())
                || !equalDigest(observed.inventorySha256(), expected.inventorySha256())) {
            throw new GeneralSecurityException("Independent role acceptance does not match observed evidence");
        }
        if (acceptance.role() == TrustedReleaseRole.OFFICIAL_INDEX_RETAINED_CREATE_PAIR) {
            return verifyOfficialIndexJointReport(acceptance, observed, observation.acceptanceReport());
        }
        if (acceptance.role() == TrustedReleaseRole.PAIMON_V161_OSS_READ
                || acceptance.role() == TrustedReleaseRole.LANCE_V241_OSS_READ
                || acceptance.role() == TrustedReleaseRole.GENERATED_ANN_MODEL_ARTIFACT) {
            try (var input = java.nio.file.Files.newInputStream(observation.acceptanceReport(),
                    java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                int limit = 1024 * 1024;
                var report = input.readNBytes(limit + 1);
                if (report.length > limit || !org.pangrova.common.crypto.Sha256Digests.matchesSha256(
                        report, acceptance.acceptanceSha256())) {
                    throw new GeneralSecurityException("Invalid signed external read inventory");
                }
                return new VerifiedRole(acceptance, observed, Optional.empty(), Optional.empty(), report);
            }
        }
        var externalCohort = ExternalMetadataReleaseCohort.forRole(acceptance.role());
        if (externalCohort.isEmpty()) {
            if (!equalDigest(digest(observation.acceptanceReport()), acceptance.acceptanceSha256())) {
                throw new GeneralSecurityException("Independent role acceptance does not match observed evidence");
            }
            boolean ossBtree = switch (acceptance.role()) {
                case OFFICIAL_SCALAR_INDEX_BUILD, OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE, OFFICIAL_SCALAR_INDEX_SELECTED_READ ->
                    acceptance.cohorts().size()==1 && acceptance.cohorts().iterator().next().startsWith("LANCE15:OSS:STABLE_ID:BTREE:");
                default -> false;
            };
            if (ossBtree || acceptance.role() == TrustedReleaseRole.NATIVE_INDEX_EXACT_RETIREMENT
                    || acceptance.role() == TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK
                    || acceptance.role() == TrustedReleaseRole.META_SOURCE_FRAME_PROVIDER
                    || acceptance.role() == TrustedReleaseRole.META_CATALOG_CONFIG_PROVIDER) {
                return new VerifiedRole(acceptance, observed, Optional.empty(), Optional.empty(),
                        new byte[0], detachedSignature, rawEd25519PublicKey(trustedAcceptanceKey));
            }
            return new VerifiedRole(acceptance, observed, Optional.empty());
        }
        var report = ExternalMetadataArtifactReport.verify(
                observation.acceptanceReport(), externalCohort.orElseThrow().name(), acceptance.acceptanceSha256());
        return new VerifiedRole(acceptance, observed, Optional.of(new ExternalMetadataArtifact(
                report.cohort(), report.serviceArtifactSha256(), report.loaderClosureSha256(),
                report.qualificationEvidenceSha256(), report.immutableInventorySha256())));
    }

    private static byte[] rawEd25519PublicKey(PublicKey key) throws GeneralSecurityException {
        byte[] encoded = key.getEncoded();
        // RFC 8410: exact Ed25519 SubjectPublicKeyInfo without parameters.
        byte[] prefix = java.util.HexFormat.of().parseHex("302a300506032b6570032100");
        if (encoded == null || encoded.length != prefix.length + 32
                || !java.util.Arrays.equals(prefix, java.util.Arrays.copyOf(encoded, prefix.length))) {
            throw new GeneralSecurityException("Expected exact Ed25519 source signer public key");
        }
        return java.util.Arrays.copyOfRange(encoded, prefix.length, encoded.length);
    }

    private static VerifiedRole verifyOfficialIndexJointReport(Acceptance acceptance, Artifacts observed,
            Path report) throws IOException, GeneralSecurityException {
        final int maxCanonicalReportBytes = 2048;
        if (!Files.isRegularFile(report)) {
            throw new IOException("Expected regular joint official CREATE acceptance report");
        }
        try (var input = Files.newInputStream(report)) {
            byte[] bytes = input.readNBytes(maxCanonicalReportBytes + 1);
            if (bytes.length > maxCanonicalReportBytes
                    || !equalDigest(Sha256Digests.sha256Hex(bytes), acceptance.acceptanceSha256())) {
                throw new GeneralSecurityException("Joint official CREATE acceptance report does not match signature");
            }
            var trace = OfficialIndexJointRelease.parseReport(bytes);
            if (!acceptance.cohorts().equals(Set.of(trace.cohort()))) {
                throw new GeneralSecurityException("Joint official CREATE report differs from the signed cohort");
            }
            return new VerifiedRole(acceptance, observed, Optional.empty(), Optional.of(trace));
        } catch (IllegalArgumentException e) {
            throw new GeneralSecurityException("Invalid joint official CREATE acceptance report", e);
        }
    }

    private static String digest(Path artifact) throws IOException, GeneralSecurityException {
        if (!Files.isRegularFile(artifact)) {
            throw new IOException("Expected independently observed release evidence file");
        }
        var digest = MessageDigest.getInstance("SHA-256");
        try (var input = new DigestInputStream(Files.newInputStream(artifact), digest)) {
            if (input.transferTo(OutputStream.nullOutputStream()) == 0) {
                throw new IOException("Expected nonempty independently observed release evidence");
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static boolean equalDigest(String left, String right) {
        return MessageDigest.isEqual(HexFormat.of().parseHex(left), HexFormat.of().parseHex(right));
    }

    private static void requireDigest(String value) {
        if (value == null || value.length() != SHA256_HEX_LENGTH || !value.matches("[0-9a-f]+")) {
            throw new IllegalArgumentException("Expected canonical SHA-256 identity");
        }
    }

    private static boolean validToken(String value) {
        return value != null && value.length() <= MESSAGE_LIMIT && value.matches("[A-Za-z0-9_.:-]+");
    }
}
