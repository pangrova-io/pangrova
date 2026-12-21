package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.io.InputStream;
import java.util.HexFormat;
import java.util.Objects;

/** Bounded SDK facts after local Worker join. The caller must separately authenticate the original Worker. */
@Internal
public record LanceRecordedPlanObservation(int version, String scopeSha256, LanceOrdinaryPlanResult sdk) {
    private static final int VERSION = 1;

    public LanceRecordedPlanObservation {
        if (version != VERSION) throw new IllegalArgumentException("Unsupported Lance recorded plan evidence");
        Sha256Digests.requireSha256(scopeSha256, "original Lance recorded plan scope");
        Objects.requireNonNull(sdk);
    }

    static LanceRecordedPlanObservation from(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource original, LanceOrdinaryRewriteGroup.Profile profile,
            LanceOrdinaryPlanResult result) {
        return new LanceRecordedPlanObservation(VERSION, scopeDigest(request, original, profile), result);
    }

    /** Read the original bounded response before creating any candidate page or mutating the maintenance journal. */
    public static LanceRecordedPlanObservation decode(InputStream input) throws IOException {
        var response = CompactionStageFrames.read(input, CompactionStageFrames.MAX_COMMAND_BYTES,
                LanceRecordedPlanObservation.class);
        if (response == null) throw new IOException("Missing original Lance planning response");
        return response;
    }

    /** Rebuild the original checked pages against the Coordinator's independently retained source and role profile. */
    public LanceOrdinaryPlanResult.Prepared requireOriginal(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource original, LanceOrdinaryRewriteGroup.Profile profile) {
        if (!Sha256Digests.equalSha256(scopeSha256, scopeDigest(request, original, profile))) {
            throw new IllegalArgumentException("Lance Worker plan differs from its original recorded source and grant");
        }
        return sdk.prepare(request, original, profile);
    }

    static String scopeDigest(CompactionPlanningRequest request, LanceCompactionAuthority.StageSource original,
            LanceOrdinaryRewriteGroup.Profile profile) {
        var out = Sha256Digests.sha256();
        var run = request.run();
        for (String value : new String[] {"pangrova.lance.recorded-plan-observation.v1",
                run.runId().toString(), run.tableId().toString(), run.holder(), Long.toString(run.epoch()),
                run.versionBefore(), request.tenant(), request.catalogSha256(), request.tableSha256(),
                request.securitySha256(), Long.toString(request.deadlineEpochMs()), original.completeMembershipSha256(),
                Sha256Digests.sha256Hex(original.accepted().toByteArray())}) {
            Sha256Digests.updateUtf8Frame(out, value);
        }
        var budget = request.budget();
        for (long value : new long[] {
                budget.maxGroupsPerPage(), budget.maxReferenceBytesPerPage(), budget.maxInputFilesPerGroup(),
                budget.maxInputBytesPerGroup(), budget.maxWorkingSetBytesPerGroup(), budget.maxOutputFilesPerGroup(),
                budget.maxOutputBytesPerGroup(), profile.rowBound(), profile.metadataBytes(), profile.decodedBytes(),
                profile.targetRows(), profile.rowsPerGroup(), profile.maxFileBytes(), profile.minFileBytes(),
                profile.batchRows(), profile.ioBufferBytes(), profile.dataCacheBytes(), profile.maxSourceFragments(),
                profile.maxSourceRows(), profile.maxSourceBytes(), profile.deletionThresholdBits()}) {
            Sha256Digests.updateUtf8Frame(out, Long.toString(value));
        }
        original.btreeContributor().ifPresent(index -> {
            Sha256Digests.updateUtf8Frame(out, "btree-rewrite-v1");
            Sha256Digests.updateUtf8Frame(out, index.segment().toString());
            Sha256Digests.updateUtf8Frame(out, Integer.toString(index.fieldId()));
            Sha256Digests.updateUtf8Frame(out, index.membershipSha256());
        });
        return HexFormat.of().formatHex(out.digest());
    }
}
