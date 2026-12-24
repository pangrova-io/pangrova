#!/usr/bin/env python3
"""Record feature-level independent-process evidence from one immutable role cohort."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import xml.etree.ElementTree as ET


PACKAGE = "org.pangrova.testing.integration.e2e.speculation."
ANN_PACKAGE = "org.pangrova.testing.integration.e2e.index.vector."
ANN_METHODS = {
    ("NativeAnnRecallE2ETest", "publishedAnnMustExecuteAndMeetIndependentRecall"),
    ("NativeAnnRecallE2ETest", "filteredAnnMustUseActualEligibilityAndPhysicalRows"),
    ("NativeAnnRecallE2ETest", "filteredAnnMustPreserveDuplicatePhysicalRows"),
    ("NativeVectorLifecycleE2ETest", "hnswAndIvfPqServeTheSameSnapshotAndDropRestoresExactSearch"),
    ("NativeVectorLifecycleE2ETest", "appendedVectorsJoinPublishedBaseAndNewSegmentsBeforeGlobalRerank"),
}
ANN_CASES = {(ANN_PACKAGE + suite, method) for suite, method in ANN_METHODS}
ANN_ROLES = {"coordinator", "local-worker-1", "cli"}
TYPED_SINGLETON_CASES = {(PACKAGE + "IndependentTypedMaterializedDatasetE2ETest",
                          "actualPrivateTypedOutputQualifiesAnIndependentFreshPublicVersion"),
                         (PACKAGE + "IndependentTypedMaterializedDatasetE2ETest",
                          "privateTypedS3OutputReadsOriginalVersionedOssGeneratedInput"),
                         (PACKAGE + "IndependentTypedMaterializedDatasetE2ETest",
                          "actualTypedDatasetUsesIndependentS3DestinationAndOriginalSource"),
                         (PACKAGE + "IndependentTypedMaterializedDatasetE2ETest",
                          "actualTypedDatasetUsesIndependentOssDestinationAndOriginalS3Source")}


def suite_class(suite, method):
    return (ANN_PACKAGE if (suite, method) in ANN_METHODS else PACKAGE) + suite

DATASET_BLOB_REST_FEATURE = "Retained Dataset Blob REST on S3"
DATASET_BLOB_FLIGHT_FEATURE = "Retained Dataset Blob Native Flight on S3"
DATASET_BLOB_SUITE = "IndependentManagedBlobPublicationE2ETest"
DATASET_BLOB_CASE = "actualOriginalArrowProducerAndOfficialSdkPublishAndReopenRetainedMediaVersions"
OSS_BLOB_SUITE = "IndependentOssManagedBlobPublicationE2ETest"
OSS_BLOB_CASE = "publishedHistoricalDatasetUsesExactOssOnPublicRestAndFlight"
OSS_BLOB_REST_FEATURE = "Retained Dataset Blob REST on OSS"
OSS_BLOB_FLIGHT_FEATURE = "Retained Dataset Blob Native Flight on OSS"
OBSERVED = ("passed-image", "observed-linked", "observed-local")
THREE_FORMAT_DERIVED_FEATURE = "Ordinary paged multi-source derived Dataset on S3"
GROUPED_MATERIALIZED_FEATURE = "Three-format grouped materialized Dataset through installed SDK on S3"
# Each row describes what the named client scenario actually asserts.
FEATURES = (
    ("Iceberg on S3", "MinIO", "IndependentPhysicalDatasetE2ETest",
     "exactPhysicalPagesResumeAcrossIndependentCoordinatorAndWorkerRestart", "Pinned physical pages survive role restarts"),
    ("Paimon on S3", "MinIO", "IndependentMixedPhysicalDatasetE2ETest",
     "exactPaimonAppendAndLanceMembersReopenAcrossIndependentNativeProcesses", "Fixed Paimon and Lance members reopen"),
    ("Paimon accepted snapshot history on S3", "MinIO", "IndependentPaimonDatasetSnapshotE2ETest",
     "qualifiedS3SnapshotHistoryMatchesOriginalSdkReceiptsAcrossPackagedProcesses",
     "SQL and SHOW match original SDK metadata after the packaged reading Worker restarts"),
    ("Lance on S3", "MinIO", "IndependentLancePartitionDatasetE2ETest",
     "retainedManifestPartitionPagesReplayAndDrainAcrossIndependentProcesses", "Retained manifest pages replay and drain"),
    ("Iceberg and Lance on S3", "MinIO", "IndependentMixedPhysicalDatasetE2ETest",
     "exactIcebergAndLanceMembersReopenAcrossIndependentNativeProcesses", "Fixed Iceberg and Lance members reopen"),
    ("Three-format snapshot Dataset on S3", "MinIO", "IndependentMixedPhysicalDatasetE2ETest",
     "threeFormatSnapshotRetainsEqualValuesFromSeparateCatalogs",
     "Original Iceberg, Paimon and Lance physical members reopen after independent process restarts; equal values remain distinct"),
    (THREE_FORMAT_DERIVED_FEATURE, "Versioned MinIO with source Object Lock", "IndependentMixedPhysicalDatasetE2ETest",
     "threeFormatSnapshotRetainsEqualValuesFromSeparateCatalogs",
     "Installed SDK reads original three-source inline and paged media including an independent singleton Iceberg derived output; source permission, restart and withdrawal are verified"),
    ("Retained stored VECTOR typed HASH materialization on S3", "Versioned MinIO (fixture-signed)",
     "IndependentTypedShuffleDatasetE2ETest", "storedVectorsFromRetainedIcebergAndLanceUsePublicHashMaterialization",
     "Distinct retained Iceberg and Lance VECTOR sources through the original signed HASH producers and one public Dataset terminal, with exact historical rows and Arrow vector bits"),
    ("Three-format materialized Dataset on S3", "MinIO", "IndependentMixedPhysicalDatasetE2ETest",
     "threeFormatMaterializationRetainsTheOriginalSelections",
     "Materialization retains the original selections from Iceberg, Paimon and Lance"),
    (GROUPED_MATERIALIZED_FEATURE, "MinIO (fixture-signed)", "IndependentMixedPhysicalDatasetE2ETest",
     "threeFormatGroupedMaterializationUsesRetainedShuffleProducers",
     "Retained grouped shuffle producers, original terminal export and independent installed SDK replay across Coordinator restart"),
    ("Materialized Dataset", "local", "IndependentMaterializedDatasetE2ETest",
     "retainedMaterializedVectorPublishesAndReplaysBoundedNativeOutput", "Retained output pages reopen"),
    ("Typed materialized Dataset on S3", "Versioned MinIO (fixture-signed)",
     "IndependentTypedMaterializedDatasetE2ETest", "actualPrivateTypedOutputQualifiesAnIndependentFreshPublicVersion",
     "Original generated VECTOR export, full and reordered Flight ranges, exact empty schema, fresh signed public role"),
    ("Private typed S3 Dataset with OSS generated input", "Versioned MinIO and OSS wire fixture",
     "IndependentTypedMaterializedDatasetE2ETest", "privateTypedS3OutputReadsOriginalVersionedOssGeneratedInput",
     "Original S3 source and typed output; exact OSS generated values/locator history after latest replacement and cold Worker, private only"),
    ("Typed Dataset on independent S3 destination", "Two versioned MinIO buckets (fixture-signed)",
     "IndependentTypedMaterializedDatasetE2ETest", "actualTypedDatasetUsesIndependentS3DestinationAndOriginalSource",
     "Original retained source and independent target; actual signed test-only pair, exact source vectors and historical output"),
    ("Typed Dataset on independent OSS destination", "Versioned MinIO and OSS wire fixture (fixture-signed)",
     "IndependentTypedMaterializedDatasetE2ETest",
     "actualTypedDatasetUsesIndependentOssDestinationAndOriginalS3Source",
     "Original retained S3 source; signed exact OSS target Worker, latest-key replacement and cold original-version Flight"),
    ("Typed Dataset from generated Iceberg OSS source to independent S3 destination",
     "Versioned OSS wire fixture and MinIO (fixture-signed)",
     "IndependentManagedIcebergOssE2ETest", "actualGeneratedIcebergOssSourcePublishesIndependentS3TypedDataset",
     "Original managed OSS writer, signed local generated source and typed terminal on the same exact Worker; original source versions and cold historical S3 Flight"),
    ("Iceberg retained Tensor Dataset on S3", "Versioned MinIO", "IndependentDatasetSnapshotE2ETest",
     "icebergS3RetainedTensorValuesReachTheInstalledPythonWheel",
     "Exact installed tensor row-ID bytes; distinct non-overlapping original Native source ranges or partitions survive both role restarts"),
    ("Paimon APPEND retained Tensor Dataset on S3", "Versioned MinIO", "IndependentDatasetSnapshotE2ETest",
     "paimonRetainedTensorValuesReachTheInstalledPythonWheel",
     "Original accepted snapshot/hold and exact installed tensor row-ID bytes; distinct original non-overlapping Native source ranges reopen"),
    ("Lance retained Tensor Dataset on S3", "Versioned MinIO", "IndependentDatasetSnapshotE2ETest",
     "lanceS3RetainedTensorValuesReachTheInstalledPythonWheel",
     "Exact installed tensor row-ID bytes; distinct non-overlapping original Native source ranges or partitions survive both role restarts"),
    ("Iceberg retained Tensor Dataset on OSS", "OSS wire fixture (fixture-signed)",
     "IndependentOssTensorDatasetE2ETest", "icebergOssOriginalTensorSnapshotSurvivesAppendAndRetirement",
     "Installed SDK reads exact old Native Flight tensors; wrong manifest and retired reads are rejected"),
    ("Paimon APPEND retained Tensor Dataset on OSS", "OSS wire fixture (fixture-signed)",
     "IndependentOssTensorDatasetE2ETest", "paimonOssOriginalAppendTensorSnapshotSurvivesAppendAndRetirement",
     "Installed SDK reads exact old Native Flight tensors; wrong manifest and retired reads are rejected"),
    ("Managed Stage to original Lance derived Dataset", "Versioned MinIO with managed Object Lock",
     "IndependentManagedStageDatasetE2ETest", "actualManagedStagePublicationEnablesOriginalDatasetWindowAndFlight",
     "Original managed winner versions bind derived media; installed wheel verifies exact Native Flight and withdrawal"),
    ("Derived Stage rows and media after approval withdrawal", "Versioned MinIO with source Object Lock",
     "IndependentDerivedStageMediaE2ETest", "approvedDerivedMediaAndItsSqlRowsReopenThenDenyWithdrawnLineage",
     "Installed wheel and independent workers read approved Native Flight rows and media; withdrawal prevents both"),
    ("Paged original to inline derived read authority", "Versioned MinIO with source Object Lock",
     "IndependentDerivedStageMediaE2ETest", "pagedSingletonOriginalBindsCurrentDerivedReadAuthorityToNativeFlight",
     "Original paged Stage source, installed SDK and Native Flight retain the exact current read witness across Coordinator restart and withdraw"),
    ("Materialized Dataset on OSS", "OSS wire fixture", "IndependentOssMaterializedDatasetE2ETest",
     "isolatedRetainedSourceVectorExportsToExactOssAndReadsOriginalThroughFlight",
     "Flight reads the original output after replacement"),
    ("Exact Stage FILE publication and replay", "MinIO", "IndependentStageStoragePilotE2ETest",
     "originalPrivateNativeWorkerPublishesAndReplaysTheSameFileSnapshot",
     "Original Native Worker publishes a frozen FILE and the restarted Coordinator replays the same snapshot"),
    ("Exact retained Stage FILE append to accepted typed Lance extent", "Versioned MinIO (fixture-signed)",
     "IndependentStageStoragePilotE2ETest", "originalHeldStageFileAppendsOnlyToAcceptedTypedExtent",
     "Original held exact Stage FILE and independent typed producer/observer roles append to accepted P2; original bytes survive provider replacement, historical ranges, restart, and authority negatives"),
    ("Temporal V2 original two-worker completion and hot group", "MinIO", "RemoteShuffleSqlCoalescingE2ETest",
     "temporalV2RequiresEveryOriginalMatchProducerAndSupportsAHotGroupBeyondV1",
     "Original producers gate output; disjoint admitted Native partitions across incarnations reproduce exact rows; hot V1 limit"),
    ("Temporal V2 time halo splits one hot group", "MinIO", "RemoteShuffleSqlCoalescingE2ETest",
     "temporalV2TimeHaloSplitsOneHotGroupWithoutDuplicatingOrMissingReferences",
     "Distinct original Native partitions across incarnations; exact contiguous reference IDs, matches and boundary/NULL/tie oracle"),
    ("Temporal V2 incomplete publication failure", "MinIO", "RemoteShuffleSqlCoalescingE2ETest",
     "temporalV2CoordinatorLossCannotPublishAnUncommittedMatchCohort",
     "Incomplete publication never issues output; fresh exact rows and disjoint admitted Native Worker incarnation partitions"),
    ("Temporal V2 untouched compute recovery", "MinIO (fixture-signed)", "OriginalRemoteResultRecoveryE2ETest",
     "sameAuthenticatedRetryRecoversOnlyUntouchedTemporalV2BucketsUnderSuccessorFence",
     "Same authenticated ID, original sealed hash buckets, successor fence, exact aggregate and disjoint Native incarnation partitions"),
    ("Temporal V2 untouched time-halo compute recovery", "MinIO (fixture-signed)", "OriginalRemoteResultRecoveryE2ETest",
     "sameAuthenticatedRetryRecoversOnlyUntouchedTemporalV2HaloUnderSuccessorFence",
     "Same authenticated ID, original sealed halo buckets, successor fence, exact rows and disjoint Native incarnation partitions"),
    ("Remote SQL original result recovery", "MinIO (fixture-signed)", "OriginalRemoteResultRecoveryE2ETest",
     "sameAuthenticatedRetryRunsOnlyTheUntouchedNativeResultAfterCoordinatorExit",
     "Same authenticated receipt, one new Native output, original producer admissions unchanged, Flight EOF"),
    ("Remote SQL recovery after an issued adaptive join", "MinIO (fixture-signed)",
     "OriginalRemoteResultRecoveryE2ETest", "sameAuthenticatedRetryKeepsAlreadyIssuedAdaptiveJoinTasks",
     "Published coalesced Native join remains issued once; only the untouched result resumes and drains"),
    ("Remote SQL recovery of untouched adaptive compute", "MinIO (fixture-signed)",
     "OriginalRemoteResultRecoveryE2ETest", "sameAuthenticatedRetryStartsOnlyTheUntouchedAdaptiveComputeAndResult",
     "Two original Native producers remain unchanged; successor computes the untouched stage and returns Flight EOF"),
    ("Lance partial-coverage scalar read", "versioned S3 wire fixture", "IndependentLanceOrdinaryPublicationE2ETest",
     "actualIndependentNativeWorkersReadPartialScalarCoverageWithoutMissingOriginalRows",
     "Bounded BTree and residual reads share the independently observed immutable snapshot"),
    ("Lance BTree publication and SQL", "MinIO (fixture-signed)", "IndependentLancePartitionDatasetE2ETest",
     "formatBtreePublishesOnlyAfterIndependentWorkerObservation",
     "Independent Workers publish the original format index and ordinary SQL selects it before COMPACT"),
    ("Lance original BTree publication on OSS", "OSS wire fixture (fixture-signed)",
     "IndependentLanceOrdinaryPublicationE2ETest", "ordinaryOssScalarIndexUsesIndependentPackagedWorkers",
     "Independent Workers publish one BTree and a signed reader serves SQL against original OSS versions"),
    ("Lance BTree COMPACT remap and SQL", "MinIO (fixture-signed)", "IndependentLancePartitionDatasetE2ETest",
     "formatBtreeSurvivesIndependentNativeCompactionAndServesSql",
     "Independent Workers remap a moved row; SQL uses the successor index and the retained prior index still reopens"),
    ("Lance managed Blob direct typed CREATE and successor on S3", "Versioned MinIO (fixture-signed)",
     "IndependentLancePartitionDatasetE2ETest", "ordinaryBlobExtentCreatesFirstTypedVersionAndReopensItsSuccessor",
     "Actual allocated version-zero scope admits two signed Workers before first publication; exact provider receipts, independent observations, P2 version one with no parent, and original historical ranges after version two and Coordinator replacement"),
    ("Lance managed Blob same-parent retained media append and external reference on S3",
     "Versioned MinIO (fixture-signed)", "IndependentLancePartitionDatasetE2ETest",
     "managedBlobSqlPreservesNullAndEmptyAcrossAppend",
     "Direct typed genesis, exact managed and inline retained copy, unchanged inherited external member and subsequent append; original provider replacement, independent SDK bytes and raw authorization"),
    ("Lance legacy managed Blob expiry across packaged runtime upgrade", "Versioned MinIO",
     "IndependentLancePartitionDatasetE2ETest", "expireRetainedBlobThroughJdbcKeepsTheInheritedExternalWindow",
     "True prior packaged P1 source owner and independently replaced current runtime; exact original retired versions only, inherited window remains readable"),
    ("Lance managed Blob extent migration on S3", "Versioned MinIO (fixture-signed)",
     "IndependentLancePartitionDatasetE2ETest", "ordinaryBlobExtentMigrationPreservesExactVersionAndHistoricalRows",
     "Original public SQL converts the legacy parent to an exact extent pack, verifies provider versions and independent observer, and reopens historical rows and ranges after Coordinator replacement"),
    ("Lance managed Blob extent successive append beyond dense capacity on S3", "Versioned MinIO (fixture-signed)",
     "IndependentLancePartitionDatasetE2ETest", "ordinaryBlobExtentSuccessorCrossesLegacyCapacityWithAlignedAndPartialTail",
     "Original public SQL crosses the 4096 legacy boundary, verifies four accepted versions, exact delta receipts and independent observations, and reopens prior ranges through aligned and partial-tail COW after Coordinator replacement"),
    ("Retained typed Lance Blob Dataset REST and Native Flight on S3", "Versioned MinIO (fixture-signed)",
     "IndependentLancePartitionDatasetE2ETest", "ordinaryRetainedExtentBlobDatasetRestAndFlightUseOriginalHistoricalOwner",
     "Original public P2 Dataset publication keeps the exact prior source after APPEND; REST, Native Flight terminal proof and original read root agree and the future row fails closed"),
    ("Lance managed Blob on S3", "MinIO", DATASET_BLOB_SUITE, DATASET_BLOB_CASE,
     "Native producer, SDK publication and retained media read"),
    (DATASET_BLOB_REST_FEATURE, "MinIO", DATASET_BLOB_SUITE, DATASET_BLOB_CASE,
     "Authenticated REST reads exact bytes of the original Dataset snapshot after a newer publication"),
    (DATASET_BLOB_FLIGHT_FEATURE, "MinIO (fixture-signed)", DATASET_BLOB_SUITE, DATASET_BLOB_CASE,
     "Native Flight reads the frozen media bytes and EOF and drains the cancelled read lease"),
    ("Lance retained Tensor Dataset on OSS (bounded)", "OSS wire fixture (fixture-signed)",
     "IndependentOssLanceTensorDatasetE2ETest",
     "originalOssTensorFlightRequiresIndependentRoleAndSurvivesAppendAndRetirement",
     "Multi-partition original Native tensor Flight, exact SDK values, retirement and independent release required"),
    ("Lance retained Tensor Dataset empty snapshot on OSS", "OSS wire fixture (fixture-signed)",
     "IndependentOssLanceTensorDatasetE2ETest", "originalEmptyOssTensorFlightHasSchemaAndNoProviderDataRead",
     "A sealed zero partition snapshot produces typed empty Flight, no provider data read and exact retirement"),
    ("Lance managed Blob extent migration and successor on OSS", "OSS HTTPS wire fixture (fixture-signed)",
     "IndependentOssManagedBlobPublicationE2ETest", "privateOriginalOssExtentMigrationAndSuccessorUseExactProviderVersions",
     "Original admitted private OSS owner resumes exact accepted head across Coordinator and Worker replacement; independently observed protocol2 migration and successor prove exact provider versions, zero normalized member mirror and historical/current ordinary Blob SQL ranges"),
    ("Lance managed Blob on OSS", "OSS wire fixture", "IndependentOssManagedBlobPublicationE2ETest",
     "privateOriginalOssHeldMediaUsesOriginalReadOwnerAndPublishesThirdGeneration",
     "Held media preserves the original read owner through three private generations"),
    (OSS_BLOB_REST_FEATURE, "OSS wire fixture (fixture-signed)", OSS_BLOB_SUITE, OSS_BLOB_CASE,
     "Public REST reads the exact retained OSS source and byte range"),
    (OSS_BLOB_FLIGHT_FEATURE, "OSS wire fixture (fixture-signed)", OSS_BLOB_SUITE, OSS_BLOB_CASE,
     "Public Native Flight verifies retained bytes, exact source and original lease terminal"),
    ("Managed Iceberg retained R-tree SQL on S3", "Versioned MinIO (fixture-signed)",
     "IndependentIcebergWriteE2ETest", "spatialIndexReopensExactS3LeavesWithoutLosingMixedBoundaryRows",
     "Old index object heads replaced; mixed leaf boundary row retained and disjoint aggregate leaf skipped"),
    ("Managed Iceberg retained R-tree SQL on OSS", "OSS wire fixture (fixture-signed)",
     "IndependentManagedIcebergOssE2ETest", "signedRTreePublicationReadsExactOssLeavesWithoutLosingMixedBoundaryRows",
     "Original index and data version GETs; mixed boundary row and original native prune after head replacement"),
    ("Managed Iceberg scalar SQL on OSS", "OSS wire fixture (fixture-signed)",
     "IndependentManagedIcebergOssE2ETest", "signedHashPublicationRetainsExactOssFiles",
     "Managed HASH prunes files during an original-version SQL read"),
    ("Managed Paimon scalar SQL on OSS", "OSS wire fixture (fixture-signed)",
     "IndependentManagedPaimonOssE2ETest", "managedOssBtreeUsesExactAppendFilesAndReleasesItsOriginalPin",
     "Managed BTREE prunes original APPEND files during SQL execution"),
    ("Registered Iceberg on OSS", "OSS wire fixture (fixture-signed)",
     "IndependentExternalIcebergRegistrationE2ETest", "authenticatedRegisterFreezesExactOssMixedDeleteSnapshot",
     "Registered original mixed-delete snapshot is read after same-key replacement and rejected after unregister"),
    ("Registered Paimon on OSS", "OSS wire fixture (fixture-signed)",
     "IndependentExternalPaimonRegistrationE2ETest", "originalMetadataReplaysAndUnregisterLeavesEveryPaimonVersionReadable",
     "Registered original metadata and data versions are read after replacement; unregister preserves originals"),
    ("Published DiskANN independent Recall on S3", "MinIO", "NativeAnnRecallE2ETest",
     "publishedAnnMustExecuteAndMeetIndependentRecall", "Real JDBC/Native task and immutable index generation; independent exact FLOAT32 oracle"),
    ("Published DiskANN filtered eligibility on S3", "MinIO", "NativeAnnRecallE2ETest",
     "filteredAnnMustUseActualEligibilityAndPhysicalRows", "Native eligibility and exact snapshot, independent oracle"),
    ("Published DiskANN duplicate physical rows on S3", "MinIO", "NativeAnnRecallE2ETest",
     "filteredAnnMustPreserveDuplicatePhysicalRows", "Distinct physical rows survive equal visible values"),
    ("Published HNSW and IVF-PQ independent Recall on S3", "MinIO", "NativeVectorLifecycleE2ETest",
     "hnswAndIvfPqServeTheSameSnapshotAndDropRestoresExactSearch", "Both actual index generations share the same snapshot and exact oracle; DROP restores exact scan"),
    ("Published HNSW and IVF-PQ append on S3", "MinIO", "NativeVectorLifecycleE2ETest",
     "appendedVectorsJoinPublishedBaseAndNewSegmentsBeforeGlobalRerank", "New generation retains base segments and reranks new rows"),
    ("SQL COMPACT", None, None, None, "Normal role deployment rewrites data and preserves held readers"),
    ("Connector hot stop and start", None, None, None, "Drain and reinstall a connector in a running role"),
)
ROLE_EVENT = re.compile(r"^\d{2}:\d{2}:\d{2}\.\d+ \[[^\r\n]+?\] INFO\s+"
                        r"(?:org\.pangrova\.testing\.integration\.e2e\.speculation|o\.p\.t\.i\.e\.s)"
                        r"\.IndependentLocalProcesses -- event=local_process_spawn role=([\w-]+) pid=([1-9]\d*) manifest=[^\r\n]+? "
                        r"manifestSha256=([0-9a-f]{64}) nativeSha256=([0-9a-f]{64})(?:\s|$)", re.MULTILINE)
ROLES = {"coordinator", "local-worker-1", "local-worker-2", "cli"}
HISTORICAL_BLOB_SOURCE = "c45fc83a43efd22dd7f4dcdeb48ade33f9196d55"
HISTORICAL_BLOB_CASES = {
    (PACKAGE + "IndependentLancePartitionDatasetE2ETest", "ordinaryBlobExtentMigrationPreservesExactVersionAndHistoricalRows"),
    (PACKAGE + "IndependentLancePartitionDatasetE2ETest", "expireRetainedBlobThroughJdbcKeepsTheInheritedExternalWindow"),
    (PACKAGE + "IndependentOssManagedBlobPublicationE2ETest", "privateOriginalOssExtentMigrationAndSuccessorUseExactProviderVersions"),
    (PACKAGE + OSS_BLOB_SUITE, OSS_BLOB_CASE),
}
HISTORICAL_ROLE_EVENT = re.compile(r"^\d{2}:\d{2}:\d{2}\.\d+ \[[^\r\n]+?\] INFO\s+"
    r"(?:org\.pangrova\.testing\.integration\.e2e\.speculation|o\.p\.t\.i\.e\.s)"
    r"\.IndependentLocalProcesses -- event=historical_process_spawn sourceCommit=([0-9a-f]{40}) "
    r"role=([\w-]+) pid=([1-9]\d*) manifest=[^\r\n]+? manifestSha256=([0-9a-f]{64}) "
    r"nativeSha256=([0-9a-f]{64})(?:\s|$)", re.MULTILINE)
HISTORICAL_UPGRADE_EVENT = re.compile(r"^\d{2}:\d{2}:\d{2}\.\d+ \[[^\r\n]+?\] INFO\s+"
    r"(?:org\.pangrova\.testing\.integration\.e2e\.speculation|o\.p\.t\.i\.e\.s)"
    r"\.IndependentLocalProcesses -- event=historical_blob_runtime_upgraded sourceCommit=([0-9a-f]{40}) "
    r"priorManifestSha256=([0-9a-f]{64}) priorNativeSha256=([0-9a-f]{64}) "
    r"currentManifestSha256=([0-9a-f]{64}) currentNativeSha256=([0-9a-f]{64})(?:\s|$)", re.MULTILINE)


def historical_blob_evidence(output, manifest, native, current_pids):
    upgrades = HISTORICAL_UPGRADE_EVENT.findall(output)
    if len(upgrades) != 1:
        return None
    source, prior_manifest, prior_native, current_manifest, current_native = upgrades[0]
    if (source != HISTORICAL_BLOB_SOURCE or prior_manifest == manifest
            or (current_manifest, current_native) != (manifest, native)):
        return None
    roles = {}
    for observed_source, role, pid, observed_manifest, observed_native in HISTORICAL_ROLE_EVENT.findall(output):
        if (observed_source, observed_manifest, observed_native) != (source, prior_manifest, prior_native):
            return None
        roles.setdefault(role, set()).add(int(pid))
    if not ROLES.issubset(roles):
        return None
    pids = {pid for role in ROLES for pid in roles[role]}
    if pids & current_pids or len(pids) != sum(len(roles[role]) for role in ROLES):
        return None
    return {"sourceCommit": source, "manifestSha256": prior_manifest, "nativeSha256": prior_native,
            "processes": {role: sorted(values) for role, values in sorted(roles.items())}}


DATASET_BLOB_REST_EVENT = re.compile(
    r"^\d{2}:\d{2}:\d{2}\.\d+ \[[^\r\n]+?\] INFO\s+"
    r"(?:org\.pangrova\.testing\.integration\.e2e\.speculation|o\.p\.t\.i\.e\.s)"
    r"\.IndependentManagedBlobPublicationE2ETest -- event=retained_dataset_blob_rest_observed "
    r"sourceVersion=1 offset=11 bytes=32 datasetManifestSha256=([0-9a-f]{64}) "
    r"sourceManifestSha256=([0-9a-f]{64}) windowSha256=([0-9a-f]{64})(?:\s|$)", re.MULTILINE)

DATASET_BLOB_FLIGHT_EVENT = re.compile(
    r"^\d{2}:\d{2}:\d{2}\.\d+ \[[^\r\n]+?\] INFO\s+"
    r"(?:org\.pangrova\.testing\.integration\.e2e\.speculation|o\.p\.t\.i\.e\.s)"
    r"\.IndependentManagedBlobPublicationE2ETest -- event=retained_dataset_blob_native_flight_observed "
    r"sourceVersion=1 datasetManifestSha256=([0-9a-f]{64}) sourceManifestSha256=([0-9a-f]{64}) bytes=32(?:\s|$)",
    re.MULTILINE)
DATASET_BLOB_ASSERTIONS = {
    DATASET_BLOB_REST_FEATURE: ("datasetBlobRest", DATASET_BLOB_REST_EVENT,
                               ("datasetManifestSha256", "sourceManifestSha256", "windowSha256")),
    DATASET_BLOB_FLIGHT_FEATURE: ("datasetBlobFlight", DATASET_BLOB_FLIGHT_EVENT,
                                 ("datasetManifestSha256", "sourceManifestSha256")),
}

for name, field, pattern in (
    (OSS_BLOB_REST_FEATURE, "datasetOssBlobRest", DATASET_BLOB_REST_EVENT),
    (OSS_BLOB_FLIGHT_FEATURE, "datasetOssBlobFlight", DATASET_BLOB_FLIGHT_EVENT),
):
    oss_pattern = (pattern.pattern.replace(DATASET_BLOB_SUITE, OSS_BLOB_SUITE)
                   .replace("retained_dataset_blob_", "retained_dataset_oss_blob_")
                   .replace("sourceVersion=1", "sourceVersion=2"))
    DATASET_BLOB_ASSERTIONS[name] = (
        field, re.compile(oss_pattern, re.MULTILINE),
        ("datasetManifestSha256", "sourceManifestSha256", "windowSha256") if name == OSS_BLOB_REST_FEATURE
        else ("datasetManifestSha256", "sourceManifestSha256"),
    )
BLOB_CASE_FEATURES = {
    (PACKAGE + DATASET_BLOB_SUITE, DATASET_BLOB_CASE): (DATASET_BLOB_REST_FEATURE, DATASET_BLOB_FLIGHT_FEATURE),
    (PACKAGE + OSS_BLOB_SUITE, OSS_BLOB_CASE): (OSS_BLOB_REST_FEATURE, OSS_BLOB_FLIGHT_FEATURE),
}


# These stronger claims require completion of the installed client branch in
# the signed owner image. Generic successful methods and topology alone are
# insufficient: the reactor intentionally runs without the installed wheel.
OWNER_BRANCH_ASSERTIONS = {
    THREE_FORMAT_DERIVED_FEATURE: (
        "threeFormatDerivedInstalled", "IndependentMultiSourceMediaAssertion",
        "event=ordinary_paged_derived_installed_verified sourceCount=3 targetCount=1 pageCount=2"),
    GROUPED_MATERIALIZED_FEATURE: (
        "groupedMaterializedInstalled", "IndependentMixedPhysicalDatasetE2ETest",
        "event=three_format_grouped_materialized_installed_verified"),
}
OWNER_BRANCH_CASE_FEATURES = {
    (PACKAGE + suite, method): feature for feature, _, suite, method, _ in FEATURES
    if feature in OWNER_BRANCH_ASSERTIONS
}



def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def load_suite(path):
    name = path.name[5:-4]
    report = path.read_bytes()
    root = ET.fromstring(report)
    if root.tag != "testsuite" or root.get("name") != name:
        raise ValueError(f"Unexpected test suite in {path.name}")
    cases = root.findall("testcase")
    counts = {"tests": len(cases), "failures": sum(c.find("failure") is not None for c in cases),
              "errors": sum(c.find("error") is not None for c in cases),
              "skipped": sum(c.find("skipped") is not None for c in cases)}
    if any(root.get(key) != str(value) for key, value in counts.items()):
        raise ValueError(f"Inconsistent test counts in {path.name}")
    return name, path.name, hashlib.sha256(report).hexdigest(), root


def case_observation(case, filename, checksum, manifest_hash, native_hash, origin):
    raw_name = case.attrib["name"]
    method = re.match(r"[A-Za-z_$][A-Za-z0-9_$]*", raw_name)
    evidence = {"testReport": filename, "testReportSha256": checksum,
                "method": method[0] if method else None, "seconds": float(case.attrib["time"])}
    if not math.isfinite(evidence["seconds"]) or evidence["seconds"] < 0:
        raise ValueError(f"Invalid duration in {filename}")
    if sum(case.find(tag) is not None for tag in ("error", "failure", "skipped")) > 1:
        raise ValueError(f"Conflicting outcomes in {filename}")
    if case.find("skipped") is not None:
        return {**evidence, "status": "skipped"}
    roles = {}
    for role, pid, manifest, native in ROLE_EVENT.findall(case.findtext("system-out", "")):
        if manifest != manifest_hash or native != native_hash:
            return {**evidence, "status": "different-runtime"}
        roles.setdefault(role, set()).add(int(pid))
    evidence["processes"] = {role: sorted(pids) for role, pids in sorted(roles.items())}
    # Independent ANN and the exact signed singleton typed scenario use one Worker.
    # The latter retains its original remote generated storage grant and Worker incarnation.
    # All other features continue to require the original four-role topology.
    expected_roles = ANN_ROLES if (case.get("classname"), evidence["method"]) in (
        ANN_CASES | TYPED_SINGLETON_CASES) else ROLES
    failed = case.find("failure") is not None or case.find("error") is not None
    if failed:
        return {**evidence, "status": "failed" if expected_roles.issubset(roles) else "failed-before-topology"}
    distinct = {pid for role in expected_roles for pid in roles.get(role, ())}
    if not expected_roles.issubset(roles) or len(distinct) != sum(len(roles[r]) for r in expected_roles):
        return {**evidence, "status": "unverified-topology"}
    if (case.get("classname"), evidence["method"]) in HISTORICAL_BLOB_CASES:
        prior = historical_blob_evidence(case.findtext("system-out", ""), manifest_hash, native_hash, distinct)
        if prior is None:
            return {**evidence, "status": "unverified-assertion"}
        evidence["historicalRuntime"] = prior
    return {**evidence, "status": {"local": "observed-local", "linked": "observed-linked",
                                   "image": "passed-image"}[origin]}


def matrix(args):
    if args.origin == "image" and args.image_phase not in ("reactor", "owner"):
        raise ValueError("Image evidence requires its exact CI phase")
    if args.origin != "image" and args.image_phase is not None:
        raise ValueError("Only image evidence has a CI phase")
    manifest, native = digest(args.manifest), digest(args.native_library)
    result = {"schemaVersion": 1, "cohort": args.origin, "runtimeManifestSha256": manifest,
              "nativeLibrarySha256": native}
    attempt = None
    if args.origin != "local":
        run, retry = os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"]
        source = os.environ["GITHUB_SHA"]
        if not all(re.fullmatch(r"[1-9]\d*", n) for n in (run, retry)) or not re.fullmatch(r"[a-f0-9]{40}", source):
            raise ValueError("Invalid CI run identity")
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        if head != source:
            raise ValueError("CI source differs from checkout")
        entries = [line.split("=", 1) for line in args.provenance.read_text().splitlines() if line.strip()]
        values = dict(entries)
        if len(values) != len(entries) or any(not re.fullmatch(r"[0-9a-f]{64}", values[key])
                                               for key in ("manifest.sha256", "native.sha256")):
            raise ValueError("Invalid or duplicate image provenance")
        if (values["source.commit"] != source or values.get("classifier") != "linux-x86_64"
                or not re.fullmatch(r"[a-f0-9]{64}", values.get("bundle.sha256", ""))
                or not re.fullmatch(r"sha256:[a-f0-9]{64}", values["image.id"])
                or values["image.id"] != os.environ["PANGROVA_E2E_IMAGE_ID"]):
            raise ValueError("Image provenance differs from CI source")
        same = (values["manifest.sha256"] == manifest, values["native.sha256"] == native)
        if same != ((True, True) if args.origin == "image" else (False, False)):
            raise ValueError("Image and linked qualification cohorts require their own artifact identities")
        if args.origin == "linked":
            if args.linked_artifact.joinpath("source.commit").read_text().strip() != source:
                raise ValueError("Linked artifact source differs from CI source")
            if digest(args.linked_artifact / "libpangrova_native.so") != native:
                raise ValueError("Tested library differs from linked artifact")
        attempt = f"{run}-{retry}-{args.origin}"
        if args.origin == "image":
            # Both phase steps can leave reports in the same Maven target directory.
            attempt += f"-{args.image_phase}"
            result["imagePhase"] = args.image_phase
        result.update(sourceRevision=source, runId=run, runAttempt=retry,
                      imageProvenanceSha256=digest(args.provenance),
                      reportsUrl=f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{run}/attempts/{retry}",
                      **{"imageId" if args.origin == "image" else "parentImageId": values["image.id"]})
    # These versions are read from the observed inventory. Native SDK identity is bound by the library digest.
    jars = set()
    for line in args.manifest.read_text().splitlines():
        entry = re.fullmatch(r"[0-9a-f]{64}  ([^\r\n]+)", line)
        if not entry:
            raise ValueError("Malformed runtime manifest")
        jars.add(Path(entry[1]).name)
    if not jars:
        raise ValueError("Empty runtime manifest")
    result["sdkJars"] = sorted(jar for jar in jars if re.fullmatch(
        r"(iceberg-core|paimon-(core|bundle)|aliyun-sdk-oss|oss-java-sdk-v2|s3)-[0-9].*\.jar", jar))
    selected = {(suite_class(suite, method), method): {"status": "not-run"}
                for _, _, suite, method, _ in FEATURES if suite}
    inventory = []
    for path in sorted(args.reports.glob("TEST-*.xml")):
        name, filename, checksum, root = load_suite(path)
        tokens = [p.get("value") for p in root.findall("properties/property")
                  if p.get("name") == "pangrova.acceptance.run"]
        if attempt and tokens != [attempt]:
            for key in selected:
                if key[0] == name:
                    selected[key] = {"status": "unverified-run"}
            continue
        for ordinal, case in enumerate(root.findall("testcase"), 1):
            observation = case_observation(case, filename, checksum, manifest, native, args.origin)
            outcome = next((tag for tag in ("failure", "error", "skipped") if case.find(tag) is not None), "passed")
            inventory.append({"suite": name, "case": ordinal, "testOutcome": outcome, **observation})
            key = (case.get("classname"), observation["method"])
            if key in selected and name == key[0] and case.get("name") in (key[1], key[1] + "(Path)"):
                if selected[key]["status"] != "not-run":
                    raise ValueError(f"Ambiguous method in {filename}")
                if key in BLOB_CASE_FEATURES and observation["status"] in OBSERVED:
                    output = case.findtext("system-out", "")
                    for feature in BLOB_CASE_FEATURES[key]:
                        field, pattern, fields = DATASET_BLOB_ASSERTIONS[feature]
                        matches = pattern.findall(output)
                        if len(matches) == 1:
                            observation[field] = dict(zip(fields, matches[0], strict=True))
                if (key in OWNER_BRANCH_CASE_FEATURES and observation["status"] == "passed-image"
                        and args.image_phase == "owner"):
                    feature = OWNER_BRANCH_CASE_FEATURES[key]
                    field, logger, marker = OWNER_BRANCH_ASSERTIONS[feature]
                    event = marker.split(" ", 1)[0]
                    candidates = [line for line in case.findtext("system-out", "").splitlines() if event in line]
                    prefix = (r"\d{2}:\d{2}:\d{2}\.\d+ \[[^\r\n]+?\] INFO\s+"
                              r"(?:org\.pangrova\.testing\.integration\.e2e\.speculation|o\.p\.t\.i\.e\.s)\."
                              + re.escape(logger) + r" -- ")
                    if len(candidates) == 1 and re.fullmatch(prefix + re.escape(marker), candidates[0]):
                        observation[field] = True
                selected[key] = observation
    result["methods"] = inventory
    rows = []
    for feature, storage, suite, method, assertion in FEATURES:
        observation = selected[(suite_class(suite, method), method)] if suite else {"status": "no-mapped-client-test"}
        observation = observation.copy()
        for blob_feature, (field, _, _) in DATASET_BLOB_ASSERTIONS.items():
            if feature != blob_feature:
                observation.pop(field, None)
            elif field not in observation and observation["status"] in OBSERVED:
                observation["status"] = "unverified-assertion"
        for owner_feature, (field, _, _) in OWNER_BRANCH_ASSERTIONS.items():
            if feature != owner_feature:
                observation.pop(field, None)
            elif field not in observation and observation["status"] in OBSERVED:
                observation["status"] = "unverified-assertion"
        rows.append({"feature": feature, "storage": storage, "assertion": assertion, **observation})
    result["features"] = rows
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reports", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--native-library", required=True, type=Path)
    parser.add_argument("--origin", required=True, choices=("local", "image", "linked"))
    parser.add_argument("--image-phase", choices=("reactor", "owner"))
    parser.add_argument("--provenance", type=Path)
    parser.add_argument("--linked-artifact", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if (args.origin == "local") != (args.provenance is None):
        parser.error("Image and linked CI captures require canonical image provenance")
    if (args.origin == "linked") != (args.linked_artifact is not None):
        parser.error("Linked CI captures require their independently built Native artifact")
    report = matrix(args)
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(report, output, indent=2, sort_keys=True, allow_nan=False)
        output.write("\n")


if __name__ == "__main__":
    main()
