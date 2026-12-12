package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

/** A borrowed host port for the exact active registered V156 task and its immutable original metadata. */
@Internal
@FunctionalInterface
public interface IcebergTaskReadAccess {
    IcebergOriginalWriteParent originalParent(OriginalSdkWriteAdmission.Iceberg original);

    /** The separately qualified original CDC task opens its bounded accepted parent. */
    default IcebergCdcReadParent cdcParent(OriginalSdkWriteAdmission.IcebergCdc original) {
        throw new UnsupportedOperationException("Original Iceberg CDC parent role is not installed");
    }

    /** Only server-owned ordinal members of that exact original roster; no caller-selected URI. */
    default IcebergCdcReadParent.Page cdcMembers(OriginalSdkWriteAdmission.IcebergCdc original,
            String parentDigest, int start, int limit) {
        throw new UnsupportedOperationException("Original Iceberg CDC membership role is not installed");
    }

}
