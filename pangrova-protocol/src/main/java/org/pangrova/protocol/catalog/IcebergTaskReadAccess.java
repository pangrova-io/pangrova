package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

/** A borrowed host port for the exact active registered V156 task and its immutable original metadata. */
@Internal
@FunctionalInterface
public interface IcebergTaskReadAccess {
    IcebergOriginalWriteParent originalParent(OriginalSdkWriteAdmission.Iceberg original);
}
