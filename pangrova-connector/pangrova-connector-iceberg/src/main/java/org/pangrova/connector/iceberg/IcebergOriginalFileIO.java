package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestExecution;

/** FileIO implementations that open only the originally acknowledged version of each member. */
sealed interface IcebergOriginalFileIO extends IcebergManifestExecution.InlinePlanning
        permits IcebergRetainedFileIO, IcebergReservedFileIO, IcebergExternalClosureFileIO, IcebergArchiveClosureFileIO,IcebergReopenFileIO {}
