package org.pangrova.connector.iceberg;

import org.apache.iceberg.io.FileIO;

/** FileIO implementations that open only the originally acknowledged version of each member. */
sealed interface IcebergOriginalFileIO extends FileIO
        permits IcebergRetainedFileIO, IcebergReservedFileIO, IcebergExternalClosureFileIO {}
