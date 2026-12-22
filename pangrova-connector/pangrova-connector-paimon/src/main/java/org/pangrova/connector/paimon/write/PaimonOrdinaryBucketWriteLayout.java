package org.pangrova.connector.paimon.write;

import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;

/** Ordinary distributed SDK writes preserve the official layout; other layouts need their independent owners. */
@Internal
public final class PaimonOrdinaryBucketWriteLayout {
    private PaimonOrdinaryBucketWriteLayout() {}

    /** The only layouts whose official writer needs no independent bucket assignment owner. */
    public static boolean supports(BucketMode mode) {
        return mode == BucketMode.BUCKET_UNAWARE || mode == BucketMode.HASH_FIXED;
    }

    /** Check the actual SDK table before opening any task-local write or spool resources. */
    public static void require(Table table) {
        if (!(table instanceof FileStoreTable fileStore)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Ordinary Paimon distributed write requires a file store table");
        }
        if (!supports(fileStore.bucketMode())) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Paimon " + fileStore.bucketMode()
                            + " requires its independent qualified bucket writer and Native layout");
        }
    }
}
