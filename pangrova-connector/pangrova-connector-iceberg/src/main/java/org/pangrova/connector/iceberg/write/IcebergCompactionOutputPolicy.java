package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.util.PropertyUtil;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;

import java.security.MessageDigest;
import java.util.Map;

/** Official format-owned output configuration, shared by local and independently issued compaction. */
final class IcebergCompactionOutputPolicy {
    private IcebergCompactionOutputPolicy() {}

    static FileFormat configuredFormat(Table table) {
        var format = FileFormat.fromString(table.properties().getOrDefault(TableProperties.DEFAULT_FILE_FORMAT,
                TableProperties.DEFAULT_FILE_FORMAT_DEFAULT));
        if (format != FileFormat.PARQUET && format != FileFormat.ORC) {
            throw new UnsupportedOperationException("Unqualified Iceberg compaction output format " + format);
        }
        return format;
    }

    /** The SDK stripe setting is a soft layout/memory hint, not a proof of peak Java heap. */
    static long boundedOrcStripe(Table table, long targetBytes) {
        long stripe = PropertyUtil.propertyAsLong(table.properties(), TableProperties.ORC_STRIPE_SIZE_BYTES,
                TableProperties.ORC_STRIPE_SIZE_BYTES_DEFAULT);
        if (stripe <= 0 || targetBytes <= 0) {
            throw new IllegalArgumentException("Iceberg compaction ORC stripe and target must be positive");
        }
        return Math.min(stripe, targetBytes);
    }

    /** A newly qualified non-Parquet policy explicitly owns its original writer settings. */
    static void appendDistributedFormat(MessageDigest digest, Table table, FileFormat format, long targetBytes) {
        Sha256Digests.updateUtf8Frame(digest, format.name());
        if (format == FileFormat.ORC) {
            Sha256Digests.updateUtf8Frame(digest, Long.toString(boundedOrcStripe(table, targetBytes)));
        }
        table.properties().entrySet().stream()
                .filter(entry -> entry.getKey().startsWith("write."))
                .sorted(Map.Entry.comparingByKey(Utf8Order::compareUnsigned))
                .forEach(entry -> {
                    Sha256Digests.updateUtf8Frame(digest, entry.getKey());
                    Sha256Digests.updateUtf8Frame(digest, entry.getValue());
                });
    }
}
