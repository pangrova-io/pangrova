package org.pangrova.protocol.catalog.enums;

/** Qualified logical mutation of the original journal intent, not a provider write permission. */
public enum IcebergPublicationOperation {
    APPEND, WHOLE_TABLE_OVERWRITE;

    /** Resolve only a qualified logical operation from the original, fenced write intent. */
    public static IcebergPublicationOperation require(String writeMode, long baseSnapshot) {
        return switch (writeMode) {
            case "INSERT" -> APPEND;
            case "OVERWRITE" -> {
                if (baseSnapshot <= 0) {
                    throw new IllegalArgumentException("Exact Iceberg overwrite needs an accepted parent snapshot");
                }
                yield WHOLE_TABLE_OVERWRITE;
            }
            default -> throw new IllegalArgumentException("Unqualified exact Iceberg publication operation");
        };
    }
}
