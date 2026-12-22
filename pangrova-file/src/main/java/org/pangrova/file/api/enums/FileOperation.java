package org.pangrova.file.api.enums;

import java.util.Locale;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

/** Operation bound by a file grant; wire names use lower-case ASCII. */
@org.pangrova.common.api.annotation.Experimental
public enum FileOperation {
    HEAD, RETENTION_PROOF, RETENTION_WINDOW, LIST, READ, WRITE, DELETE;

    public String wireName() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** Parses a case-insensitive wire name, rejecting unknown operations. */
    public static FileOperation parse(String wireName) {
        return switch (wireName == null ? "" : wireName.trim().toLowerCase(Locale.ROOT)) {
            case "head" -> HEAD;
            case "retention_proof" -> RETENTION_PROOF;
            case "retention_window" -> RETENTION_WINDOW;
            case "list" -> LIST;
            case "read" -> READ;
            case "write" -> WRITE;
            case "delete" -> DELETE;
            default -> throw new PangrovaException(PangrovaErrorCode.VALIDATION_INVALID_ARGUMENT,
                    "File operation must be one of head, list, read, write, delete");
        };
    }
}
