package org.pangrova.coordinator.maintenance;

import java.util.Map;
import java.util.Objects;

/**
 * A directory operation that must be published across multiple authorities.
 *
 * <p>Implementations describe the operation's target path and parameters, and
 * declare whether the operation is idempotent (safe to replay during recovery).</p>
 *
 * @param operationType logical type of the directory operation
 * @param targetPath    absolute directory path affected
 * @param parameters    operation-specific parameters (immutable)
 * @param idempotent    true if the operation is safe to replay on recovery
 */
public record DirectoryOperation(String operationType, String targetPath,
        Map<String, String> parameters, boolean idempotent) {

    public DirectoryOperation {
        Objects.requireNonNull(operationType, "operationType");
        Objects.requireNonNull(targetPath, "targetPath");
        if (operationType.isBlank()) {
            throw new IllegalArgumentException("operationType must not be blank");
        }
        if (targetPath.isBlank()) {
            throw new IllegalArgumentException("targetPath must not be blank");
        }
        parameters = parameters == null ? Map.of() : Map.copyOf(parameters);
    }

    /** Creates an idempotent operation. */
    public static DirectoryOperation idempotent(String type, String path) {
        return new DirectoryOperation(type, path, Map.of(), true);
    }

    /** Creates an idempotent operation with parameters. */
    public static DirectoryOperation idempotent(String type, String path, Map<String, String> params) {
        return new DirectoryOperation(type, path, params, true);
    }

    /** Creates a non-idempotent operation. */
    public static DirectoryOperation nonIdempotent(String type, String path) {
        return new DirectoryOperation(type, path, Map.of(), false);
    }
}
