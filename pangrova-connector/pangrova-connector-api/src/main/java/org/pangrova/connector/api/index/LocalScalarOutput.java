package org.pangrova.connector.api.index;

import java.util.Optional;

/** Opt-in original file service that can prove a canonical local root and create artifacts without replacement. */
public interface LocalScalarOutput {
    /** An unqualified default filesystem, object-store or nonlocal root must return empty. */
    Optional<FileSystemAccessor> createOnlyLocal(String originalRoot);
}
