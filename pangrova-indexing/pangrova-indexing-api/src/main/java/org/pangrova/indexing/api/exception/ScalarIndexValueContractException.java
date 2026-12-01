package org.pangrova.indexing.api.exception;

/** An exact indexed-column declaration uses an unqualified scalar value/strategy contract. */
public final class ScalarIndexValueContractException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    public ScalarIndexValueContractException(String message) {
        super(message);
    }
}
