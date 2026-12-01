package org.pangrova.connector.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** Function kind discriminator. */
@Experimental
public enum ConnectorFunctionKind {
    /** Scalar arguments to a scalar result: {@code f(scalar...) -> scalar}. */
    SCALAR,
    /** f(scalar...) -> scalar folded over a multiset (SUM, AVG, ...). */
    AGGREGATE,
    /** f(...) -> relation (returns a row stream). */
    TABLE
}
