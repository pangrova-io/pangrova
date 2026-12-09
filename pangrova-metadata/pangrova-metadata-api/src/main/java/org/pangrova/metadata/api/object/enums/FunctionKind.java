package org.pangrova.metadata.api.object.enums;

/** Kind of catalog function. */
public enum FunctionKind {
    /** A scalar function maps scalar arguments to a scalar result. {@code f(scalar...) → scalar} */
    SCALAR,
    /** {@code f(scalar...) → scalar} folded over a multiset (SUM, AVG, ...). */
    AGGREGATE,
    /** {@code f(...) → relation} (returns a row stream). */
    TABLE
}
