package org.pangrova.streaming.api.enums;

/** Neutral immutable scalar widths for supported declared source keys. */
public enum CdcSourceScalarType {
    BOOLEAN(Boolean.class),
    INT8(Byte.class),
    INT16(Short.class),
    INT32(Integer.class),
    INT64(Long.class),
    STRING(String.class);

    private final Class<?> javaType;

    CdcSourceScalarType(Class<?> javaType) {
        this.javaType = javaType;
    }

    /** Whether a non-null immutable value has exactly this declared source type. */
    public boolean accepts(Object value) {
        return javaType.isInstance(value);
    }
}
