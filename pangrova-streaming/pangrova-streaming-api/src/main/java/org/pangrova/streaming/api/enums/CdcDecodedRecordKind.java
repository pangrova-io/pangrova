package org.pangrova.streaming.api.enums;

/** Data changes and zero-row control records distinguished by the CDC decoder. */
public enum CdcDecodedRecordKind { DATA_CHANGE, TOMBSTONE }
