package org.pangrova.client.cli.enums;

/** Durable local observation of CLI query-result consumption. */
public enum QueryJobResultState { NOT_STARTED, CLAIM_UNCONFIRMED, CONSUMED, NO_RESULT }
