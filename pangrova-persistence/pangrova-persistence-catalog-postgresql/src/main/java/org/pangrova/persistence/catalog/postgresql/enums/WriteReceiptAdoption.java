package org.pangrova.persistence.catalog.postgresql.enums;

/** Whether the transaction records an original worker receipt or only verifies an existing record. */
public enum WriteReceiptAdoption {
    RECORD,
    OBSERVE
}
