package org.pangrova.transport.client;

/**
 * Result cursor that can hand its attempt back to the producer instead of cancelling it.
 *
 * <p>{@link #close()} keeps its existing destructive meaning: closing before committed EOF
 * cancels the attempt. {@link #detach()} releases the reader while the producer retains the
 * unconsumed remainder for a later {@code reopen}.</p>
 */
public interface DetachableResultCursor extends ResultCursor {

    /** Exact logical result schema, independent of transport dictionary encoding. */
    ResultSchemaIdentity schemaIdentity();

    /** Detaches this stream and closes the cursor; the returned authority resumes it later. */
    DetachedResult detach();
}
