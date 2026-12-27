package com.materialize.workflows.internal;

import com.google.protobuf.ByteString;
import java.io.IOException;

/** A connection that carries whole binary messages. One thread uses it at a time. */
public interface Transport extends AutoCloseable {
    /** Sends one message, and returns once the connection has taken it. So messages leave in order. */
    void send(ByteString message) throws IOException, InterruptedException;

    /**
     * Waits for the next message.
     *
     * @return the message, or null if the peer closed the connection normally
     * @throws IOException if the connection ended in any other way
     */
    ByteString receive() throws IOException, InterruptedException;

    /** Hears that a job begins, or that it has ended well and its last messages follow. */
    default void working(boolean job) {}

    /** Closes the connection. It does not throw, because the outcome of the session is already known. */
    @Override
    void close();
}
