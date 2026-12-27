package com.materialize.workflows;

import java.io.IOException;

/**
 * Carries whole binary messages between a {@link Worker} and a runtime. The worker has a WebSocket of its
 * own. Implement this to supply another connection, such as a script in a test.
 *
 * <p>Each message is one frame of the wire protocol. The worker passes it on without a change. One thread
 * sends and receives, and {@link Worker#close} interrupts it. {@link Worker#stop} sends one message from the
 * thread that calls it, never at the same time as another message.
 */
public interface Connection extends AutoCloseable {
    /**
     * Sends one message. It returns once the connection has taken the message, so messages leave in order.
     *
     * @param message the bytes, which the worker does not use again
     * @throws IOException if the connection is lost
     * @throws InterruptedException if the thread is interrupted
     */
    void send(byte[] message) throws IOException, InterruptedException;

    /**
     * Waits for the next message.
     *
     * @return the bytes, or null if the peer closed the connection normally
     * @throws IOException if the connection is lost
     * @throws InterruptedException if the thread is interrupted
     */
    byte[] receive() throws IOException, InterruptedException;

    /** Closes the connection. It does not throw, because the outcome of the session is already known. */
    @Override
    void close();
}
