package com.materialize.workflows;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Carries one request to a model provider. It owns the address and the credentials. The adapter owns the
 * content, and tries again after a failure that can pass.
 *
 * <p>{@link Claude} and {@link OpenAI} have one that uses the HTTP client of the JDK. Supply another to go
 * through a gateway, or to answer in a test:
 *
 * {@snippet :
 * var claude = Claude.builder("claude-opus-5-6")
 *         .transport(() -> body -> new ModelTransport.Response(200, recorded))
 *         .build();
 * }
 *
 * <p>Turns can overlap, so it has to be safe for use by several threads.
 */
@FunctionalInterface
public interface ModelTransport {
    /**
     * Sends a request once and waits for the whole response.
     *
     * @param body the JSON for the provider
     * @return the response, whatever its status
     * @throws IOException if there is no response. The adapter tries again
     * @throws InterruptedException if the turn takes longer than the timeout of the {@link Model}
     */
    Response send(String body) throws IOException, InterruptedException;

    /**
     * What the provider answered.
     *
     * @param status the HTTP status
     * @param body the text of the response. The adapter reads it only if the status is a success
     * @param retryAfter how long the provider asks to wait before another request, if it says so
     */
    record Response(int status, String body, Optional<Duration> retryAfter) {
        /** Checks that nothing is null. */
        public Response {
            Objects.requireNonNull(body, "body");
            Objects.requireNonNull(retryAfter, "retryAfter");
        }

        /**
         * Creates a response that does not say how long to wait.
         *
         * @param status the HTTP status
         * @param body the text of the response
         */
        public Response(int status, String body) {
            this(status, body, Optional.empty());
        }
    }
}
