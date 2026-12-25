package com.materialize.workflows;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Posts JSON with the client of the JDK. That client follows no redirects, so the credentials go only to the
 * given address. The timeout of the model interrupts a request, which cancels it.
 */
final class HttpTransport implements ModelTransport {
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);

    private final HttpClient client =
            HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).build();
    private final HttpRequest.Builder request;

    HttpTransport(URI address, Map<String, String> headers) {
        request = HttpRequest.newBuilder(address).header("content-type", "application/json");
        headers.forEach((name, value) -> {
            try {
                request.header(name, value);
            } catch (IllegalArgumentException invalid) {
                // Its message repeats the value, which can be a credential.
                throw new IllegalStateException("the value of the header " + name + " is not valid");
            }
        });
    }

    /** Reads a credential from the environment. */
    static String credential(String variable) {
        String value = System.getenv(variable);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("the environment variable " + variable + " is not set");
        }
        return value;
    }

    @Override
    public Response send(String body) throws IOException, InterruptedException {
        var response = client.send(request.copy().POST(BodyPublishers.ofString(body)).build(), BodyHandlers.ofString());
        return new Response(response.statusCode(), response.body(), retryAfter(response.headers()));
    }

    /** Reads the precise header that both providers know, or else the standard one. A date counts as absent. */
    private static Optional<Duration> retryAfter(HttpHeaders headers) {
        return headers.firstValue("retry-after-ms")
                .flatMap(text -> duration(text, 1))
                .or(() -> headers.firstValue("retry-after").flatMap(text -> duration(text, 1_000)));
    }

    private static Optional<Duration> duration(String text, int milliseconds) {
        try {
            double value = Double.parseDouble(text) * milliseconds;
            return value > 0 ? Optional.of(Duration.ofMillis((long) value)) : Optional.empty();
        } catch (NumberFormatException other) {
            return Optional.empty();
        }
    }
}
