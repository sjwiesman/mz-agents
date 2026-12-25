package com.materialize.workflows;

import com.materialize.workflows.internal.NativeCore;
import java.io.IOException;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

/**
 * What the adapters of all providers share. The core writes each request, reads each response and says which
 * status is final. This sends the request, and waits before it tries again.
 */
final class ProviderClient {
    /** The clients that the providers publish use the same numbers. */
    private static final int RETRIES = 2;

    private static final long FIRST_PAUSE_MILLIS = 500;
    private static final Duration LONGEST_PAUSE = Duration.ofMinutes(2);

    private final String provider;
    private final String settings;
    private final long maxTokens;
    private final Supplier<? extends ModelTransport> connect;
    private ModelTransport transport;

    /**
     * Keeps the settings.
     *
     * @param provider the name that the core knows
     * @param effort null leaves it to the provider
     * @param connect builds the transport once a worker needs it
     */
    ProviderClient(
            String provider,
            String model,
            Enum<?> effort,
            long maxTokens,
            Supplier<? extends ModelTransport> connect) {
        if (maxTokens < 1) {
            throw new IllegalArgumentException(provider + ": the token limit must be at least 1, not " + maxTokens);
        }
        this.provider = provider;
        this.maxTokens = Checks.number(provider, "the token limit", maxTokens);
        this.connect = Objects.requireNonNull(connect, "transport");
        this.settings = Json.object(
                "effort", effort == null ? "null" : Json.quote(effort.name().toLowerCase(Locale.ROOT)),
                "max_tokens", Long.toString(maxTokens),
                "model", Json.quote(Checks.text(provider, "the model", model)),
                "provider", Json.quote(provider));
    }

    String version() {
        return Json.text(plan().fields().get("version"));
    }

    long maxTokens() {
        return maxTokens;
    }

    /** Builds the transport unless there is one. A handler that runs without a start hook gets it here too. */
    synchronized ModelTransport start() {
        if (transport == null) {
            transport = Objects.requireNonNull(connect.get(), "transport");
        }
        return transport;
    }

    Measured<ModelReply> reply(ModelRequest request)
            throws IOException, InterruptedException, ObservationFailedException {
        var plan = plan();
        plan.send("request", Json.object("request", request.write()));
        return read(plan, exchange(plan, plan.fields().get("body")));
    }

    /** A plan is not safe for use by several threads, so each turn has its own. */
    private Plan plan() {
        return new Plan("model", NativeCore::plan, settings);
    }

    /** Returns the body of the first successful response. */
    private String exchange(Plan plan, String body)
            throws IOException, InterruptedException, ObservationFailedException {
        ModelTransport connected = start();
        for (int retries = 0; ; retries++) {
            // Up to a quarter less, so that callers that failed together do not return together.
            Duration pause = Duration.ofMillis(
                    (long) ((FIRST_PAUSE_MILLIS << retries) * ThreadLocalRandom.current().nextDouble(0.75, 1)));
            IOException problem;
            try {
                var response = connected.send(body);
                if (response.status() / 100 == 2) {
                    return response.body();
                }
                plan.send("status", Json.object("code", Integer.toString(response.status())));
                refuse(plan);
                // The body can repeat the request, so it stays out of the message.
                problem = new IOException(provider + " answered with status " + response.status());
                pause = response.retryAfter().orElse(pause);
            } catch (IOException lost) {
                problem = lost;
            }
            if (retries == RETRIES || pause.compareTo(LONGEST_PAUSE) > 0) {
                throw problem;
            }
            Thread.sleep(pause);
        }
    }

    /**
     * Reads a response. The core gets the original text, because the model can write JSON that a value cannot
     * hold, such as an integer that is too long. That ends the run and keeps the usage.
     */
    private Measured<ModelReply> read(Plan plan, String body) throws IOException, ObservationFailedException {
        try {
            plan.send("response", Json.object("body", Json.quote(body)));
        } catch (Plan.Refused unreadable) {
            throw new IOException(provider + " sent a response that cannot be read", unreadable);
        }
        refuse(plan);
        var fields = plan.fields();
        var reply = ModelReply.read(fields.get("reply"));
        String usage = fields.get("usage");
        return usage.equals("null") ? Measured.unreported(reply) : new Measured<>(reply, Long.parseLong(usage));
    }

    /** Throws if the core says that asking again cannot help. */
    private static void refuse(Plan plan) throws ObservationFailedException {
        if (plan.kind().equals("failure")) {
            throw new ObservationFailedException(Json.text(plan.fields().get("message")));
        }
    }
}
