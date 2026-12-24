package com.materialize.workflows;

import java.time.Duration;

/**
 * A language model that an {@link Agent} asks.
 *
 * {@snippet :
 * static final Model MODEL = Model.of("model", "provider-model-1/temperature-0");
 * }
 *
 * <p>The code that calls the provider is bound in each application with
 * {@link Application.Builder#bind(Model)}. A reply is kept, so an equal request asks only once.
 */
public final class Model implements Definition {
    private final String name;
    private final String version;
    private final long timeoutMillis;

    private Model(String name, String version, Duration timeout) {
        this.name = Checks.name("model", name);
        this.version = Checks.text(toString(), "the version", version);
        this.timeoutMillis = Checks.milliseconds(toString(), "the timeout", timeout);
    }

    /**
     * Defines a model with a timeout of two minutes.
     *
     * @param name the portable name
     * @param version names every setting that changes answers. A new version asks every question again
     * @return the definition
     */
    public static Model of(String name, String version) {
        return of(name, version, Duration.ofMinutes(2));
    }

    /**
     * Defines a model.
     *
     * @param name the portable name
     * @param version names every setting that changes answers. A new version asks every question again
     * @param timeout limits one call, in whole milliseconds
     * @return the definition
     */
    public static Model of(String name, String version, Duration timeout) {
        return new Model(name, version, timeout);
    }

    @Override
    public String name() {
        return name;
    }

    String version() {
        return version;
    }

    long timeoutMillis() {
        return timeoutMillis;
    }

    @Override
    public String toString() {
        return "model " + name;
    }
}
