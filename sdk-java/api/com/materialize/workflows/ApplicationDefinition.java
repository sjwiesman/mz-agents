package com.materialize.workflows;

import java.util.Collection;
import java.util.Collections;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Everything one application declares, without code.
 *
 * {@snippet :
 * static final ApplicationDefinition DEFINITION = ApplicationDefinition.of("shipping-1", SHIP);
 * }
 *
 * <p>A build tool can {@linkplain #toJson export} it without a provider, a credential or a connection. A
 * worker passes it to {@link Application#builder}.
 */
public final class ApplicationDefinition {
    private final String build;
    private final SortedMap<String, View<?>> views = new TreeMap<>(Checks.CODE_POINTS);
    /** Computes and workflows. They share their names. */
    private final SortedMap<String, Definition> functions = new TreeMap<>(Checks.CODE_POINTS);
    private final SortedMap<String, Action<?, ?>> actions = new TreeMap<>(Checks.CODE_POINTS);
    private final SortedMap<String, Pool> pools = new TreeMap<>(Checks.CODE_POINTS);

    private ApplicationDefinition(String build, Definition... parts) {
        this.build = Checks.text("application", "the build", build);
        for (Definition part : parts) {
            add(part);
        }
        if (functions.isEmpty()) {
            throw new IllegalArgumentException(this + ": list at least one workflow or compute");
        }
    }

    /**
     * Collects definitions and everything that they refer to. Listing the workflows is usually enough.
     *
     * @param build names this version of the declarations and the code. Change it with every change to
     *     either, because the declarations alone do not show that the code differs
     * @param parts the workflows, and anything else to declare
     * @return the definition
     * @throws IllegalArgumentException if two definitions have the same name
     */
    public static ApplicationDefinition of(String build, Definition... parts) {
        return new ApplicationDefinition(build, parts);
    }

    /**
     * Returns the build ID.
     *
     * @return the build ID
     */
    public String buildId() {
        return build;
    }

    /**
     * Writes the declarations as the ProtoJSON of {@code mz_workflows_contracts.Application}. Equal
     * declarations give equal text.
     *
     * <p>This is the input to registration and not the artifact that {@code mz-workflows install} takes.
     * The shared contract checks it, encodes it and computes its fingerprint.
     *
     * @return one line of JSON
     */
    public String toJson() {
        return Export.application(this);
    }

    Collection<View<?>> views() {
        return Collections.unmodifiableCollection(views.values());
    }

    Collection<Definition> functions() {
        return Collections.unmodifiableCollection(functions.values());
    }

    Collection<Action<?, ?>> actions() {
        return Collections.unmodifiableCollection(actions.values());
    }

    Collection<Pool> pools() {
        return Collections.unmodifiableCollection(pools.values());
    }

    /** Whether this exact definition is part of the application, and not only its name. */
    boolean contains(Definition definition) {
        SortedMap<String, ? extends Definition> known = switch (definition) {
            case View<?> _ -> views;
            case Pool _ -> pools;
            case Action<?, ?> _ -> actions;
            case Compute<?, ?> _, Workflow<?, ?> _ -> functions;
        };
        return known.get(definition.name()) == definition;
    }

    private void add(Definition part) {
        switch (part) {
            case null -> throw new IllegalArgumentException(this + ": a definition is null");
            case View<?> view -> Checks.add(toString(), views, view);
            case Pool pool -> Checks.add(toString(), pools, pool);
            case Action<?, ?> action -> {
                if (Checks.add(toString(), actions, action)) {
                    action.pools().forEach(this::add);
                }
            }
            case Compute<?, ?> compute -> {
                if (Checks.add(toString(), functions, compute)) {
                    add(compute.grants());
                }
            }
            case Workflow<?, ?> workflow -> {
                if (Checks.add(toString(), functions, workflow)) {
                    add(workflow.over());
                    add(workflow.grants());
                }
            }
        }
    }

    private void add(Grants grants) {
        grants.views().forEach(this::add);
        grants.computes().forEach(this::add);
        grants.actions().forEach(this::add);
    }

    @Override
    public String toString() {
        return "application " + build;
    }
}
