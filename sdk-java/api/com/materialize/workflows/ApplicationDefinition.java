package com.materialize.workflows;

import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.host.BuildResult;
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
 * <p>A build tool can {@linkplain #buildArtifact export} it without a provider, a credential or a
 * connection. A worker passes it to {@link Application#builder}.
 */
public final class ApplicationDefinition {
    private final String build;
    private final SortedMap<String, View<?>> views = new TreeMap<>(Checks.CODE_POINTS);
    /** Everything that the runtime can call. These definitions share their names. */
    private final SortedMap<String, Definition> functions = new TreeMap<>(Checks.CODE_POINTS);
    private final SortedMap<String, Model> models = new TreeMap<>(Checks.CODE_POINTS);
    private final SortedMap<String, Action<?, ?>> actions = new TreeMap<>(Checks.CODE_POINTS);
    private final SortedMap<String, Observable<?, ?>> observables = new TreeMap<>(Checks.CODE_POINTS);
    private final SortedMap<String, Pool> pools = new TreeMap<>(Checks.CODE_POINTS);
    private final SortedMap<String, Counter> counters = new TreeMap<>(Checks.CODE_POINTS);

    private ApplicationDefinition(String build, Definition... parts) {
        this.build = Checks.text("application", "the build", build);
        for (Definition part : parts) {
            add(part);
        }
        if (functions.isEmpty()) {
            throw new IllegalArgumentException(this + ": list at least one workflow, decision or compute");
        }
    }

    /**
     * Collects definitions and everything that they refer to. Listing the workflows and
     * decisions is usually enough.
     *
     * @param build names this version of the declarations and the code. Change it with every change to
     *     either, because the declarations alone do not show that the code differs
     * @param parts the workflows and decisions, and anything else to declare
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
     * Builds the artifact that {@code mz-workflows install} takes and that a {@link Worker} opens. Equal
     * declarations give equal bytes. No code has to be bound.
     *
     * <p>The native core checks and encodes the declarations. To override the platform jar, set
     * {@code com.materialize.workflows.library} to the path of a compatible shared library.
     *
     * @return the bytes of the artifact
     * @throws IllegalArgumentException if the core refuses the declarations
     */
    public byte[] buildArtifact() {
        return built().getArtifact().toByteArray();
    }

    /**
     * Computes the ID of the artifact. The runtime accepts a worker only if both have the same one. Like
     * {@link #buildArtifact} this needs the native core.
     *
     * @return the SHA-256 of the artifact in lowercase hex
     * @throws IllegalArgumentException if the core refuses the declarations
     */
    public String fingerprint() {
        return built().getFingerprint();
    }

    /**
     * Writes the declarations as the ProtoJSON of {@code mz_workflows_contracts.Application}. Equal
     * declarations give equal text. If there is a loop, a saga or a model, that message is the
     * {@code application} of a {@code mz_workflows.host.Expansion}, which describes these.
     *
     * <p>This shows what {@link #buildArtifact} passes to the native core. It does not need the core, so
     * nothing has checked the declarations as a whole.
     *
     * @return one line of JSON
     */
    public String toJson() {
        return Export.json(expands() ? Export.expansion(this) : Export.application(this));
    }

    private BuildResult built() {
        return expands()
                ? NativeCore.expand(Export.expansion(this).toByteArray())
                : NativeCore.build(Export.application(this).toByteArray());
    }

    /** Whether the core has to write functions for this application. An agent always has a model. */
    private boolean expands() {
        return !models.isEmpty()
                || functions.values().stream().anyMatch(function -> function instanceof Loop || function instanceof Saga);
    }

    Collection<Model> models() {
        return Collections.unmodifiableCollection(models.values());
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

    Collection<Observable<?, ?>> observables() {
        return Collections.unmodifiableCollection(observables.values());
    }

    Collection<Pool> pools() {
        return Collections.unmodifiableCollection(pools.values());
    }

    Collection<Counter> counters() {
        return Collections.unmodifiableCollection(counters.values());
    }

    /** Whether this exact definition is part of the application, and not only its name. */
    boolean contains(Definition definition) {
        SortedMap<String, ? extends Definition> known = switch (definition) {
            case View<?> _ -> views;
            case Pool _ -> pools;
            case Counter _ -> counters;
            case Action<?, ?> _ -> actions;
            case Model _ -> models;
            case Observable<?, ?> _ -> observables;
            case Compute<?, ?> _, Workflow<?, ?> _, Decision<?, ?> _, Loop<?, ?> _, Saga<?, ?> _, Agent<?, ?> _ ->
                functions;
        };
        return known.get(definition.name()) == definition;
    }

    private void add(Definition part) {
        switch (part) {
            case null -> throw new IllegalArgumentException(this + ": a definition is null");
            case View<?> view -> Checks.add(toString(), views, view);
            case Pool pool -> {
                if (Checks.add(toString(), pools, pool)) {
                    pool.dependencies().forEach(this::add);
                }
            }
            case Counter counter -> Checks.add(toString(), counters, counter);
            case Action<?, ?> action -> {
                if (Checks.add(toString(), actions, action)) {
                    action.rules().sources().forEach(this::add);
                    if (action.appliedBy() != null) {
                        add(action.appliedBy());
                    }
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
            case Decision<?, ?> decision -> {
                if (Checks.add(toString(), functions, decision)) {
                    add(decision.over());
                    add(decision.grants());
                    decision.rules().sources().forEach(this::add);
                }
            }
            case Loop<?, ?> loop -> {
                if (Checks.add(toString(), functions, loop)) {
                    add(loop.grants());
                }
            }
            case Saga<?, ?> saga -> {
                if (Checks.add(toString(), functions, saga)) {
                    add(saga.over());
                    saga.actions().forEach(this::add);
                }
            }
            case Agent<?, ?> agent -> {
                if (Checks.add(toString(), functions, agent)) {
                    agent.over().ifPresent(this::add);
                    add(agent.model());
                    add(agent.grants());
                    for (Tool<?, ?> tool : agent.tools().values()) {
                        add(tool.grants());
                        tool.proposes().ifPresent(this::add);
                    }
                }
            }
            case Model model -> {
                if (Checks.add(toString(), models, model)) {
                    model.rules().sources().forEach(this::add);
                }
            }
            case Observable<?, ?> observable -> {
                if (Checks.add(toString(), observables, observable)) {
                    observable.rules().sources().forEach(this::add);
                }
            }
        }
    }

    private void add(Grants grants) {
        grants.views().forEach(this::add);
        grants.outputs().forEach(this::add);
        grants.observes().forEach(this::add);
        grants.calls().forEach(this::add);
        grants.actions().forEach(this::add);
        grants.holds().forEach(this::add);
    }

    @Override
    public String toString() {
        return "application " + build;
    }
}
