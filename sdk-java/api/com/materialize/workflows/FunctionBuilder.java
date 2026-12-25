package com.materialize.workflows;

import java.util.function.Function;

/**
 * Collects the grants of a {@link Workflow}, {@link Compute}, {@link Loop} or {@link Tool}. Its code can reach
 * only what is listed here. Listing more adds to what is there.
 *
 * {@snippet :
 * static final Workflow<Order, String> REPORT = Workflow.builder("report", ORDERS, String.class)
 *         .reads(RATES, SHIP)
 *         .calls(QUOTE)
 *         .build();
 * }
 *
 * @param <D> the definition to build
 */
public final class FunctionBuilder<D> {
    private final Grants.Builder grants;
    private final Function<Grants, D> definition;

    /** The function gets a snapshot of the grants, and runs once for each {@link #build}. */
    FunctionBuilder(String where, Function<Grants, D> definition) {
        this.grants = new Grants.Builder(where);
        this.definition = definition;
    }

    /**
     * Grants reads of the rows of views and of the results of workflows, decisions, sagas and agents. One
     * call can list several kinds.
     *
     * @param sources what the code passes to {@link WorkflowContext#read(View, String)} and the other reads
     *     of the context
     * @return this builder
     * @throws IllegalArgumentException if an agent works on a case. List that one in agents
     */
    public FunctionBuilder<D> reads(ReadSource... sources) {
        grants.reads(sources);
        return this;
    }

    /**
     * Grants calls of these computes. What they read comes with them.
     *
     * @param computes what the code passes to {@link WorkflowContext#call(Compute, Object)}
     * @return this builder
     */
    public FunctionBuilder<D> calls(Compute<?, ?>... computes) {
        grants.calls(computes);
        return this;
    }

    /**
     * Grants questions to these observables.
     *
     * @param observables what the code passes to {@link WorkflowContext#observe(Observable, Object)}
     * @return this builder
     */
    public FunctionBuilder<D> observes(Observable<?, ?>... observables) {
        grants.observes(observables);
        return this;
    }

    /**
     * Grants runs of these loops.
     *
     * @param loops what the code passes to {@link WorkflowContext#loop}
     * @return this builder
     */
    public FunctionBuilder<D> loops(Loop<?, ?>... loops) {
        grants.calls(loops);
        return this;
    }

    /**
     * Grants runs of these agents.
     *
     * @param agents what the code passes to {@link WorkflowContext#run}
     * @return this builder
     * @throws IllegalArgumentException if an agent works on a view. List that one in reads
     */
    public FunctionBuilder<D> agents(Agent<?, ?>... agents) {
        grants.calls(agents);
        return this;
    }

    /**
     * Grants requests for these actions. List those of every compute, loop and agent that the code calls too.
     *
     * @param actions what the code, or anything it calls, passes to {@link WorkflowContext#commit}
     * @return this builder
     */
    public FunctionBuilder<D> commits(Action<?, ?>... actions) {
        grants.commits(actions);
        return this;
    }

    /**
     * Grants holds of these actions. List those of every compute, loop and agent that the code calls too. To
     * make a hold permanent, list its action in commits as well.
     *
     * @param actions what the code, or anything it calls, passes to {@link WorkflowContext#maintain}. Each is
     *     {@linkplain Action.Builder#undoable undoable} or an allocation
     * @return this builder
     * @throws IllegalArgumentException if an action cannot be undone
     */
    public FunctionBuilder<D> maintains(Action<?, ?>... actions) {
        grants.maintains(actions);
        return this;
    }

    /**
     * Checks the types and the grants.
     *
     * @return the definition, which later changes to this builder do not affect
     * @throws IllegalArgumentException if a type has no portable form or an action is not listed
     */
    public D build() {
        return definition.apply(grants.build());
    }
}
