package com.materialize.workflows;

/**
 * A named part of an application, such as a view or an action. It is immutable, has no code and
 * belongs to no application, so keep it in a {@code static final} constant and share it freely.
 *
 * <p>An application accepts one definition for each name. Two definitions built alike are still two
 * definitions, so refer to the constant instead of building it again.
 */
public sealed interface Definition
        permits RuleSource, Action, Compute, Workflow, Decision, Loop, Saga, Agent, Model, Observable {
    /**
     * The portable name. Workers in every language and the runtime use it.
     *
     * @return the name given when this was defined
     */
    String name();
}
