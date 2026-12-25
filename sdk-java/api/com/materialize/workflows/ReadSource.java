package com.materialize.workflows;

/**
 * A definition with a row or a result for each key, which a function can read. List it in
 * {@link FunctionBuilder#reads}. An {@link Agent} has results only if it works on the rows of a view.
 */
public sealed interface ReadSource extends Definition permits View, Workflow, Decision, Saga, Agent {}
