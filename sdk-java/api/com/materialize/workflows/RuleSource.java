package com.materialize.workflows;

/**
 * A definition whose live amounts rules can use. List it in {@code limitedBy} of the {@link Action} or
 * {@link Decision} that the rules belong to.
 */
public sealed interface RuleSource extends Definition permits View, Pool, Counter {}
