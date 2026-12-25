package com.materialize.workflows;

import com.materialize.workflows.internal.NativeCore;

/** Finds the most tokens that one turn of a model can use, from the canonical arguments of the question. */
@FunctionalInterface
interface TokenBound {
    long measure(String arguments);

    /** The bound of a handler without an adapter. The core measures the request without decoding it here. */
    static TokenBound of(long maxTokens) {
        return arguments -> estimate(Json.items(arguments).getFirst(), maxTokens);
    }

    /** The bound that the adapter gives, which gets the same request as {@link ModelAdapter#reply}. */
    static TokenBound of(ModelAdapter adapter) {
        return arguments -> adapter.bound(ModelRequest.read(arguments));
    }

    /** Asks the core for its estimate for the JSON of one request. */
    static long estimate(String request, long maxTokens) {
        var body = Json.object("request", request, "max_tokens", Long.toString(maxTokens));
        var plan = new Plan("model", NativeCore::plan, "bound", body);
        return Long.parseLong(plan.fields().get("units"));
    }
}
