package com.materialize.workflows;

import com.materialize.workflows.internal.NativeCore;

/** The most tokens that one turn of a model can use. */
final class TokenBound {
    private TokenBound() {}

    static long of(Model model, String request) {
        var body = Json.object("request", request, "max_tokens", Long.toString(model.maxTokens()));
        var plan = new Plan("model", NativeCore::plan, "bound", body);
        return Long.parseLong(plan.fields().get("units"));
    }
}
