package com.materialize.workflows;

import java.util.Locale;

/** Why a model or an {@link Agent} stopped without an answer. */
public enum StopReason {
    /** The run used up its turns, or its request grew too large. */
    LIMIT,
    /** The provider declined to answer. */
    REFUSED,
    /** The answer was cut off. */
    TRUNCATED,
    /** The answer does not have the declared type. */
    SCHEMA,
    /** The model could not be asked. */
    FAILED;

    String json() {
        return Json.quote(name().toLowerCase(Locale.ROOT));
    }

    /** Reads a JSON value, which is null if nothing stopped. */
    static StopReason read(String json) {
        return json.equals("null") ? null : valueOf(Json.text(json).toUpperCase(Locale.ROOT));
    }
}
