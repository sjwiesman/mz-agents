package com.materialize.workflows;

import java.lang.reflect.Type;

/** Recognizes the records whose JSON is not an object with their fields. {@link TypeReader} derives their types. */
final class RecordForms {
    private RecordForms() {}

    static boolean isInline(Type type) {
        return type instanceof Class<?> plain && plain.isAnnotationPresent(Inline.class);
    }
}
