package com.materialize.workflows;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Puts titles into the JSON Schema that a model gets, as the Python SDK {@code mz_workflows} does.
 *
 * {@snippet :
 * @Title
 * public record Answer(@WireName("due_date") String dueDate, @Title("Notes") List<String> remarks) {}
 * }
 *
 * <p>On the arguments of a tool or the answer of an {@link Agent}, this selects the schema that
 * {@code mz_workflows} derives from a model with the same names. Every record in it has a title, and so has
 * every field that is not a record or an enum: {@code due_date} becomes {@code Due Date}. Hosts that share
 * an application need the same schemas. Without this annotation the schema has no titles for records or
 * fields, as in the embedded Python SDK {@code mz_sdk_python}.
 *
 * <p>On a component, this sets the title of that field in either schema.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.TYPE, ElementType.RECORD_COMPONENT})
public @interface Title {
    /**
     * The title. A component needs one.
     *
     * @return the text, or the empty default for the simple name of the type
     */
    String value() default "";
}
