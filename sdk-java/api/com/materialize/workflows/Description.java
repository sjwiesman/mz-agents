package com.materialize.workflows;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Explains a type or a record component to a model that fills it in.
 *
 * {@snippet :
 * public record Search(@Description("A city or an airport code") String place) {}
 * }
 *
 * <p>The text is part of the JSON Schema of tool arguments and of the answer of an {@link Agent}. It does
 * not change the portable type.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.TYPE, ElementType.RECORD_COMPONENT})
public @interface Description {
    /**
     * What the model reads.
     *
     * @return the text, which is not empty
     */
    String value();
}
