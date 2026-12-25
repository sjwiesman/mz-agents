package com.materialize.workflows;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks an integer column that a rule can use at the moment the runtime decides.
 *
 * {@snippet :
 * public record Hall(String hall, @Live long seats) {}
 * }
 *
 * <p>In the record it is an ordinary number with the value that the function read. A rule refers to the
 * current value with {@link View#live}, and a {@link Pool} can use it as its limit or price.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.RECORD_COMPONENT)
public @interface Live {}
