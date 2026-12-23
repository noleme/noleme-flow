package com.noleme.flow;

/**
 * What a step failed on, and why: {@code nonFatal(…)} gives it to a loader.
 *
 * @param value what the step was given. Of a join, that's the value of the node it's called on, and of an accumulation by
 *              window, its items. Null for a step that is given nothing, such as a source
 * @param cause what the step threw
 */
public record DeadLetter<T>(T value, Exception cause) {}
