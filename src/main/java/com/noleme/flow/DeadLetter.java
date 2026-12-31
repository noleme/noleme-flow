package com.noleme.flow;

/**
 * The failure of a step, as provided to an error branch by {@code onError(…)}, or to a loader by {@code nonFatal(…)}.
 *
 * @param value the value the step was given. For a join, it's the value of the node it was called on, and for an accumulation by
 *              window, it's the items of the window. It is null if the step isn't given anything, e.g. for a source
 * @param cause the exception thrown by the step
 */
public record DeadLetter<T>(T value, Exception cause) {}
