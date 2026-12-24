package com.noleme.flow;

import java.util.Objects;
import java.util.concurrent.Callable;

/**
 * Calls a step on the flow's behalf: again after a failure, for a limited time, not at all for a while, or while measuring it.
 * A node is given one by {@code with(…)}. It's typically a method of a library made for that, such as resilience4j's
 * {@code retry::executeCallable}. A retry has to ignore {@link InterruptedException}, which is how a run is stopped.
 * <p>
 * What it returns or throws is the result of the step, and how it gets there is up to it: the flow doesn't look at its attempts.
 * One that gives up on an attempt should interrupt it, and may leave it running.
 * <p>
 * It is shared by every item and every run, possibly several at once, so it must be thread-safe.
 */
@FunctionalInterface
public interface Wrapper
{
    /**
     * @param step runs the step once each time it is called, with the same inputs, on the thread that calls it. When the step
     *             interrupts its branch, which isn't a failure, it returns an object that stands for that: to return as is
     * @return the value of the step, usually what one of the calls returned
     * @throws Exception if the step failed, usually what the last call threw
     */
    Object call(Callable<Object> step) throws Exception;

    /**
     * Stacks wrappers, for several nodes to share: {@code with(limit.andThen(retry))} does the same as
     * {@code with(limit).with(retry)}, with a limit for each attempt.
     *
     * @param outer what goes around this one
     * @return a wrapper that does both
     */
    default Wrapper andThen(Wrapper outer)
    {
        Objects.requireNonNull(outer, "outer cannot be null");
        return step -> outer.call(() -> this.call(step));
    }
}
