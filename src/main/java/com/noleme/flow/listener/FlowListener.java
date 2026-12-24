package com.noleme.flow.listener;

import com.noleme.flow.annotation.Experimental;

/**
 * Is told what the runs of a runtime do, as they do it.
 * <p>
 * A {@link FlowEvent.StepRan} is given on the thread that ran the step, right after it, and any other event on the thread
 * that called {@code run}. Steps run at the same time, and so do runs: a listener must be thread-safe. It must be quick too,
 * as nothing else happens on that thread meanwhile.
 * <p>
 * A listener that throws doesn't fail the run: the log tells it.
 */
@Experimental
@FunctionalInterface
public interface FlowListener
{
    /**
     * @param event a {@code switch} over it needs a {@code default}, as there may be other ones later
     */
    void on(FlowEvent event);
}
