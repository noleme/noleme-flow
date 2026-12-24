package com.noleme.flow.listener;

import com.noleme.flow.annotation.Experimental;

import java.util.Set;

/**
 * A run that a {@link FlowListener} is told about.
 */
@Experimental
public interface FlowRun
{
    /**
     * @return every step of the flow, in the order a pipeline runs them
     */
    Set<FlowStep> steps();

    /**
     * Any thread can ask, at any time, and the run doesn't wait for it: each number is a recent one, on its own.
     *
     * @throws IllegalArgumentException if it isn't a step of this run
     */
    StepState state(FlowStep step);
}
