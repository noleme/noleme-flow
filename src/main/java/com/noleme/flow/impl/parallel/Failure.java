package com.noleme.flow.impl.parallel;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepFailure;

/**
 * A failure of a run, and how the run reports it.
 */
record Failure(String message, Throwable cause)
{
    static Failure of(Slot slot, Throwable cause)
    {
        return new Failure(StepFailure.message(slot, cause), cause);
    }
}
