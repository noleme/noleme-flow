package com.noleme.flow.impl.parallel;

import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Slot;

import java.util.List;

/**
 * What a worker posts about what it was given to do.
 */
sealed interface Report
{
    Slot slot();

    default List<Failure> failures()
    {
        return switch (this) {
            case Ran(Outcome.Failed(var slot, var error)) -> List.of(Failure.of(slot, error));
            case Ran _, Skipped _ -> List.of();
            case Threw(var slot, var cause) -> List.of(Failure.of(slot, cause));
            case Closed(_, var failures) -> failures;
        };
    }

    /**
     * The step ran, and ended with this outcome.
     */
    record Ran(Outcome outcome) implements Report
    {
        @Override
        public Slot slot()
        {
            return this.outcome.slot();
        }
    }

    /**
     * What escaped the step, such as an actor's {@link Error}, or why the dispatch never reached a worker.
     */
    record Threw(Slot slot, Throwable cause) implements Report {}

    /**
     * The run stopped before the worker began.
     */
    record Skipped(Slot slot) implements Report {}

    /**
     * What an item, a stream or the run held was closed, and what that threw.
     */
    record Closed(Slot slot, List<Failure> failures) implements Report {}
}
