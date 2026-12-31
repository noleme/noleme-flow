package com.noleme.flow.internal.watch;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.internal.execution.RunSignal;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepExecution;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.OnError;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.listener.FlowEvent;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.BooleanSupplier;

/**
 * What the loops tell of a run, for its listener. By default nobody listens, and nothing is measured.
 * <p>
 * Everything is told by the thread that owns the run's state, apart from {@link #execute} and {@link #fold}, which run on
 * the step's.
 */
public interface Watch
{
    Watch NONE = new Watch() {};

    /**
     * As {@link StepExecution#execute}, then {@link StepExecution#absorb}.
     *
     * @param onError how the failures of the step are handled, empty if they all fail the run
     * @param readyAt when nothing but the runtime kept the step from running, as {@link #now} gives it; empty if nothing waits
     * @param isStopped whether the step was asked to stop, in which case an exception that it throws doesn't count as a failure
     */
    default Outcome execute(
        Step step,
        Slot slot,
        List<Object> inputs,
        Input input,
        Optional<Generator<?>> generator,
        RunSignal signal,
        Optional<OnError> onError,
        OptionalLong readyAt,
        BooleanSupplier isStopped
    )
    {
        return StepExecution.absorb(StepExecution.execute(step, slot, inputs, input, generator, signal), step, inputs, onError, isStopped);
    }

    /**
     * Adds some items to an accumulation that takes them one by one, each as {@link #execute} does.
     *
     * @param soFar what it had added up, unless it has yet to start
     * @param readyAt as {@link #execute} takes it, for all of them
     * @param isStopped whether the run is over, which makes the rest useless
     * @return {@link Outcome.Folded}, unless it failed
     */
    default Outcome fold(Step step, Slot slot, Optional<Outcome.Folded> soFar, List<Object> items, OptionalLong readyAt, BooleanSupplier isStopped)
    {
        Object state;
        if (soFar.isPresent())
            state = soFar.get().state();
        else {
            var started = this.execute(step, slot, List.of(), readyAt, isStopped);
            if (!(started instanceof Outcome.Completed(_, var initial)))
                return started;
            state = initial;
        }

        for (Object item : items)
        {
            if (isStopped.getAsBoolean())
                break;
            var outcome = this.execute(step, slot, Arrays.asList(state, item), readyAt, isStopped);
            if (outcome instanceof Outcome.Failed)
                return outcome;
            /* An interruption leaves that item out */
            if (outcome instanceof Outcome.Completed(_, var added))
                state = added;
        }
        return new Outcome.Folded(slot, state);
    }

    private Outcome execute(Step step, Slot slot, List<Object> inputs, OptionalLong readyAt, BooleanSupplier isStopped)
    {
        return this.execute(step, slot, inputs, Input.empty(), Optional.empty(), new RunSignal(), Optional.empty(), readyAt, isStopped);
    }

    /**
     * @return a time that only means something next to another one
     */
    default long now()
    {
        return 0;
    }

    default void itemOpened(NodeId stream) {}

    default void itemClosed(NodeId stream) {}

    default void itemWaits(NodeId stream) {}

    default void itemGoesOn(NodeId stream) {}

    default void valueKept(NodeId step) {}

    default void valueGone(NodeId step) {}

    default void reached(NodeId stream, Instant watermark) {}

    /**
     * Nothing more is generated.
     */
    default void over(NodeId stream) {}

    default void missed(NodeId step, FlowEvent.Reason reason) {}

    default void ended(Optional<Throwable> error) {}
}
