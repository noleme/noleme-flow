package com.noleme.flow.internal.watch;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepExecution;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.listener.FlowEvent;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * What the loops tell of a run, for its listener. By default nobody listens, and nothing is measured.
 * <p>
 * Everything is told by the thread that owns the run's state, apart from {@link #execute}, which runs on the step's.
 */
public interface Watch
{
    Watch NONE = new Watch() {};

    /**
     * As {@link StepExecution#execute}, then {@link StepExecution#absorb}.
     *
     * @param readyAt when nothing but the runtime kept the step from running, as {@link #now} gives it; empty if nothing waits
     */
    default Outcome execute(
        Step step,
        Slot slot,
        List<Object> inputs,
        Input input,
        Optional<Generator<?>> generator,
        Map<NodeId, Loader<DeadLetter<Object>>> letters,
        OptionalLong readyAt
    )
    {
        return StepExecution.absorb(StepExecution.execute(step, slot, inputs, input, generator), step, inputs, letters);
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
