package com.noleme.flow.impl.pipeline;

import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;

import java.time.InstantSource;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Runs a flow with {@link SerialLoop}, for the tests that compare another runtime to it.
 */
public final class SerialRun
{
    private SerialRun() {}

    public static OutputMap of(CompiledFlow flow) throws StepFailure
    {
        return of(flow, Heap::new, Optional.empty(), InstantSource.system());
    }

    /**
     * @param turns if present, whether a stream, known by its generator, takes the turn it is offered
     */
    public static OutputMap of(
        CompiledFlow flow,
        Supplier<Heap> heaps,
        Optional<Predicate<NodeId>> turns,
        InstantSource clock
    ) throws StepFailure
    {
        var output = new OutputMap();
        new SerialLoop(flow, heaps, turns, clock).run(Input.empty(), output);
        return output;
    }
}
