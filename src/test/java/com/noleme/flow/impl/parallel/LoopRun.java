package com.noleme.flow.impl.parallel;

import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;

import java.util.OptionalInt;
import java.util.concurrent.Executors;

/**
 * Runs a compiled flow on the parallel runtime's loop, for the tests of other packages.
 */
public final class LoopRun
{
    private LoopRun() {}

    public static void of(CompiledFlow flow, OptionalInt maxConcurrency) throws Exception
    {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            new ParallelLoop(flow, Heap::new).run(Input.empty(), new OutputMap(), executor, maxConcurrency);
        }
    }
}
