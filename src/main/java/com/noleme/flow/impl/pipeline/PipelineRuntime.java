package com.noleme.flow.impl.pipeline;

import com.noleme.flow.PipelineOptions;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.internal.execution.RunSignal;
import com.noleme.flow.internal.execution.StartedRun;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.heap.StorageFailure;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.watch.RunWatch;
import com.noleme.flow.internal.watch.Watch;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.io.output.OutputMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Runs a compiled flow on the calling thread, one step at a time and one stream item at a time.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public final class PipelineRuntime implements FlowRuntime
{
    private final SerialLoop loop;
    private final Supplier<Watch> watches;

    private static final Logger logger = LoggerFactory.getLogger(PipelineRuntime.class);

    PipelineRuntime(CompiledFlow flow, PipelineOptions options)
    {
        this.loop = new SerialLoop(flow, Heap.factory(flow, options.storage()), options.clock());
        this.watches = RunWatch.factory(flow, options.listener());
    }

    @Override
    public Output run(Input input) throws RunException
    {
        return this.run(input, new RunSignal());
    }

    @Override
    public RunningFlow start(Input input)
    {
        return StartedRun.of(signal -> this.run(input, signal));
    }

    private Output run(Input input, RunSignal signal) throws RunException
    {
        var output = new OutputMap();
        output.setStartTime(Instant.now());

        var watch = this.watches.get();
        try {
            this.watched(input, output, watch, signal);
            output.setEndTime(Instant.now());
            logger.info("Ran pipeline in {}", output.elapsedTimeString());
            return output;
        }
        /* Of a step, of the store, or of what isn't run as a step, such as the hashCode of a key */
        catch (StepFailure | RuntimeException e) {
            var failure = failure(e);
            logger.error("Flow run has failed: {}", failure.getMessage());
            throw failure;
        }
    }

    private void watched(Input input, OutputMap output, Watch watch, RunSignal signal) throws StepFailure
    {
        try {
            this.loop.run(input, output, watch, signal);
            watch.ended(Optional.empty());
        }
        catch (Throwable e) {
            watch.ended(Optional.of(e instanceof StepFailure || e instanceof StorageFailure ? e.getCause() : e));
            throw e;
        }
    }

    private static PipelineRunException failure(Exception e)
    {
        var failure = e instanceof StepFailure || e instanceof StorageFailure
            ? new PipelineRunException(e.getMessage(), e.getCause())
            : new PipelineRunException("Internal error: " + StepFailure.messageOf(e), e)
        ;
        suppress(e, failure);
        return failure;
    }

    /**
     * A failure to close may carry others in turn: they're all suppressed by the run's.
     */
    private static void suppress(Throwable from, PipelineRunException failure)
    {
        for (Throwable suppressed : from.getSuppressed())
        {
            failure.addSuppressed(suppressed instanceof StepFailure ? suppressed.getCause() : suppressed);
            if (suppressed instanceof StepFailure)
                suppress(suppressed, failure);
        }
    }
}
