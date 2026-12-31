package com.noleme.flow.impl.parallel;

import com.noleme.flow.ParallelOptions;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.internal.execution.RunSignal;
import com.noleme.flow.internal.execution.StartedRun;
import com.noleme.flow.internal.heap.Heap;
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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * Runs a compiled flow with its independent steps at the same time, on virtual threads or on a provided executor. Its
 * runs are independent, and may happen at the same time.
 * <p>
 * Steps of a stream whose {@code maxParallelism} is above 1 run concurrently, so their actors must be thread-safe. No
 * actor should mutate its inputs.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/03
 */
public final class ParallelRuntime implements FlowRuntime
{
    private final ParallelLoop loop;
    private final Supplier<Watch> watches;
    private final ParallelOptions options;
    /* The provided executor, once provided; guarded by this */
    private ExecutorService executor;

    private static final Logger logger = LoggerFactory.getLogger(ParallelRuntime.class);

    ParallelRuntime(CompiledFlow flow, ParallelOptions options)
    {
        this.loop = new ParallelLoop(flow, Heap.factory(flow, options.storage()), options.clock());
        this.watches = RunWatch.factory(flow, options.listener());
        this.options = options;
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

        try {
            this.watched(input, output, this.watches.get(), signal);
            output.setEndTime(Instant.now());
            logger.info("Ran pipeline in {}", output.elapsedTimeString());
            return output;
        }
        catch (RunException e) {
            logger.error("Flow run has failed: {}", e.getMessage());
            var failure = new ParallelRunException(e.getMessage(), e.getCause());
            for (Throwable suppressed : e.getSuppressed())
                failure.addSuppressed(suppressed);
            throw failure;
        }
    }

    private void watched(Input input, OutputMap output, Watch watch, RunSignal signal) throws RunException
    {
        try {
            if (this.options.executor().isEmpty())
            {
                try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                    /* Nothing else can shut it down: the loop doesn't have to look whether it was, which takes time */
                    this.loop.run(input, output, executor::execute, this.options.concurrency().cap(), watch, signal);
                }
            }
            else
                this.loop.run(input, output, this.executor(), this.options.concurrency().cap(), watch, signal);
            watch.ended(Optional.empty());
        }
        catch (Throwable e) {
            watch.ended(Optional.of(e instanceof RunException && e.getCause() != null ? e.getCause() : e));
            throw e;
        }
    }

    private synchronized ExecutorService executor()
    {
        if (this.executor == null)
            this.executor = this.options.executor().orElseThrow().get();
        return this.executor;
    }
}
