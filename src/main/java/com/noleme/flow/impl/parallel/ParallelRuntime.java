package com.noleme.flow.impl.parallel;

import com.noleme.flow.ParallelOptions;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.internal.CompiledFlow;
import com.noleme.flow.internal.Heap;
import com.noleme.flow.internal.ParallelLoop;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.io.output.OutputMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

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
    private final ParallelOptions options;
    /* The provided executor, once provided; guarded by this */
    private ExecutorService executor;

    private static final Logger logger = LoggerFactory.getLogger(ParallelRuntime.class);

    ParallelRuntime(CompiledFlow flow, ParallelOptions options)
    {
        this.loop = new ParallelLoop(flow, Heap.factory(flow, options.storage()), options.clock());
        this.options = options;
    }

    @Override
    public Output run(Input input) throws RunException
    {
        var output = new OutputMap();
        output.setStartTime(Instant.now());

        try {
            if (this.options.executor().isEmpty())
            {
                try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                    this.loop.run(input, output, executor, this.options.concurrency().cap());
                }
            }
            else
                this.loop.run(input, output, this.executor(), this.options.concurrency().cap());
            return output;
        }
        catch (RunException e) {
            logger.error("Flow run has failed: {}", e.getMessage());
            var failure = new ParallelRunException(e.getMessage(), e.getCause());
            for (Throwable suppressed : e.getSuppressed())
                failure.addSuppressed(suppressed);
            throw failure;
        }
        finally {
            output.setEndTime(Instant.now());
            logger.info("Ran pipeline in {}", output.elapsedTimeString());
        }
    }

    private synchronized ExecutorService executor()
    {
        if (this.executor == null)
            this.executor = this.options.executor().orElseThrow().get();
        return this.executor;
    }
}
