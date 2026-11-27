package com.noleme.flow.impl.parallel;

import com.noleme.flow.ParallelOptions;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.FailedRunHeap;
import com.noleme.flow.internal.CompiledFlow;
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
 * Runs a compiled flow with its independent steps at the same time, on virtual threads or on a provided executor.
 * <p>
 * Steps of a stream whose {@code maxParallelism} is above 1 run concurrently, so their actors must be thread-safe. No
 * actor should mutate its inputs.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/03
 */
public class ParallelRuntime implements FlowRuntime
{
    private final ParallelLoop loop;
    private final ParallelOptions options;
    /* Shuts a provided executor down after each run */
    private final boolean autoRefresh;
    /* Made by a legacy ParallelCompiler constructor: one run at a time, and shutdownThreadPool() applies */
    private final boolean legacy;
    /* The provided executor, once provided; guarded by this */
    private ExecutorService executor;

    private static final Logger logger = LoggerFactory.getLogger(ParallelRuntime.class);

    ParallelRuntime(CompiledFlow flow, ParallelOptions options, boolean autoRefresh, boolean legacy)
    {
        this.loop = new ParallelLoop(flow);
        this.options = options;
        this.autoRefresh = autoRefresh;
        this.legacy = legacy;
    }

    @Override
    public Output run(Input input) throws RunException
    {
        if (!this.legacy)
            return this.execute(input);
        synchronized (this) {
            return this.execute(input);
        }
    }

    /**
     * Shuts down the executor provided to a legacy runtime, which its next run provides again. A no-op otherwise: an
     * executor the runtime created is closed at the end of each run.
     *
     * @deprecated runtimes close the executors they create; a provided executor belongs to its provider
     */
    @Deprecated(since = "0.19.0")
    public synchronized void shutdownThreadPool()
    {
        if (this.legacy && this.executor != null)
        {
            this.executor.shutdown();
            this.executor = null;
        }
    }

    private Output execute(Input input) throws RunException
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
            var failure = new ParallelRunException(e.getMessage(), e.getCause(), new FailedRunHeap(output));
            for (Throwable suppressed : e.getSuppressed())
                failure.addSuppressed(suppressed);
            throw failure;
        }
        finally {
            output.setEndTime(Instant.now());
            logger.info("Ran pipeline in {}", output.elapsedTimeString());

            if (this.autoRefresh)
                this.shutdownThreadPool();
        }
    }

    private synchronized ExecutorService executor()
    {
        if (this.executor == null)
            this.executor = this.options.executor().orElseThrow().provide();
        return this.executor;
    }
}
