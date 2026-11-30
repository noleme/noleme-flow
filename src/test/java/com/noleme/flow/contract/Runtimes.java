package com.noleme.flow.contract;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.parallel.ParallelCompiler;
import com.noleme.flow.impl.pipeline.PipelineCompiler;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.node.Node;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * The runtimes every contract test runs against, as {@code @ParameterizedTest @EnumSource(Runtimes.class)}.
 */
enum Runtimes
{
    PIPELINE(nodes -> new PipelineCompiler().compile(nodes)),
    PARALLEL(nodes -> new ParallelCompiler(ParallelOptions.of(Concurrency.Strategy.PROCESSORS)).compile(nodes)),
    /* A pool the runtimes neither create nor shut down, shared by every test */
    PARALLEL_SHARED_POOL(nodes -> new ParallelCompiler(ParallelOptions.of(Concurrency.Strategy.UNBOUNDED, () -> SharedPool.POOL)).compile(nodes)),
    CREATE_PIPELINE(Flow::createPipeline),
    CREATE_PARALLEL_UNBOUNDED(nodes -> Flow.createParallel(Concurrency.Strategy.UNBOUNDED, nodes)),
    CREATE_PARALLEL_2(nodes -> Flow.createParallel(Concurrency.of(2), nodes)),
    ;

    private final Factory factory;

    Runtimes(Factory factory)
    {
        this.factory = factory;
    }

    public FlowRuntime compile(Node... nodes) throws CompilationException
    {
        return this.factory.create(nodes);
    }

    public Output run(Node... nodes) throws CompilationException, RunException
    {
        return this.run(Input.empty(), nodes);
    }

    public Output run(Input input, Node... nodes) throws CompilationException, RunException
    {
        return this.compile(nodes).run(input);
    }

    public boolean isParallel()
    {
        return this != PIPELINE && this != CREATE_PIPELINE;
    }

    private interface Factory
    {
        FlowRuntime create(Node... nodes) throws CompilationException;
    }

    private static final class SharedPool
    {
        static final ExecutorService POOL = Executors.newFixedThreadPool(4, runnable -> {
            var thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        });
    }
}
