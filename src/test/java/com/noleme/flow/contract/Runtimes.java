package com.noleme.flow.contract;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.FlowCompiler;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.parallel.ParallelCompiler;
import com.noleme.flow.impl.pipeline.PipelineCompiler;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.node.Node;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * The runtimes every contract test runs against, as {@code @ParameterizedTest @EnumSource(Runtimes.class)}.
 */
public enum Runtimes
{
    PIPELINE(PipelineCompiler::new),
    PARALLEL(ParallelCompiler::new),
    PARALLEL_2(() -> new ParallelCompiler(2, true)),
    /* A pool the runtimes neither create nor shut down, shared by every test */
    PARALLEL_SHARED_POOL(() -> new ParallelCompiler(() -> SharedPool.POOL, false)),
    ;

    private final Supplier<FlowCompiler<?>> compiler;

    Runtimes(Supplier<FlowCompiler<?>> compiler)
    {
        this.compiler = compiler;
    }

    public FlowCompiler<?> compiler()
    {
        return this.compiler.get();
    }

    public Output run(Node... nodes) throws CompilationException, RunException
    {
        return this.run(Input.empty(), nodes);
    }

    public Output run(Input input, Node... nodes) throws CompilationException, RunException
    {
        return this.compiler().compile(nodes).run(input);
    }

    public boolean isParallel()
    {
        return this != PIPELINE;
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
