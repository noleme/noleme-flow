package com.noleme.flow.impl.parallel;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.FlowCompiler;
import com.noleme.flow.impl.parallel.runtime.executor.ExecutorServiceProvider;
import com.noleme.flow.internal.Compiler;
import com.noleme.flow.node.Node;

import java.util.Collection;
import java.util.Objects;

/**
 * Compiles flows into {@link ParallelRuntime}s. The runtimes of the legacy constructors, all but
 * {@link #ParallelCompiler(ParallelOptions)}, run one at a time.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/03
 */
public class ParallelCompiler implements FlowCompiler<ParallelRuntime>
{
    private final ParallelOptions options;
    private final boolean autoRefresh;
    private final boolean legacy;

    /**
     * Runtimes that run on virtual threads, with at most one step per available processor
     * ({@link Concurrency.Strategy#PROCESSORS}), one run at a time.
     */
    public ParallelCompiler()
    {
        this(ParallelOptions.of(Concurrency.Strategy.PROCESSORS), false, true);
    }

    /**
     * Runtimes that run on virtual threads, with at most {@code threadCount} steps at once, one run at a time.
     *
     * @param threadCount how many steps may run at once, at least 1
     * @param autoRefresh ignored: each run closes the virtual threads it created
     * @deprecated use {@link Flow#createParallel(Concurrency, Node...)} with {@link Concurrency#of(int)}
     */
    @Deprecated(since = "0.19.0")
    public ParallelCompiler(int threadCount, boolean autoRefresh)
    {
        this(ParallelOptions.of(Concurrency.of(threadCount)), false, true);
    }

    /**
     * Runtimes that run on the provided executor, one run at a time, with no cap of their own.
     *
     * @param provider provides the executor on the first run, and again on the run after it was shut down
     * @param autoRefresh whether to {@code shutdown()} the executor after each run
     * @deprecated use {@link Flow#createParallel(ParallelOptions, Node...)}, whose provided executor is never shut down
     */
    @Deprecated(since = "0.19.0")
    public ParallelCompiler(ExecutorServiceProvider provider, boolean autoRefresh)
    {
        this(ParallelOptions.of(Concurrency.Strategy.UNBOUNDED, provider), autoRefresh, true);
    }

    /**
     * Runtimes that accept concurrent runs, each with its own state: the compiler behind
     * {@link Flow#createParallel(ParallelOptions, Node...)}.
     */
    public ParallelCompiler(ParallelOptions options)
    {
        this(options, false, false);
    }

    private ParallelCompiler(ParallelOptions options, boolean autoRefresh, boolean legacy)
    {
        this.options = Objects.requireNonNull(options, "options cannot be null");
        this.autoRefresh = autoRefresh;
        this.legacy = legacy;
    }

    @Override
    public ParallelRuntime compile(Collection<Node> inputNodes) throws CompilationException
    {
        return new ParallelRuntime(Compiler.compile(inputNodes), this.options, this.autoRefresh, this.legacy);
    }
}
