package com.noleme.flow.impl.parallel;

import com.noleme.flow.Flow;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.FlowCompiler;
import com.noleme.flow.internal.Compiler;
import com.noleme.flow.node.Node;

import java.util.Collection;
import java.util.Objects;

/**
 * Compiles flows into {@link ParallelRuntime}s: the compiler behind
 * {@link Flow#createParallel(ParallelOptions, Node...)}. Its runtimes accept concurrent runs, each with its own state.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/03
 */
public final class ParallelCompiler implements FlowCompiler<ParallelRuntime>
{
    private final ParallelOptions options;

    /**
     * @param options the runtimes' settings: how many steps run at once, and where
     */
    public ParallelCompiler(ParallelOptions options)
    {
        this.options = Objects.requireNonNull(options, "options cannot be null");
    }

    @Override
    public ParallelRuntime compile(Collection<Node> inputNodes)
    {
        var flow = Compiler.compile(inputNodes);
        /* shortcut: this runtime doesn't run timed streams, remove once its loop does */
        if (!flow.times().isEmpty())
            throw new CompilationException("Timed streams aren't supported by this runtime");
        return new ParallelRuntime(flow, this.options);
    }
}
