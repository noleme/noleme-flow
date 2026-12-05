package com.noleme.flow.impl.pipeline;

import com.noleme.flow.PipelineOptions;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.FlowCompiler;
import com.noleme.flow.internal.Compiler;
import com.noleme.flow.node.Node;

import java.util.Collection;
import java.util.Objects;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public final class PipelineCompiler implements FlowCompiler<PipelineRuntime>
{
    private final PipelineOptions options;

    public PipelineCompiler()
    {
        this(new PipelineOptions());
    }

    /**
     * @param options the runtimes' settings
     */
    public PipelineCompiler(PipelineOptions options)
    {
        this.options = Objects.requireNonNull(options, "options cannot be null");
    }

    @Override
    public PipelineRuntime compile(Collection<Node> inputNodes)
    {
        var flow = Compiler.compile(inputNodes);
        /* shortcut: this runtime doesn't run timed streams, remove once its loop does */
        if (!flow.times().isEmpty())
            throw new CompilationException("Timed streams aren't supported by this runtime");
        return new PipelineRuntime(flow, this.options);
    }
}
