package com.noleme.flow.impl.pipeline;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.FlowCompiler;
import com.noleme.flow.internal.Compiler;
import com.noleme.flow.node.Node;

import java.util.Collection;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public final class PipelineCompiler implements FlowCompiler<PipelineRuntime>
{
    @Override
    public PipelineRuntime compile(Collection<Node> inputNodes)
    {
        var flow = Compiler.compile(inputNodes);
        /* shortcut: SerialLoop runs root streams only, until it runs nested segments (4b stage C) */
        if (flow.nests())
            throw new CompilationException("A stream started once per item of another stream isn't supported yet");
        return new PipelineRuntime(flow);
    }
}
