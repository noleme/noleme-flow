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
public class PipelineCompiler implements FlowCompiler<PipelineRuntime>
{
    @Override
    public PipelineRuntime compile(Collection<Node> inputNodes) throws CompilationException
    {
        return new PipelineRuntime(Compiler.compile(inputNodes));
    }
}
