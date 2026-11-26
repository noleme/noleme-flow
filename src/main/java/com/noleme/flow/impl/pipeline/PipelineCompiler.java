package com.noleme.flow.impl.pipeline;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.FlowCompiler;
import com.noleme.flow.impl.pipeline.compiler.pass.PipelineCompilerPass;
import com.noleme.flow.internal.Compiler;
import com.noleme.flow.node.Node;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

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

    /**
     * Runs the given compiler passes in order, as the parallel compiler does.
     *
     * @param nodes
     * @param passes
     * @return
     * @throws CompilationException
     */
    public static List<Node> compile(Collection<Node> nodes, List<PipelineCompilerPass> passes) throws CompilationException
    {
        for (PipelineCompilerPass pass : passes)
            nodes = pass.run(nodes);

        return nodes instanceof List
            ? (List<Node>) nodes
            : new ArrayList<>(nodes)
        ;
    }
}
