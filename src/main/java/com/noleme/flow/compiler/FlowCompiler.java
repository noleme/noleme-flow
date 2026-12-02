package com.noleme.flow.compiler;

import com.noleme.flow.node.Node;

import java.util.Arrays;
import java.util.Collection;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public interface FlowCompiler<R extends FlowRuntime>
{
    /**
     * Compiles the DAG connected to the given nodes.
     *
     * @param inputNodes one or several nodes from the DAG
     * @return a runtime to run the flow with, as many times as needed
     * @throws CompilationException if the DAG can't be compiled
     */
    R compile(Collection<Node> inputNodes);

    /**
     * @see #compile(Collection)
     */
    default R compile(Node... inputNodes)
    {
        return this.compile(Arrays.asList(inputNodes));
    }
}
