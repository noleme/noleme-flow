package com.noleme.flow.internal.compiler;

import com.noleme.flow.Endable;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.node.Node;

import java.util.Collection;

/**
 * Compiles a definition graph into a {@link CompiledFlow}.
 */
public final class Compiler
{
    private Compiler() {}

    /**
     * Compiles the whole graph connected to the given nodes, including nodes attached only through {@code waitFor(…)}.
     * The result is deterministic: the same graph, built the same way, always compiles to the same order.
     *
     * @throws CompilationException if the graph has a requirement cycle, or uses a node where its operation means
     *                              nothing: accumulating a node outside of any stream, collecting one inside a stream,
     *                              keeping what a node opens for longer than its item or its run,
     *                              giving a node an {@link Endable} actor that all the runs would share,
     *                              joining or waiting for a node that runs neither in the same item, nor in an item that
     *                              contains it, nor once per run, relating what aren't two streams started once per
     *                              run through {@code until(…)} or a window, or using a window on a
     *                              stream without a time
     */
    public static CompiledFlow compile(Collection<? extends Node> nodes)
    {
        var graph = StepGraph.of(nodes);
        var scopes = new Scopes(graph);
        Openings.check(graph);

        var times = Times.of(graph, scopes);
        var relations = new Relations(graph, scopes, times);
        var branches = new Branches(graph, scopes);
        var branched = branches.ofThoseThatGoOn();
        var requirements = Requirements.of(graph, scopes, times, branched);
        relations.addWaits(requirements);
        var users = Users.of(graph, scopes, relations, branches);

        var order = Order.of(graph, scopes, relations.groups());
        return new CompiledFlow(graph.steps(), order, requirements, graph.dependents(), scopes.generators(), scopes.enclosing(graph), graph.consumers(), graph.stops(), users, times.byStream(), graph.onErrors(), branched);
    }
}
