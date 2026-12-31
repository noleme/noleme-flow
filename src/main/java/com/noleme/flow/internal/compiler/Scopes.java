package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Where each step runs: the generators of the streams that enclose it, outermost first, and none for the root scope.
 * <p>
 * A step's scope follows from its inputs': a generator adds itself, an accumulator removes the innermost stream, a join runs
 * in the inner of its inputs' scopes, and any other step runs where its input does. A stream made from the items of others is
 * started once per run.
 */
final class Scopes
{
    /* Each step after its inputs */
    private final Map<NodeId, List<NodeId>> scopes = new LinkedHashMap<>();

    /**
     * @throws CompilationException if a node joins two that run in different streams, collects one that runs in a stream, or
     *                              accumulates one that doesn't
     */
    Scopes(StepGraph graph)
    {
        Deque<NodeId> pending = new ArrayDeque<>();
        for (NodeId start : graph.order())
        {
            pending.push(start);
            /* Inputs before the steps that take them: every node is built after its inputs, so inputs form no cycle */
            while (!pending.isEmpty())
            {
                NodeId id = pending.peek();
                if (this.scopes.containsKey(id))
                {
                    pending.pop();
                    continue;
                }

                Step step = graph.step(id);
                List<NodeId> unresolved = step.inputs().stream()
                    .filter(input -> !this.scopes.containsKey(input))
                    .toList()
                ;
                if (unresolved.isEmpty())
                    this.scopes.put(pending.pop(), this.scopeOf(step));
                else
                    unresolved.forEach(pending::push);
            }
        }
    }

    private List<NodeId> scopeOf(Step step)
    {
        return switch (step) {
            case Step.ReadInput _, Step.Extract _ -> List.of();
            case Step.Transform(_, _, var input) -> this.of(input);
            case Step.ItemTime(_, _, var input, _) -> this.of(input);
            case Step.ItemKey(_, _, var input) -> this.of(input);
            case Step.Caught(_, var from) -> this.of(from);
            case Step.CombineSoFar(_, _, var input, _) -> this.of(input);
            case Step.CombineWithin(_, _, var input, _, _, _) -> this.of(input.value());
            case Step.Match(var id, _, _, _, _, _) -> List.of(id);
            case Step.AccumulateWindow(var id, _, _, _) -> List.of(id);
            case Step.Load(_, _, var input) -> this.of(input);
            case Step.Collect(var id, var identifier, var input) -> {
                if (!this.isRoot(input))
                    throw new CompilationException("Node " + id + " collects " + input + " as \"" + identifier + "\", but " + input + " runs once per item of a stream: accumulate it first");
                yield List.of();
            }
            case Step.Combine(var id, _, var left, var right) -> this.innerOf(left, right, "Node " + id + " joins " + left + " and " + right);
            case Step.FirstOf(var id, var candidates, _) -> {
                NodeId first = candidates.getFirst();
                NodeId last = candidates.getLast();
                yield this.innerOf(first, last, "Node " + id + " takes " + first + " or " + last);
            }
            case Step.Generate(var id, _, var input, _, _) -> append(input.map(this::of).orElse(List.of()), id);
            case Step.Accumulate(var id, _, var input) -> {
                List<NodeId> scope = this.of(input);
                if (scope.isEmpty())
                    throw new CompilationException("Node " + id + " accumulates " + input + ", which doesn't run in a stream");
                yield scope.subList(0, scope.size() - 1);
            }
        };
    }

    /**
     * @param relation what relates both steps, as the start of a sentence
     */
    private List<NodeId> innerOf(NodeId left, NodeId right, String relation)
    {
        List<NodeId> leftScope = this.of(left);
        List<NodeId> rightScope = this.of(right);
        if (startsWith(rightScope, leftScope))
            return rightScope;
        if (startsWith(leftScope, rightScope))
            return leftScope;
        throw new CompilationException(relation + ", which run in different streams: neither encloses the other");
    }

    List<NodeId> of(NodeId step)
    {
        return this.scopes.get(step);
    }

    /**
     * @return whether the step runs once per run
     */
    boolean isRoot(NodeId step)
    {
        return this.of(step).isEmpty();
    }

    /**
     * @return every step, each after its inputs
     */
    Set<NodeId> steps()
    {
        return this.scopes.keySet();
    }

    /**
     * @return for each step that runs in a stream, the innermost one's generator
     */
    Map<NodeId, NodeId> generators()
    {
        Map<NodeId, NodeId> generators = new HashMap<>();
        this.scopes.forEach((id, scope) -> {
            if (!scope.isEmpty())
                generators.put(id, scope.getLast());
        });
        return generators;
    }

    /**
     * @return for each generator whose stream starts from the items of another, that one's
     */
    Map<NodeId, NodeId> enclosing(StepGraph graph)
    {
        Map<NodeId, NodeId> enclosing = new HashMap<>();
        this.scopes.forEach((id, scope) -> {
            if (graph.step(id) instanceof Step.Generate && scope.size() > 1)
                enclosing.put(id, scope.get(scope.size() - 2));
        });
        return enclosing;
    }

    /**
     * @param relation what the step is used for, as the start of a sentence
     * @return the stream that the step runs in
     * @throws CompilationException if it doesn't run in a stream started once per run
     */
    NodeId rootStreamOf(NodeId step, String relation)
    {
        List<NodeId> scope = this.of(step);
        if (scope.isEmpty())
            throw new CompilationException(relation + ", but " + step + " doesn't run in a stream");
        if (scope.size() > 1)
            throw new CompilationException(relation + ", but " + step + " runs in a stream started from the items of another: only streams started once per run can be timed or related");
        return scope.getFirst();
    }

    /**
     * @return what stands for the step in the given scope: itself if it runs there, otherwise the generator of the
     *         stream started in that scope that it runs in, directly or not
     */
    NodeId elementOf(NodeId step, List<NodeId> scope)
    {
        List<NodeId> runsIn = this.of(step);
        return runsIn.size() == scope.size() ? step : runsIn.get(scope.size());
    }

    static boolean startsWith(List<NodeId> scope, List<NodeId> prefix)
    {
        return scope.size() >= prefix.size() && scope.subList(0, prefix.size()).equals(prefix);
    }

    static List<NodeId> append(List<NodeId> scope, NodeId generator)
    {
        List<NodeId> appended = new ArrayList<>(scope);
        appended.add(generator);
        return List.copyOf(appended);
    }
}
