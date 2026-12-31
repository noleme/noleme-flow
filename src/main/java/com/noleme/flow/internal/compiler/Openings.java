package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.definition.Opening;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.interruption.Interruption;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Checks what becomes of the resources that steps open. Each is closed with its scope: nothing that outlives it can keep it.
 */
final class Openings
{
    private Openings() {}

    /**
     * @throws CompilationException if a step keeps what another opens for longer than its item or its run
     */
    static void check(StepGraph graph)
    {
        for (NodeId id : graph.order())
        {
            for (NodeId kept : keptBy(graph.step(id)))
            {
                origins(kept, graph).stream().filter(origin -> Opening.isDoneBy(graph.step(origin))).findFirst().ifPresent(origin -> {
                    throw new CompilationException("Node " + id + " keeps what " + origin + " opens, which is closed before it can be read: read it in a node of its own first");
                });
            }
        }
    }

    /**
     * @return the steps whose values the step reads once their scope may be over
     */
    private static List<NodeId> keptBy(Step step)
    {
        return switch (step) {
            case Step.Collect _, Step.Accumulate _, Step.AccumulateWindow _, Step.Match _ -> step.inputs();
            case Step.CombineSoFar(_, _, _, var latest) -> List.of(latest);
            case Step.CombineWithin(_, _, _, var read, _, _) -> List.of(read.value());
            case Step.ReadInput _, Step.Extract _, Step.Transform _, Step.ItemTime _, Step.ItemKey _, Step.Combine _, Step.FirstOf _, Step.Load _, Step.Generate _, Step.Caught _ -> List.of();
        };
    }

    /**
     * @return the steps that the value of a step may come from, which others may only have passed on
     */
    private static List<NodeId> origins(NodeId id, StepGraph graph)
    {
        List<NodeId> origins = new ArrayList<>();
        Set<NodeId> seen = new HashSet<>();
        Deque<NodeId> left = new ArrayDeque<>(List.of(id));
        while (!left.isEmpty())
        {
            NodeId next = left.poll();
            /* Branches meet again, such as an if and its else */
            if (!seen.add(next))
                continue;
            switch (graph.step(next)) {
                case Step.ItemTime(_, _, var input, _) -> left.add(input);
                case Step.FirstOf(_, var candidates, _) -> left.addAll(candidates);
                /* The DeadLetter of a failure holds the first input of the step that failed */
                case Step.Caught(_, var from) -> graph.step(from).inputs().stream().findFirst().ifPresent(left::add);
                case Step.Transform(_, Object actor, var input) when actor instanceof Marker<?> || actor instanceof Interruption<?> -> left.add(input);
                default -> origins.add(next);
            }
        }
        return origins;
    }
}
