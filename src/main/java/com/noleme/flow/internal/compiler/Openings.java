package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.definition.Opening;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.interruption.Interruption;

import java.util.List;
import java.util.stream.Stream;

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
                origins(kept, graph).filter(origin -> Opening.isDoneBy(graph.step(origin))).findFirst().ifPresent(origin -> {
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
            case Step.ReadInput _, Step.Extract _, Step.Transform _, Step.ItemTime _, Step.ItemKey _, Step.Combine _, Step.FirstOf _, Step.Load _, Step.Generate _ -> List.of();
        };
    }

    /**
     * @return the steps that the value of a step may come from, which others may only have passed on
     */
    private static Stream<NodeId> origins(NodeId id, StepGraph graph)
    {
        return switch (graph.step(id)) {
            case Step.ItemTime(_, _, var input, _) -> origins(input, graph);
            case Step.FirstOf(_, var candidates, _) -> candidates.stream().flatMap(candidate -> origins(candidate, graph));
            case Step.Transform(_, Object actor, var input) when actor instanceof Marker<?> || actor instanceof Interruption<?> -> origins(input, graph);
            default -> Stream.of(id);
        };
    }
}
