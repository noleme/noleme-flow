package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.definition.Opening;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.interruption.Interruption;

import java.util.List;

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
                var origin = origin(kept, graph);
                if (Opening.isDoneBy(graph.step(origin)))
                    throw new CompilationException("Node " + id + " keeps what " + origin + " opens, which is closed before it can be read: read it in a node of its own first");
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
            case Step.CombineLatestWithin(_, _, _, var latest, _, _) -> List.of(latest.value());
            case Step.ReadInput _, Step.Extract _, Step.Transform _, Step.ItemTime _, Step.ItemKey _, Step.Combine _, Step.Load _, Step.Generate _ -> List.of();
        };
    }

    /**
     * @return the step that the value of a step comes from, which others may only have passed on
     */
    private static NodeId origin(NodeId id, StepGraph graph)
    {
        return switch (graph.step(id)) {
            case Step.ItemTime(_, _, var input, _) -> origin(input, graph);
            case Step.Transform(_, Object actor, var input) when actor instanceof Marker<?> || actor instanceof Interruption<?> -> origin(input, graph);
            default -> id;
        };
    }
}
