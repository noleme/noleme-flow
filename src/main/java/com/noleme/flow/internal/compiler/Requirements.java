package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Tells what each step waits for exactly, from where both run.
 */
final class Requirements
{
    private Requirements() {}

    /**
     * @throws CompilationException if a required step runs in a stream that doesn't enclose the waiting step, and one of
     *                              the two has no time
     */
    static Map<NodeId, List<Requirement>> of(StepGraph graph, Scopes scopes, Times times)
    {
        Map<NodeId, List<Requirement>> requirements = new HashMap<>();
        for (NodeId id : graph.order())
        {
            requirements.put(id, graph.requirements().get(id).stream()
                .map(required -> of(graph.step(id), required, scopes, times))
                .toList()
            );
        }
        return requirements;
    }

    /**
     * Where the required step runs, seen from the step that waits: in the same scope, once in a scope enclosing the
     * waiting step, or, for an accumulator's input, once per item of the stream it closes. A step can only wait for a
     * step of another stream through that stream's accumulator, or through the time of both.
     */
    private static Requirement of(Step step, NodeId required, Scopes scopes, Times times)
    {
        List<NodeId> runsIn = scopes.of(required);
        if (step instanceof Step.Match)
            return new Requirement.Matched(required, runsIn.getFirst());
        if (step instanceof Step.AccumulateWindow)
            return new Requirement.WindowClosed(required, runsIn.getFirst());

        List<NodeId> waitsIn = scopes.of(step.id());
        /* A generator waits outside of its own stream */
        if (step instanceof Step.Generate)
            waitsIn = waitsIn.subList(0, waitsIn.size() - 1);

        if (runsIn.equals(waitsIn))
            return new Requirement.SameScope(required);
        if (Scopes.startsWith(waitsIn, runsIn))
            return new Requirement.Enclosing(required, runsIn.isEmpty() ? Optional.empty() : Optional.of(runsIn.getLast()));
        if (step instanceof Step.Accumulate(_, _, var input) && input.equals(required))
            return new Requirement.StreamClosed(required, runsIn.getLast());
        if (waitsIn.size() == 1 && runsIn.size() == 1 && times.isKnownBy(step.id()) && times.isKnownBy(required))
            return new Requirement.Passed(required, runsIn.getFirst(), switch (step) {
                case Step.Transform(_, Marker.Held<?>(var distance), _) -> distance;
                case Step.CombineLatestWithin combine when combine.latest().key().equals(required) -> combine.span().after();
                default -> Duration.ZERO;
            });
        throw new CompilationException("Node " + step.id() + " waits for " + required + ", which runs once per item of a stream that doesn't enclose it: wait for that stream's accumulator instead, or give both streams a time");
    }
}
