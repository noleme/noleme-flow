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
import java.util.Set;
import java.util.stream.Stream;

/**
 * Tells what each step waits for exactly, from where both run.
 */
final class Requirements
{
    private Requirements() {}

    /**
     * @param branches the error branches of each step that can run after an interruption, as in {@link Branches#ofThoseThatGoOn}
     * @throws CompilationException if a required step runs in a stream that doesn't enclose the waiting step, and one of
     *                              the two has no time, or if the condition of an error branch uses the value of such a step
     */
    static Map<NodeId, List<Requirement>> of(StepGraph graph, Scopes scopes, Times times, Map<NodeId, Set<Set<NodeId>>> branches)
    {
        Map<NodeId, List<Requirement>> requirements = new HashMap<>();
        for (NodeId id : graph.order())
        {
            checkOthers(graph, id, scopes);
            /* A step that can run after an interruption still has to wait until it's known whether its error branch is used */
            var starts = branches.getOrDefault(id, Set.of()).stream().flatMap(Set::stream);
            requirements.put(id, Stream.of(graph.requirements().get(id).stream(), timeOf(graph.step(id), scopes, times), starts)
                .flatMap(required -> required)
                .distinct()
                .map(required -> of(graph.step(id), required, scopes, times))
                .toList()
            );
        }
        return requirements;
    }

    /**
     * Checks that the steps used by the conditions of error branches have a single value: they have to run for the same item, for
     * an enclosing one, or once per run.
     */
    private static void checkOthers(StepGraph graph, NodeId id, Scopes scopes)
    {
        if (!graph.onErrors().containsKey(id))
            return;
        for (NodeId other : graph.onErrors().get(id).others())
        {
            if (!Scopes.startsWith(scopes.of(id), scopes.of(other)))
                throw new CompilationException("An error branch of node " + id + " depends on the value of " + other + ", which runs in another stream and can have several values: accumulate it first, or join the two streams before the node, e.g. with Window.soFar(…), and use a condition on the value the node is given");
        }
    }

    /**
     * What goes on after a skip may do so before its item has a time, if what was skipped is outside of the stream. It doesn't need
     * that time, but the windows that come after it do.
     */
    private static Stream<NodeId> timeOf(Step step, Scopes scopes, Times times)
    {
        if (!step.goesOnAfterSkips() || !times.isKnownBy(step.id()))
            return Stream.empty();
        return Stream.ofNullable(times.byStream().get(scopes.of(step.id()).getLast()));
    }

    /**
     * Where the required step runs, seen from the step that waits: in the same scope, once in a scope enclosing the
     * waiting step, or once per item of a stream that is over by the time it runs: the one that an accumulator closes, or one
     * that is started where the waiting step runs. A step can only wait for a step of any other stream through the time of both.
     */
    private static Requirement of(Step step, NodeId required, Scopes scopes, Times times)
    {
        List<NodeId> runsIn = scopes.of(required);
        List<NodeId> waitsIn = scopes.of(step.id());
        /* A generator waits outside of its own stream */
        if (step instanceof Step.Generate)
            waitsIn = waitsIn.subList(0, waitsIn.size() - 1);

        if (runsIn.equals(waitsIn))
            return new Requirement.SameScope(required);
        if (Scopes.startsWith(waitsIn, runsIn))
            return new Requirement.Enclosing(required, runsIn.isEmpty() ? Optional.empty() : Optional.of(runsIn.getLast()));
        if (step instanceof Step.Match)
            return new Requirement.Matched(required, runsIn.getFirst());
        if (step instanceof Step.AccumulateWindow)
            return new Requirement.WindowClosed(required, runsIn.getFirst());
        if (Scopes.startsWith(runsIn, waitsIn))
            return new Requirement.StreamClosed(required, runsIn.get(waitsIn.size()));
        if (waitsIn.size() == 1 && runsIn.size() == 1 && times.isKnownBy(step.id()) && times.isKnownBy(required))
            return new Requirement.Passed(required, runsIn.getFirst(), switch (step) {
                case Step.Transform(_, Marker.Held<?>(var distance), _) -> distance;
                case Step.CombineWithin combine when combine.read().key().equals(required) -> combine.span().after();
                default -> Duration.ZERO;
            });
        throw new CompilationException("Node " + step.id() + " waits for " + required + ", which runs once per item of another stream, that neither encloses it nor is started where it runs: give both streams a time");
    }
}
