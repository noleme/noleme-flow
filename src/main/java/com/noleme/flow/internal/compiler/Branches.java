package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Tells which steps are in an error branch: those that need something that is, whichever way they take it, and have nothing to
 * do if the branch isn't taken. An accumulation only needs what started its stream, and a step that takes the first value of
 * several only needs one of them.
 */
final class Branches
{
    private final StepGraph graph;
    private final Scopes scopes;
    /* For each step, the starts of the branches it's in: it needs all of them. Where branches meet, the step that takes the first
       value of several is the start of what follows */
    private final Map<NodeId, Set<NodeId>> starts = new HashMap<>();
    /* The starts that are only taken for the items of their stream that failed */
    private final Set<NodeId> ofFailures = new HashSet<>();

    /**
     * @throws CompilationException if some steps wait on each other, in different streams or not: an error branch may depend on a
     *                              node that was made after its step
     */
    Branches(StepGraph graph, Scopes scopes)
    {
        this.graph = graph;
        this.scopes = scopes;
        for (NodeId id : Order.sort(graph.requirements(), graph.rank()))
        {
            this.starts.put(id, switch (graph.step(id)) {
                case Step.Caught _ -> Set.of(id);
                case Step.FirstOf(_, var candidates, _) -> candidates.stream().noneMatch(step -> this.starts.get(step).isEmpty()) ? Set.of(id) : Set.of();
                case Step step -> this.neededBy(step).flatMap(needed -> this.starts.get(needed).stream()).collect(Collectors.toUnmodifiableSet());
            });
            boolean isOfFailures = switch (graph.step(id)) {
                case Step.Caught _ -> !scopes.isRoot(id);
                case Step.FirstOf(_, var candidates, _) -> candidates.stream().allMatch(this::isOfFailures);
                default -> false;
            };
            if (isOfFailures)
                this.ofFailures.add(id);
        }
    }

    /**
     * @return the steps that this one has nothing to do without
     */
    private Stream<NodeId> neededBy(Step step)
    {
        return switch (step) {
            case Step.Accumulate(_, _, var input) -> Stream.of(this.scopes.of(input).getLast());
            /* Its items are its own, and only exist if there is something in them */
            case Step.Match _, Step.AccumulateWindow _ -> Stream.empty();
            default -> {
                var onError = this.graph.onErrors().get(step.id());
                yield this.graph.requirements().get(step.id()).stream()
                    /* The end of a stream is waited for, whatever its items gave */
                    .filter(required -> Scopes.startsWith(this.scopes.of(step.id()), this.scopes.of(required)))
                    .filter(required -> onError == null || !onError.isOnlyFor(required, step))
                ;
            }
        };
    }

    /**
     * @return whether a step only has something to do for the items of its stream that failed. One that depends on a failure outside
     *         of the stream may have for all of them
     */
    boolean isOfFailures(NodeId step)
    {
        return this.starts.get(step).stream().anyMatch(this.ofFailures::contains);
    }

    /**
     * @return for each step that goes on after skips, and is in error branches, the starts of those: it only runs if all of those
     *         of one set are taken
     */
    Map<NodeId, Set<Set<NodeId>>> ofThoseThatGoOn()
    {
        return this.starts.keySet().stream()
            .filter(id -> this.graph.step(id).goesOnAfterSkips() && !this.starts.get(id).isEmpty())
            .collect(Collectors.toMap(id -> id, id -> this.graph.step(id) instanceof Step.FirstOf(_, var candidates, _)
                ? candidates.stream().map(this.starts::get).collect(Collectors.toUnmodifiableSet())
                : Set.of(this.starts.get(id))
            ))
        ;
    }
}
