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
 * Determines which steps belong to an error branch, and only run if this branch is used. A step belongs to a branch if one of
 * the steps it needs does, with two exceptions: an accumulator only needs the step that started its stream, and a
 * {@link Step.FirstOf} only needs one of its candidates, so all of them have to belong to a branch.
 */
final class Branches
{
    private final StepGraph graph;
    private final Scopes scopes;
    /* For each step, the first steps of the branches it belongs to, all of which have to be used for it to run. When several
       branches merge, the FirstOf that merges them counts as the first step of a new branch */
    private final Map<NodeId, Set<NodeId>> starts = new HashMap<>();
    /* The ones among these first steps that are only used for the items of their stream that failed */
    private final Set<NodeId> ofFailures = new HashSet<>();

    /**
     * @throws CompilationException if some steps wait for each other, whether they are in the same stream or not: this can happen
     *                              with an error branch, as it may depend on a node that was created after its step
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
     * @return the steps that this one needs in order to run
     */
    private Stream<NodeId> neededBy(Step step)
    {
        return switch (step) {
            case Step.Accumulate(_, _, var input) -> Stream.of(this.scopes.of(input).getLast());
            /* These create their own items, and only when there is something to put in them, so they don't belong to a branch */
            case Step.Match _, Step.AccumulateWindow _ -> Stream.empty();
            default -> {
                var onError = this.graph.onErrors().get(step.id());
                yield this.graph.requirements().get(step.id()).stream()
                    /* A step that waits for a whole stream doesn't need any of its items: it runs even if they were all interrupted */
                    .filter(required -> Scopes.startsWith(this.scopes.of(step.id()), this.scopes.of(required)))
                    .filter(required -> onError == null || !onError.isOnlyFor(required, step))
                ;
            }
        };
    }

    /**
     * @return whether the step only runs for the items of its stream that failed. This isn't the case if it depends on a failure
     *         that occurs outside of the stream, as it can then run for all of the items
     */
    boolean isOfFailures(NodeId step)
    {
        return this.starts.get(step).stream().anyMatch(this.ofFailures::contains);
    }

    /**
     * @return for each step that can run after an interruption and belongs to error branches, one or several sets of branches,
     *         identified by their first steps: the step only runs if all the branches of at least one set are used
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
