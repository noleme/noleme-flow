package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Which streams make use of others, and which are made from the items of others.
 */
final class Relations
{
    private final StepGraph graph;
    private final Scopes scopes;
    private final Times times;
    private final List<Relation> relations = new ArrayList<>();
    /* For each stream started once per run, those its items are made from, if they are: the one that joins first, or the one that
       is accumulated */
    private final Map<NodeId, List<NodeId>> sources = new HashMap<>();

    /**
     * @throws CompilationException if a relation isn't between two streams of the root scope, reads its own stream, or
     *                              uses a window on a step that has no time
     */
    Relations(StepGraph graph, Scopes scopes, Times times)
    {
        this.graph = graph;
        this.scopes = scopes;
        this.times = times;
        for (NodeId id : graph.order())
        {
            this.addReads(id);
            this.addStop(id);
            this.addSources(id);
        }
    }

    /**
     * One stream makes use of another's values without waiting for them.
     *
     * @param source the generator of the stream whose values are used
     * @param served the generator of the stream that reads them, or that they end
     * @param isEnd whether they end it
     */
    record Relation(NodeId source, NodeId served, boolean isEnd) {}

    private void addReads(NodeId id)
    {
        switch (this.graph.step(id)) {
            case Step.CombineSoFar(_, _, var input, var latest) -> {
                String relation = "Node " + id + " joins " + input + " with the last value so far of " + latest;
                this.relations.add(this.related(latest, input, relation, "join it directly"));
            }
            case Step.CombineWithin(_, _, var input, var read, _, var taken) -> {
                String relation = "Node " + id + " joins " + input.value() + " with " + switch (taken) {
                    case LATEST -> "the latest value";
                    case SO_FAR -> "the last value so far";
                    case ALL -> "all the values";
                } + " of " + read.value();
                this.relations.add(this.related(read.value(), input.value(), relation, "join it directly"));
                this.times.require(List.of(input.value(), read.value()), relation);
            }
            case Step.Match(_, _, var left, var right, _, _) -> {
                String relation = "Node " + id + " joins " + left.value() + " with a window of " + right.value();
                /* The matches are made from both, which relates them */
                this.related(right.value(), left.value(), relation, "join it directly");
                this.times.require(List.of(left.value(), right.value()), relation);
            }
            case Step.AccumulateWindow(_, _, var input, _) -> {
                String relation = "Node " + id + " accumulates " + input + " by window";
                this.scopes.rootStreamOf(input, relation);
                this.times.require(List.of(input), relation);
            }
            case Step.Transform(_, Marker.Held<?> _, var input) -> {
                NodeId other = this.graph.requirements().get(id).getLast();
                String relation = "Node " + input + " waits for a window of " + other;
                /* Its requirement gives the relation, as for a wait without a window */
                this.related(other, input, relation, "wait for it directly");
                this.times.require(List.of(input, other), relation);
            }
            default -> {}
        }
    }

    /**
     * @param instead what to do if both run in the same stream
     */
    private Relation related(NodeId source, NodeId served, String relation, String instead)
    {
        var related = new Relation(this.scopes.rootStreamOf(source, relation), this.scopes.rootStreamOf(served, relation), false);
        if (related.source().equals(related.served()))
            throw new CompilationException(relation + ", which runs in the same stream. Only different streams relate that way: for what comes of one item, " + instead);
        return related;
    }

    private void addStop(NodeId id)
    {
        NodeId stopped = this.graph.stops().get(id);
        if (stopped == null)
            return;
        /* The step that matches the signal's values is the library's: the message names the signal */
        NodeId signal = this.graph.step(id).inputs().getFirst();
        String relation = "Stream " + stopped + " ends on a value of " + signal;
        this.relations.add(new Relation(this.scopes.rootStreamOf(signal, relation), this.scopes.rootStreamOf(stopped, relation), true));
    }

    private void addSources(NodeId id)
    {
        switch (this.graph.step(id)) {
            case Step.Generate _ when this.scopes.of(id).size() == 1 -> this.sources.put(id, List.of());
            case Step.Match _, Step.AccumulateWindow _ -> this.sources.put(id, this.graph.step(id).inputs().stream()
                .map(input -> this.scopes.of(input).getFirst())
                .toList()
            );
            default -> {}
        }
    }

    /**
     * A step that waits for another stream relates its own to it.
     */
    void addWaits(Map<NodeId, List<Requirement>> requirements)
    {
        requirements.forEach((id, required) -> {
            for (Requirement requirement : required)
            {
                if (requirement instanceof Requirement.Passed(_, var generator, _))
                    this.relations.add(new Relation(generator, this.scopes.of(id).getFirst(), false));
            }
        });
    }

    List<Relation> all()
    {
        return this.relations;
    }

    /**
     * @return for each stream started once per run, those its items are made from, none if it's read
     */
    Map<NodeId, List<NodeId>> sources()
    {
        return this.sources;
    }

    /**
     * A stream made from others goes on from the one that joins, or that is accumulated: it ends after it. The one that is
     * joined with is only read: once the first has ended, and has nothing left to match, no match can come.
     */
    boolean goesOnFrom(NodeId stream, NodeId other)
    {
        NodeId current = stream;
        while (!current.equals(other) && !this.sources.get(current).isEmpty())
            current = this.sources.get(current).getFirst();
        return current.equals(other);
    }

    /**
     * @return for each related stream's generator, the one that stands for its group: the earliest discovered among the
     *         streams it is related to, or made from, directly or not
     */
    Map<NodeId, NodeId> groups()
    {
        List<Relation> links = new ArrayList<>(this.relations);
        this.sources.forEach((stream, from) -> from.forEach(source -> links.add(new Relation(source, stream, false))));

        var rank = this.graph.rank();
        Map<NodeId, NodeId> groups = new HashMap<>();
        for (Relation relation : links)
        {
            NodeId left = groups.computeIfAbsent(relation.source(), source -> source);
            NodeId right = groups.computeIfAbsent(relation.served(), served -> served);
            NodeId first = rank.get(left) <= rank.get(right) ? left : right;
            groups.replaceAll((_, group) -> group.equals(left) || group.equals(right) ? first : group);
        }
        return groups;
    }
}
