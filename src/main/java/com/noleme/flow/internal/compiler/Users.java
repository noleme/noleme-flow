package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Finds the streams without a life of their own: what each of their steps gives goes to another stream, or ends one. A stream
 * with a sink or an accumulation has one, whatever waits for that, and so does one from which such a stream goes on.
 */
final class Users
{
    private final StepGraph graph;
    private final Scopes scopes;
    private final Relations relations;

    private Users(StepGraph graph, Scopes scopes, Relations relations)
    {
        this.graph = graph;
        this.scopes = scopes;
        this.relations = relations;
    }

    /**
     * @return for the generator of each stream without a life of its own, those of the streams that use it
     * @throws CompilationException if some of them only use each other: none would even start
     */
    static Map<NodeId, List<NodeId>> of(StepGraph graph, Scopes scopes, Relations relations)
    {
        return new Users(graph, scopes, relations).find();
    }

    private Map<NodeId, List<NodeId>> find()
    {
        var users = this.allUsers();
        users.keySet().removeAll(this.withLives(users));

        Set<NodeId> useless = new HashSet<>(users.keySet());
        while (useless.removeIf(stream -> !useless.containsAll(users.get(stream)))) {}
        if (!useless.isEmpty())
            throw new CompilationException("None of the streams " + this.graph.order().stream().filter(useless::contains).toList() + " would be read: each only serves another of them, through until(…) or a window. Give one of them a step of its own, such as a sink");

        Map<NodeId, List<NodeId>> sorted = new HashMap<>();
        users.forEach((stream, all) -> sorted.put(stream, all.stream().sorted(Comparator.comparing(this.graph.rank()::get)).toList()));
        return sorted;
    }

    /**
     * @return for each stream that others use, those
     */
    private Map<NodeId, Set<NodeId>> allUsers()
    {
        var sources = this.relations.sources();
        Map<NodeId, Set<NodeId>> users = new HashMap<>();
        sources.forEach((stream, from) -> from.forEach(source -> users.computeIfAbsent(source, _ -> new HashSet<>()).add(stream)));
        for (var relation : this.relations.all())
        {
            var used = users.computeIfAbsent(relation.source(), _ -> new HashSet<>());
            if (!relation.isEnd())
                used.add(relation.served());
            /* What ends a stream ends those that go on from it, even once it is over. A stream that ends itself is of no use to
               another, with what it makes or not */
            else if (!this.relations.goesOnFrom(relation.source(), relation.served()))
                sources.keySet().stream().filter(stream -> this.relations.goesOnFrom(stream, relation.served())).forEach(used::add);
        }
        return users;
    }

    /**
     * @return the streams that have a life of their own
     */
    private Set<NodeId> withLives(Map<NodeId, Set<NodeId>> users)
    {
        var sources = this.relations.sources();
        var lives = this.withEnds();
        /* Each stream before those it is made from */
        for (NodeId stream : Order.sort(sources, this.graph.rank()).reversed())
        {
            if (!lives.contains(stream) && !users.getOrDefault(stream, Set.of()).isEmpty())
                continue;
            lives.add(stream);
            if (!sources.get(stream).isEmpty())
                lives.add(sources.get(stream).getFirst());
        }
        return lives;
    }

    /**
     * @return the streams with a step whose value goes to no other stream
     */
    private Set<NodeId> withEnds()
    {
        Set<NodeId> read = new HashSet<>(this.graph.stops().keySet());
        for (NodeId id : this.graph.order())
        {
            switch (this.graph.step(id)) {
                case Step.CombineSoFar(_, _, _, var latest) -> read.add(latest);
                case Step.CombineLatestWithin(_, _, _, var latest, _, _) -> read.add(latest.key());
                default -> {}
            }
        }

        Set<NodeId> streams = new HashSet<>();
        for (NodeId id : this.graph.order())
        {
            if (this.scopes.isRoot(id))
                continue;
            var dependents = this.graph.dependents().get(id);
            boolean isLast = dependents.isEmpty() && !read.contains(id);
            boolean isAccumulated = dependents.stream().anyMatch(this.scopes::isRoot);
            if (this.graph.step(id) instanceof Step.Load || isLast || isAccumulated)
                streams.add(this.scopes.of(id).getFirst());
        }
        return streams;
    }
}
