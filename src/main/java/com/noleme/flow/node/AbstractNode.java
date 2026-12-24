package com.noleme.flow.node;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.Join;
import com.noleme.flow.Pipe;
import com.noleme.flow.Source;
import com.noleme.flow.Wrapper;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.internal.definition.Either;
import com.noleme.flow.internal.definition.Location;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.io.input.InputExtractor;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.slice.SliceApplication;

import java.util.*;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public abstract sealed class AbstractNode implements Node permits SimpleNode, BiNode
{
    private final String uid;
    private final Optional<SliceApplication> origin;
    private final Optional<String> location;
    protected String name;
    final List<Node> downstream;
    final List<Node> requirements;
    final List<Node> requiredBy;
    private final List<Node> related;
    private Optional<Loader<DeadLetter<Object>>> letters = Optional.empty();
    private Optional<Wrapper> wrapper = Optional.empty();

    /**
     *
     */
    public AbstractNode()
    {
        this.uid = UUID.randomUUID().toString();
        this.origin = SliceApplication.current();
        this.location = Location.ofNode();
        this.downstream = new ArrayList<>();
        this.requirements = new ArrayList<>();
        this.requiredBy = new ArrayList<>();
        this.related = new ArrayList<>();
    }

    @Override
    public String getUid()
    {
        return this.uid;
    }

    public String getName()
    {
        return this.name;
    }

    @Override
    public Optional<SliceApplication> getOrigin()
    {
        return this.origin;
    }

    @Override
    public Optional<String> getLocation()
    {
        return this.location;
    }

    @Override
    public List<Node> getDownstream()
    {
        return Collections.unmodifiableList(this.downstream);
    }

    @Override
    public List<Node> getRequirements()
    {
        return Collections.unmodifiableList(this.requirements);
    }

    @Override
    public List<Node> getRequiredBy()
    {
        return Collections.unmodifiableList(this.requiredBy);
    }

    @Override
    public List<Node> getRelated()
    {
        return Collections.unmodifiableList(this.related);
    }

    @Override
    public Optional<Loader<DeadLetter<Object>>> getLetters()
    {
        return this.letters;
    }

    @Override
    public Optional<Wrapper> getWrapper()
    {
        return this.wrapper;
    }

    /**
     * Calls this node's step through {@code wrapper}, around those it already has.
     *
     * @throws IllegalStateException if it isn't clear which step that is about, or if it has nothing to call
     */
    protected void wrap(Wrapper wrapper)
    {
        Objects.requireNonNull(wrapper, "wrapper cannot be null");
        if (!this.canBeWrapped())
            throw new IllegalStateException("with(…) is about a step that runs something, and " + NodeId.of(this) + " only passes a value on: say it right after the step it's about");
        this.requireLast("with(…)");
        this.wrapper = Optional.of(this.wrapper.map(inner -> inner.andThen(wrapper)).orElse(wrapper));
    }

    private boolean canBeWrapped()
    {
        return switch (this) {
            case Source<?> source -> !(source.getActor() instanceof InputExtractor<?>);
            case Pipe<?, ?> pipe when pipe.getActor() instanceof Marker.Timed<?> -> false;
            default -> this.canFail();
        };
    }

    /**
     * Makes the failures of this node's step not fatal.
     *
     * @throws IllegalStateException if it isn't clear which step that is about, or if it never fails
     */
    @SuppressWarnings("unchecked")
    protected void absorb(Loader<? extends DeadLetter<?>> letters)
    {
        Objects.requireNonNull(letters, "letters cannot be null");
        if (!this.canFail())
            throw new IllegalStateException("nonFatal(…) is about a step that can fail, and " + NodeId.of(this) + " only passes a value on: say it right after the step it's about");
        this.requireLast("nonFatal(…)");
        if (this.letters.isPresent())
            throw new IllegalStateException("nonFatal(…) was already said of " + NodeId.of(this));
        this.letters = Optional.of((Loader<DeadLetter<Object>>) letters);
    }

    /* driftSink(…) returns the node it's called on: what is said next would be about that one */
    private void requireLast(String said)
    {
        if (!this.downstream.isEmpty())
            throw new IllegalStateException(said + " is about " + NodeId.of(this) + ", which others follow already: say it right after the step it's about, and use sink(…) instead of driftSink(…) if it's about a sink");
    }

    private boolean canFail()
    {
        return switch (this) {
            case Recipient<?> _ -> false;
            case Pipe<?, ?> pipe when pipe.getActor() instanceof Marker<?> marker -> switch (marker) {
                case Marker.Timed<?> _, Marker.Otherwise<?> _ -> true;
                case Marker.Waiting<?> _, Marker.Held<?> _ -> false;
            };
            case Join<?, ?, ?> join -> !(join.getActor() instanceof Either<?>);
            default -> true;
        };
    }

    /**
     * Makes {@code node} wait for each of {@code others} to complete, as for inputs whose values it ignores: the
     * building block of {@code waitFor(…)}.
     *
     * @return {@code node}
     */
    protected static <N extends AbstractNode> N waitingFor(N node, Node... others)
    {
        for (Node other : others)
            node.require(Objects.requireNonNull(other, "other cannot be null"));
        return node;
    }

    /**
     * Makes this node wait for {@code other} to complete before it runs.
     */
    void require(Node other)
    {
        this.requirements.add(other);
        base(other).requiredBy.add(this);
    }

    /**
     * Relates this node and {@code other}, without either waiting for the other.
     */
    protected void relate(Node other)
    {
        this.related.add(other);
        base(other).related.add(this);
    }

    /**
     * Every node is an {@link AbstractNode}, {@link Node} being sealed: this gives access to its own lists.
     */
    static AbstractNode base(Node node)
    {
        return switch (node) {
            case AbstractNode base -> base;
        };
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;
        if (!(o instanceof Node that))
            return false;
        return this.getUid().equals(that.getUid());
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(this.uid);
    }
}
