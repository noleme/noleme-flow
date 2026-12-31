package com.noleme.flow.node;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.FlowOut;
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
     * @throws IllegalStateException if this node only passes a value on, or if other nodes already follow it
     */
    protected void wrap(Wrapper wrapper)
    {
        Objects.requireNonNull(wrapper, "wrapper cannot be null");
        if (!this.canBeWrapped())
            throw new IllegalStateException("with(…) can't be called on " + NodeId.of(this) + ", which only passes a value on and has nothing to wrap: call it right after the step you want to wrap");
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
     * @throws IllegalStateException if this node only passes a value on, if other nodes already follow it, or if
     *                               {@code nonFatal(…)} was already called on it
     */
    @SuppressWarnings("unchecked")
    protected void absorb(Loader<? extends DeadLetter<?>> letters)
    {
        Objects.requireNonNull(letters, "letters cannot be null");
        if (!this.canFail())
            throw new IllegalStateException("nonFatal(…) can't be called on " + NodeId.of(this) + ", which only passes a value on and never fails: call it right after the step whose failures you want to handle");
        this.requireLast("nonFatal(…)");
        if (this.letters.isPresent())
            throw new IllegalStateException("nonFatal(…) was already called on " + NodeId.of(this));
        this.letters = Optional.of((Loader<DeadLetter<Object>>) letters);
    }

    /**
     * Adds an error branch to this node, which handles the failures that match and that the previous branches don't handle.
     *
     * @return the first node of the branch
     * @throws IllegalStateException if this node only passes a value on, if other nodes already follow it, if the branch would
     *                               never be used, or if it depends on the value of this same node
     */
    <I> FlowOut<DeadLetter<I>> branch(Marker.Caught<I> caught)
    {
        if (!this.canFail())
            throw new IllegalStateException("An error branch can't be added to " + NodeId.of(this) + ", which only passes a value on and never fails: call onError(…) or failures(…) right after the step whose failures you want to handle");
        this.requireLast("An error branch");
        if (this.letters.isPresent() || this.requiredBy.stream().anyMatch(other -> other instanceof Pipe<?, ?> pipe && pipe.getActor() instanceof Marker.Caught<?> earlier && earlier.covers(caught)))
            throw new IllegalStateException("This error branch of " + NodeId.of(this) + " would never be used: the previous ones, or nonFatal(…), already handle all the failures it could receive");
        if (caught.other().filter(this::equals).isPresent())
            throw new IllegalStateException("An error branch of " + NodeId.of(this) + " can't depend on the value of this same node, which doesn't have one when it fails");

        /* The branch isn't added to the downstream nodes, so that onError(…) and nonFatal(…) can still be called on this node */
        var start = new Pipe<>(caught);
        ((SimpleNode<?>) start).upstream = this;
        base(start).require(this);
        /* The condition is checked when the step of this node fails, so the other value has to be available by then */
        caught.other().ifPresent(this::require);
        return start;
    }

    /* driftSink(…) returns the node it was called on, so the next call would apply to that node and not to the sink */
    private void requireLast(String said)
    {
        if (!this.downstream.isEmpty())
            throw new IllegalStateException(said + " has to come right after the step it applies to, but " + NodeId.of(this) + " is already followed by other nodes. If it applies to a sink, use sink(…) instead of driftSink(…)");
    }

    private boolean canFail()
    {
        return switch (this) {
            case Recipient<?> _ -> false;
            case Pipe<?, ?> pipe when pipe.getActor() instanceof Marker<?> marker -> switch (marker) {
                case Marker.Timed<?> _, Marker.Otherwise<?> _ -> true;
                case Marker.Waiting<?> _, Marker.Held<?> _, Marker.Caught<?> _ -> false;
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
