package com.noleme.flow.node;

import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Source;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;
import com.noleme.flow.stream.WindowAccumulator;

import java.util.Collections;
import java.util.List;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public abstract sealed class SimpleNode<T> extends AbstractNode permits Source, Pipe, Sink, StreamGenerator, StreamAccumulator, WindowAccumulator
{
    private final T actor;
    Node upstream;

    /**
     *
     * @param actor
     */
    public SimpleNode(T actor)
    {
        super();
        this.actor = actor;
    }

    /**
     * Creates a node bound to {@code upstream} from the start.
     */
    protected SimpleNode(Node upstream, T actor)
    {
        this(actor);
        this.upstream = upstream;
        base(upstream).downstream.add(this);
        this.require(upstream);
    }

    /**
     *
     * @return
     */
    public T getActor()
    {
        return this.actor;
    }

    /**
     *
     * @param other
     */
    protected void bind(SimpleNode other)
    {
        if (other.upstream != null)
            throw new RuntimeException(
                "You are attempting an illegal binding: the other node already has an upstream binding towards "
                    + other.upstream.getClass() + "#" + other.upstream.getUid()
            );
        this.downstream.add(other);
        other.upstream = this;
        other.require(this);
    }

    /**
     *
     * @return
     */
    public Node getSimpleUpstream()
    {
        return this.upstream;
    }

    @Override
    public List<Node> getUpstream()
    {
        if (this.upstream == null)
            return Collections.emptyList();
        return Collections.singletonList(this.upstream);
    }

    @Override
    public String toString()
    {
        return super.toString()+" ("+this.actor+")";
    }
}
