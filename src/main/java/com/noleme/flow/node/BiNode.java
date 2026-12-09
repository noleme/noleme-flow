package com.noleme.flow.node;

import com.noleme.flow.Join;
import com.noleme.flow.Window;
import com.noleme.flow.stream.StreamJoin;

import java.util.List;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public abstract sealed class BiNode extends AbstractNode permits Join, StreamJoin
{
    private final Node upstream1;
    private final Node upstream2;
    /* Generated for optimization purposes */
    private final List<Node> upstreamList;

    /**
     *
     * @param upstream1
     * @param upstream2
     */
    public BiNode(Node upstream1, Node upstream2)
    {
        this.upstream1 = upstream1;
        this.upstream2 = upstream2;
        base(this.upstream1).downstream.add(this);
        base(this.upstream2).downstream.add(this);
        this.upstreamList = List.of(upstream1, upstream2);
        this.require(this.upstream1);
        this.require(this.upstream2);
    }

    /**
     * Takes the last value of another stream as its second input: it isn't downstream of that stream, only related to it.
     */
    protected BiNode(Node upstream, Window.LastValue last)
    {
        this.upstream1 = upstream;
        this.upstream2 = last.other();
        base(this.upstream1).downstream.add(this);
        this.upstreamList = List.of(this.upstream1, this.upstream2);
        this.require(this.upstream1);
        this.relate(this.upstream2);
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
    public Node getUpstream1()
    {
        return upstream1;
    }

    /**
     *
     * @return
     */
    public Node getUpstream2()
    {
        return upstream2;
    }

    @Override
    public List<Node> getUpstream()
    {
        return this.upstreamList;
    }
}
