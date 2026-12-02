package com.noleme.flow.node;

import java.util.*;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public abstract class AbstractNode implements Node
{
    private final String uid;
    protected String name;
    final List<Node> downstream;
    final List<Node> requirements;
    final List<Node> requiredBy;

    /**
     *
     */
    public AbstractNode()
    {
        this.uid = UUID.randomUUID().toString();
        this.downstream = new ArrayList<>();
        this.requirements = new ArrayList<>();
        this.requiredBy = new ArrayList<>();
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
    public List<Node> getDownstream()
    {
        return this.downstream;
    }

    @Override
    public List<Node> getRequirements()
    {
        return this.requirements;
    }

    @Override
    public List<Node> getRequiredBy()
    {
        return this.requiredBy;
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
        other.getRequiredBy().add(this);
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
