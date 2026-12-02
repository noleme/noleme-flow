package com.noleme.flow.internal;

import com.noleme.flow.node.Node;

import java.util.Objects;
import java.util.Optional;

/**
 * Identifies a node of the definition graph within a compiled flow.
 *
 * @param uid the node's unique identifier
 * @param name the name given to the node, if any
 */
public record NodeId(String uid, Optional<String> name)
{
    public NodeId
    {
        Objects.requireNonNull(uid, "uid cannot be null");
        Objects.requireNonNull(name, "name cannot be null");
    }

    public static NodeId of(Node node)
    {
        return new NodeId(node.getUid(), Optional.ofNullable(node.getName()));
    }

    /* Written out: ids key the runtimes' maps, and the generated equals and hashCode, through the Optional, dominated their lookups in profiles */
    @Override
    public boolean equals(Object o)
    {
        return this == o || (o instanceof NodeId(var uid, var name) && this.uid.equals(uid) && this.name.equals(name));
    }

    /* The uid identifies the node on its own */
    @Override
    public int hashCode()
    {
        return this.uid.hashCode();
    }

    @Override
    public String toString()
    {
        return this.name.map(n -> n + "#" + this.uid).orElse("#" + this.uid);
    }
}
