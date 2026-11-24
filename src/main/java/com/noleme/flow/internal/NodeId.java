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

    @Override
    public String toString()
    {
        return this.name.map(n -> n + "#" + this.uid).orElse("#" + this.uid);
    }
}
