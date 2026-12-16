package com.noleme.flow.internal.model;

import com.noleme.flow.node.Node;

import java.util.Objects;
import java.util.Optional;

/**
 * Identifies a node of the definition graph within a compiled flow.
 *
 * @param uid the node's unique identifier
 * @param name the name given to the node, if any
 * @param label how errors and logs call it: its name, or else its kind, the line that created it, and the slice that line
 *              is in, if any
 */
public record NodeId(String uid, Optional<String> name, String label)
{
    public NodeId
    {
        Objects.requireNonNull(uid, "uid cannot be null");
        Objects.requireNonNull(name, "name cannot be null");
        Objects.requireNonNull(label, "label cannot be null");
    }

    public static NodeId of(Node node)
    {
        var name = Optional.ofNullable(node.getName());
        var label = name.orElse(node.getClass().getSimpleName()) + node.getLocation().map(location -> "(" + location + ")").orElse("#" + node.getUid());
        return new NodeId(node.getUid(), name, label);
    }

    /**
     * @param origin the slice that created the node, as errors and logs tell it
     */
    public NodeId in(String origin)
    {
        return new NodeId(this.uid, this.name, this.label + " (in " + origin + ")");
    }

    /* Written out: ids key the runtimes' maps, and the generated equals and hashCode, through the Optional, dominated their lookups in profiles */
    @Override
    public boolean equals(Object o)
    {
        return this == o || (o instanceof NodeId(var uid, var name, _) && this.uid.equals(uid) && this.name.equals(name));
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
        return this.label;
    }
}
