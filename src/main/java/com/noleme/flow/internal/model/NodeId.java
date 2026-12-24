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
 * @param tag how a listener calls it: its name, or else the type of its actor, after the path of the slices it comes from;
 *            empty if it has neither
 */
public record NodeId(String uid, Optional<String> name, String label, Optional<String> tag)
{
    public NodeId
    {
        Objects.requireNonNull(uid, "uid cannot be null");
        Objects.requireNonNull(name, "name cannot be null");
        Objects.requireNonNull(label, "label cannot be null");
        Objects.requireNonNull(tag, "tag cannot be null");
    }

    public NodeId(String uid, Optional<String> name, String label)
    {
        this(uid, name, label, name);
    }

    public static NodeId of(Node node)
    {
        return of(node, Optional.ofNullable(node.getName()));
    }

    public static NodeId of(Node node, Optional<String> tag)
    {
        var name = Optional.ofNullable(node.getName());
        var label = name.orElse(node.getClass().getSimpleName()) + node.getLocation().map(location -> "(" + location + ")").orElse("#" + node.getUid());
        return new NodeId(node.getUid(), name, label, tag);
    }

    /**
     * @param path the slices that created the node, such as {@code report#1/parse#2}
     * @param line the one that applied the outermost of them, if it's known
     */
    public NodeId in(String path, Optional<String> line)
    {
        return new NodeId(this.uid, this.name, this.label + " (in " + path + line.map(at -> ", " + at).orElse("") + ")", this.tag.map(tag -> path + "/" + tag));
    }

    /* Written out: ids key the runtimes' maps, and the generated equals and hashCode, through the Optional, dominated their lookups in profiles */
    @Override
    public boolean equals(Object o)
    {
        return this == o || (o instanceof NodeId(var uid, var name, _, _) && this.uid.equals(uid) && this.name.equals(name));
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
