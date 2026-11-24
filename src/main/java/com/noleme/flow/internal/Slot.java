package com.noleme.flow.internal;

import java.util.Objects;

/**
 * A step in a scope: one execution of that step, and the value it produces.
 */
public record Slot(NodeId step, Scope scope)
{
    public Slot
    {
        Objects.requireNonNull(step, "step cannot be null");
        Objects.requireNonNull(scope, "scope cannot be null");
    }
}
