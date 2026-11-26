package com.noleme.flow.internal;

import java.util.Objects;

/**
 * A step in a scope: one execution of that step, and the value it produces.
 *
 * @param step the step
 * @param scope the scope it runs in
 */
public record Slot(NodeId step, Scope scope)
{
    public Slot
    {
        Objects.requireNonNull(step, "step cannot be null");
        Objects.requireNonNull(scope, "scope cannot be null");
    }
}
