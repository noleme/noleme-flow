package com.noleme.flow.internal.execution;

import com.noleme.flow.internal.model.NodeId;

import java.util.Objects;
import java.util.Optional;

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

    /**
     * @return the slot that stands for an item: its generator's, in the item
     */
    public static Slot of(Scope.Item item)
    {
        return new Slot(item.generator(), item);
    }

    /**
     * @return the item, if this slot stands for one
     */
    public Optional<Scope.Item> item()
    {
        return this.scope instanceof Scope.Item item && item.generator().equals(this.step) ? Optional.of(item) : Optional.empty();
    }
}
