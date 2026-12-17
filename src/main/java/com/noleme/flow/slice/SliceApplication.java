package com.noleme.flow.slice;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.internal.definition.Location;

import java.util.Optional;
import java.util.function.Supplier;

/**
 * One application of a slice, which the nodes it created have as their origin. Applying a slice twice gives two
 * applications, told apart by identity.
 * <p>
 * It belongs to the definition, for error messages, logs and tools: no runtime reads it.
 */
@Experimental
public final class SliceApplication
{
    private final Optional<String> slice;
    private final Optional<SliceApplication> enclosing;
    private final Optional<String> location;

    private static final ScopedValue<SliceApplication> CURRENT = ScopedValue.newInstance();

    private SliceApplication(Optional<String> slice, Optional<SliceApplication> enclosing)
    {
        this.slice = slice;
        this.enclosing = enclosing;
        this.location = Location.ofSlice();
    }

    /**
     * @return the slice's name, if it has one
     */
    public Optional<String> slice()
    {
        return this.slice;
    }

    /**
     * @return the application of the slice whose definition applied this one, if any
     */
    public Optional<SliceApplication> enclosing()
    {
        return this.enclosing;
    }

    /**
     * @return the line of code that applied the slice, such as {@code Orders.java:42}, if it is known
     */
    public Optional<String> location()
    {
        return this.location;
    }

    /**
     * @return the innermost application under way on this thread, if any: the origin of a node created now
     */
    public static Optional<SliceApplication> current()
    {
        return CURRENT.isBound() ? Optional.of(CURRENT.get()) : Optional.empty();
    }

    /**
     * Runs a slice's definition as a new application, within the current one if there is one.
     */
    static <O> O run(Optional<String> slice, Supplier<O> definition)
    {
        return ScopedValue.where(CURRENT, new SliceApplication(slice, current())).call(definition::get);
    }
}
