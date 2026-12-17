package com.noleme.flow.internal.definition;

import com.noleme.flow.Flow;
import com.noleme.flow.node.Node;
import com.noleme.flow.slice.Slice;
import com.noleme.flow.slice.SliceApplication;

import java.lang.reflect.RecordComponent;
import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Finds the line of code that creates a node, or applies a slice, such as {@code Orders.java:42}.
 */
public final class Location
{
    private static final StackWalker WALKER = StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE);
    private static final Set<Class<?>> OWN = Set.of(Location.class, Flow.class, Slice.class, SliceApplication.class);

    private Location() {}

    /**
     * @return the first caller that isn't a node, nor {@link Flow}: these create nodes for others
     */
    public static Optional<String> ofNode()
    {
        return find(caller -> !isOwn(caller));
    }

    /**
     * @return the first caller that isn't one of those, nor a record of nodes, as slices take and return: it may have a
     *         method that applies one to itself
     */
    public static Optional<String> ofSlice()
    {
        return find(caller -> !isOwn(caller) && !holdsNodes(caller));
    }

    private static Optional<String> find(Predicate<Class<?>> isLookedFor)
    {
        return WALKER.walk(frames -> frames
            .filter(frame -> isLookedFor.test(frame.getDeclaringClass()))
            .findFirst()
            .filter(frame -> frame.getFileName() != null && frame.getLineNumber() > 0)
            .map(frame -> frame.getFileName() + ":" + frame.getLineNumber())
        );
    }

    private static boolean isOwn(Class<?> caller)
    {
        return Node.class.isAssignableFrom(caller) || OWN.contains(caller);
    }

    private static boolean holdsNodes(Class<?> caller)
    {
        return caller.isRecord() && Arrays.stream(caller.getRecordComponents())
            .map(RecordComponent::getType)
            .anyMatch(Node.class::isAssignableFrom)
        ;
    }
}
