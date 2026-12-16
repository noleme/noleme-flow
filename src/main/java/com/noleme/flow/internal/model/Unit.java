package com.noleme.flow.internal.model;

import java.util.List;
import java.util.stream.Stream;

/**
 * An element of a compiled flow's order: a single step, a stream segment that runs as one unit, or a group of segments
 * that run together.
 */
public sealed interface Unit
{
    /**
     * @return every segment of the order, nested ones included, each before those it holds
     */
    static Stream<Segment> segments(List<? extends Unit> units)
    {
        return units.stream().flatMap(unit -> switch (unit) {
            case Single _ -> Stream.empty();
            case Segment segment -> Stream.concat(Stream.of(segment), segments(segment.units()));
            case Group(var segments) -> segments(segments);
        });
    }

    /**
     * @return every step of the order, a segment's generator right before the units of its items
     */
    static Stream<NodeId> steps(List<? extends Unit> units)
    {
        return units.stream().flatMap(unit -> switch (unit) {
            case Single(var step) -> Stream.of(step);
            case Segment(var generator, var inner) -> Stream.concat(Stream.of(generator), steps(inner));
            case Group(var segments) -> steps(segments);
        });
    }

    record Single(NodeId step) implements Unit {}

    /**
     * A generator and what runs once per item of its stream, in order: steps, and the segments of the streams each
     * item starts. An accumulator runs in the scope enclosing the stream it closes, so it comes after that stream's
     * segment, at the segment's level.
     *
     * @param generator the step that generates the stream's items
     * @param units what runs once per item, in an order that respects their requirements
     */
    record Segment(NodeId generator, List<Unit> units) implements Unit
    {
        public Segment
        {
            units = List.copyOf(units);
        }

        /**
         * @return the steps that run once per item of this stream, and not in a stream it starts
         */
        public List<NodeId> steps()
        {
            return this.units.stream()
                .<NodeId>mapMulti((unit, steps) -> {
                    if (unit instanceof Single(var step))
                        steps.accept(step);
                })
                .toList()
            ;
        }
    }

    /**
     * Streams of the root scope that advance together, since a step of one reads another's values without the other
     * having closed, waits for it, or ends it.
     * What any of them needs comes before the group, and what needs any of them comes after.
     *
     * @param segments two segments or more, in the order they were declared, apart from a stream made from the items of
     *                 others, which comes after them
     */
    record Group(List<Segment> segments) implements Unit
    {
        public Group
        {
            segments = List.copyOf(segments);
            if (segments.size() < 2)
                throw new IllegalArgumentException("a group holds two segments or more, got " + segments);
        }
    }
}
