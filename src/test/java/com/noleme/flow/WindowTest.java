package com.noleme.flow;

import com.noleme.flow.actor.generator.Next;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The values that describe a stream's time and its windows refuse what means nothing.
 */
class WindowTest
{
    private static final Duration NEGATIVE = Duration.ofMillis(-1);

    @Test
    void testDistances()
    {
        var stream = Flow.stream(() -> Next::<Integer>end);
        var sink = stream.sink(_ -> {});

        assertThrows(IllegalArgumentException.class, () -> Window.within(NEGATIVE, stream));
        assertThrows(IllegalArgumentException.class, () -> Window.within(NEGATIVE, sink));
        assertThrows(NullPointerException.class, () -> Window.within(null, stream));
        assertThrows(NullPointerException.class, () -> Window.within(Duration.ZERO, (Sink<?>) null));
        assertDoesNotThrow(() -> Window.within(Duration.ZERO, stream));
        assertThrows(NullPointerException.class, () -> Window.within(Duration.ZERO, stream).on(i -> i, null));
        assertThrows(NullPointerException.class, () -> Window.within(Duration.ZERO, stream).on(null, i -> i));
    }

    @Test
    void testSizes()
    {
        assertThrows(IllegalArgumentException.class, () -> Window.tumbling(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> Window.tumbling(NEGATIVE));
        assertThrows(NullPointerException.class, () -> Window.tumbling(null));
    }

    @Test
    void testWatermarks()
    {
        assertThrows(IllegalArgumentException.class, () -> Watermarks.bounded(NEGATIVE));
        assertThrows(NullPointerException.class, () -> Watermarks.bounded(null));
        assertThrows(IllegalArgumentException.class, () -> Watermarks.bounded(Duration.ZERO).idleAfter(Duration.ZERO));
        assertThrows(NullPointerException.class, () -> Watermarks.bounded(Duration.ZERO).idleAfter(null));
        assertEquals(new Watermarks(Duration.ofSeconds(1), Optional.of(Duration.ofSeconds(2))), Watermarks.bounded(Duration.ofSeconds(1)).idleAfter(Duration.ofSeconds(2)));
    }

    @Test
    void testAWindowJoinHasAMaxParallelism()
    {
        var stream = Flow.stream(() -> Next::<Integer>end);
        var joined = stream.join(Window.within(Duration.ZERO, Flow.stream(() -> Next::<Integer>end)).on(i -> i, i -> i), Integer::sum);

        assertEquals(1, joined.getMaxParallelism());
        assertEquals(4, joined.setMaxParallelism(4).getMaxParallelism());
        assertThrows(IllegalArgumentException.class, () -> joined.setMaxParallelism(0));
    }
}
