package com.noleme.flow.internal.stream.window;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.progress.RelatedItem;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * What stays in memory of the values a window keeps.
 */
class KeptTest
{
    private static final NodeId GENERATOR = new NodeId("generator", Optional.empty(), "generator");

    /* A value that never expires is replaced by the next one, and leaves nothing behind */
    @Test
    void testTheLatestValueOfAllLeavesNothingBehind()
    {
        var kept = new Kept(new Step.Span(EventTime.FOREVER, Duration.ZERO).reversed());
        for (int i = 0; i < 1_000; i++)
        {
            kept.addLatest(item(i), true, second(i));

            Assertions.assertEquals(i == 0 ? 0 : 1, kept.expire(second(i).plusNanos(1)).size());
            Assertions.assertEquals(Optional.of(second(i)), kept.latestNeededAt(true, second(1_000_000)).map(entry -> entry.time));
            Assertions.assertEquals(0, kept.pending());
        }

        Assertions.assertEquals(List.of(second(999)), kept.expire(EventTime.COMPLETE).stream().map(entry -> entry.time).toList());
        Assertions.assertTrue(kept.isEmpty());
    }

    /* In order of time, then as generated, whatever the order they come in */
    @Test
    void testWhatIsNeededIsInOrder()
    {
        var kept = new Kept(new Step.Span(Duration.ofSeconds(3), Duration.ofSeconds(1)).reversed());
        kept.add(item(3), "a", second(12));
        kept.add(item(0), "a", second(13));
        kept.add(item(1), "a", second(12));
        kept.add(item(2), "b", second(12));
        kept.add(item(5), "a", second(14));
        kept.add(item(4), "a", second(10));

        Assertions.assertEquals(List.of(4L, 1L, 3L, 0L), indexes(kept.neededAt("a", second(12))));
        Assertions.assertEquals(List.of(4L, 1L, 3L, 0L, 5L), indexes(kept.neededAt("a", second(13))));
        Assertions.assertEquals(List.of(1L, 3L, 0L, 5L), indexes(kept.neededAt("a", second(14))));
        Assertions.assertEquals(List.of(), indexes(kept.neededAt("c", second(12))));

        /* Each goes once nothing at its time plus 3 s, or before, is to come */
        Assertions.assertEquals(List.of(4L), indexes(kept.expire(second(14))));
        Assertions.assertEquals(List.of(1L, 3L, 0L, 5L), indexes(kept.neededAt("a", second(13))));
    }

    private static List<Long> indexes(List<Kept.Entry> entries)
    {
        return entries.stream().map(entry -> entry.item.index()).toList();
    }

    private static RelatedItem item(long index)
    {
        return new RelatedItem(null, new Scope.Item(Scope.ROOT, GENERATOR, index));
    }

    private static Instant second(long seconds)
    {
        return Instant.ofEpochSecond(seconds);
    }
}
