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

    private static RelatedItem item(long index)
    {
        return new RelatedItem(null, new Scope.Item(Scope.ROOT, GENERATOR, index));
    }

    private static Instant second(long seconds)
    {
        return Instant.ofEpochSecond(seconds);
    }
}
