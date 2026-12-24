package com.noleme.flow.internal.stream.window;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.stream.progress.RelatedStream;
import com.noleme.flow.internal.watch.Watch;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * What stays in memory of the values a window keeps.
 */
class KeptTest
{
    private static final NodeId GENERATOR = new NodeId("generator", Optional.empty(), "generator");

    private final Changes changes = new Changes(Watch.NONE);

    /* A value that never expires is replaced by the next one, and leaves nothing behind */
    @Test
    void testTheLatestValueOfAllLeavesNothingBehind()
    {
        var items = items(IntStream.range(0, 1_000).toArray());
        var kept = this.kept(new Step.Span(EventTime.FOREVER, Duration.ZERO));
        var last = items(1_000_000).getFirst();
        for (int i = 0; i < 1_000; i++)
        {
            kept.addLatest(items.get(i), true);

            kept.expire(second(i).plusNanos(1), false);
            Assertions.assertEquals(i == 0 ? List.of() : List.of(i - 1L), this.released());
            Assertions.assertEquals(Optional.of(items.get(i)), kept.latestNeededBy(last, true).map(entry -> entry.item));
            Assertions.assertEquals(0, kept.pending());
        }

        kept.expire(EventTime.COMPLETE, false);
        Assertions.assertEquals(List.of(999L), this.released());
        Assertions.assertTrue(kept.isEmpty());
    }

    /* In order of time, then as generated, whatever the order they come in */
    @Test
    void testWhatIsNeededIsInOrder()
    {
        var items = items(13, 12, 12, 12, 10, 14);
        var kept = this.kept(new Step.Span(Duration.ofSeconds(3), Duration.ofSeconds(1)));
        for (int i : List.of(3, 0, 1, 2, 5, 4))
            kept.add(items.get(i), i == 2 ? "b" : "a");

        Assertions.assertEquals(List.of(4L, 1L, 3L, 0L), neededAt(12, "a", kept));
        Assertions.assertEquals(List.of(4L, 1L, 3L, 0L, 5L), neededAt(13, "a", kept));
        Assertions.assertEquals(List.of(1L, 3L, 0L, 5L), neededAt(14, "a", kept));
        Assertions.assertEquals(List.of(), neededAt(12, "c", kept));

        /* Each goes once nothing at its time plus 3 s, or before, is to come */
        kept.expire(second(14), false);
        Assertions.assertEquals(List.of(4L), this.released());
        Assertions.assertEquals(List.of(1L, 3L, 0L, 5L), neededAt(13, "a", kept));
    }

    private Kept kept(Step.Span span)
    {
        return new Kept(new Step.Side(GENERATOR, GENERATOR), span.reversed(), this.changes);
    }

    /* The items let go of since the last call */
    private List<Long> released()
    {
        return Stream.generate(this.changes::poll)
            .takeWhile(Optional::isPresent)
            .map(change -> ((Scope.Item) ((Change.Released) change.get()).value().scope()).index())
            .toList()
        ;
    }

    private static List<Long> neededAt(int second, Object key, Kept kept)
    {
        return kept.neededBy(items(second).getFirst(), key).stream().map(entry -> entry.item.index()).toList();
    }

    /* The items of a stream, from the first one on, by their times in seconds */
    private static List<RelatedItem> items(int... seconds)
    {
        var stream = new RelatedStream(GENERATOR, Optional.empty(), InstantSource.system(), Watch.NONE);
        return IntStream.of(seconds).mapToObj(second -> stream.openAt(second(second), Optional.empty())).toList();
    }

    private static Instant second(long seconds)
    {
        return Instant.ofEpochSecond(seconds);
    }
}
