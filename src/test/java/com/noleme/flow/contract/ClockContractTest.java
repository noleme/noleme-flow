package com.noleme.flow.contract;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.PipelineOptions;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.node.Node;
import com.noleme.flow.state.Codecs;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A runtime that is given a clock takes the time from it alone: a test decides when a stream has been quiet for long.
 */
class ClockContractTest
{
    /* The plans have nothing for an hour, which goes by at once */
    @ParameterizedTest
    @EnumSource(Timed.class)
    void testAQuietHour(Timed timed) throws Exception
    {
        var now = new AtomicReference<>(Instant.parse("2026-12-22T09:00:00Z"));
        var plans = Flow.stream(() -> () -> {
                now.updateAndGet(before -> before.plus(Duration.ofMinutes(10)));
                return Next.<Integer>skip();
            })
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO).idleAfter(Duration.ofHours(1)))
        ;
        int[] next = { 0 };
        var clicks = Flow.stream(() -> () -> next[0] < 3 ? Next.item(next[0]++) : Next.end())
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO))
            .join(Window.before(Duration.ofHours(1), plans).latest().on(i -> i, i -> i), (click, plan) -> click + " " + plan.isPresent())
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("0 false", "1 false", "2 false"), timed.compile(now::get, clicks).run().get(clicks));
        Assertions.assertFalse(now.get().isBefore(Instant.parse("2026-12-22T10:00:00Z")), now::toString);
    }

    /* Each option keeps the others, whichever comes first */
    @Test
    void testAClockAndAStore()
    {
        var clock = InstantSource.fixed(Instant.EPOCH);
        Codecs codecs = _ -> Optional.empty();

        for (var options : List.of(new PipelineOptions().withClock(clock).withStore(codecs), new PipelineOptions().withStore(codecs).withClock(clock)))
        {
            Assertions.assertSame(clock, options.clock());
            Assertions.assertTrue(options.storage().isPresent());
        }
        for (var options : List.of(ParallelOptions.of(Concurrency.of(3)).withClock(clock).withStore(codecs), ParallelOptions.of(Concurrency.of(3)).withStore(codecs).withClock(clock)))
        {
            Assertions.assertSame(clock, options.clock());
            Assertions.assertTrue(options.storage().isPresent());
            Assertions.assertEquals(Concurrency.of(3), options.concurrency());
        }
        Assertions.assertThrows(NullPointerException.class, () -> new PipelineOptions().withClock(null));
    }

    private enum Timed
    {
        PIPELINE,
        PARALLEL;

        FlowRuntime compile(InstantSource clock, Node... nodes)
        {
            return switch (this) {
                case PIPELINE -> Flow.createPipeline(new PipelineOptions().withClock(clock), nodes);
                case PARALLEL -> Flow.createParallel(ParallelOptions.of(Concurrency.Strategy.UNBOUNDED).withClock(clock), nodes);
            };
        }
    }
}
