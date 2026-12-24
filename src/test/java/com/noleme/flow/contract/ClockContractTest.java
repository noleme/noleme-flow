package com.noleme.flow.contract;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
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
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A runtime that is given a clock takes the time from it alone: a test decides when a stream has been quiet for long.
 */
class ClockContractTest
{
    private static final Instant NINE = Instant.parse("2026-12-22T09:00:00Z");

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

    /* Payments are rare. An order isn't unpaid as soon as they're quiet, only once its half hour went by, whether another order follows or not */
    @ParameterizedTest
    @EnumSource(Timed.class)
    void testNothingCameWithinAWindow(Timed timed) throws Exception
    {
        for (boolean isLastOrder : List.of(true, false))
        {
            var now = new AtomicReference<>(NINE);
            var said = new ConcurrentHashMap<String, Duration>();
            var orders = live(now, isLastOrder ? List.of(at("paid", 0), at("unpaid", 60)) : List.of(at("paid", 0), at("unpaid", 60), at("next", 75)));
            var payments = live(now, List.of(at("old", -30), at("paid", 10)));

            var reminders = orders.join(Window.after(Duration.ofMinutes(30), payments).latest().on(Event::key, Event::key), (order, payment) -> {
                said.put(order.key + " " + payment.isPresent(), Duration.between(order.time, now.get()));
                return order;
            });
            /* On one thread, neither generator gets more than a call ahead: each call moves the clock, and an order goes on once its stream's is back */
            try (var worker = Executors.newSingleThreadExecutor()) {
                timed.compile(now::get, ParallelOptions.of(Concurrency.Strategy.UNBOUNDED, () -> worker), reminders.sink(_ -> {})).run();
            }

            Assertions.assertTrue(said.containsKey("paid true"), said::toString);
            var unpaid = said.get("unpaid false");
            Assertions.assertTrue(unpaid.compareTo(Duration.ofMinutes(30)) > 0 && unpaid.compareTo(Duration.ofMinutes(35)) < 0, said::toString);
        }
    }

    /* Nobody knows yet whether the order is paid: the next run does, and this one ends, although payments may come for ever */
    @ParameterizedTest
    @EnumSource(Timed.class)
    void testAStreamThatStoppedDoesntWaitForAQuietOne(Timed timed) throws Exception
    {
        var now = new AtomicReference<>(NINE);
        var done = new AtomicBoolean();
        var said = new ConcurrentHashMap<String, Duration>();
        int[] calls = { 0 };
        var orders = Flow.stream(() -> () -> calls[0]++ == 0 ? Next.item(at("a", 0)).onDone(() -> done.set(true)) : Next.<Event>stop()).timed(Event::time, Watermarks.bounded(Duration.ZERO));
        var payments = Flow.stream(() -> () -> {
                now.updateAndGet(before -> before.plusSeconds(10));
                return Next.<Event>skip();
            })
            .timed(Event::time, Watermarks.bounded(Duration.ZERO).idleAfter(Duration.ofMinutes(1)))
        ;
        timed.compile(now::get, orders.join(Window.after(Duration.ofMinutes(30), payments).latest().on(Event::key, Event::key), (order, _) -> said.put(order.key, Duration.ZERO)).sink(_ -> {})).run();

        Assertions.assertEquals(Map.of(), said);
        Assertions.assertFalse(done.get());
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

    /* Gives each event at its time, until three hours went by. Asking takes some */
    private static FlowOut<Event> live(AtomicReference<Instant> now, List<Event> events)
    {
        var left = new ArrayDeque<>(events);
        return Flow.stream(() -> () -> {
                var time = now.updateAndGet(before -> before.plusSeconds(10));
                if (!left.isEmpty() && !left.peek().time.isAfter(time))
                    return Next.item(left.poll());
                return time.isAfter(NINE.plus(Duration.ofHours(3))) ? Next.end() : Next.skip();
            })
            .timed(Event::time, Watermarks.bounded(Duration.ofSeconds(30)).idleAfter(Duration.ofMinutes(1)))
        ;
    }

    private static Event at(String key, long minutes)
    {
        return new Event(key, NINE.plus(Duration.ofMinutes(minutes)));
    }

    private record Event(String key, Instant time) {}

    private enum Timed
    {
        PIPELINE,
        PARALLEL;

        FlowRuntime compile(InstantSource clock, Node... nodes)
        {
            return this.compile(clock, ParallelOptions.of(Concurrency.Strategy.UNBOUNDED), nodes);
        }

        FlowRuntime compile(InstantSource clock, ParallelOptions parallel, Node... nodes)
        {
            return switch (this) {
                case PIPELINE -> Flow.createPipeline(new PipelineOptions().withClock(clock), nodes);
                case PARALLEL -> Flow.createParallel(parallel.withClock(clock), nodes);
            };
        }
    }
}
