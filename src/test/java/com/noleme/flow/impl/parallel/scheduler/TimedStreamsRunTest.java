package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Pipe;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.impl.pipeline.SerialRun;
import com.noleme.flow.internal.compiler.Compiler;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiPredicate;
import java.util.function.BinaryOperator;
import java.util.function.IntFunction;
import java.util.function.Supplier;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Timed streams with random items: on the serial loop in random turns, and through the parallel scheduler with events in
 * random orders. What must come out is worked out from what was read of each stream, by definition: no watermark is followed
 * step by step, and nothing is kept or let go of.
 */
@Timeout(60)
class TimedStreamsRunTest
{
    private static final int SEEDS = 4_000;
    /* Far enough for any item, and with room to add a distance */
    private static final long COMPLETE = Long.MAX_VALUE / 2;
    private static final long NONE_YET = Long.MIN_VALUE / 2;

    /**
     * Shipments joined with labels, then accumulated by window. Shipments may wait for a third stream before the join, and
     * for the labels to be stored in another branch.
     */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void testJoinsWindowsAndWaits(boolean isParallel) throws Exception
    {
        int straddling = 0;
        int abandoned = 0;
        for (int seed = 0; seed < SEEDS; seed++)
        {
            var random = new Random(seed);
            var a = new Script("a", random, isParallel);
            var b = new Script("b", random, isParallel);
            var c = new Script("c", random, isParallel);
            long before = random.nextInt(8);
            long after = random.nextInt(8);
            long wait = random.nextInt(8);
            long size = 1 + random.nextInt(10);
            boolean waitsFirst = random.nextBoolean();
            boolean waitsForStored = random.nextBoolean();
            boolean countsLabels = random.nextInt(3) == 0;

            /* Either may be ended by a signal, on top of its own end */
            if (random.nextInt(3) == 0)
                a.signal = Optional.of(control(random));
            if (random.nextInt(3) == 0)
                b.signal = Optional.of(control(random));

            var log = new ArrayList<Event>();
            var passed = new ArrayList<Event>();
            var pairs = new ArrayList<Pair>();
            var hours = new ArrayList<Hour>();
            var counts = new ArrayList<Integer>();
            var labels = b.stream();
            var labelHours = new ArrayList<Set<Event>>();
            if (countsLabels)
                labels.accumulate(Window.tumbling(seconds(size)), (_, events) -> Set.copyOf(events)).sink(labelHours::add);
            FlowOut<Event> shipments = a.stream();
            if (waitsForStored)
            {
                var stored = labels.sink(log::add);
                shipments.waitFor(Window.within(seconds(wait), stored)).sink(log::add);
            }
            if (waitsFirst)
                shipments = shipments.waitFor(Window.within(seconds(wait), c.stream())).pipe(event -> {
                    passed.add(event);
                    return event;
                });
            var joined = shipments.join(around(before, after, labels).on(Event::key, Event::key), Pair::new).setMaxParallelism(parallelism(random, isParallel));
            joined.sink(pairs::add);
            var sink = joined.accumulate(Window.tumbling(seconds(size)), (start, matches) -> {
                counts.add(matches.size());
                return new Hour(start, matches);
            }).sink(hours::add);

            a.limits.add(new Limit(b, waitsForStored ? Math.min(before, wait) : before));
            b.limits.add(new Limit(a, after));
            if (waitsFirst)
                a.limits.add(new Limit(c, wait));

            run(sink, random, isParallel);

            /* How far each stream is where the join is: no further than the first shipment that is still waiting */
            long third = c.watermark();
            var arrived = a.read.stream().filter(event -> !waitsFirst || third > event.at + wait).toList();
            long left = a.read.stream().filter(event -> !arrived.contains(event)).findFirst().map(a::before).orElseGet(a::watermark);
            long right = b.watermark();
            if (waitsFirst)
                Assertions.assertEquals(Set.copyOf(arrived), Set.copyOf(passed));

            for (Event shipment : a.read)
            {
                if (waitsFirst)
                    a.assertAnswered(shipment, c, wait);
                if (waitsForStored)
                    a.assertAnswered(shipment, b, wait);
                if (arrived.contains(shipment) && !a.isLate(shipment))
                    a.assertAnswered(shipment, b, after);
            }

            /* Which side comes first never matters: every pair of items that aren't late is there, once */
            var expected = new HashSet<Pair>();
            for (Event shipment : arrived)
            {
                for (Event label : b.read)
                {
                    if (!a.isLate(shipment) && !b.isLate(label) && shipment.key == label.key && label.at >= shipment.at - before && label.at <= shipment.at + after)
                        expected.add(new Pair(shipment, label));
                }
            }
            Assertions.assertEquals(expected, Set.copyOf(pairs));
            Assertions.assertEquals(expected.size(), pairs.size());

            boolean complete = a.ended && arrived.size() == a.read.size() && arrived.stream().allMatch(event -> a.isLate(event) || right > event.at + after);
            long matched = complete ? COMPLETE : Math.min(left, right);
            var windows = new TreeMap<Long, List<Pair>>();
            for (Pair pair : pairs)
                windows.computeIfAbsent(Math.floorDiv(pair.at(), size) * size, _ -> new ArrayList<>()).add(pair);
            windows.keySet().removeIf(start -> start + size > matched);
            Assertions.assertEquals(windows.entrySet().stream().map(window -> new Hour(Instant.ofEpochSecond(window.getKey()), window.getValue())).toList(), hours);
            Assertions.assertEquals(windows.values().stream().mapToInt(List::size).sum(), counts.stream().mapToInt(Integer::intValue).sum());

            /* An item is done once nothing to come relates to it, and all it was part of is done */
            var pending = new ArrayList<>(pairs);
            hours.forEach(hour -> pending.removeAll(hour.pairs));
            for (Event shipment : a.read)
            {
                boolean done = arrived.contains(shipment)
                    && (a.isLate(shipment) || right > shipment.at + after)
                    && (!waitsForStored || right > shipment.at + wait)
                    && pending.stream().noneMatch(pair -> pair.shipment.equals(shipment))
                ;
                Assertions.assertEquals(done ? 1 : 0, a.done(shipment), "whether " + shipment + " is done");
            }
            for (Event label : b.read)
            {
                /* One that is late still counts if its window is open */
                long end = (Math.floorDiv(label.at, size) + 1) * size;
                boolean counted = countsLabels && end > b.before(label);
                boolean done = (b.isLate(label) || left > label.at + before) && pending.stream().noneMatch(pair -> pair.label.equals(label)) && (!counted || end <= right);
                Assertions.assertEquals(counted && end <= right ? 1 : 0, labelHours.stream().filter(hour -> hour.contains(label)).count(), "whether " + label + " is counted");
                Assertions.assertEquals(done ? 1 : 0, b.done(label), "whether " + label + " is done");
            }
            c.read.forEach(event -> Assertions.assertEquals(1, c.done(event)));

            /* A shipment goes after every label it waits for, unless one is late */
            if (waitsForStored)
            {
                for (Event shipment : a.read)
                {
                    int at = log.indexOf(shipment);
                    Assertions.assertEquals(right > shipment.at + wait, at >= 0);
                    for (Event label : b.read)
                    {
                        if (at >= 0 && !b.isLate(label) && label.at <= shipment.at + wait)
                            Assertions.assertTrue(log.indexOf(label) < at, shipment + " goes before " + label);
                    }
                }
            }
            straddling += pending.isEmpty() ? 0 : 1;
            abandoned += arrived.size() == a.read.size() ? 0 : 1;
        }
        /* The cases that matter do come up */
        Assertions.assertTrue(straddling > SEEDS / 20, "" + straddling);
        Assertions.assertTrue(abandoned > SEEDS / 20, "" + abandoned);
    }

    /**
     * The latest value is the last one in the item's window, however far the two streams are from each other, and even if the
     * item that reads it had to wait for a third one. The window has a distance and a key, or everything up to the item.
     */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void testTheLatestValue(boolean isParallel) throws Exception
    {
        int found = 0;
        for (int seed = 0; seed < SEEDS; seed++)
        {
            var random = new Random(seed);
            var a = new Script("a", random, isParallel);
            var b = new Script("b", random, isParallel);
            var c = new Script("c", random, isParallel);
            boolean isOfAll = random.nextBoolean();
            long before = isOfAll ? 1_000_000 : random.nextInt(8);
            long after = isOfAll ? 0 : random.nextInt(8);
            long wait = random.nextInt(8);
            boolean waits = random.nextBoolean();
            BiPredicate<Event, Event> isSameKey = (left, right) -> isOfAll || left.key == right.key;

            var joined = new ArrayList<Event>();
            /* By cancel, the last shipment that read it */
            var readers = new HashMap<Event, Integer>();
            FlowOut<Event> shipments = a.stream();
            var cancels = b.stream();
            a.limits.add(new Limit(b, after));
            if (waits)
            {
                a.limits.add(new Limit(c, wait));
                shipments = shipments.waitFor(Window.within(seconds(wait), c.stream()));
            }
            int[] values = { 0 };
            BiTransformer<Event, Optional<Event>, Event> check = (shipment, latest) -> {
                var expected = b.read.stream()
                    .filter(event -> !b.isLate(event) && isSameKey.test(event, shipment) && event.at >= shipment.at - before && event.at <= shipment.at + after)
                    .max(Comparator.comparing(Event::at).thenComparing(Event::index))
                ;
                /* What a late item would read may be gone */
                if (!a.isLate(shipment))
                {
                    Assertions.assertEquals(expected, latest);
                    values[0] += latest.isPresent() ? 1 : 0;
                }
                latest.ifPresent(cancel -> readers.merge(cancel, shipment.index, Math::max));
                joined.add(shipment);
                return shipment;
            };
            var checked = isOfAll
                ? shipments.join(Window.latest(cancels), check)
                : shipments.join(around(before, after, cancels).latest().on(Event::key, Event::key), check)
            ;

            run(checked.sink(_ -> {}), random, isParallel);

            for (Event shipment : a.read)
            {
                if (waits)
                    a.assertAnswered(shipment, c, wait);
                if (!waits || c.watermark() > shipment.at + wait)
                    a.assertAnswered(shipment, b, after);
            }

            /* A cancel that could still be read by an item of the next run isn't done, unless another one takes its place */
            var firstLeft = a.read.stream().filter(event -> !joined.contains(event)).findFirst();
            long left = firstLeft.map(a::before).orElseGet(a::watermark);
            for (Event cancel : b.read)
            {
                boolean past = b.isLate(cancel) || left > cancel.at + before;
                boolean replaced = b.read.stream().anyMatch(other -> !b.isLate(other) && isSameKey.test(other, cancel) && (other.at > cancel.at || other.at == cancel.at && other.index > cancel.index) && left + after >= other.at);
                /* The next run starts from the first shipment left, and goes through those after it again */
                boolean isReadAgain = firstLeft.isPresent() && readers.getOrDefault(cancel, -1) > firstLeft.get().index;
                Assertions.assertTrue(b.done(cancel) <= 1);
                if (isReadAgain)
                    Assertions.assertEquals(0, b.done(cancel), cancel + " will be read again");
                else if (past || replaced)
                    Assertions.assertEquals(1, b.done(cancel), cancel + (past ? " is past" : " is replaced"));
                else
                    Assertions.assertEquals(0, b.done(cancel), cancel + " may still be read");
            }
            a.read.forEach(event -> Assertions.assertEquals(joined.contains(event) ? 1 : 0, a.done(event)));
            found += values[0];
        }
        Assertions.assertTrue(found > SEEDS / 2, "" + found);
    }

    /* Matches are a stream like another: they join, wait and are waited for */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void testChainedWindows(boolean isParallel) throws Exception
    {
        int triples = 0;
        for (int seed = 0; seed < SEEDS; seed++)
        {
            var random = new Random(seed);
            var a = new Script("a", random, isParallel);
            var b = new Script("b", random, isParallel);
            var c = new Script("c", random, isParallel);
            /* All of them end: every combination is there in the end */
            for (Script script : List.of(a, b, c))
                script.ends = true;
            long first = random.nextInt(6);
            long second = random.nextInt(6);

            var log = new ArrayList<Object>();
            var labels = b.stream();
            var joined = a.stream().join(Window.within(seconds(first), labels).on(Event::key, Event::key), Pair::new);
            var again = joined.join(Window.within(seconds(second), c.stream()).on(pair -> pair.shipment.key, Event::key), Triple::new);
            again.sink(log::add);
            var stored = labels.sink(log::add);
            joined.waitFor(Window.within(seconds(second), stored)).sink(log::add);

            run(again, random, isParallel);

            var expected = new HashSet<Object>(b.read);
            for (Event shipment : a.read)
            {
                for (Event label : b.read)
                {
                    if (a.isLate(shipment) || b.isLate(label) || shipment.key != label.key || Math.abs(shipment.at - label.at) > first)
                        continue;
                    var pair = new Pair(shipment, label);
                    expected.add(pair);
                    for (Event other : c.read)
                    {
                        if (!c.isLate(other) && other.key == shipment.key && Math.abs(pair.at() - other.at) <= second)
                            expected.add(new Triple(pair, other));
                    }
                    for (Event before : b.read)
                    {
                        if (!b.isLate(before) && before.at <= pair.at() + second)
                            Assertions.assertTrue(log.indexOf(before) < log.indexOf(pair), pair + " goes before " + before);
                    }
                }
            }
            Assertions.assertEquals(expected, Set.copyOf(log));
            Assertions.assertEquals(expected.size(), log.size());
            triples += (int) expected.stream().filter(value -> value instanceof Triple).count();
            for (Script script : List.of(a, b, c))
                script.read.forEach(event -> Assertions.assertEquals(1, script.done(event)));
        }
        Assertions.assertTrue(triples > SEEDS / 2, "" + triples);
    }

    /* By default, streams go together, and what a window keeps doesn't grow with them */
    @Test
    void testWhatIsKeptIsBounded() throws Exception
    {
        var heap = new Heap();
        int[] most = { 0 };
        /* One an hour late, the other with ten times as many items */
        var left = endingStream(1_000, i -> new Event("a", i, 0, i * 10L));
        var right = endingStream(10_000, i -> new Event("b", i, 1, i));
        var joined = left.join(Window.within(seconds(100), right).on(Event::key, Event::key), Pair::new);
        right.sink(_ -> most[0] = Math.max(most[0], heap.size()));

        SerialRun.of(Compiler.compile(List.of(joined)), () -> heap, Optional.empty(), InstantSource.system());

        /* Twice the distance, of each */
        Assertions.assertTrue(most[0] < 250 && most[0] > 100, "" + most[0]);
        Assertions.assertEquals(0, heap.size());
    }

    /* The same in parallel, where a stream may be several items ahead, and matches wait for a place */
    @Test
    void testWhatIsKeptIsBoundedInParallel()
    {
        for (int seed = 0; seed < 5; seed++)
        {
            var random = new Random(seed);
            var left = endingStream(300, i -> new Event("a", i, 0, i * 10L));
            var right = endingStream(3_000, i -> new Event("b", i, 1, i));
            var node = left.join(Window.within(seconds(100), right).on(Event::key, Event::key), Pair::new).sink(_ -> {});
            var replay = new SchedulerReplayTest.Replay(SchedulerReplayTest.Case.checkedApart(OptionalInt.empty(), node), random::nextInt, () -> Integer.MAX_VALUE, "seed " + seed);

            replay.run();

            /* In a random order, both streams go as fast: the one with an item every 10 s is ahead, by one distance */
            Assertions.assertTrue(replay.mostHeld < 50 && replay.mostHeld > 10, "" + replay.mostHeld);
        }
    }

    /* A slow step after a join holds its streams back: what one item matches is queued, but the next ones aren't read */
    @Test
    void testMatchesDontPileUp()
    {
        for (int seed = 0; seed < 5; seed++)
        {
            var random = new Random(seed);
            var pairs = new HashSet<Pair>();
            int[] read = { 0, 0 };
            int[] most = { 0 };
            var shipments = endingStream(20, i -> new Event("a", read[0]++, 0, 0));
            var labels = endingStream(20, i -> new Event("b", read[1]++, 0, 0));
            var node = shipments.join(Window.within(seconds(1), labels).on(Event::key, Event::key), Pair::new).setMaxParallelism(2).sink(pair -> {
                pairs.add(pair);
                /* Every label matches every shipment */
                most[0] = Math.max(most[0], read[0] * read[1] - pairs.size());
            });

            new SchedulerReplayTest.Replay(SchedulerReplayTest.Case.checkedApart(OptionalInt.empty(), node), random::nextInt, () -> Integer.MAX_VALUE, "seed " + seed).run();

            Assertions.assertEquals(400, pairs.size());
            /* Those of the item each stream was at, and of the one it had just asked for */
            Assertions.assertTrue(most[0] < 80, "" + most[0]);
        }
    }

    /* With its generator ended, nothing more is to come: the last window closes. It doesn't if the generator interrupts */
    @Test
    void testOnlyACompleteStreamClosesItsLastWindow() throws Exception
    {
        for (boolean ends : List.of(true, false))
        {
            var sizes = new ArrayList<Integer>();
            int[] next = { 0 };
            var sink = timed(() -> () -> {
                    if (next[0] < 25)
                        return Next.item(new Event("a", next[0], 0, next[0]++));
                    if (ends)
                        return Next.end();
                    throw interrupt();
                })
                .accumulate(Window.tumbling(seconds(10)), (_, events) -> events.size())
                .sink(sizes::add)
            ;

            run(sink, new Random(0), false);

            Assertions.assertEquals(ends ? List.of(10, 10, 5) : List.of(10, 10), sizes);
        }
    }

    /* One value per key, once nothing can prefer an older one */
    @Test
    void testOneLatestValuePerKeyIsKept() throws Exception
    {
        var heap = new Heap();
        int[] most = { 0 };
        BiTransformer<Event, Optional<Event>, Event> measure = (event, last) -> {
            most[0] = Math.max(most[0], heap.size());
            return last.orElse(event);
        };
        for (var join : List.<BinaryOperator<FlowOut<Event>>>of(
            (events, statuses) -> events.join(Window.before(Duration.ofHours(1), statuses).latest().on(Event::key, Event::key), measure),
            (events, statuses) -> events.join(Window.before(Duration.ofHours(1), statuses).soFar().on(Event::key, Event::key), measure),
            (events, statuses) -> events.join(Window.latest(statuses), measure)
        ))
        {
            var statuses = endingStream(5_000, i -> new Event("b", i, i % 3, i));
            var sink = join.apply(endingStream(5_000, i -> new Event("a", i, i % 3, i)), statuses).sink(_ -> {});
            most[0] = 0;

            SerialRun.of(Compiler.compile(List.of(sink)), () -> heap, Optional.empty(), InstantSource.system());

            Assertions.assertTrue(most[0] > 0 && most[0] <= 12, "" + most[0]);
        }
    }

    /* A stream that only serves others ends with them, once they have no use for it: here, neither of these would */
    @Test
    void testAnEndlessStreamEndsWithWhatItServes() throws Exception
    {
        var pairs = new ArrayList<Pair>();
        int[] calls = { 0 };
        var labels = timed(() -> () -> Next.item(new Event("b", calls[0], 0, calls[0]++)));
        var sink = endingStream(10, i -> new Event("a", i, 0, i * 5L))
            .join(Window.within(seconds(10), labels).on(Event::key, Event::key), Pair::new)
            .waitFor(Window.within(seconds(50), labels))
            .sink(pairs::add)
        ;

        run(sink, new Random(0), false);

        /* Items at 0, 5 and so on until 45, with 11, 16 and 21 labels around them */
        Assertions.assertEquals(11 + 16 + 8 * 21, pairs.size());
        /* The last match is at 55: it waits for 105 to be over */
        Assertions.assertEquals(107, calls[0]);
    }

    /* What waits for a quiet stream goes on after a while, and what is kept for it is let go as the other one advances */
    @Test
    void testAnIdleStreamHoldsNothingBack() throws Exception
    {
        var clock = new Clock();
        var log = new ArrayList<String>();
        var labelsDone = new ArrayList<Long>();
        var shipmentsDone = new ArrayList<Long>();
        /* Yields at once, then nothing for 100 s, then an item again, and the last one after 20 s more */
        var quiet = Flow.stream(() -> new Generator<Event>()
            {
                private int calls;

                @Override
                public Next<Event> next()
                {
                    clock.now = clock.now.plusSeconds(1);
                    this.calls++;
                    if (this.calls == 1 || this.calls == 102 || this.calls == 122)
                        return Next.item(new Event("b", this.calls, 0, this.calls)).onDone(() -> labelsDone.add(clock.elapsed()));
                    return this.calls > 122 ? Next.end() : Next.skip();
                }
            })
            .timed(Event::time, Watermarks.bounded(Duration.ZERO).idleAfter(seconds(30)))
        ;
        int[] next = { 0 };
        var busy = Flow.stream(() -> () -> next[0] < 300 ? Next.item(new Event("a", next[0], 0, next[0]++)).onDone(() -> shipmentsDone.add(clock.elapsed())) : Next.<Event>end())
            .timed(Event::time, Watermarks.bounded(Duration.ZERO))
        ;
        busy.join(Window.within(seconds(10), quiet).on(Event::key, Event::key), Pair::new).sink(pair -> log.add(pair.shipment.at + "+" + pair.label.at));
        busy.waitFor(Window.within(seconds(5), quiet)).sink(event -> log.add(event.at + " at " + clock.elapsed()));

        SerialRun.of(Compiler.compile(List.of(busy)), Heap::new, Optional.empty(), clock);

        /* The first items match, then the stream stops being read, one distance ahead */
        Assertions.assertEquals(List.of("0+1", "1+1"), log.subList(0, 2));
        /* Idle after 30 s without an item, which lets everything that waited go */
        Assertions.assertTrue(log.contains("0 at 32"), log::toString);
        Assertions.assertFalse(log.contains("20 at 32"), log::toString);
        /* From then on, items don't wait: item 8 is read at 32 s, and one more each second, as both streams take turns */
        Assertions.assertTrue(log.contains("8 at 32"), log::toString);
        Assertions.assertTrue(log.contains("50 at 74"), log::toString);
        /* It's still there when it yields again: items are kept for as long as the other stream goes, not longer */
        Assertions.assertTrue(log.contains("92+102"), log::toString);
        Assertions.assertFalse(log.contains("91+102"), log::toString);
        /* It isn't idle any more: what comes next waits for it, until its last item */
        Assertions.assertTrue(log.contains("96 at 102"), log::toString);
        Assertions.assertTrue(log.contains("97 at 122"), log::toString);
        /* While it was idle, items were let go of once more than one distance behind the last one read, which is 77 at 101 s */
        Assertions.assertEquals(67, shipmentsDone.stream().filter(at -> at < 102).count());
        Assertions.assertEquals(300, shipmentsDone.size());
        Assertions.assertEquals(3, labelsDone.size());
    }

    /* A stream that isn't read, as it's too far ahead, may have something to give: the first empty answer after that says nothing */
    @Test
    void testAStreamHeldBackIsntIdle() throws Exception
    {
        var clock = new Clock();
        var log = new ArrayList<String>();
        /* A shipment, then nothing for 12 s, then one each second */
        int[] calls = { 0 };
        var shipments = Flow.stream(() -> () -> {
                clock.now = clock.now.plusSeconds(1);
                int call = calls[0]++;
                return call == 0 ? Next.item(new Event("a", 0, 0, 0)) : call < 13 ? Next.skip() : call < 43 ? Next.item(new Event("a", call, 0, call - 12)) : Next.<Event>end();
            })
            .timed(Event::time, Watermarks.bounded(Duration.ZERO).idleAfter(seconds(5)))
        ;
        /* It has nothing after the label at 20, while the shipments are quiet, then again as it's asked once they caught up */
        var ats = List.of(0, 20, -1, -1, -1, 24, 30, 40);
        int[] next = { 0 };
        var labels = Flow.stream(() -> () -> {
                if (next[0] == ats.size())
                    return Next.<Event>end();
                int at = ats.get(next[0]);
                /* The second empty answer comes only once the shipments are close */
                if (at < 0 && next[0] == 3 && calls[0] < 25)
                    return Next.skip();
                next[0]++;
                return at < 0 ? Next.skip() : Next.item(new Event("b", next[0], 0, at));
            })
            .timed(Event::time, Watermarks.bounded(Duration.ZERO).idleAfter(seconds(20)))
        ;
        /* The join is what holds the labels back */
        shipments.join(Window.within(seconds(3), labels).on(Event::key, Event::key), Pair::new).sink(_ -> {});
        var stored = labels.sink(label -> log.add("label " + label.at));
        var sink = shipments.waitFor(Window.within(seconds(3), stored)).sink(shipment -> log.add("shipment " + shipment.at));

        SerialRun.of(Compiler.compile(List.of(sink)), Heap::new, Optional.empty(), clock);

        Assertions.assertTrue(log.indexOf("shipment 19") > log.indexOf("label 24"), log::toString);
    }

    /* What is made from an idle stream and another goes on with the other */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void testMatchesOfAnIdleStreamGoOn(boolean isParallel) throws Exception
    {
        var clock = new Clock();
        var windows = new ArrayList<String>();
        int[] calls = { 0 };
        var quiet = Flow.stream(() -> () -> {
                clock.now = clock.now.plusSeconds(1);
                return switch (calls[0]++) {
                    case 0 -> Next.item(new Event("b", 0, 0, 5));
                    case 100 -> Next.<Event>end();
                    default -> Next.<Event>skip();
                };
            })
            .timed(Event::time, Watermarks.bounded(Duration.ZERO).idleAfter(seconds(30)))
        ;
        var shipments = endingStream(60, i -> new Event("a", i, 0, i));
        /* The windows of an idle stream are as idle as it is */
        var hourly = quiet.accumulate(Window.tumbling(Duration.ofHours(1)), (_, labels) -> labels.size());
        var waited = new ArrayList<Long>();
        shipments.waitFor(Window.within(Duration.ZERO, hourly)).sink(_ -> waited.add(clock.elapsed()));
        var sink = shipments
            .join(Window.within(seconds(3), quiet).on(Event::key, Event::key), Pair::new)
            .accumulate(Window.tumbling(seconds(10)), (_, pairs) -> pairs.size())
            .sink(size -> windows.add(size + " at " + clock.elapsed()))
        ;

        if (isParallel)
            new SchedulerReplayTest.Replay(SchedulerReplayTest.Case.checkedApart(OptionalInt.empty(), sink), new Random(0)::nextInt, () -> Integer.MAX_VALUE, "random", clock, _ -> false).run();
        else
            SerialRun.of(Compiler.compile(List.of(sink)), Heap::new, Optional.empty(), clock);

        /* The label at 5 matches shipments 2 to 8, whose window closes as the one at 10 is read, soon after the label's stream is idle */
        Assertions.assertEquals(1, windows.size());
        Assertions.assertTrue(windows.getFirst().startsWith("7 at 3") || isParallel && windows.getFirst().matches("7 at [4-9]."), windows::toString);
        /* Those before the label don't wait for it, and the others only until its stream is idle */
        Assertions.assertTrue(waited.get(4) < 30 && waited.get(5) > 30, waited::toString);
        Assertions.assertTrue(waited.get(isParallel ? 20 : 59) < 100, waited::toString);
    }

    private static Pipe<Event, Event> endingStream(int count, IntFunction<Event> item)
    {
        return timed(() -> {
            int[] next = { 0 };
            return () -> next[0] < count ? Next.item(item.apply(next[0]++)) : Next.end();
        });
    }

    private static Pipe<Event, Event> timed(Supplier<Generator<Event>> generator)
    {
        return Flow.stream(generator::get).timed(Event::time, Watermarks.bounded(Duration.ZERO));
    }

    private static void run(Node node, Random random, boolean isParallel) throws Exception
    {
        if (isParallel)
        {
            var maxConcurrency = random.nextBoolean() ? OptionalInt.empty() : OptionalInt.of(1 + random.nextInt(3));
            new SchedulerReplayTest.Replay(SchedulerReplayTest.Case.checkedApart(maxConcurrency, node), random::nextInt, () -> Integer.MAX_VALUE, "in a random order").run();
        }
        else
            SerialRun.of(Compiler.compile(List.of(node)), Heap::new, Optional.of(_ -> random.nextBoolean()), InstantSource.system());
    }

    /**
     * @return a stream that ends another with its last item
     */
    private static FlowOut<Boolean> control(Random random)
    {
        int count = random.nextInt(20);
        return Flow.stream(() -> {
            int[] next = { 0 };
            return () -> next[0] > count ? Next.end() : random.nextInt(3) == 0 ? Next.skip() : Next.item(next[0]++ == count);
        });
    }

    private static int parallelism(Random random, boolean isParallel)
    {
        return isParallel ? 1 + random.nextInt(3) : 1;
    }

    private static <T> Window.OfValues<T> around(long before, long after, FlowOut<T> other)
    {
        return new Window.OfValues<>(seconds(before), seconds(after), other);
    }

    private static Duration seconds(long seconds)
    {
        return Duration.ofSeconds(seconds);
    }

    /**
     * @param at when it happened, in seconds
     */
    private record Event(String stream, int index, int key, long at)
    {
        Instant time()
        {
            return Instant.ofEpochSecond(this.at);
        }
    }

    private record Pair(Event shipment, Event label)
    {
        long at()
        {
            return Math.max(this.shipment.at, this.label.at);
        }
    }

    private record Triple(Pair pair, Event other) {}

    /**
     * @param pairs in no order: several matches may run at once
     */
    private record Hour(Instant start, Set<Pair> pairs)
    {
        Hour(Instant start, Collection<Pair> pairs)
        {
            this(start, Set.copyOf(pairs));
        }
    }

    /**
     * A stream isn't read while it's ahead of the other one by more than that, if the other one still is.
     */
    private record Limit(Script other, long distance) {}

    private static final class Clock implements InstantSource
    {
        private Instant now = Instant.EPOCH;

        @Override
        public Instant instant()
        {
            return this.now;
        }

        long elapsed()
        {
            return this.now.getEpochSecond();
        }
    }

    /**
     * Random items, more or less in order, some of which are late. Then the stream ends, or stops.
     */
    private static final class Script
    {
        private final String name;
        private final Random random;
        private final List<Event> items = new ArrayList<>();
        private final long lateness;
        private final int parallelism;
        private boolean ends;
        private Optional<FlowOut<Boolean>> signal = Optional.empty();
        private final List<Limit> limits = new ArrayList<>();

        private final List<Event> read = new ArrayList<>();
        private final List<Event> done = new ArrayList<>();
        private boolean ended;
        private boolean stopped;
        /* Told to end by its signal, before or after it does by itself */
        private boolean halted;

        Script(String name, Random random, boolean isParallel)
        {
            this.parallelism = parallelism(random, isParallel);
            this.name = name;
            this.random = random;
            this.lateness = random.nextInt(4);
            this.ends = random.nextInt(3) > 0;
            int count = random.nextInt(14);
            long at = random.nextInt(10) - 5;
            for (int i = 0; i < count; i++)
            {
                at += random.nextInt(5);
                this.items.add(new Event(name, i, random.nextInt(2), at - random.nextInt(6)));
            }
        }

        FlowOut<Event> stream()
        {
            var stream = Flow.stream(() -> this::next).setMaxParallelism(this.parallelism).name(this.name);
            this.signal.ifPresent(control -> stream.until(control, isLast -> {
                this.halted |= isLast;
                return isLast;
            }));
            return stream
                .timed(Event::time, Watermarks.bounded(seconds(this.lateness)))
            ;
        }

        private Next<Event> next()
        {
            /* With several items at once, some may not have told their time */
            for (Limit limit : this.parallelism == 1 ? this.limits : List.<Limit>of())
                Assertions.assertTrue(limit.other.isOver() || this.watermark() <= limit.other.watermark() + limit.distance, () -> this.name + " is read too far ahead of " + limit.other.name);
            if (this.random.nextInt(4) == 0)
                return Next.skip();
            if (this.read.size() < this.items.size())
            {
                var item = this.items.get(this.read.size());
                this.read.add(item);
                return Next.item(item).onDone(() -> this.done.add(item));
            }
            if (!this.ends)
            {
                this.stopped = true;
                throw interrupt();
            }
            this.ended = true;
            return Next.end();
        }

        boolean isOver()
        {
            return this.ended || this.stopped || this.halted;
        }

        /**
         * Unless it was told to end, whatever was read of a stream gets its answer from those that serve it, as long as they
         * have one to give.
         */
        void assertAnswered(Event item, Script other, long distance)
        {
            if (!this.halted)
                Assertions.assertTrue(other.isOver() || other.watermark() > item.at + distance, () -> other.name + " ended before it was past " + item);
        }

        long done(Event item)
        {
            return this.done.stream().filter(item::equals).count();
        }

        long watermark()
        {
            return this.ended ? COMPLETE : this.watermark(this.read);
        }

        /**
         * @return how far the stream was before that item
         */
        long before(Event item)
        {
            return this.watermark(this.read.subList(0, item.index));
        }

        boolean isLate(Event item)
        {
            return item.at < this.before(item);
        }

        private long watermark(List<Event> events)
        {
            return events.stream().mapToLong(Event::at).max().orElse(NONE_YET) - (events.isEmpty() ? 0 : this.lateness);
        }
    }
}
