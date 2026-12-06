package com.noleme.flow.internal;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Latest;
import com.noleme.flow.Pipe;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.IntFunction;
import java.util.function.Supplier;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Timed streams on the serial loop, with random items and turns. What must come out is worked out from what was read of
 * each stream, by definition: no watermark is followed step by step, and nothing is kept or let go of.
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
    @Test
    void testJoinsWindowsAndWaits() throws Exception
    {
        int straddling = 0;
        int abandoned = 0;
        for (int seed = 0; seed < SEEDS; seed++)
        {
            var random = new Random(seed);
            var a = new Script("a", random);
            var b = new Script("b", random);
            var c = new Script("c", random);
            long distance = random.nextInt(8);
            long wait = random.nextInt(8);
            long size = 1 + random.nextInt(10);
            boolean waitsFirst = random.nextBoolean();
            boolean waitsForStored = random.nextBoolean();

            var log = new ArrayList<Event>();
            var passed = new ArrayList<Event>();
            var pairs = new ArrayList<Pair>();
            var hours = new ArrayList<Hour>();
            var labels = b.stream();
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
            var joined = shipments.join(Window.within(seconds(distance), labels).on(Event::key, Event::key), Pair::new);
            joined.sink(pairs::add);
            var sink = joined.accumulate(Window.tumbling(seconds(size)), Hour::new).sink(hours::add);

            a.limits.add(new Limit(b, waitsForStored ? Math.min(distance, wait) : distance));
            b.limits.add(new Limit(a, distance));
            if (waitsFirst)
                a.limits.add(new Limit(c, wait));

            run(sink, random, InstantSource.system());

            /* How far each stream is where the join is: no further than the first shipment that is still waiting */
            long third = c.watermark();
            var arrived = a.read.stream().filter(event -> !waitsFirst || third > event.at + wait).toList();
            long left = a.read.stream().filter(event -> !arrived.contains(event)).findFirst().map(a::before).orElseGet(a::watermark);
            long right = b.watermark();
            if (waitsFirst)
                Assertions.assertEquals(Set.copyOf(arrived), Set.copyOf(passed));

            /* Which side comes first never matters: every pair of items that aren't late is there, once */
            var expected = new HashSet<Pair>();
            for (Event shipment : arrived)
            {
                for (Event label : b.read)
                {
                    if (!a.isLate(shipment) && !b.isLate(label) && shipment.key == label.key && Math.abs(shipment.at - label.at) <= distance)
                        expected.add(new Pair(shipment, label));
                }
            }
            Assertions.assertEquals(expected, Set.copyOf(pairs));
            Assertions.assertEquals(expected.size(), pairs.size());

            boolean complete = a.ended && arrived.size() == a.read.size() && arrived.stream().allMatch(event -> a.isLate(event) || right > event.at + distance);
            long matched = complete ? COMPLETE : Math.min(left, right);
            var windows = new TreeMap<Long, List<Pair>>();
            for (Pair pair : pairs)
                windows.computeIfAbsent(Math.floorDiv(pair.at(), size) * size, _ -> new ArrayList<>()).add(pair);
            windows.keySet().removeIf(start -> start + size > matched);
            Assertions.assertEquals(windows.entrySet().stream().map(window -> new Hour(Instant.ofEpochSecond(window.getKey()), window.getValue())).toList(), hours);

            /* An item is done once nothing to come relates to it, and all it was part of is done */
            var pending = new ArrayList<>(pairs);
            hours.forEach(hour -> pending.removeAll(hour.pairs));
            for (Event shipment : a.read)
            {
                boolean done = arrived.contains(shipment)
                    && (a.isLate(shipment) || right > shipment.at + distance)
                    && (!waitsForStored || right > shipment.at + wait)
                    && pending.stream().noneMatch(pair -> pair.shipment.equals(shipment))
                ;
                Assertions.assertEquals(done ? 1 : 0, a.done(shipment), "whether " + shipment + " is done");
            }
            for (Event label : b.read)
            {
                boolean done = (b.isLate(label) || left > label.at + distance) && pending.stream().noneMatch(pair -> pair.label.equals(label));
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
     * The latest value of a key is the last one read, among those within the distance, however far the two streams are from
     * each other, and even if the item that reads it had to wait.
     */
    @Test
    void testTheLatestValueOfAKey() throws Exception
    {
        int found = 0;
        for (int seed = 0; seed < SEEDS; seed++)
        {
            var random = new Random(seed);
            var a = new Script("a", random);
            var b = new Script("b", random);
            var c = new Script("c", random);
            long distance = random.nextInt(8);
            boolean waits = random.nextBoolean();

            var joined = new ArrayList<Event>();
            FlowOut<Event> shipments = a.stream();
            if (waits)
                shipments = shipments.waitFor(Window.within(seconds(random.nextInt(8)), c.stream()));
            int[] values = { 0 };
            var sink = shipments
                .join(Latest.of(Window.within(seconds(distance), b.stream()).on(Event::key, Event::key)), (shipment, latest) -> {
                    var expected = b.read.stream()
                        .filter(event -> !b.isLate(event) && event.key == shipment.key && Math.abs(event.at - shipment.at) <= distance)
                        .reduce((_, last) -> last)
                    ;
                    /* What a late item would read may be gone */
                    if (!a.isLate(shipment))
                    {
                        Assertions.assertEquals(expected, latest);
                        values[0] += latest.isPresent() ? 1 : 0;
                    }
                    joined.add(shipment);
                    return shipment;
                })
                .sink(_ -> {})
            ;

            run(sink, random, InstantSource.system());

            /* A cancel that could still be read by an item of the next run isn't done, unless a later one takes its place */
            long left = a.read.stream().filter(event -> !joined.contains(event)).findFirst().map(a::before).orElseGet(a::watermark);
            for (Event cancel : b.read)
            {
                boolean past = b.isLate(cancel) || left > cancel.at + distance;
                boolean replaced = b.read.stream().anyMatch(other -> !b.isLate(other) && other.index > cancel.index && other.key == cancel.key && other.at >= cancel.at && left > other.at - distance);
                Assertions.assertTrue(b.done(cancel) <= 1);
                if (past)
                    Assertions.assertEquals(1, b.done(cancel), cancel + " is past");
                else if (!replaced)
                    Assertions.assertEquals(0, b.done(cancel), cancel + " may still be read");
            }
            a.read.forEach(event -> Assertions.assertEquals(joined.contains(event) ? 1 : 0, a.done(event)));
            found += values[0];
        }
        Assertions.assertTrue(found > SEEDS / 2, "" + found);
    }

    /* Matches are a stream like another: they join, wait and are waited for */
    @Test
    void testChainedWindows() throws Exception
    {
        int triples = 0;
        for (int seed = 0; seed < SEEDS; seed++)
        {
            var random = new Random(seed);
            var a = new Script("a", random);
            var b = new Script("b", random);
            var c = new Script("c", random);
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

            run(again, random, InstantSource.system());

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

        new SerialLoop(Compiler.compile(List.of(joined)), () -> heap).run(Input.empty(), new OutputMap());

        /* Twice the distance, of each */
        Assertions.assertTrue(most[0] < 250 && most[0] > 100, "" + most[0]);
        Assertions.assertEquals(0, heap.size());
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

            run(sink, new Random(0), InstantSource.system());

            Assertions.assertEquals(ends ? List.of(10, 10, 5) : List.of(10, 10), sizes);
        }
    }

    /* One value per key, once nothing can prefer an older one */
    @Test
    void testOneLatestValuePerKeyIsKept() throws Exception
    {
        var heap = new Heap();
        int[] most = { 0 };
        var statuses = endingStream(5_000, i -> new Event("b", i, i % 3, i));
        var sink = endingStream(5_000, i -> new Event("a", i, i % 3, i))
            .join(Latest.of(Window.within(Duration.ofHours(1), statuses).on(Event::key, Event::key)), (event, latest) -> {
                most[0] = Math.max(most[0], heap.size());
                return event.at + latest.map(Event::at).orElse(0L);
            })
            .sink(_ -> {})
        ;

        new SerialLoop(Compiler.compile(List.of(sink)), () -> heap).run(Input.empty(), new OutputMap());

        Assertions.assertTrue(most[0] <= 12, "" + most[0]);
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

        run(sink, new Random(0), InstantSource.system());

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

        new SerialLoop(Compiler.compile(List.of(busy)), Heap::new, Optional.empty(), clock).run(Input.empty(), new OutputMap());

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

    /* What is made from an idle stream and another goes on with the other */
    @Test
    void testMatchesOfAnIdleStreamGoOn() throws Exception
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

        new SerialLoop(Compiler.compile(List.of(sink)), Heap::new, Optional.empty(), clock).run(Input.empty(), new OutputMap());

        /* The label at 5 matches shipments 2 to 8, whose window closes as the one at 10 is read, soon after the label's stream is idle */
        Assertions.assertEquals(1, windows.size());
        Assertions.assertTrue(windows.getFirst().startsWith("7 at 3"), windows::toString);
        Assertions.assertTrue(waited.getFirst() < 40 && waited.getLast() < 100, waited::toString);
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
        return Flow.stream(generator).timed(Event::time, Watermarks.bounded(Duration.ZERO));
    }

    private static void run(Node node, Random random, InstantSource clock) throws Exception
    {
        new SerialLoop(Compiler.compile(List.of(node)), Heap::new, Optional.of(_ -> random.nextBoolean()), clock).run(Input.empty(), new OutputMap());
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

    private record Hour(Instant start, Collection<Pair> pairs) {}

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
        private boolean ends;
        private final List<Limit> limits = new ArrayList<>();

        private final List<Event> read = new ArrayList<>();
        private final List<Event> done = new ArrayList<>();
        private boolean ended;
        private boolean stopped;

        Script(String name, Random random)
        {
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
            return Flow.stream(() -> this::next)
                .name(this.name)
                .timed(Event::time, Watermarks.bounded(seconds(this.lateness)))
            ;
        }

        private Next<Event> next()
        {
            for (Limit limit : this.limits)
                Assertions.assertTrue(limit.other.ended || limit.other.stopped || this.watermark() <= limit.other.watermark() + limit.distance, () -> this.name + " is read too far ahead of " + limit.other.name);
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
