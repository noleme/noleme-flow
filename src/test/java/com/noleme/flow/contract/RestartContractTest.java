package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.generator.Rewindable;
import com.noleme.flow.compiler.RunException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Streams that start over: what wasn't done comes again, and nothing is missing.
 */
@Timeout(60)
class RestartContractTest
{
    private static final Duration WINDOW = Duration.ofMillis(40);
    private static final Duration LATENESS = Duration.ofMillis(10);

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testJoinsLoseNothing(Runtimes runtime) throws Exception
    {
        for (int seed = 0; seed < 40; seed++)
        {
            var random = new Random(seed);
            var reader = new Reader(Map.of("a", events(random, 'a'), "b", events(random, 'b'), "c", events(random, 'c')), random.nextInt(6));
            int parallelism = 1 + random.nextInt(8);
            Map<String, Integer> written = new ConcurrentHashMap<>();
            Map<Long, Set<String>> totals = new ConcurrentHashMap<>();

            var a = stream(reader, "a", parallelism);
            var b = stream(reader, "b", parallelism);
            var pairs = a.join(Window.within(WINDOW, b).on(Event::key, Event::key), (left, right) -> left.name() + right.name()).setMaxParallelism(parallelism)
                .pipe(RestartContractTest::jitter)
                .sink(pair -> written.merge(pair, 1, Integer::sum));
            var latest = a.join(Window.before(WINDOW, b).latest().on(Event::key, Event::key), (left, right) -> left.name() + ">" + right.map(Event::name).orElse(""))
                .sink(found -> written.merge(found, 1, Integer::sum));
            var all = a.join(Window.before(WINDOW, b).all().on(Event::key, Event::key), (left, rights) -> left.name() + ">>" + rights.stream().map(Event::name).toList())
                .sink(found -> written.merge(found, 1, Integer::sum));
            var total = a.accumulate(Window.tumbling(WINDOW), (Instant start, Collection<Event> events) -> Map.entry(start.toEpochMilli(), new TreeSet<>(events.stream().map(Event::name).toList())))
                /* After a restart, a window may come again with only a part of its items: the first one has all of them */
                .sink(window -> totals.putIfAbsent(window.getKey(), window.getValue()));
            /* A stream that isn't related to the others */
            var alone = Flow.stream(() -> reader.read("c")).setMaxParallelism(parallelism).pipe(RestartContractTest::jitterEvent).sink(event -> written.merge(event.name(), 1, Integer::sum));
            runtime.run(pairs, latest, all, total, alone);

            var expected = new HashSet<String>();
            var windows = new HashMap<Long, Set<String>>();
            for (Event left : reader.events("a"))
            {
                Event last = null;
                var before = new ArrayList<Event>();
                for (Event right : reader.events("b"))
                {
                    if (!left.key().equals(right.key()))
                        continue;
                    if (Math.abs(left.time() - right.time()) <= WINDOW.toMillis())
                        expected.add(left.name() + right.name());
                    if (right.time() > left.time() || right.time() < left.time() - WINDOW.toMillis())
                        continue;
                    before.add(right);
                    if (last == null || right.time() >= last.time())
                        last = right;
                }
                expected.add(left.name() + ">" + (last == null ? "" : last.name()));
                before.sort(Comparator.comparing(Event::time));
                expected.add(left.name() + ">>" + before.stream().map(Event::name).toList());
                windows.computeIfAbsent(Math.floorDiv(left.time(), WINDOW.toMillis()) * WINDOW.toMillis(), _ -> new TreeSet<>()).add(left.name());
            }
            reader.events("c").forEach(event -> expected.add(event.name()));
            String about = "seed " + seed + ", " + reader.restarts + " restarts";
            assertSame(expected, written.keySet(), about);
            Assertions.assertEquals(windows, totals, about);
            /* Nothing of it was left in progress when it went back */
            Assertions.assertTrue(reader.events("c").stream().allMatch(event -> written.get(event.name()) == 1), about);
            Assertions.assertTrue(reader.isAllDone(), () -> about + reader.undone());
            /* Restarts don't keep what no window can need any more from being done */
            long needed = reader.events("a").getLast().time() - WINDOW.plus(LATENESS).toMillis();
            Assertions.assertTrue(reader.topics.get("b").events.stream().skip(reader.topics.get("b").firstUndone()).allMatch(event -> event.time() >= needed), () -> about + reader.undone());
            Assertions.assertEquals(3, reader.closed.get(), about);
        }
    }

    /* The one that is ahead isn't asked until the other one has caught up, so the latter has to tell for both */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamStartsOverWhileItIsHeldBack(Runtimes runtime) throws Exception
    {
        for (String late : List.of("a", "b"))
        {
            var reader = new Reader(Map.of("a", events(new Random(1), 'a'), "b", events(new Random(2), 'b'), "c", events(new Random(3), 'c')), 3);
            Set<String> written = ConcurrentHashMap.newKeySet();
            /* The others give enough meanwhile to start over */
            var a = Flow.stream(() -> readLate(reader, "a", late)).timed(event -> Instant.ofEpochMilli(event.time()), Watermarks.bounded(LATENESS));
            var b = Flow.stream(() -> readLate(reader, "b", late)).timed(event -> Instant.ofEpochMilli(event.time()), Watermarks.bounded(LATENESS));
            runtime.run(
                a.waitFor(Window.before(WINDOW, b)).sink(event -> written.add(event.name())),
                Flow.stream(() -> reader.read("c")).sink(event -> written.add(event.name()))
            );

            Assertions.assertEquals(3, reader.restarts, late);
            Assertions.assertEquals(2 * 60, written.size(), late);
        }
    }

    private static Generator<Event> readLate(Reader reader, String topic, String late)
    {
        if (topic.equals(late))
            LockSupport.parkNanos(Duration.ofMillis(100).toNanos());
        return reader.read(topic);
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamOfAnItemStartsOverOnItsOwn(Runtimes runtime) throws Exception
    {
        Set<String> written = ConcurrentHashMap.newKeySet();
        var readers = new ConcurrentHashMap<String, Reader>();
        var names = List.of("a", "b", "c", "d").iterator();
        var topics = Flow.stream(() -> (Generator<String>) () -> names.hasNext() ? Next.item(names.next()) : Next.end()).setMaxParallelism(4);
        runtime.run(topics
            .stream(name -> readers.computeIfAbsent(name, _ -> new Reader(Map.of(name, events(new Random(name.hashCode()), name.charAt(0))), 3)).read(name)).setMaxParallelism(3)
            .pipe(RestartContractTest::jitterEvent)
            .sink(event -> written.add(event.name()))
        );

        readers.forEach((name, reader) -> {
            Assertions.assertEquals(3, reader.restarts);
            Assertions.assertTrue(written.containsAll(reader.events(name).stream().map(Event::name).toList()));
            Assertions.assertEquals(reader.events(name).size(), reader.topics.get(name).firstUndone());
            Assertions.assertEquals(1, reader.closed.get());
        });
        Assertions.assertEquals(4 * 60, written.size());
    }

    /**
     * Streams that nothing keeps waiting go on from where they are.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatIsBesideAStreamThatStartsOver(Runtimes runtime) throws Exception
    {
        var reader = new Reader(Map.of("a", events(new Random(1), 'a')), 3);
        Set<String> written = ConcurrentHashMap.newKeySet();
        var rates = new AtomicInteger();
        var ratesDone = new AtomicInteger();
        var isOver = new AtomicInteger();

        var rate = Flow.stream(() -> () -> Next.item(rates.incrementAndGet()).onDone(ratesDone::incrementAndGet));
        /* Has ended long before */
        var fixedStarts = new AtomicInteger();
        var fixed = Flow.stream(() -> new OnlyOne(fixedStarts));
        /* Tells it to end once everything came */
        var signal = Flow.stream(() -> () -> isOver.get() == 1 ? Next.item(true) : Next.<Boolean>skip());
        var a = Flow.stream(() -> new Endless(reader.read("a"), () -> isOver.set(1)));
        runtime.run(
            a.join(Window.soFar(rate), (event, last) -> event.name()).sink(written::add),
            a.join(Window.soFar(fixed), (_, only) -> only).sink(_ -> {}),
            a.until(signal, _ -> true).sink(_ -> {})
        );

        Assertions.assertEquals(3, reader.restarts);
        Assertions.assertEquals(reader.events("a").stream().map(Event::name).collect(Collectors.toSet()), written);
        Assertions.assertEquals(1, fixedStarts.get());
        /* The last one may still be read when the run ends */
        Assertions.assertTrue(rates.get() - ratesDone.get() <= 1, () -> rates + " rates, " + ratesDone + " done");
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testItemsCantCountTwice(Runtimes runtime)
    {
        var reader = new Reader(Map.of("a", events(new Random(1), 'a')), 0);
        assertRefused("accumulated whole", () -> runtime.run(Flow.stream(() -> reader.read("a")).accumulate(Collection::size).collect()));
        Assertions.assertEquals(1, reader.closed.get());

        var other = new Reader(Map.of("a", events(new Random(1), 'a')), 0);
        assertRefused("accumulated whole", () -> runtime.run(Flow.from(() -> "a").stream(other::read).accumulate(Collection::size).collect()));

        /* Neither can what is made from them */
        var both = new Reader(Map.of("a", events(new Random(1), 'a'), "b", events(new Random(2), 'b')), 0);
        assertRefused("accumulated whole", () -> runtime.run(stream(both, "a", 1)
            .join(Window.within(WINDOW, stream(both, "b", 1)).on(Event::key, Event::key), (left, right) -> left.name() + right.name())
            .accumulate(Collection::size)
            .collect()
        ));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testItsMatchesMustComeAgainToo(Runtimes runtime)
    {
        var reader = new Reader(Map.of("a", events(new Random(1), 'a')), 0);
        var events = events(new Random(2), 'b').iterator();
        var plain = Flow.stream(() -> (Generator<Event>) () -> events.hasNext() ? Next.item(events.next()) : Next.end()).timed(event -> Instant.ofEpochMilli(event.time()), Watermarks.bounded(LATENESS));
        assertRefused("isn't Rewindable", () -> runtime.run(stream(reader, "a", 1)
            .join(Window.within(WINDOW, plain).on(Event::key, Event::key), (left, right) -> left.name() + right.name())
            .sink(_ -> {})
        ));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testOnlyARewindableStreamStartsOver(Runtimes runtime)
    {
        assertRefused("isn't Rewindable", () -> runtime.run(Flow.stream(() -> Next::restart).sink(_ -> {})));
    }

    /* A window holds the files as their stream starts over, so their lines aren't done either */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatItsItemsStartedIsClosed(Runtimes runtime) throws Exception
    {
        var calls = new AtomicInteger();
        var open = new AtomicInteger();
        var openAtLastRestart = new AtomicInteger();
        /* The same ten files, 21 times */
        var files = Flow.stream(() -> new Rewinding(() -> {
            int call = calls.getAndIncrement();
            if (call % 11 < 10)
                return Next.item(new Event("file", "k", call % 11)).onDone(() -> {});
            if (call > 20 * 11)
                return Next.end();
            openAtLastRestart.set(open.get());
            return Next.restart();
        }));
        runtime.run(files.timed(event -> Instant.ofEpochMilli(event.time()), Watermarks.bounded(LATENESS))
            .stream(_ -> new Lines(open))
            .accumulate(Collection::size)
            .accumulate(Window.tumbling(Duration.ofHours(1)), (_, sizes) -> sizes.size())
            .sink(_ -> {})
        );

        Assertions.assertEquals(21 * 11, calls.get());
        Assertions.assertTrue(openAtLastRestart.get() < 100, () -> openAtLastRestart + " files are open");
        Assertions.assertEquals(0, open.get());
    }

    /* The first item ends the stream while the generator says to start over */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamThatWasEndedDoesntStartOver(Runtimes runtime) throws Exception
    {
        for (int i = 0; i < 50; i++)
        {
            var calls = new AtomicInteger();
            var stream = Flow.stream(() -> new Rewinding(() -> switch (calls.incrementAndGet()) {
                case 1 -> Next.item(new Event("a0", "k", 0));
                case 2, 3, 4, 5 -> Next.restart();
                default -> Next.end();
            })).setMaxParallelism(2);
            runtime.run(stream.until(stream, _ -> true));

            Assertions.assertTrue(calls.get() <= 2, () -> "called " + calls + " times");
        }
    }

    /* The end of one can't wait for the other here, so its items would be missing */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamCantStartOverOnceARelatedOneHasEnded(Runtimes runtime)
    {
        var hasEnded = new CountDownLatch(1);
        var first = events(new Random(1), 'a').iterator();
        var ending = Flow.stream(() -> new Rewinding(() -> {
            if (first.hasNext())
                return Next.item(first.next());
            hasEnded.countDown();
            return Next.end();
        })).timed(event -> Instant.ofEpochMilli(event.time()), Watermarks.bounded(LATENESS));
        var other = events(new Random(2), 'b').iterator();
        var starting = Flow.stream(() -> new Rewinding(() -> {
            if (hasEnded.getCount() == 0)
                return Next.restart();
            return other.hasNext() ? Next.item(other.next()) : Next.skip();
        })).timed(event -> Instant.ofEpochMilli(event.time()), Watermarks.bounded(LATENESS));
        assertRefused("has ended", () -> runtime.run(starting
            .join(Window.within(WINDOW, ending).on(Event::key, Event::key), (left, right) -> left.name() + right.name())
            .sink(_ -> {})
        ));
    }

    /* Payments only serve orders, which an item ended: nobody needs what comes of them, and their generator never said that they were over */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamStartsOverOnceTheRunEndedARelatedOne(Runtimes runtime) throws Exception
    {
        var isPaymentOver = new AtomicBoolean();
        var hasRestarted = new AtomicBoolean();
        var shipped = ConcurrentHashMap.<String>newKeySet();
        var orders = Flow.stream(() -> new Rewinding(counting("order")));
        var payments = inOrder(Flow.stream(() -> new Closing(counting("payment"), () -> isPaymentOver.set(true))));
        var shipment = counting("shipment");
        var shipments = inOrder(Flow.stream(() -> new Rewinding(() -> {
            if (shipped.size() < 5)
                return shipment.next();
            if (!isPaymentOver.get())
                return Next.skip();
            return hasRestarted.compareAndSet(false, true) ? Next.restart() : Next.end();
        })));
        var timed = inOrder(orders);
        orders.until(timed, order -> order.time() == 2);

        runtime.run(
            timed.waitFor(Window.before(Duration.ZERO, shipments)).join(Window.latest(payments), (order, _) -> order).sink(_ -> {}),
            shipments.sink(event -> shipped.add(event.name()))
        );

        Assertions.assertTrue(hasRestarted.get());
        Assertions.assertEquals(5, shipped.size());
    }

    private static Generator<Event> counting(String name)
    {
        var next = new AtomicInteger();
        return () -> Next.item(new Event(name + next, "k", next.getAndIncrement()));
    }

    private static FlowOut<Event> inOrder(FlowOut<Event> events)
    {
        return events.timed(event -> Instant.ofEpochMilli(event.time()), Watermarks.bounded(Duration.ZERO));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAFailureToRewind(Runtimes runtime)
    {
        assertRefused("no way back", () -> runtime.run(Flow.stream(() -> new Stuck()).sink(_ -> {})));
    }

    private static void assertRefused(String why, Executable run)
    {
        var refusal = Assertions.assertThrows(RunException.class, run);
        Assertions.assertTrue(refusal.getCause().getMessage().contains(why), refusal.getCause()::getMessage);
    }

    private static void assertSame(Set<String> expected, Set<String> actual, String about)
    {
        var missing = new TreeSet<>(expected);
        missing.removeAll(actual);
        var wrong = new TreeSet<>(actual);
        wrong.removeAll(expected);
        Assertions.assertTrue(missing.isEmpty() && wrong.isEmpty(), () -> about + ": missing " + missing + ", wrong " + wrong);
    }

    private static FlowOut<Event> stream(Reader reader, String topic, int parallelism)
    {
        return Flow.stream(() -> reader.read(topic)).setMaxParallelism(parallelism).pipe(RestartContractTest::jitterEvent).timed(event -> Instant.ofEpochMilli(event.time()), Watermarks.bounded(LATENESS));
    }

    private static List<Event> events(Random random, char topic)
    {
        var events = new ArrayList<Event>();
        long time = 1000;
        for (int i = 0; i < 60; i++)
        {
            /* Distinct times, so that the last one is never in doubt */
            time += 1 + random.nextInt(8);
            events.add(new Event(topic + "" + i, "k" + random.nextInt(3), time * 10 / 10));
        }
        /* Out of order, within the lateness */
        for (int i = 0; i + 1 < events.size(); i++)
        {
            if (random.nextInt(4) == 0 && events.get(i + 1).time() - events.get(i).time() < LATENESS.toMillis())
                events.add(i, events.remove(i + 1));
        }
        return List.copyOf(events);
    }

    private static Event jitterEvent(Event event) throws InterruptedException
    {
        jitter(event.name());
        return event;
    }

    private static String jitter(String name) throws InterruptedException
    {
        if (name.hashCode() % 11 == 0)
            Thread.sleep(0, ThreadLocalRandom.current().nextInt(200_000));
        return name;
    }

    private record Event(String name, String key, long time) {}

    private static final class OnlyOne implements Generator<String>
    {
        private final Iterator<Next<String>> all = List.of(Next.item("only"), Next.<String>end()).iterator();

        OnlyOne(AtomicInteger starts)
        {
            starts.incrementAndGet();
        }

        @Override
        public Next<String> next()
        {
            /* Fails if it's asked after its end */
            return this.all.next();
        }
    }

    /**
     * Two lines of a file, to acknowledge.
     */
    private static final class Lines implements Generator<Integer>, AutoCloseable
    {
        private final AtomicInteger open;
        private int next;

        Lines(AtomicInteger open)
        {
            this.open = open;
            this.open.incrementAndGet();
        }

        @Override
        public Next<Integer> next()
        {
            return this.next == 2 ? Next.end() : Next.item(this.next++).onDone(() -> {});
        }

        @Override
        public void close()
        {
            this.open.decrementAndGet();
        }
    }

    private static final class Stuck implements Generator<String>, Rewindable
    {
        @Override
        public Next<String> next()
        {
            return Next.restart();
        }

        @Override
        public void rewind()
        {
            throw new IllegalStateException("no way back");
        }
    }

    /**
     * Can be told to go back, and doesn't.
     */
    private record Rewinding(Generator<Event> events) implements Generator<Event>, Rewindable
    {
        @Override
        public Next<Event> next() throws Exception
        {
            return this.events.next();
        }

        @Override
        public void rewind() {}
    }

    private record Closing(Generator<Event> events, Runnable onClose) implements Generator<Event>, Rewindable, AutoCloseable
    {
        @Override
        public Next<Event> next() throws Exception
        {
            return this.events.next();
        }

        @Override
        public void rewind() {}

        @Override
        public void close()
        {
            this.onClose.run();
        }
    }

    /**
     * Has nothing for a while where the other one ends, as a topic does.
     */
    private record Endless(Generator<Event> events, Runnable onEnd) implements Generator<Event>, Rewindable
    {
        @Override
        public Next<Event> next() throws Exception
        {
            var next = this.events.next();
            if (!(next instanceof Next.End<Event>))
                return next;
            this.onEnd.run();
            return Next.skip();
        }

        @Override
        public void rewind() throws Exception
        {
            ((Rewindable) this.events).rewind();
        }
    }

    /**
     * Stands for a reader that shares its topics: at times, they are taken from it, then given back from the first record
     * that isn't done. Nothing is given until each of its streams has started over.
     */
    private static final class Reader
    {
        private final Map<String, Topic> topics = new HashMap<>();
        private final int restartsWanted;
        private int given;
        private int restarts;
        private final AtomicInteger closed = new AtomicInteger();

        private static final class Topic
        {
            final List<Event> events;
            /* Of the current assignment: a record that was given before it doesn't count */
            Set<Integer> done = new HashSet<>();
            int first;
            int next;
            boolean isStarted;
            boolean isStartingOver;

            Topic(List<Event> events)
            {
                this.events = events;
            }

            int firstUndone()
            {
                int i = this.first;
                while (this.done.contains(i))
                    i++;
                return i;
            }
        }

        Reader(Map<String, List<Event>> events, int restartsWanted)
        {
            events.forEach((name, list) -> this.topics.put(name, new Topic(list)));
            this.restartsWanted = restartsWanted;
        }

        List<Event> events(String topic)
        {
            return this.topics.get(topic).events;
        }

        synchronized boolean isAllDone()
        {
            /* Once a has ended, nothing needs b: it stops where it is */
            return Stream.of("a", "c").map(this.topics::get).allMatch(topic -> topic.firstUndone() == topic.events.size());
        }

        synchronized String undone()
        {
            var undone = new StringBuilder();
            this.topics.forEach((name, topic) -> {
                for (int i = topic.first; i < topic.events.size(); i++)
                {
                    if (!topic.done.contains(i))
                        undone.append(' ').append(topic.events.get(i));
                }
            });
            return undone.toString();
        }

        Generator<Event> read(String name)
        {
            return new Reading(this, this.topics.get(name));
        }

        synchronized Next<Event> next(Topic topic)
        {
            /* It may be joined with one that has to start over, and isn't asked before it */
            topic.isStartingOver |= !topic.isStarted && this.topics.values().stream().anyMatch(one -> one.isStartingOver);
            topic.isStarted = true;
            if (topic.isStartingOver)
                return Next.restart();
            if (this.topics.values().stream().anyMatch(one -> one.isStartingOver))
                return Next.skip();
            /* The end only comes once no topic can be taken any more */
            if (topic.next == topic.events.size())
                return this.restarts == this.restartsWanted ? Next.end() : this.restart();

            int index = topic.next++;
            if (++this.given % 37 == 0 && this.restarts < this.restartsWanted)
                this.restart();
            var done = topic.done;
            return Next.item(topic.events.get(index)).onDone(() -> this.done(done, index));
        }

        private Next<Event> restart()
        {
            this.restarts++;
            this.topics.values().stream().filter(topic -> topic.isStarted).forEach(topic -> topic.isStartingOver = true);
            return Next.skip();
        }

        private synchronized void rewind(Topic topic)
        {
            topic.first = topic.firstUndone();
            topic.next = topic.first;
            topic.done = new HashSet<>();
            topic.isStartingOver = false;
        }

        private synchronized void done(Set<Integer> done, int index)
        {
            done.add(index);
        }

        private record Reading(Reader reader, Topic topic) implements Generator<Event>, Rewindable, AutoCloseable
        {
            @Override
            public Next<Event> next()
            {
                return this.reader.next(this.topic);
            }

            @Override
            public void rewind()
            {
                this.reader.rewind(this.topic);
            }

            @Override
            public void close()
            {
                this.reader.closed.incrementAndGet();
            }
        }
    }
}
