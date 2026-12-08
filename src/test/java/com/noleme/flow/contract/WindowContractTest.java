package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Latest;
import com.noleme.flow.Pipe;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.interruption.InterruptionException;
import com.noleme.flow.stream.StreamGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Streams related by the times of their items. Minutes stand for times, and labels follow the shipments they are for.
 */
@Timeout(20)
class WindowContractTest
{
    private static final Duration TEN_MINUTES = Duration.ofMinutes(10);
    private static final Watermarks IN_ORDER = Watermarks.bounded(Duration.ZERO);

    /* What each run's generators yielded, as it was said to be done */
    private final List<Event> done = new CopyOnWriteArrayList<>();

    /* One result per match: two for b, none for c, whose label is too far, nor for the label of d */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAWindowJoin(Runtimes runtime) throws Exception
    {
        var shipments = this.timed(at("a", 0), at("b", 5), at("c", 20));
        var labels = this.timed(at("b", 1), at("a", 10), at("d", 12), at("b", 15), at("c", 31));
        var result = shipments.join(within(labels), (shipment, label) -> shipment.key + label.minute).accumulate(Set::copyOf).collect();

        Assertions.assertEquals(Set.of("b1", "a10", "b15"), runtime.run(result).get(result));
        this.assertDone(at("a", 0), at("b", 5), at("c", 20), at("b", 1), at("a", 10), at("d", 12), at("b", 15), at("c", 31));
    }

    /* A flow can run again, and its runs share nothing */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testEachRunHasItsOwnWindows(Runtimes runtime) throws Exception
    {
        var joined = this.timed(at("a", 0), at("a", 1)).join(within(this.timed(at("a", 2))), (shipment, label) -> shipment.minute + label.minute);
        var result = joined.accumulate(List::copyOf).collect();
        var flow = runtime.compile(result);

        Assertions.assertEquals(List.of(2L, 3L), flow.run().get(result));
        Assertions.assertEquals(List.of(2L, 3L), flow.run().get(result));
    }

    /* Behind the watermark, an item has no match, whatever came before. Its other steps run */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testLateItemsMatchNothing(Runtimes runtime) throws Exception
    {
        var watermarks = Watermarks.bounded(Duration.ofMinutes(5));
        var shipments = this.stream(at("in order", 10), at("a bit late", 5), at("late", 4)).timed(Event::time, watermarks);
        var labels = this.timed(at("in order", 5), at("a bit late", 5), at("late", 5));
        var seen = shipments.accumulate(List::copyOf).collect();
        var result = shipments.join(within(labels), (shipment, _) -> shipment.key).accumulate(Set::copyOf).collect();

        var output = runtime.run(seen, result);

        Assertions.assertEquals(Set.of("in order", "a bit late"), output.get(result));
        Assertions.assertEquals(3, output.get(seen).size());
        Assertions.assertEquals(6, this.done.size());
    }

    /* The result has the later time of the two, and can be related in turn */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testMatchesAreATimedStream(Runtimes runtime) throws Exception
    {
        var labelled = this.timed(at("a", 0), at("b", 50)).join(within(this.timed(at("a", 9), at("b", 55), at("b", 60))), (shipment, label) -> shipment.key + label.minute);
        var perHour = labelled.accumulate(Window.tumbling(Duration.ofHours(1)), (start, labels) -> start + " " + new HashSet<>(labels)).accumulate(List::copyOf).collect();
        var scans = this.timed(at("a", 19), at("b", 66));
        var scanned = labelled.join(Window.within(TEN_MINUTES, scans).on(label -> label.substring(0, 1), Event::key), (label, scan) -> label + "/" + scan.minute).accumulate(Set::copyOf).collect();

        var output = runtime.run(perHour, scanned);

        Assertions.assertEquals(List.of("1970-01-01T00:00:00Z " + new HashSet<>(List.of("a9", "b55")), "1970-01-01T01:00:00Z [b60]"), output.get(perHour));
        /* a9 is within ten minutes of the scan at 19, and so is b60 of the one at 66: b55 isn't, at 11 minutes from it */
        Assertions.assertEquals(Set.of("a9/19", "b60/66"), output.get(scanned));
        Assertions.assertEquals(7, this.done.size());
    }

    /* A late item counts for as long as its window is open */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWindowsAccumulate(Runtimes runtime) throws Exception
    {
        var events = this.timed(at("a", 1), at("b", 58), at("c", 57), at("d", 60), at("e", 59), at("f", 200));
        var result = events.accumulate(Window.tumbling(Duration.ofHours(1)), (start, items) -> start.getEpochSecond() / 60 + keys(items)).accumulate(List::copyOf).collect();
        var perDay = events.accumulate(Window.tumbling(Duration.ofDays(1)), (_, items) -> keys(items)).accumulate(List::copyOf).collect();

        var output = runtime.run(result, perDay);

        /* Nothing for the hours without an item, and the item at 59 comes after the one that closes its hour */
        Assertions.assertEquals(List.of("0[a, b, c]", "60[d]", "180[f]"), output.get(result));
        Assertions.assertEquals(List.of("[a, b, c, d, e, f]"), output.get(perDay));
        Assertions.assertEquals(6, this.done.size());
    }

    /* The latest cancel of the same shipment, if there is one within the distance. An item that waited for a stream finds
       everything it waited for */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheLatestValueOfAKey(Runtimes runtime) throws Exception
    {
        var cancels = this.timed(at("b", 1), at("a", 2), at("a", 3), at("a", 30));
        var shipments = this.timed(at("a", 4), at("b", 5), at("c", 6), at("a", 14));
        var result = shipments.waitFor(Window.within(TEN_MINUTES, cancels)).join(Latest.of(within(cancels)), (shipment, cancel) -> shipment.key + cancel.map(Event::minute).map(String::valueOf).orElse("-")).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of("a3", "b1", "c-", "a-"), runtime.run(result).get(result));
    }

    /* Every label up to ten minutes after a shipment is stored before the shipment goes on */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWaitingForAWindow(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        var stored = this.timed(at("l", 0), at("l", 9), at("l", 20), at("l", 30)).pipe(label -> label).sink(label -> log.add(label.key + label.minute));
        var shipments = this.timed(at("s", 0), at("s", 5), at("s", 25));
        shipments.sink(shipment -> log.add("read " + shipment.minute));
        shipments.waitFor(Window.within(TEN_MINUTES, stored)).sink(shipment -> log.add("s" + shipment.minute));

        runtime.run(shipments);

        Assertions.assertEquals(10, log.size());
        Assertions.assertTrue(log.indexOf("l9") < log.indexOf("s0"), log::toString);
        Assertions.assertTrue(log.indexOf("l9") < log.indexOf("s5"), log::toString);
        Assertions.assertTrue(log.indexOf("l30") < log.indexOf("s25"), log::toString);
        /* Its other steps don't wait */
        Assertions.assertTrue(log.indexOf("read 0") < log.indexOf("s0"), log::toString);
        Assertions.assertEquals(7, this.done.size());
    }

    /* Everything that comes after the wait does so once, whatever it is, and an interruption next to it only blocks its own */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatComesAfterAWait(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        var labels = this.timed(at("l", 0), at("l", 20), at("l", 40));
        var shipments = this.timed(at("a", 0), at("b", 1));
        var before = shipments.pipe(shipment -> shipment.key + "!");
        var interrupted = shipments.interruptIf(shipment -> shipment.key.equals("a")).pipe(Event::minute);
        var waited = shipments.waitFor(Window.within(TEN_MINUTES, labels));
        var nested = waited.stream(shipment -> numbered(shipment.key));
        nested.join(before, (item, whole) -> item + whole).sink(log::add);
        waited.join(interrupted, (shipment, minute) -> shipment.key + "@" + minute).sink(log::add);
        var result = nested.accumulate(List::copyOf).join(before, (items, whole) -> whole + items).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of("a![a1, a2]", "b![b1, b2]"), runtime.run(result).get(result));
        Assertions.assertEquals(Set.of("a1a!", "a2a!", "b1b!", "b2b!", "b@1"), Set.copyOf(log));
        Assertions.assertEquals(5, log.size());
    }

    /* Each wait of an item has its own end, and what needs several waits for the last */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnItemWaitsForSeveralStreams(Runtimes runtime) throws Exception
    {
        for (boolean isFirstSlow : new boolean[] { true, false })
        {
            var log = new CopyOnWriteArrayList<String>();
            /* The slow one goes on once what waits for the other is through */
            var slow = this.scripted(log, 1, at("slow", 30));
            var fast = this.timed(at("fast", 30));
            var shipments = this.timed(at("a", 0));
            var first = shipments.waitFor(Window.within(TEN_MINUTES, isFirstSlow ? slow : fast)).pipe(shipment -> logged(log, shipment, "first"));
            var second = shipments.waitFor(Window.within(TEN_MINUTES, isFirstSlow ? fast : slow)).pipe(shipment -> logged(log, shipment, "second"));
            first.join(second, (_, _) -> "both").sink(log::add);

            runtime.run(shipments);

            Assertions.assertEquals(isFirstSlow ? List.of("second", "first", "both") : List.of("first", "second", "both"), log);
        }
    }

    /* The steps of a stream that an item starts can wait for what the item waits for */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamStartedByAnItemThatWaits(Runtimes runtime) throws Exception
    {
        var shipments = this.timed(at("a", 0), at("b", 1));
        var waited = shipments.waitFor(Window.within(TEN_MINUTES, this.timed(at("l", 5), at("l", 30)))).pipe(shipment -> shipment.minute);
        var result = shipments.stream(shipment -> numbered(shipment.key))
            .join(waited, (item, minute) -> item + "@" + minute)
            .accumulate(List::copyOf)
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of(List.of("a1@0", "a2@0"), List.of("b1@1", "b2@1")), runtime.run(result).get(result));
    }

    /* An hourly job that stops where the topic is keeps what may still match for the next one: nothing is lost */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatIsCutShortIsLeftToTheNextRun(Runtimes runtime) throws Exception
    {
        var allShipments = List.of(at("a", 0), at("b", 55), at("c", 70), at("d", 120));
        var allLabels = List.of(at("a", 2), at("b", 62), at("c", 71), at("d", 125));
        var pairs = new CopyOnWriteArrayList<String>();
        for (long end : new long[] { 60, 120, 180 })
        {
            /* Each run reads again what the ones before it weren't done with */
            var shipments = this.stream(() -> new Script(this.done, left(allShipments, this.done, end), end < 180)).timed(Event::time, IN_ORDER);
            var labels = this.stream(() -> new Script(this.done, left(allLabels, this.done, end), end < 180)).timed(Event::time, IN_ORDER);
            var joined = shipments.join(within(labels), (shipment, label) -> shipment.key + shipment.minute + "-" + label.minute);

            runtime.run(joined.sink(pairs::add));

            if (end == 60)
            {
                /* The label at 2 is past, and so is the shipment at 0. The one at 55 isn't: its label is for the next run */
                Assertions.assertEquals(List.of("a0-2"), pairs);
                Assertions.assertEquals(Set.of(at("a", 2)), Set.copyOf(this.done));
            }
        }
        Assertions.assertEquals(Set.of("a0-2", "b55-62", "c70-71", "d120-125"), Set.copyOf(pairs));
        Assertions.assertEquals(8, Set.copyOf(this.done).size());
    }

    /* A topic that stops by itself, long before the others are read as far: what was read of it gets its answer all the same */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatWasReadGetsItsAnswer(Runtimes runtime) throws Exception
    {
        var shipments = this.stream(() -> new Script(this.done, List.of(at("a", 20), at("b", 21)), true)).timed(Event::time, IN_ORDER);
        /* These never end */
        var labels = this.slowly("a", 1).timed(Event::time, IN_ORDER);
        var cancels = this.slowly("c", 2).timed(Event::time, IN_ORDER);
        var pairs = new CopyOnWriteArrayList<String>();
        var alone = new CopyOnWriteArrayList<String>();
        var joined = shipments.join(within(labels), (shipment, label) -> shipment.key + label.minute).waitFor(cancels).sink(pairs::add);
        shipments.waitFor(Window.within(TEN_MINUTES, labels)).sink(shipment -> alone.add(shipment.key));

        runtime.run(joined);

        Assertions.assertEquals(IntStream.rangeClosed(10, 30).mapToObj(minute -> "a" + minute).collect(Collectors.toSet()), Set.copyOf(pairs));
        Assertions.assertEquals(List.of("a", "b"), alone.stream().sorted().toList());
        Assertions.assertTrue(this.done.containsAll(List.of(at("a", 20), at("b", 21))), this.done::toString);
    }

    /* The rates are endless, and end with the shipments, which are complete. The last hour isn't over for all that: its rates
       are left to the next run, not done without having been counted */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamThatNothingNeedsIsntComplete(Runtimes runtime) throws Exception
    {
        var rates = this.slowly("rate", 0).timed(Event::time, IN_ORDER);
        var counted = new CopyOnWriteArrayList<Event>();
        var hourly = rates.accumulate(Window.tumbling(Duration.ofHours(1)), (_, all) -> {
            counted.addAll(all);
            return all.size();
        });
        var sink = this.timed(at("a", 70), at("b", 140)).waitFor(hourly).sink(_ -> {});

        runtime.run(sink);

        var ratesDone = this.done.stream().filter(event -> event.key.equals("rate")).toList();
        Assertions.assertTrue(counted.containsAll(ratesDone), () -> counted.size() + " rates were counted, but " + ratesDone.size() + " are done");
        Assertions.assertTrue(ratesDone.size() >= 120, "" + ratesDone.size());
        Assertions.assertTrue(this.done.containsAll(List.of(at("a", 70), at("b", 140))));
    }

    /* Shipments that stopped by themselves, but are told to end while they wait: they are left to the next run */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStoppedStreamCanBeEndedWhereItIs(Runtimes runtime) throws Exception
    {
        var isStopped = new CopyOnWriteArrayList<String>();
        var shipments = Flow.stream(() -> {
            var script = new Script(this.done, List.of(at("a", 20)), true);
            return () -> {
                try {
                    return script.next();
                }
                catch (InterruptionException e) {
                    isStopped.add("shipments");
                    throw e;
                }
            };
        });
        var control = Flow.stream(() -> new Endless(isStopped, 1, List.of(at("halt", 0))));
        /* Just far enough not to hold the shipments back, then nothing */
        var labels = Flow.stream(() -> new Endless(isStopped, 0, List.of(at("a", 10)))).timed(Event::time, IN_ORDER);
        var sunk = new CopyOnWriteArrayList<Event>();
        var sink = shipments.until(control, _ -> true).timed(Event::time, IN_ORDER).waitFor(Window.within(TEN_MINUTES, labels)).sink(sunk::add);

        runtime.run(sink);

        Assertions.assertEquals(List.of(), sunk);
        Assertions.assertEquals(List.of(), this.done);
    }

    /* The labels end where they are too, as they only serve the shipments: they don't go on waiting for their carriers */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnEndReachesWhatServesTheStream(Runtimes runtime) throws Exception
    {
        var seen = new CopyOnWriteArrayList<String>();
        var control = Flow.stream(() -> new Endless(seen, 1, List.of(at("halt", 0))));
        var carriers = Flow.stream(() -> new Endless(seen, 0, List.of(at("carrier", 0)))).timed(Event::time, IN_ORDER);
        var labels = Flow.stream(() -> new Endless(seen, 0, List.of(at("label", 5)))).timed(Event::time, IN_ORDER)
            .pipe(label -> logged(seen, label, "label"))
            .waitFor(Window.within(TEN_MINUTES, carriers))
        ;
        var sunk = new CopyOnWriteArrayList<Event>();
        var sink = Flow.stream(() -> new Endless(seen, 0, List.of(at("shipment", 0)))).until(control, _ -> true).timed(Event::time, IN_ORDER)
            .waitFor(Window.within(TEN_MINUTES, labels))
            .sink(sunk::add)
        ;

        runtime.run(sink);

        Assertions.assertEquals(List.of("label"), seen);
        Assertions.assertEquals(List.of(), sunk);
    }

    /* A signal ends the shipments, which ends the labels: neither topic would, and what waits for a later label is given up */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testASignalEndsAWindowJoin(Runtimes runtime) throws Exception
    {
        var matched = new CopyOnWriteArrayList<String>();
        var control = Flow.stream(() -> new Endless(matched, 2, List.of(at("halt", 0))));
        var shipments = Flow.stream(() -> new Endless(matched, 0, List.of(at("a", 0), at("b", 5)))).until(control, signal -> signal.key.equals("halt")).timed(Event::time, IN_ORDER);
        var labels = Flow.stream(() -> new Endless(matched, 0, List.of(at("a", 1), at("b", 6)))).timed(Event::time, IN_ORDER);
        var sink = shipments.join(within(labels), (shipment, label) -> shipment.key + label.minute).sink(matched::add);
        var late = new CopyOnWriteArrayList<Event>();
        shipments.waitFor(Window.within(Duration.ofDays(1), labels)).sink(late::add);

        runtime.run(sink);

        Assertions.assertEquals(Set.of("a1", "b6"), Set.copyOf(matched));
        Assertions.assertEquals(List.of(), late);
    }

    /* An item whose time or key can't be told is left out, and the others go on */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnInterruptedTimeOrKeyLeavesItsItemOut(Runtimes runtime) throws Exception
    {
        var shipments = this.stream(at("a", 0), at("no time", 1), at("no key", 2), at("b", 3))
            .timed(shipment -> { if (shipment.key.equals("no time")) throw interrupt(); return shipment.time(); }, IN_ORDER);
        var labels = this.timed(at("a", 1), at("no time", 1), at("no key", 2), at("b", 4));
        var result = shipments
            .join(Window.within(TEN_MINUTES, labels).on(shipment -> { if (shipment.key.equals("no key")) throw interrupt(); return shipment.key; }, Event::key), (shipment, _) -> shipment.key)
            .accumulate(Set::copyOf)
            .collect()
        ;

        Assertions.assertEquals(Set.of("a", "b"), runtime.run(result).get(result));
        Assertions.assertEquals(8, this.done.size());
    }

    /* An accumulator runs even if what it accumulates was interrupted: here, in an item that relates to nothing */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnItemWithoutATimeRelatesToNothing(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        var shipments = this.stream(at("no time", 0), at("a", 1))
            .timed(shipment -> { if (shipment.key.equals("no time")) throw interrupt(); return shipment.time(); }, IN_ORDER);
        var parts = shipments.stream(shipment -> numbered(shipment.key)).accumulate(List::copyOf);
        var labels = this.timed(at("a", 1));
        var window = Window.within(TEN_MINUTES, labels).on((List<String> all) -> all.isEmpty() ? "a" : all.getFirst().substring(0, 1), Event::key);
        parts.join(window, (all, label) -> all + label.key).sink(log::add);
        parts.waitFor(Window.within(TEN_MINUTES, labels)).join(Latest.of(window), (all, label) -> all + label.map(Event::key).orElse("-")).sink(all -> log.add("latest " + all));
        var perHour = parts.accumulate(Window.tumbling(Duration.ofHours(1)), (_, all) -> List.copyOf(all).toString()).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of("[[a1, a2]]"), runtime.run(perHour).get(perHour));
        Assertions.assertEquals(Set.of("[a1, a2]a", "latest []-", "latest [a1, a2]a"), Set.copyOf(log));
        Assertions.assertEquals(3, this.done.size());
    }

    /* What waits for more than this run brings doesn't run, and neither do the accumulators that would receive a part of it */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnAbandonedItemAccumulatesNothing(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        /* It stops once nothing else is left to run */
        var labels = this.stream(() -> {
            var script = new Script(this.done, List.of(at("l", 0), at("l", 15)), true);
            return () -> {
                if (this.done.size() < 2 || log.size() == 4)
                    return script.next();
                Thread.sleep(1);
                return Next.skip();
            };
        }).timed(Event::time, IN_ORDER);
        var shipments = this.timed(at("a", 0), at("b", 10));
        var waited = shipments.waitFor(Window.within(TEN_MINUTES, labels));
        waited.stream(shipment -> numbered(shipment.key)).accumulate(List::copyOf).sink(all -> log.add("after " + all));
        shipments.stream(shipment -> numbered(shipment.key)).join(waited, (part, _) -> part).accumulate(List::copyOf).sink(all -> log.add("within " + all));
        shipments.sink(shipment -> log.add(shipment.key));

        runtime.run(shipments);

        Assertions.assertEquals(Set.of("a", "b", "after [a1, a2]", "within [a1, a2]"), Set.copyOf(log));
        Assertions.assertEquals(4, log.size());
        /* The shipment at 10 is for another run */
        Assertions.assertEquals(Set.of(at("a", 0), at("l", 0), at("l", 15)), Set.copyOf(this.done));
    }

    /* Two streams that take one item at a time, and wait for each other: an item that waits doesn't keep its stream from going on */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testStreamsThatWaitForEachOther(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        var shipments = this.timed(at("a", 0), at("a", 5), at("a", 30));
        var labels = this.timed(at("b", 0), at("b", 5), at("b", 30));
        shipments.waitFor(Window.within(TEN_MINUTES, labels)).sink(shipment -> log.add("a" + shipment.minute));
        labels.waitFor(Window.within(TEN_MINUTES, shipments)).sink(label -> log.add("b" + label.minute));
        var close = Window.within(Duration.ZERO, labels).on((Event _) -> 0, _ -> 0);
        shipments.join(close, (shipment, _) -> shipment.minute).sink(minute -> log.add("both" + minute));

        runtime.run(shipments);

        Assertions.assertEquals(Set.of("a0", "a5", "a30", "b0", "b5", "b30", "both0", "both5", "both30"), Set.copyOf(log));
        Assertions.assertEquals(6, this.done.size());
    }

    /* The statuses that shipments read wait for what shipments do after a wait of their own: neither waits for the other for ever */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAKeyToldAfterAWait(Runtimes runtime) throws Exception
    {
        var shipments = this.timed(at("a", 0), at("a", 20));
        var statuses = this.timed(at("a", 1), at("a", 21));
        var stored = shipments.waitFor(Window.within(TEN_MINUTES, statuses)).pipe(shipment -> shipment);
        var confirmed = statuses.waitFor(Window.within(TEN_MINUTES, stored)).pipe(status -> status);
        var result = shipments.join(Latest.of(within(confirmed)), (shipment, _) -> shipment.minute).accumulate(List::copyOf).collect();
        var all = confirmed.accumulate(List::copyOf).collect();

        var output = runtime.run(result, all);

        Assertions.assertEquals(List.of(0L, 20L), output.get(result));
        Assertions.assertEquals(2, output.get(all).size());
        Assertions.assertEquals(4, this.done.size());
    }

    /* A key can be null, which is a key like another */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testNullKeysMatch(Runtimes runtime) throws Exception
    {
        var window = Window.within(TEN_MINUTES, this.timed(at("a", 1))).on((Event _) -> (String) null, _ -> null);
        var shipments = this.timed(at("b", 0));
        var joined = shipments.join(window, (shipment, label) -> shipment.key + label.key).accumulate(List::copyOf).collect();
        var latest = shipments.waitFor(Window.within(TEN_MINUTES, window.window().other())).join(Latest.of(window), (_, label) -> label.map(Event::key).orElse("none")).accumulate(List::copyOf).collect();

        var output = runtime.run(joined, latest);

        Assertions.assertEquals(List.of("ba"), output.get(joined));
        Assertions.assertEquals(List.of("a"), output.get(latest));
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testFailuresNameTheirStep(Runtimes runtime)
    {
        var labels = this.timed(at("a", 1));
        var boom = new IllegalStateException("boom");
        var flows = List.of(
            this.stream(at("a", 0)).timed(_ -> { throw boom; }, IN_ORDER).name("fails"),
            this.timed(at("a", 0)).join(within(labels), (_, _) -> { throw boom; }).name("fails"),
            this.timed(at("a", 0)).accumulate(Window.tumbling(TEN_MINUTES), (_, _) -> { throw boom; }).name("fails"),
            this.timed(at("a", 0)).join(Window.within(TEN_MINUTES, labels).on((Event _) -> { throw boom; }, Event::key), (_, _) -> 0).name("fails")
        );

        for (var node : flows)
        {
            var thrown = Assertions.assertThrows(RunException.class, () -> runtime.run(node));
            Assertions.assertSame(boom, thrown.getCause());
            Assertions.assertTrue(thrown.getMessage().contains("fails"), thrown.getMessage());
        }
        Assertions.assertEquals(List.of(), this.done);
    }

    /* A stream that has a time is one like another if nothing relates to it */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testATimeAloneChangesNothing(Runtimes runtime) throws Exception
    {
        var result = this.timed(at("a", 5), at("b", 0)).pipe(Event::key).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of("a", "b"), runtime.run(result).get(result));
        Assertions.assertEquals(2, this.done.size());
    }

    /* Many items at once, on every operation: each match, each count and each callback comes once */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testManyItemsAtOnce(Runtimes runtime) throws Exception
    {
        int count = 1_000;
        var shipments = IntStream.range(0, count).mapToObj(i -> at("k" + i % 7, i)).toArray(Event[]::new);
        /* One label per shipment, three minutes later, but out of order */
        var labels = IntStream.range(0, count).mapToObj(i -> at("k" + (i ^ 3) % 7, (i ^ 3) + 3)).toArray(Event[]::new);
        var left = Flow.stream(() -> new Script(this.done, List.of(shipments), false)).setMaxParallelism(8).timed(Event::time, IN_ORDER);
        var right = Flow.stream(() -> new Script(this.done, List.of(labels), false)).setMaxParallelism(8).timed(Event::time, Watermarks.bounded(Duration.ofMinutes(4)));
        var stored = ConcurrentHashMap.<Event>newKeySet();
        var early = new CopyOnWriteArrayList<Event>();
        var joined = left
            .waitFor(Window.within(TEN_MINUTES, right.sink(stored::add)))
            .pipe(shipment -> {
                if (Arrays.stream(labels).anyMatch(label -> label.minute <= shipment.minute + 10 && !stored.contains(label)))
                    early.add(shipment);
                return shipment;
            })
            .join(Window.within(Duration.ofMinutes(3), right).on(Event::key, Event::key), (shipment, label) -> shipment.minute + "-" + label.minute)
            .setMaxParallelism(4)
        ;
        var matches = joined.accumulate(List::copyOf).collect();
        var perHour = joined.accumulate(Window.tumbling(Duration.ofHours(1)), (_, all) -> all.size()).accumulate(List::copyOf).collect();
        var latest = left.join(Latest.of(within(right)), (shipment, _) -> shipment).accumulate(Collection::size).collect();

        var output = runtime.run(matches, perHour, latest);

        var expected = IntStream.range(0, count).mapToObj(i -> i + "-" + (i + 3)).collect(Collectors.toSet());
        Assertions.assertEquals(expected, Set.copyOf(output.get(matches)));
        Assertions.assertEquals(count, output.get(matches).size());
        Assertions.assertEquals(count, output.get(perHour).stream().mapToInt(Integer::intValue).sum());
        Assertions.assertEquals(17, output.get(perHour).size());
        Assertions.assertEquals(count, output.get(latest));
        Assertions.assertEquals(List.of(), early);
        Assertions.assertEquals(2 * count, this.done.size());
        Assertions.assertEquals(2 * count, Set.copyOf(this.done).size() + (int) Arrays.stream(shipments).filter(List.of(labels)::contains).count());
    }

    /**
     * @return an endless stream, a minute at a time, which takes a while to get anywhere
     */
    private StreamGenerator<?, Event> slowly(String key, int millis)
    {
        return Flow.stream(() -> {
            long[] minute = { 0 };
            return () -> {
                Thread.sleep(millis);
                var event = at(key, minute[0]++);
                return Next.item(event).onDone(() -> this.done.add(event));
            };
        });
    }

    private void assertDone(Event... events)
    {
        Assertions.assertEquals(events.length, this.done.size());
        Assertions.assertEquals(Set.of(events), Set.copyOf(this.done));
    }

    private Pipe<Event, Event> timed(Event... events)
    {
        return this.stream(events).timed(Event::time, IN_ORDER);
    }

    private FlowOut<Event> stream(Event... events)
    {
        return this.stream(() -> new Script(this.done, List.of(events), false));
    }

    private FlowOut<Event> stream(Supplier<Generator<Event>> generator)
    {
        return Flow.stream(generator);
    }

    /**
     * Yields nothing before {@code seen} holds that many elements.
     */
    private Pipe<Event, Event> scripted(List<String> seen, int count, Event... events)
    {
        return Flow.<Event>stream(() -> {
            var script = new Script(this.done, List.of(events), false);
            return () -> {
                if (seen.size() >= count)
                    return script.next();
                Thread.sleep(1);
                return Next.skip();
            };
        }).timed(Event::time, IN_ORDER);
    }

    private static Window.Keyed<Event, Event> within(FlowOut<Event> other)
    {
        return Window.within(TEN_MINUTES, other).on(Event::key, Event::key);
    }

    private static Event logged(List<String> log, Event event, String as)
    {
        log.add(as);
        return event;
    }

    private static List<Event> left(List<Event> events, Collection<Event> done, long end)
    {
        return events.stream().filter(event -> event.minute < end && !done.contains(event)).toList();
    }

    private static Generator<String> numbered(String name)
    {
        int[] next = { 1 };
        return () -> next[0] <= 2 ? Next.item(name + next[0]++) : Next.end();
    }

    private static String keys(Collection<Event> events)
    {
        return events.stream().map(Event::key).toList().toString();
    }

    private static Event at(String key, long minute)
    {
        return new Event(key, minute);
    }

    private record Event(String key, long minute) implements Serializable
    {
        Instant time()
        {
            return Instant.ofEpochSecond(this.minute * 60);
        }
    }

    /**
     * Yields each event, then ends, or stops as if there could be more.
     */
    private static final class Script implements Generator<Event>
    {
        private final Collection<Event> done;
        private final List<Event> events;
        private final boolean stops;
        private int next;

        Script(Collection<Event> done, List<Event> events, boolean stops)
        {
            this.done = done;
            this.events = events;
            this.stops = stops;
        }

        @Override
        public Next<Event> next()
        {
            if (this.next < this.events.size())
            {
                var event = this.events.get(this.next++);
                return Next.item(event).onDone(() -> this.done.add(event));
            }
            if (this.stops)
                throw interrupt();
            return Next.end();
        }
    }

    /**
     * Yields each event once {@code seen} holds that many elements, then nothing, for ever.
     */
    private static final class Endless implements Generator<Event>
    {
        private final Collection<String> seen;
        private final int count;
        private final List<Event> events;
        private int next;

        Endless(Collection<String> seen, int count, List<Event> events)
        {
            this.seen = seen;
            this.count = count;
            this.events = events;
        }

        @Override
        public Next<Event> next() throws InterruptedException
        {
            if (this.seen.size() >= this.count && this.next < this.events.size())
                return Next.item(this.events.get(this.next++));
            Thread.sleep(1);
            return Next.skip();
        }
    }
}
