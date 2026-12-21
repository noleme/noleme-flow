package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Pipe;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.interruption.InterruptionException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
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
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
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

    /* A job that has caught up at 10:30 can stop, or say that nothing more ever comes: only then is the hour given as it is */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAWindowThatIsntOverIsLeftToTheNextRun(Runtimes runtime) throws Exception
    {
        for (var last : List.of(Next.<Event>stop(), Next.<Event>end()))
        {
            this.done.clear();
            var sales = List.of(at("a", 570), at("b", 610), at("c", 630));
            int[] next = { 0 };
            var totals = this.stream(() -> () -> {
                    if (next[0] == sales.size())
                        return last;
                    var sale = sales.get(next[0]++);
                    return Next.item(sale).onDone(() -> this.done.add(sale));
                })
                .timed(Event::time, IN_ORDER)
                .accumulate(Window.tumbling(Duration.ofHours(1)), (_, hour) -> hour.size())
                .accumulate(List::copyOf).collect()
            ;

            boolean isOver = last instanceof Next.End;
            Assertions.assertEquals(isOver ? List.of(1, 2) : List.of(1), runtime.run(totals).get(totals));
            Assertions.assertEquals(isOver ? 3 : 1, this.done.size());
        }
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

    /* The last cancel of the same shipment, if its window has one */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheLatestValueOfAKey(Runtimes runtime) throws Exception
    {
        var cancels = this.timed(at("b", 1), at("a", 2), at("a", 3), at("a", 30));
        var shipments = this.timed(at("a", 4), at("b", 5), at("c", 6), at("a", 14));
        var result = shipments.join(latestWithin(cancels), (shipment, cancel) -> shipment.key + cancel.map(Event::minute).map(String::valueOf).orElse("-")).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of("a3", "b1", "c-", "a-"), runtime.run(result).get(result));
    }

    /* "Which orders are paid within 10 minutes?" The payments come after the orders, and later still: each order waits for its
       own, and none is said to be unpaid by mistake. A payment before the order, or too late, isn't one for it */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheLatestValueAfterAnItem(Runtimes runtime) throws Exception
    {
        var payments = this.timed(at("b", 4), at("a", 7), at("c", 10), at("a", 15), at("d", 21), at("a", 40)).pipe(payment -> {
            Thread.sleep(10);
            return payment;
        });
        var result = this.timed(at("a", 5), at("b", 5), at("c", 10), at("d", 10), at("a", 30))
            .join(Window.after(TEN_MINUTES, payments).latest().on(order -> order.key, payment -> payment.key), (order, payment) -> order.key + order.minute + payment.map(paid -> " paid at " + paid.minute).orElse(" unpaid"))
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("a5 paid at 15", "b5 unpaid", "c10 paid at 10", "d10 unpaid", "a30 paid at 40"), runtime.run(result).get(result));
        Assertions.assertEquals(11, this.done.size());
    }

    /* "What did they order?" An order comes with all its lines, in order of time whatever the order they come in, and one that
       has none comes too. A line before the order, or too late, isn't one of its own */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAllTheValuesOfAKey(Runtimes runtime) throws Exception
    {
        var lines = this.stream(at("a", 4), at("a", 9), at("c", 8), at("a", 7), at("c", 10), at("a", 15), at("a", 16), at("d", 70))
            .timed(Event::time, Watermarks.bounded(Duration.ofMinutes(3)))
            .pipe(line -> {
                Thread.sleep(10);
                return line;
            })
        ;
        var orders = this.timed(at("a", 5), at("b", 6), at("c", 8), at("a", 9), at("d", 50));
        var result = orders
            .join(Window.after(TEN_MINUTES, lines).all().on(order -> order.key, line -> line.key), (order, own) -> order.key + order.minute + minutes(own))
            .accumulate(List::copyOf).collect()
        ;
        var last = orders
            .join(Window.after(TEN_MINUTES, lines).latest().on(Event::key, Event::key), (_, line) -> line)
            .accumulate(List::copyOf).collect()
        ;
        var lasts = orders
            .join(Window.after(TEN_MINUTES, lines).all().on(Event::key, Event::key), (_, own) -> own.isEmpty() ? Optional.<Event>empty() : Optional.of(own.getLast()))
            .accumulate(List::copyOf).collect()
        ;

        var output = runtime.run(result, last, lasts);

        Assertions.assertEquals(List.of("a5[7, 9, 15]", "b6[]", "c8[8, 10]", "a9[9, 15, 16]", "d50[]"), output.get(result));
        Assertions.assertEquals(output.get(last), output.get(lasts));
        Assertions.assertEquals(13, this.done.size());
    }

    /* "Is it their third failure in 10 minutes?" The attempts are read twice, as a stream isn't joined with itself */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamWithWhatCameBefore(Runtimes runtime) throws Exception
    {
        Event[] attempts = { at("a", 0), at("b", 1), at("a", 5), at("a", 10), at("b", 11), at("a", 12), at("a", 40) };
        var result = this.timed(attempts)
            .join(Window.before(TEN_MINUTES, this.timed(attempts)).all().on(Event::key, Event::key), (attempt, all) -> attempt.key + attempt.minute + minutes(all))
            .interruptIf(attempt -> attempt.chars().filter(c -> c == ',').count() < 2)
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("a10[0, 5, 10]", "a12[5, 10, 12]"), runtime.run(result).get(result));
        Assertions.assertEquals(14, this.done.size());
    }

    /* What reads them can't change them for others, and a value may be null */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAListThatNothingChanges(Runtimes runtime) throws Exception
    {
        var labels = this.timed(at("a", 1), at("b", 2)).pipe(label -> label.key.equals("b") ? null : label);
        var result = this.timed(at("a", 0), at("b", 0))
            .join(Window.within(TEN_MINUTES, labels).all().on(_ -> 0, _ -> 0), (shipment, all) -> {
                Assertions.assertThrows(UnsupportedOperationException.class, all::removeLast);
                return shipment.key + all.stream().map(Optional::ofNullable).map(label -> label.map(Event::key).orElse("null")).toList();
            })
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("a[a, null]", "b[a, null]"), runtime.run(result).get(result));
    }

    /* They come as they were generated, and not by time, even if all of them were there before the item */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheMatchesOfAnItemAreInOrder(Runtimes runtime) throws Exception
    {
        var seen = new CopyOnWriteArrayList<String>();
        var labels = this.stream(at("a", 8), at("a", 6), at("a", 9), at("a", 7)).timed(Event::time, Watermarks.bounded(Duration.ofMinutes(3)));
        labels.sink(label -> seen.add(label.key));
        var events = List.of(at("b", 5), at("a", 7));
        int[] next = { 0 };
        var shipments = this.stream(() -> () -> {
            if (next[0] == events.size())
                return Next.end();
            /* The first one lets the labels go on, up to 15 */
            if (next[0] == 0 || seen.size() == 4)
                return Next.item(events.get(next[0]++));
            Thread.sleep(1);
            return Next.skip();
        }).timed(Event::time, IN_ORDER);
        var result = shipments.join(within(labels), (_, label) -> label.minute).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of(8L, 6L, 9L, 7L), runtime.run(result).get(result));
    }

    /* A window on one side of an item only has what is on that side, the item's own time included */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testMatchesOnOneSide(Runtimes runtime) throws Exception
    {
        var labels = this.timed(at("a", 9), at("a", 10), at("a", 20), at("a", 30), at("a", 31));
        var shipments = this.timed(at("a", 20));
        var before = shipments.join(Window.before(TEN_MINUTES, labels).on(Event::key, Event::key), (_, label) -> label.minute).accumulate(Set::copyOf).collect();
        var after = shipments.join(Window.after(TEN_MINUTES, labels).on(Event::key, Event::key), (_, label) -> label.minute).accumulate(Set::copyOf).collect();
        var within = shipments.join(within(labels), (_, label) -> label.minute).accumulate(Set::copyOf).collect();

        var output = runtime.run(before, after, within);

        Assertions.assertEquals(Set.of(10L, 20L), output.get(before));
        Assertions.assertEquals(Set.of(20L, 30L), output.get(after));
        Assertions.assertEquals(Set.of(10L, 20L, 30L), output.get(within));
        Assertions.assertEquals(6, this.done.size());
    }

    /* What comes after an item isn't in a window before it, even if it's there: an order pays the price of its time */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAWindowBeforeAnItemHasNothingFromTheFuture(Runtimes runtime) throws Exception
    {
        var prices = this.timed(at("a", 0), at("a", 10), at("a", 10), at("a", 20));
        var result = this.timed(at("a", 5), at("a", 10), at("a", 21), at("a", 31))
            .join(Window.before(TEN_MINUTES, prices).latest().on(Event::key, Event::key), (order, price) -> order.minute + " pays " + price.map(Event::minute).map(String::valueOf).orElse("nothing"))
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("5 pays 0", "10 pays 10", "21 pays 20", "31 pays nothing"), runtime.run(result).get(result));
    }

    /* "Which rate applies?" The last one up to the order's time, however old it is and whatever its key. The rates are slow to
       come: each order waits for its own */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheLatestValueOfAll(Runtimes runtime) throws Exception
    {
        var rates = this.timed(at("first", 10), at("second", 20), at("corrected", 20), at("last", 5_000)).pipe(rate -> {
            Thread.sleep(10);
            return rate;
        });
        var result = this.timed(at("a", 5), at("b", 10), at("c", 19), at("d", 4_999), at("e", 9_999))
            .join(Window.latest(rates), (order, rate) -> order.key + " " + rate.map(Event::key).orElse("none"))
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("a none", "b first", "c first", "d corrected", "e last"), runtime.run(result).get(result));
        Assertions.assertEquals(9, this.done.size());
    }

    /* A shipment takes its time, with others to come. The labels would all be in memory by then, for ten that are of use */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testABacklogIsntReadFarAhead(Runtimes runtime) throws Exception
    {
        this.assertIsntReadFarAhead(runtime, (shipments, labels) -> shipments.join(labels.latest().on(Event::key, Event::key), (shipment, _) -> shipment.minute));
        this.assertIsntReadFarAhead(runtime, (shipments, labels) -> shipments.join(labels.soFar().on(Event::key, Event::key), (shipment, _) -> shipment.minute));
        this.assertIsntReadFarAhead(runtime, (shipments, labels) -> shipments.join(labels.all().on(Event::key, Event::key), (shipment, _) -> shipment.minute));
    }

    private void assertIsntReadFarAhead(Runtimes runtime, BiFunction<FlowOut<Event>, Window.OfValues<Event>, FlowOut<Long>> join) throws Exception
    {
        var labelled = new AtomicLong();
        /* Endless: it ends with the shipments, which are all that it's for */
        var labels = Flow.stream(() -> () -> Next.item(at("a", labelled.getAndIncrement()))).timed(Event::time, IN_ORDER);
        var shipments = this.timed(at("a", 0), at("a", 10), at("a", 20)).pipe(shipment -> {
            /* Until no more of them is read for a while */
            for (long before = -1; before < labelled.get() && before < 100_000; Thread.sleep(100))
                before = labelled.get();
            return shipment;
        });
        var result = join.apply(shipments, Window.before(TEN_MINUTES, labels)).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of(0L, 10L, 20L), runtime.run(result).get(result));
        Assertions.assertTrue(labelled.get() < 11_000, () -> labelled + " labels were read, for shipments that need 20 of them");
    }

    /* No other rate comes, and they may be quiet: the order takes the one there is */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheLatestValueOfAQuietStream(Runtimes runtime) throws Exception
    {
        var rates = Flow.stream(() -> new Endless(List.of(), 0, List.of(at("first", 10)))).timed(Event::time, IN_ORDER.idleAfter(Duration.ofMillis(50)));
        var result = this.timed(at("a", 20), at("b", 9_999))
            .join(Window.latest(rates), (order, rate) -> order.key + " " + rate.map(Event::key).orElse("none"))
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("a first", "b first"), runtime.run(result).get(result));
    }

    /* "Where is each vehicle?" What has arrived is enough, although more could come at any time: an old position isn't told, nor
       one that is still to come at the time of the question */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheLastValueOfAKeySoFar(Runtimes runtime) throws Exception
    {
        var arrived = new CopyOnWriteArrayList<String>();
        var events = List.of(at("a", 0), at("c", 1), at("b", 11), at("a", 12), at("a", 16));
        int[] next = { 0 };
        var positions = this.stream(() -> () -> {
            if (next[0] < events.size())
                return Next.item(events.get(next[0]++));
            /* It yields one at a time: it's asked for another once those are there */
            arrived.add("all");
            Thread.sleep(1);
            return Next.skip();
        }).timed(Event::time, IN_ORDER);
        var result = this.scripted(arrived, 1, at("a", 15), at("b", 15), at("c", 15), at("d", 15), at("a", 100))
            .join(Window.before(TEN_MINUTES, positions).soFar().on(Event::key, Event::key), (vehicle, position) -> vehicle.key + position.map(Event::minute).map(String::valueOf).orElse("-"))
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("a12", "b11", "c-", "d-", "a-"), runtime.run(result).get(result));
    }

    /* Nothing has arrived, nor ever will: nothing waits for it */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testNothingWaitsForTheLastValueSoFar(Runtimes runtime) throws Exception
    {
        var positions = Flow.stream(() -> new Endless(List.of(), 0, List.of())).timed(Event::time, IN_ORDER);
        var vehicles = this.timed(at("a", 0), at("a", 1_000));
        var keyed = vehicles.join(Window.within(TEN_MINUTES, positions).soFar().on(Event::key, Event::key), (_, position) -> position.isPresent()).accumulate(List::copyOf).collect();
        var ofAll = vehicles.join(Window.soFar(positions), (_, position) -> position.isPresent()).accumulate(List::copyOf).collect();

        var output = runtime.run(keyed, ofAll);

        Assertions.assertEquals(List.of(false, false), output.get(keyed));
        Assertions.assertEquals(List.of(false, false), output.get(ofAll));
        Assertions.assertEquals(2, this.done.size());
    }

    /* A shipment that isn't done is read again by another run, and has to find the same cancel: that one isn't done either */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAValueIsDoneAfterWhatReadIt(Runtimes runtime) throws Exception
    {
        var cancels = this.timed(at("cancel", 0), at("later cancel", 100));
        var seen = new CopyOnWriteArrayList<String>();
        var result = this.timed(at("shipment", 5), at("later shipment", 200))
            .join(Window.within(TEN_MINUTES, cancels).latest().on(_ -> 0, _ -> 0), (shipment, cancel) -> shipment.key + cancel.map(Event::key))
            .pipe(read -> {
                seen.add(read);
                return read;
            })
            /* Both have read by then, the second one long after the cancel */
            .waitFor(Window.within(TEN_MINUTES, this.stream(() -> () -> { throw interrupt(); }).timed(Event::time, IN_ORDER)))
            .sink(_ -> {})
        ;

        runtime.run(result);

        /* Two items may go through a step in any order */
        Assertions.assertEquals(List.of("later shipmentOptional.empty", "shipmentOptional[cancel]"), seen.stream().sorted().toList());
        Assertions.assertFalse(this.done.contains(at("cancel", 0)), this.done::toString);
    }

    /* The same goes for each of the values that an item reads at once */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAllTheValuesAreDoneAfterWhatReadThem(Runtimes runtime) throws Exception
    {
        var lines = this.timed(at("first line", 0), at("second line", 1), at("third line", 2), at("later line", 100));
        var result = this.timed(at("order", 5), at("later order", 200))
            .join(Window.within(TEN_MINUTES, lines).all().on(_ -> 0, _ -> 0), (order, own) -> order.key + own.size())
            /* It has read them by then, and never goes further */
            .waitFor(Window.within(TEN_MINUTES, this.stream(() -> () -> { throw interrupt(); }).timed(Event::time, IN_ORDER)))
            .sink(_ -> {})
        ;

        runtime.run(result);

        Assertions.assertTrue(this.done.stream().noneMatch(line -> line.minute <= 2), this.done::toString);
    }

    /* Another run starts from the first shipment that isn't done, and reads those after it again, done or not */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAValueIsDoneAfterWhatComesBeforeItsReader(Runtimes runtime) throws Exception
    {
        var sunk = new CopyOnWriteArrayList<String>();
        var cancels = this.timed(at("second", 0), at("nobody", 100));
        /* It stops at 6: only the second shipment, at 5, goes through */
        int[] calls = { 0 };
        var approvals = this.stream(() -> () -> {
            if (calls[0]++ == 0)
                return Next.item(at("approved", 6));
            throw interrupt();
        }).timed(Event::time, IN_ORDER);

        runtime.run(this.stream(at("first", 8), at("second", 5), at("last", 200))
            .timed(Event::time, Watermarks.bounded(Duration.ofMinutes(5)))
            .join(latestWithin(cancels), (shipment, cancel) -> shipment.key + " cancelled: " + cancel.isPresent())
            .waitFor(Window.within(Duration.ZERO, approvals))
            .sink(sunk::add)
        );

        Assertions.assertEquals(List.of("second cancelled: true"), sunk);
        Assertions.assertTrue(this.done.contains(at("second", 5)), this.done::toString);
        Assertions.assertFalse(this.done.contains(at("second", 0)), this.done::toString);
    }

    /* A label is on its way, and takes longer to tell its time than its topic takes to be quiet */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnItemOnItsWayIsntQuiet(Runtimes runtime) throws Exception
    {
        var labels = Flow.stream(() -> new Endless(List.of(), 0, List.of(at("a", 5))))
            .setMaxParallelism(2)
            .pipe(label -> {
                Thread.sleep(200);
                return label;
            })
            .timed(Event::time, IN_ORDER.idleAfter(Duration.ofMillis(50)))
        ;
        var result = this.timed(at("a", 5))
            .join(latestWithin(labels), (_, label) -> label.isPresent())
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of(true), runtime.run(result).get(result));
    }

    /* The labels have stopped at 0, and may go on in another run: the pairs get no further in this one, quiet or not */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAJoinGetsNoFurtherThanTheSideThatStopped(Runtimes runtime) throws Exception
    {
        var sunk = new CopyOnWriteArrayList<Event>();
        var shipments = Flow.stream(() -> new Endless(List.of(), 0, List.of(at("a", 0)))).timed(Event::time, IN_ORDER.idleAfter(Duration.ofMillis(50)));
        var pairs = shipments.join(within(this.stopped(at("a", 0))), (shipment, _) -> shipment);

        /* It comes once the shipments are quiet */
        var invoices = this.stream(at("invoice", 50)).pipe(invoice -> {
            Thread.sleep(150);
            return invoice;
        }).timed(Event::time, IN_ORDER);

        runtime.run(invoices.waitFor(Window.within(TEN_MINUTES, pairs)).sink(sunk::add));

        Assertions.assertEquals(List.of(), sunk);
        Assertions.assertEquals(List.of(), this.done);
    }

    /* Every label is there, and more shipments may come: the pairs are quiet, not over, and what comes back isn't late */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAJoinIsQuietWithOneSideComplete(Runtimes runtime) throws Exception
    {
        int[] calls = { 0 };
        var shipments = this.stream(() -> () -> {
            if (calls[0]++ == 0)
                return Next.item(at("a", 0));
            Thread.sleep(5);
            return calls[0] < 40 ? Next.skip() : calls[0] == 40 ? Next.item(at("a", 5)) : Next.<Event>end();
        }).timed(Event::time, IN_ORDER.idleAfter(Duration.ofMillis(20)));
        var pairs = shipments.join(Window.within(Duration.ofMinutes(5), this.timed(at("a", 0))).on(Event::key, Event::key), (shipment, _) -> shipment);
        var result = pairs.accumulate(Window.tumbling(TEN_MINUTES), (_, window) -> window.size()).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of(2), runtime.run(result).get(result));
    }

    /* The orders stopped at 10, so their payments get no further, although they are read: no one can tell if the order at 10 is paid */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnEndlessStreamDoesntKeepWhatStoppedWaiting(Runtimes runtime) throws Exception
    {
        var sunk = new CopyOnWriteArrayList<Long>();
        var orders = this.stopped(at("a", 0), at("a", 5), at("a", 10));
        var paid = goingOn().join(Window.within(Duration.ofMinutes(2), orders).on(Event::key, Event::key), (payment, _) -> payment);

        runtime.run(orders.waitFor(Window.within(Duration.ofMinutes(2), paid)).sink(order -> sunk.add(order.minute)));

        Assertions.assertEquals(List.of(0L, 5L), sunk);
        Assertions.assertFalse(this.done.contains(at("a", 10)));
    }

    /* The same with labels that wait for the orders: those after 10 go nowhere, and the order at 10 can't have them all */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnEndlessStreamThatWaitsDoesntKeepARunAlive(Runtimes runtime) throws Exception
    {
        var sunk = new CopyOnWriteArrayList<String>();
        var orders = this.stopped(at("a", 0), at("a", 5), at("a", 10));
        var labels = goingOn().waitFor(Window.within(Duration.ZERO, orders));

        runtime.run(orders.join(Window.within(Duration.ofMinutes(2), labels).on(Event::key, Event::key), (order, label) -> order.minute + "+" + label.minute).sink(sunk::add));

        Assertions.assertTrue(sunk.containsAll(List.of("0+0", "0+1", "0+2", "5+3", "5+4", "5+5", "5+6", "5+7")), sunk::toString);
        Assertions.assertFalse(this.done.contains(at("a", 10)));
    }

    /* A label at 11 waits for what doesn't come, but one at 9 may still follow: the order at 9 keeps waiting for it */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatFollowsAnItemThatGoesNowhereStillMatches(Runtimes runtime) throws Exception
    {
        int[] calls = { 0 };
        var labels = this.stream(() -> () -> switch (calls[0]++) {
                case 0 -> Next.item(at("a", 11));
                case 1 -> {
                    Thread.sleep(100);
                    yield Next.item(at("a", 9));
                }
                default -> Next.<Event>end();
            })
            .timed(Event::time, Watermarks.bounded(Duration.ofMinutes(5)))
            .waitFor(Window.within(Duration.ZERO, this.stopped(at("tick", 10))))
        ;
        int[] asked = { 0 };
        var orders = this.stream(() -> () -> {
            if (asked[0]++ == 0)
                return Next.item(at("a", 9));
            Thread.sleep(5);
            return asked[0] < 60 ? Next.skip() : Next.<Event>end();
        }).timed(Event::time, IN_ORDER);
        var result = orders.join(Window.within(Duration.ofMinutes(2), labels).on(Event::key, Event::key), (order, label) -> order.minute + "+" + label.minute).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of("9+9"), runtime.run(result).get(result));
    }

    /* The orders have stopped, and the last one takes a while to tell its time: it's still the one that says how far they got */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheLastItemOfAStreamThatStoppedStillCounts(Runtimes runtime) throws Exception
    {
        var sunk = new CopyOnWriteArrayList<Event>();
        int[] calls = { 0 };
        var orders = Flow.stream(() -> () -> {
                if (calls[0]++ < 2)
                    return Next.item(at("order", 10L * calls[0]));
                throw interrupt();
            })
            .setMaxParallelism(3)
            .pipe(order -> {
                Thread.sleep(order.minute == 20 ? 100 : 0);
                return order;
            })
            .timed(Event::time, IN_ORDER)
        ;

        runtime.run(this.timed(at("a", 5), at("a", 15), at("a", 25)).waitFor(Window.within(Duration.ZERO, orders)).sink(sunk::add));

        Assertions.assertEquals(List.of(at("a", 5), at("a", 15)), sunk);
    }

    /* The cancels wait themselves, and take a while to tell their keys: the shipment waits for those */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheLatestWaitsForKeys(Runtimes runtime) throws Exception
    {
        var cancels = this.timed(at("a", 0)).waitFor(Window.within(TEN_MINUTES, this.timed(at("anything", 0))));
        var latest = Window.within(TEN_MINUTES, cancels).latest().on(Event::key, (Event cancel) -> {
            Thread.sleep(50);
            return cancel.key;
        });
        var result = this.timed(at("a", 5)).join(latest, (_, cancel) -> cancel.isPresent()).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of(true), runtime.run(result).get(result));
    }

    /* The step that reads is the last one, and is left out through both its value and its key */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnItemLeftOutBeforeALatest(Runtimes runtime) throws Exception
    {
        var result = this.timed(at("a", 0), at("left out", 1), at("c", 2))
            .interruptIf(event -> event.key.equals("left out"))
            .join(latestWithin(this.timed(at("a", 0))), (event, _) -> event.key)
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("a", "c"), runtime.run(result).get(result));
        Assertions.assertEquals(4, this.done.size());
    }

    /* The halt is read as soon as it's there, however far behind its time the events are */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAHaltDoesntWaitForTheEventsToCatchUp(Runtimes runtime) throws Exception
    {
        int[] read = { 0 };
        var control = this.timed(at("go on", 1400), at("halt", 1500));
        var events = Flow.stream(() -> () -> {
                Thread.sleep(1);
                return read[0] < 2000 ? Next.item(at("a", read[0]++)) : Next.<Event>end();
            })
            .until(control, event -> event.key.equals("halt"))
            .timed(Event::time, IN_ORDER)
        ;

        runtime.run(events.sink(_ -> {}));

        Assertions.assertTrue(read[0] < 1000, () -> read[0] + " events read");
    }

    /* An array only equals another if it's the same one: nothing would ever match */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAKeyCantBeAnArray(Runtimes runtime)
    {
        var joined = this.timed(at("a", 0)).join(Window.within(TEN_MINUTES, this.timed(at("a", 0))).on(event -> event.key.getBytes(), event -> event.key.getBytes()), (shipment, _) -> shipment).sink(_ -> {});

        var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(joined));
        Assertions.assertTrue(failure.getCause().getMessage().startsWith("The key of an item can't be an array (byte[])"), failure.getCause()::toString);
    }

    /* Whatever waits for it, a sink gets all of its stream, which goes on after the one that waits */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testASinkThatIsWaitedForGetsEverything(Runtimes runtime) throws Exception
    {
        var archived = new CopyOnWriteArrayList<Event>();
        var reported = new CopyOnWriteArrayList<Integer>();
        var labels = this.timed(IntStream.range(0, 100).mapToObj(minute -> at("label", minute)).toArray(Event[]::new));
        var archive = labels.sink(archived::add);
        var report = labels.accumulate(Window.tumbling(Duration.ofHours(1)), (_, hour) -> hour.size()).sink(reported::add);

        runtime.run(this.timed(at("shipment", 5)).waitFor(Window.within(TEN_MINUTES, archive)).waitFor(Window.within(TEN_MINUTES, report)).sink(_ -> {}));

        Assertions.assertEquals(100, archived.size());
        Assertions.assertEquals(List.of(60, 40), reported);
        Assertions.assertEquals(101, this.done.size());
    }

    /* The shipments end first, and what they match comes right after. The labels are still read for the second join: the orders
       wait for what comes of it, long after the shipments are of no use */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAJoinGoesOnOnceWhatItIsMadeFromIsOver(Runtimes runtime) throws Exception
    {
        var labels = this.timed(at("a", 14), at("a", 16), at("a", 30), at("a", 50)).pipe(label -> {
            Thread.sleep(10);
            return label;
        });
        var labelled = this.timed(at("a", 12)).join(Window.after(Duration.ofMinutes(3), labels).on(Event::key, Event::key), (_, label) -> label);
        var twice = labelled.join(Window.after(TEN_MINUTES, labels).on(Event::key, Event::key), (first, second) -> first.minute + "+" + second.minute);
        var result = this.timed(at("a", 13), at("a", 15), at("a", 17), at("a", 40))
            .join(Window.latest(twice), (order, latest) -> order.minute + " " + latest.orElse("none"))
            .accumulate(List::copyOf).collect()
        ;

        Assertions.assertEquals(List.of("13 none", "15 14+14", "17 14+16", "40 14+16"), runtime.run(result).get(result));
        /* Nothing needs the last label: it may not even be read */
        Assertions.assertTrue(this.done.containsAll(List.of(at("a", 12), at("a", 13), at("a", 15), at("a", 17), at("a", 40), at("a", 14), at("a", 16), at("a", 30))), this.done::toString);
    }

    /* The labels are only used through their prices: they are read for as long as those are */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamIsReadForWhatIsMadeFromIt(Runtimes runtime) throws Exception
    {
        var labels = this.timed(IntStream.range(0, 50).mapToObj(minute -> at("a", 2L * minute)).toArray(Event[]::new));
        var prices = this.timed(IntStream.range(0, 50).mapToObj(minute -> at("a", 2L * minute + 1)).toArray(Event[]::new));
        var priced = labels.join(Window.within(Duration.ofMinutes(1), prices).on(Event::key, Event::key), (label, price) -> label.minute + "+" + price.minute);
        var result = this.timed(at("a", 10)).join(Window.within(Duration.ofMinutes(5), priced).on(_ -> 0, _ -> 0), (_, pair) -> pair).accumulate(Set::copyOf).collect();

        Assertions.assertEquals(
            Set.of("4+5", "6+5", "6+7", "8+7", "8+9", "10+9", "10+11", "12+11", "12+13", "14+13", "14+15"),
            runtime.run(result).get(result)
        );
    }

    /* Each shipment waits for the pairs of those around it: what is made from a stream doesn't hold it back */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWaitingForWhatIsMadeFromAStream(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        var shipments = this.timed(IntStream.range(0, 30).mapToObj(minute -> at("a", minute)).toArray(Event[]::new));
        var labels = this.stream(() -> new Endless(new CopyOnWriteArrayList<>(), 0, List.of(at("a", 3), at("a", 9)))).timed(Event::time, IN_ORDER.idleAfter(Duration.ofMillis(50)));
        var stored = shipments.join(Window.within(Duration.ofMinutes(2), labels).on(Event::key, Event::key), (shipment, label) -> shipment.minute + "+" + label.minute).sink(log::add);

        runtime.run(shipments.waitFor(Window.within(Duration.ofMinutes(2), stored)).sink(shipment -> log.add("" + shipment.minute)));

        Assertions.assertEquals(40, log.size());
        Assertions.assertTrue(log.indexOf("3") > log.indexOf("5+3"), log::toString);
    }

    /* A shipment that comes after a pause still finds what is around it, although no more labels are to come */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAPauseLosesNothingOnceTheOthersAreOver(Runtimes runtime) throws Exception
    {
        int[] calls = { 0 };
        var labels = this.timed(at("a", 0), at("a", 8));
        var result = Flow.stream(() -> () -> {
                if (calls[0]++ == 0)
                    return Next.item(at("a", 0));
                Thread.sleep(5);
                return calls[0] < 40 ? Next.skip() : calls[0] == 40 ? Next.item(at("a", 10)) : Next.<Event>end();
            })
            .timed(Event::time, IN_ORDER.idleAfter(Duration.ofMillis(20)))
            .join(within(labels), (shipment, label) -> shipment.minute + "+" + label.minute)
            .accumulate(Set::copyOf).collect()
        ;

        Assertions.assertEquals(Set.of("0+0", "0+8", "10+0", "10+8"), runtime.run(result).get(result));
    }

    /* A topic that only brings what is left out is as good as quiet */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamWithoutTimesIsQuiet(Runtimes runtime) throws Exception
    {
        var others = Flow.stream(() -> () -> {
                Thread.sleep(1);
                return Next.item(at("not mine", 0));
            })
            .setMaxParallelism(3)
            .interruptIf(event -> event.key.equals("not mine"))
            .timed(Event::time, IN_ORDER.idleAfter(Duration.ofMillis(20)))
        ;
        var result = this.timed(at("a", 0), at("b", 20), at("c", 40)).waitFor(Window.within(TEN_MINUTES, others)).accumulate(events -> events.size()).collect();

        Assertions.assertEquals(3, runtime.run(result).get(result));
    }

    /* The shipments are over, and one waits for a label that doesn't come: a signal ends that too */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testASignalEndsWhatWaitsInAStreamThatIsOver(Runtimes runtime) throws Exception
    {
        for (boolean isJoin : List.of(true, false))
        {
            var control = Flow.stream(() -> new Generator<Boolean>()
            {
                private int calls;

                @Override
                public Next<Boolean> next() throws InterruptedException
                {
                    Thread.sleep(1);
                    return this.calls++ < 30 ? Next.skip() : Next.item(true);
                }
            });
            var labels = Flow.stream(() -> new Endless(List.of(), 0, List.of(at("a", 0)))).timed(Event::time, IN_ORDER);
            var shipments = Flow.stream(() -> new IterableGenerator<>(List.of(at("a", 0)))).until(control, _ -> true).timed(Event::time, IN_ORDER);
            var sunk = new CopyOnWriteArrayList<Object>();

            runtime.run(isJoin ? shipments.join(within(labels), (shipment, _) -> shipment).sink(sunk::add) : shipments.waitFor(Window.within(TEN_MINUTES, labels)).sink(sunk::add));

            Assertions.assertEquals(isJoin ? 1 : 0, sunk.size());
        }
    }

    /* The shipments are over, and what is left of them only waits for labels that have gone quiet */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAQuietStreamDoesntKeepTheRunAlive(Runtimes runtime) throws Exception
    {
        for (boolean ends : List.of(true, false))
        {
            var labels = Flow.stream(() -> new Endless(new CopyOnWriteArrayList<>(), 0, List.of(at("a", 0)))).timed(Event::time, IN_ORDER.idleAfter(Duration.ofMillis(20)));
            int[] calls = { 0 };
            var shipments = this.stream(() -> () -> {
                if (calls[0]++ == 0)
                    return Next.item(at("a", 0));
                if (ends)
                    return Next.end();
                throw interrupt();
            }).timed(Event::time, IN_ORDER);
            var result = shipments.join(within(labels), (shipment, _) -> shipment).accumulate(pairs -> pairs.size()).collect();

            Assertions.assertEquals(1, runtime.run(result).get(result));
        }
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
        parts.join(new Window.KeyedLast<>(window, true), (all, label) -> all + label.map(Event::key).orElse("-")).sink(all -> log.add("latest " + all));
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
        var result = shipments.join(latestWithin(confirmed), (shipment, _) -> shipment.minute).accumulate(List::copyOf).collect();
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
        var window = Window.within(TEN_MINUTES, this.timed(at("a", 0))).on((Event _) -> (String) null, _ -> null);
        var shipments = this.timed(at("b", 1));
        var joined = shipments.join(window, (shipment, label) -> shipment.key + label.key).accumulate(List::copyOf).collect();
        var latest = shipments.join(new Window.KeyedLast<>(window, true), (_, label) -> label.map(Event::key).orElse("none")).accumulate(List::copyOf).collect();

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
        var latest = left.join(latestWithin(right), (shipment, _) -> shipment).accumulate(Collection::size).collect();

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

    /**
     * @return a stream that yields those, then stops: there may be more in another run
     */
    private Pipe<Event, Event> stopped(Event... events)
    {
        int[] next = { 0 };
        return this.stream(() -> () -> {
            if (next[0] == events.length)
                return Next.stop();
            var event = events[next[0]++];
            return Next.item(event).onDone(() -> this.done.add(event));
        }).timed(Event::time, IN_ORDER);
    }

    /**
     * @return a stream that yields an event a minute, for ever
     */
    private static Pipe<Event, Event> goingOn()
    {
        int[] next = { 0 };
        return Flow.stream(() -> () -> Next.item(at("a", next[0]++))).timed(Event::time, IN_ORDER);
    }

    private FlowOut<Event> stream(Event... events)
    {
        return this.stream(() -> new Script(this.done, List.of(events), false));
    }

    private FlowOut<Event> stream(Supplier<Generator<Event>> generator)
    {
        return Flow.stream(generator::get);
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

    private static Window.KeyedLast<Event, Event> latestWithin(FlowOut<Event> other)
    {
        return Window.within(TEN_MINUTES, other).latest().on(Event::key, Event::key);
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

    private static List<Long> minutes(Collection<Event> events)
    {
        return events.stream().map(Event::minute).toList();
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
