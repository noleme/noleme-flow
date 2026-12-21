package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The examples of {@code doc/09-time-and-windows.md}, and what it says of their results.
 */
class TimeAndWindowsExamplesTest
{
    private static final Watermarks A_MINUTE_LATE = Watermarks.bounded(Duration.ofMinutes(1));
    private static final Watermarks IN_ORDER = Watermarks.bounded(Duration.ZERO);

    @ParameterizedTest
    @EnumSource(names = { "CREATE_PIPELINE", "CREATE_PARALLEL_UNBOUNDED" })
    void testSalesPerHour(Runtimes runtime) throws Exception
    {
        Supplier<Topic<Sale>> sales = () -> new Topic<>(
            new Sale(1, at("09:10:00")),
            new Sale(10, at("10:00:30")),
            new Sale(100, at("09:59:50")), /* Before the previous one, but less than a minute */
            new Sale(1_000, at("10:02:00")), /* The window of 9 closes here */
            new Sale(10_000, at("09:59:00")) /* Late */
        );

        assertEquals(Map.of(at("09:00:00"), 101, at("10:00:00"), 1_010), totals(runtime, sales.get()::toTheEnd));
        /* The next sale could still be of 10:30 */
        assertEquals(Map.of(at("09:00:00"), 101), totals(runtime, sales.get()::untilCaughtUp));
    }

    /* A tick each minute closes the last window, and isn't counted */
    @ParameterizedTest
    @EnumSource(names = { "CREATE_PIPELINE", "CREATE_PARALLEL_UNBOUNDED" })
    void testATickClosesAWindow(Runtimes runtime) throws Exception
    {
        assertEquals(Map.of(at("19:00:00"), 1), totals(runtime, new Topic<>(new Sale(1, at("19:30:00")), new Sale(0, at("20:01:00")))::untilCaughtUp));
    }

    /* What a wrong clock does, and what leaving its sales out before timed does */
    @ParameterizedTest
    @EnumSource(names = { "CREATE_PIPELINE", "CREATE_PARALLEL_UNBOUNDED" })
    void testASaleOfTheFuture(Runtimes runtime) throws Exception
    {
        Supplier<Topic<Sale>> sales = () -> new Topic<>(new Sale(1, at("09:10:00")), new Sale(10, Instant.parse("2036-12-22T09:11:00Z")), new Sale(100, at("09:59:00")), new Sale(1_000, at("10:30:00")));
        var now = at("11:00:00");

        assertEquals(Map.of(at("09:00:00"), 1, Instant.parse("2036-12-22T09:00:00Z"), 10), totals(runtime, sales.get()::toTheEnd));
        assertEquals(Map.of(at("09:00:00"), 101, at("10:00:00"), 1_000), totals(runtime, sales.get()::toTheEnd, all -> all.interruptIf(sale -> sale.at.isAfter(now))));
    }

    @ParameterizedTest
    @EnumSource(names = { "CREATE_PIPELINE", "CREATE_PARALLEL_UNBOUNDED" })
    void testTooHotUnlessUnderMaintenance(Runtimes runtime) throws Exception
    {
        var alerts = new CopyOnWriteArrayList<String>();
        var maintenance = Flow
            .stream(new Topic<>(new Maintenance("m1", true, at("10:00:00")), new Maintenance("m1", false, at("11:00:00")), new Maintenance("m3", true, at("12:30:00")))::toTheEnd)
            .timed(Maintenance::at, A_MINUTE_LATE)
        ;
        var sink = Flow
            .stream(new Topic<>(
                new Reading("m1", 95, at("09:00:00")),
                new Reading("m1", 97, at("10:30:00")), /* Under maintenance */
                new Reading("m2", 99, at("10:31:00")), /* The maintenance is of another machine */
                new Reading("m1", 96, at("11:30:00")), /* It's over */
                new Reading("m1", 20, at("12:00:00"))
            )::toTheEnd)
            .timed(Reading::at, A_MINUTE_LATE)
            .interruptIf(reading -> reading.degrees < 90)
            .join(
                Window.before(Duration.ofHours(12), maintenance).latest().on(Reading::machine, Maintenance::machine),
                Alert::new
            )
            .interruptIf(Alert::isExpected)
            .sink(alert -> alerts.add(alert.reading.machine + " at " + alert.reading.at))
        ;

        runtime.run(sink);

        assertEquals(List.of("m1 at 2026-12-22T09:00:00Z", "m1 at 2026-12-22T11:30:00Z", "m2 at 2026-12-22T10:31:00Z"), alerts.stream().sorted().toList());
    }

    /* Tumbling windows would miss them: they are on both sides of 10:05 */
    @ParameterizedTest
    @EnumSource(names = { "CREATE_PIPELINE", "CREATE_PARALLEL_UNBOUNDED" })
    void testThreeFailedLogins(Runtimes runtime) throws Exception
    {
        var alerts = new CopyOnWriteArrayList<Login>();
        Supplier<Topic<Login>> topic = () -> new Topic<>(
            new Login(1, "ada", at("10:03:00")),
            new Login(2, "bob", at("10:03:30")),
            new Login(3, "ada", at("10:04:00")),
            new Login(4, "bob", at("10:06:59")),
            new Login(5, "ada", at("10:06:59")), /* The third one in 4 minutes, and in the same second as another */
            new Login(6, "bob", at("10:08:31")) /* The first one was more than 5 minutes ago */
        );
        var sameLogins = Flow.stream(topic.get()::toTheEnd).timed(Login::at, A_MINUTE_LATE);
        var sink = Flow
            .stream(topic.get()::toTheEnd)
            .timed(Login::at, A_MINUTE_LATE)
            .join(Window.before(Duration.ofMinutes(5), sameLogins).on(Login::user, Login::user), Attempt::new)
            .accumulate(Window.tumbling(Duration.ofSeconds(1)), (_, attempts) -> attempts.stream().collect(Collectors.groupingBy(Attempt::login, Collectors.counting())))
            .sink(counts -> counts.forEach((login, count) -> {
                if (count >= 3)
                    alerts.add(login);
            }))
        ;

        runtime.run(sink);

        assertEquals(List.of(new Login(5, "ada", at("10:06:59"))), alerts);
    }

    @ParameterizedTest
    @EnumSource(names = { "CREATE_PIPELINE", "CREATE_PARALLEL_UNBOUNDED" })
    void testAnOrderWithItsLines(Runtimes runtime) throws Exception
    {
        var complete = new ConcurrentSkipListMap<String, List<Integer>>();
        var tenMinutes = Duration.ofMinutes(10);
        var lines = Flow
            .stream(new Topic<>(new Line("a", 1, at("10:00:00")), new Line("b", 2, at("10:01:00")), new Line("a", 3, at("10:09:00")), new Line("a", 4, at("10:11:00")))::toTheEnd)
            .timed(Line::at, A_MINUTE_LATE)
        ;
        var sink = Flow
            .stream(new Topic<>(new Order("a", at("10:00:00")), new Order("b", at("10:00:00")), new Order("without any", at("10:02:00")))::toTheEnd)
            .timed(order -> order.at().plus(tenMinutes), A_MINUTE_LATE)
            .join(Window.before(tenMinutes, lines).on(Order::id, Line::order), Map::entry)
            .accumulate(Window.tumbling(Duration.ofSeconds(1)), (_, matches) -> matches.stream()
                .collect(Collectors.groupingBy(match -> match.getKey().id, Collectors.mapping(match -> match.getValue().number, Collectors.toList())))
            )
            .sink(complete::putAll)
        ;

        runtime.run(sink);

        assertEquals(Map.of("a", List.of(1, 3), "b", List.of(2)), complete);
    }

    /* Stopped at noon, started again: an order is told paid or unpaid when that is known, whichever run knows it */
    @ParameterizedTest
    @EnumSource(names = { "CREATE_PIPELINE", "CREATE_PARALLEL_UNBOUNDED" })
    void testUnpaidOrders(Runtimes runtime) throws Exception
    {
        var orders = new Topic<>(new Order("o1", at("09:00:00")), new Order("o2", at("09:05:00")), new Order("o3", at("09:10:00")), new Order("o4", at("11:50:00")));
        var payments = new Topic<>(new Payment("o1", at("09:10:00")), new Payment("o3", at("09:45:00")), new Payment("o0", at("11:55:00")));
        var unpaid = new CopyOnWriteArrayList<String>();
        var pairs = new CopyOnWriteArrayList<String>();
        Supplier<Node> flow = () -> {
            var paying = Flow.stream(payments::untilCaughtUp).timed(Payment::at, IN_ORDER);
            var ordering = Flow.stream(orders::untilCaughtUp).timed(Order::at, IN_ORDER);
            ordering.join(Window.after(Duration.ofMinutes(30), paying).on(Order::id, Payment::order), Paid::new).sink(paid -> pairs.add(paid.order.id));
            return ordering
                .join(
                    Window.after(Duration.ofMinutes(30), paying).latest().on(Order::id, Payment::order),
                    Outcome::new
                )
                .interruptIf(Outcome::isPaid)
                .sink(outcome -> unpaid.add(outcome.order.id))
            ;
        };

        runtime.run(flow.get());

        assertEquals(List.of("o2", "o3"), unpaid.stream().sorted().toList());
        assertEquals(List.of("o1"), pairs);

        orders.send(new Order("o5", at("12:00:00")));
        payments.send(new Payment("o4", at("12:10:00"))).send(new Payment("o0", at("13:00:00")));
        runtime.run(flow.get());

        assertEquals(List.of("o2", "o3", "o5"), unpaid.stream().sorted().distinct().toList());
        assertEquals(List.of("o1", "o4"), pairs.stream().sorted().distinct().toList());
    }

    /* A window that comes again after a restart may lack some of its items: its first result is the right one */
    @ParameterizedTest
    @EnumSource(names = { "CREATE_PIPELINE", "CREATE_PARALLEL_UNBOUNDED" })
    void testTheFirstTotalIsTheRightOne(Runtimes runtime) throws Exception
    {
        var sales = new Topic<>(new Sale(1, at("09:10:00")), new Sale(10, at("10:00:10")), new Sale(100, at("09:59:50")), new Sale(1_000, at("10:02:00")));
        var replaced = new TreeMap<Instant, Integer>();
        var inserted = new TreeMap<Instant, Integer>();
        Supplier<Node> flow = () -> salesPerHour(sales::untilCaughtUp, all -> all, total -> {
            replaced.put(total.hour, total.amount);
            inserted.putIfAbsent(total.hour, total.amount);
        });

        runtime.run(flow.get());
        sales.send(new Sale(10_000, at("11:02:00")));
        runtime.run(flow.get());

        assertEquals(Map.of(at("09:00:00"), 100, at("10:00:00"), 1_010), replaced);
        assertEquals(Map.of(at("09:00:00"), 101, at("10:00:00"), 1_010), inserted);
    }

    /* The generator has no end: a stream of its own tells the run to stop */
    @ParameterizedTest
    @EnumSource(names = { "CREATE_PIPELINE", "CREATE_PARALLEL_UNBOUNDED" })
    void testStoppingFromOutside(Runtimes runtime) throws Exception
    {
        var stopping = new CountDownLatch(1);
        var sales = new Topic<>(new Sale(1, at("09:10:00")), new Sale(10, at("10:10:00")));
        var totals = new ConcurrentSkipListMap<Instant, Integer>();
        var signal = Flow.stream(() -> () -> stopping.await(5, TimeUnit.MILLISECONDS) ? Next.item(true) : Next.skip());

        runtime.run(salesPerHour(sales::forever, all -> all.until(signal, _ -> true), total -> {
            totals.put(total.hour, total.amount);
            stopping.countDown();
        }));

        assertEquals(Map.of(at("09:00:00"), 1), totals);
        /* The next run reads the sale of 10:10 again, as its window was still open */
        assertEquals(1, sales.committed());
    }

    private static Map<Instant, Integer> totals(Runtimes runtime, Supplier<Generator<Sale>> sales) throws Exception
    {
        return totals(runtime, sales, all -> all);
    }

    private static Map<Instant, Integer> totals(Runtimes runtime, Supplier<Generator<Sale>> sales, Function<StreamGenerator<?, Sale>, FlowOut<Sale>> first) throws Exception
    {
        var totals = new ConcurrentSkipListMap<Instant, Integer>();
        runtime.run(salesPerHour(sales, first, total -> totals.put(total.hour, total.amount)));
        return totals;
    }

    private static Node salesPerHour(Supplier<Generator<Sale>> sales, Function<StreamGenerator<?, Sale>, FlowOut<Sale>> first, Loader<Total> insert)
    {
        return first.apply(Flow.stream(sales::get))
            .timed(Sale::at, A_MINUTE_LATE)
            .interruptIf(Sale::isTick)
            .accumulate(Window.tumbling(Duration.ofHours(1)), Total::of)
            .sink(insert)
        ;
    }

    private static Instant at(String time)
    {
        return Instant.parse("2026-12-22T" + time + "Z");
    }

    private record Sale(int amount, Instant at)
    {
        boolean isTick()
        {
            return this.amount == 0;
        }
    }

    private record Total(Instant hour, int amount)
    {
        static Total of(Instant hour, Collection<Sale> sales)
        {
            return new Total(hour, sales.stream().mapToInt(Sale::amount).sum());
        }
    }

    private record Reading(String machine, int degrees, Instant at) {}

    private record Maintenance(String machine, boolean isStarting, Instant at) {}

    private record Alert(Reading reading, Optional<Maintenance> maintenance)
    {
        boolean isExpected()
        {
            return this.maintenance.filter(Maintenance::isStarting).isPresent();
        }
    }

    private record Login(int id, String user, Instant at) {}

    private record Attempt(Login login, Login before) {}

    private record Order(String id, Instant at) {}

    private record Line(String order, int number, Instant at) {}

    private record Payment(String order, Instant at) {}

    private record Paid(Order order, Payment payment) {}

    private record Outcome(Order order, Optional<Payment> payment)
    {
        boolean isPaid()
        {
            return this.payment.isPresent();
        }
    }

    /**
     * Stands for a queue that remembers what was acknowledged: a run starts from the first item that wasn't done.
     */
    private static final class Topic<T>
    {
        private final List<T> items = new CopyOnWriteArrayList<>();
        private final TreeSet<Integer> open = new TreeSet<>();
        private int read;

        @SafeVarargs
        Topic(T... items)
        {
            this.items.addAll(List.of(items));
        }

        Topic<T> send(T item)
        {
            this.items.add(item);
            return this;
        }

        Generator<T> toTheEnd()
        {
            return this.generator(Next::end);
        }

        Generator<T> untilCaughtUp()
        {
            return this.generator(Next::stop);
        }

        Generator<T> forever()
        {
            return this.generator(Next::skip);
        }

        synchronized int committed()
        {
            return this.open.isEmpty() ? this.read : this.open.first();
        }

        private synchronized Generator<T> generator(Supplier<Next<T>> atLast)
        {
            this.read = this.committed();
            this.open.clear();
            return () -> this.next(atLast);
        }

        private synchronized Next<T> next(Supplier<Next<T>> atLast)
        {
            if (this.read == this.items.size())
                return atLast.get();
            int offset = this.read++;
            this.open.add(offset);
            return Next.item(this.items.get(offset)).onDone(() -> this.done(offset));
        }

        private synchronized void done(int offset)
        {
            this.open.remove(offset);
        }
    }
}
