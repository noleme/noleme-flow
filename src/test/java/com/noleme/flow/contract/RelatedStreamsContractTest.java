package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.RunException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Streams related through {@code until(…)} and {@code Latest}. How two streams interleave depends on the runtime, so
 * these generators are scripted: each item waits, by skipping, until what must come before it has happened. A stream
 * that is said to be endless skips forever, and only a relation can end it.
 */
@Timeout(20)
class RelatedStreamsContractTest
{
    /* The generator isn't called again, the items already generated finish, and the accumulator runs on those */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testASignalEndsAnEndlessStream(Runtimes runtime) throws Exception
    {
        var seen = new AtomicInteger();
        var control = Flow.stream(() -> script(when(() -> seen.get() == 3, "go on"), now("halt")));
        var result = Flow.stream(() -> endless(now(1), now(2), now(3)))
            .until(control, "halt"::equals)
            .pipe(i -> i * 10)
            .pipe(i -> count(seen, i))
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of(10, 20, 30), runtime.run(result).get(result));
    }

    /* A condition that fails fails the run, rather than leaving an endless stream without its end */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testASignalThatFails(Runtimes runtime)
    {
        var control = Flow.stream(() -> script(now("halt")));
        var flow = Flow.stream(() -> endless(now(1)))
            .until(control, _ -> { throw new IOException("unreadable"); })
            .sink(_ -> {})
        ;

        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(flow));

        Assertions.assertInstanceOf(IOException.class, error.getCause());
        Assertions.assertEquals("unreadable", error.getCause().getMessage());
    }

    /* The item that ends its own stream runs all of its steps */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamEndsItself(Runtimes runtime) throws Exception
    {
        var calls = new AtomicInteger();
        var numbers = Flow.<Integer>stream(() -> () -> Next.item(calls.incrementAndGet()));
        var result = numbers.until(numbers, i -> i == 4).pipe(i -> i * 10).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of(10, 20, 30, 40), runtime.run(result).get(result));
        Assertions.assertEquals(4, calls.get());
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheFirstOfSeveralSignalsEndsTheStream(Runtimes runtime) throws Exception
    {
        var seen = new AtomicInteger();
        var never = Flow.<String>stream(() -> endless());
        var control = Flow.stream(() -> script(when(() -> seen.get() == 1, "halt")));
        var result = Flow.stream(() -> endless(now(1)))
            .until(never, "halt"::equals)
            .until(control, "halt"::equals)
            .pipe(i -> count(seen, i))
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of(1), runtime.run(result).get(result));
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testOneSignalEndsSeveralStreams(Runtimes runtime) throws Exception
    {
        var seen = new AtomicInteger();
        var control = Flow.stream(() -> endless(when(() -> seen.get() == 3, "halt")));
        var left = Flow.stream(() -> endless(now(1), now(2))).until(control, "halt"::equals);
        var right = Flow.stream(() -> endless(now(3))).until(control, "halt"::equals);
        var result = left.pipe(i -> count(seen, i)).accumulate(List::copyOf)
            .join(right.pipe(i -> count(seen, i)).accumulate(List::copyOf), List::of)
            .collect()
        ;

        Assertions.assertEquals(List.of(List.of(1, 2), List.of(3)), runtime.run(result).get(result));
    }

    /* The join doesn't wait: there is no value at first, then the last one produced */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testLatestFollowsTheOtherStream(Runtimes runtime) throws Exception
    {
        var statuses = new AtomicInteger();
        var joined = new AtomicInteger();
        var status = Flow.stream(() -> script(when(() -> joined.get() == 1, "a"), when(() -> joined.get() == 2, "b"), now("c"))).pipe(s -> s + "!");
        status.sink(_ -> statuses.incrementAndGet());
        var result = Flow.stream(() -> script(now(1), when(() -> statuses.get() == 1, 2), when(() -> statuses.get() == 3, 3), when(() -> joined.get() == 3, 4)))
            .join(Window.soFar(status), (i, latest) -> i + latest.orElse("-"))
            .pipe(s -> count(joined, s))
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of("1-", "2a!", "3c!", "4c!"), runtime.run(result).get(result));
    }

    /* A second run doesn't see the values of the first */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testEachRunStartsWithoutALatestValue(Runtimes runtime) throws Exception
    {
        var joined = new AtomicInteger();
        var status = Flow.stream(() -> script(when(() -> joined.get() % 2 == 1, "a")));
        var statuses = new AtomicInteger();
        status.sink(_ -> statuses.incrementAndGet());
        var result = Flow.stream(() -> {
                int before = statuses.get();
                return script(now(1), when(() -> statuses.get() == before + 1, 2));
            })
            .join(Window.soFar(status), (i, latest) -> i + latest.orElse("-"))
            .pipe(s -> count(joined, s))
            .accumulate(List::copyOf)
            .collect()
        ;
        var flow = runtime.compile(result);

        Assertions.assertEquals(List.of("1-", "2a"), flow.run().get(result));
        Assertions.assertEquals(List.of("1-", "2a"), flow.run().get(result));
    }

    /* An interrupted item produces no value, so the one before it stays; a null value reads as none */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testLatestAfterAnInterruptionAndANull(Runtimes runtime) throws Exception
    {
        var statuses = new AtomicInteger();
        var joined = new AtomicInteger();
        var source = Flow.stream(() -> script(now(1), now(2), when(() -> joined.get() == 1, 3)));
        var status = source.pipe(i -> switch (i) {
            case 1 -> "a";
            case 2 -> throw interrupt();
            default -> null;
        });
        /* An interrupted item doesn't reach the sink: count what follows it, item 2 having ended by the time 3 comes */
        status.sink(_ -> statuses.incrementAndGet());
        var tried = new AtomicInteger();
        source.sink(_ -> tried.incrementAndGet());
        var result = Flow.stream(() -> script(when(() -> statuses.get() == 1 && tried.get() == 2, 1), when(() -> statuses.get() == 2, 2)))
            .join(Window.soFar(status), (i, latest) -> i + latest.orElse("-"))
            .pipe(s -> count(joined, s))
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of("1a", "2-"), runtime.run(result).get(result));
    }

    /* The step that Latest reads has consumers of its own, in its item and after its stream */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testLatestDoesntTakeTheValueFromItsOtherConsumers(Runtimes runtime) throws Exception
    {
        var statuses = new AtomicInteger();
        var status = Flow.stream(() -> script(now(1), now(2), now(3)));
        status.sink(_ -> statuses.incrementAndGet());
        var plus = status.join(status.pipe(i -> i * 10), Integer::sum).accumulate(List::copyOf);
        var all = status.accumulate(List::copyOf);
        var result = Flow.stream(() -> script(when(() -> statuses.get() == 3, 0)))
            .join(Window.soFar(status), (_, latest) -> latest.orElse(-1))
            .join(Window.soFar(status), (first, second) -> List.of(first, second.orElse(-1)))
            .accumulate(List::copyOf)
            .join(all, (latest, values) -> List.of(latest, values))
            .join(plus, (others, sums) -> List.of(others, sums))
            .collect()
        ;

        Assertions.assertEquals(
            List.of(List.of(List.of(List.of(3, 3)), List.of(1, 2, 3)), List.of(11, 22, 33)),
            runtime.run(result).get(result)
        );
    }

    /* Streams that only serve others end with them, one through the other included, and aren't asked for more */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testSideOnlyStreamsEndWithTheOnesTheyServe(Runtimes runtime) throws Exception
    {
        var far = Flow.stream(() -> endless(now(100)));
        var near = Flow.stream(() -> endless(now(10))).join(Window.soFar(far), (i, _) -> i);
        var control = Flow.<String>stream(() -> endless());
        var result = Flow.stream(() -> script(now(1), now(2)))
            .until(control, "halt"::equals)
            .join(Window.soFar(near), (i, _) -> i)
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of(1, 2), runtime.run(result).get(result));
    }

    /* A stream whose input was interrupted never starts: what only serves it ends too */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamThatDoesntStartEndsWhatServesIt(Runtimes runtime) throws Exception
    {
        var control = Flow.<String>stream(() -> endless());
        var result = Flow.from(() -> 1).interrupt()
            .<Integer>stream(_ -> endless())
            .until(control, "halt"::equals)
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of(), runtime.run(result).get(result));
    }

    /* With a consumer of its own, a control stream isn't only a signal: it goes on to its own end */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAControlStreamWithAConsumerGoesOn(Runtimes runtime) throws Exception
    {
        var audit = new CopyOnWriteArrayList<String>();
        var control = Flow.stream(() -> endless(now("halt"), now("after"), now("end")));
        control.until(control, "end"::equals);
        control.sink(audit::add);
        var result = Flow.stream(() -> endless(now(1))).until(control, "halt"::equals).sink(_ -> {});

        runtime.run(result);
        Assertions.assertEquals(List.of("halt", "after", "end"), audit);
    }

    /* Nor does it end with the stream it could have ended */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAControlStreamWithAConsumerOutlivesTheOthers(Runtimes runtime) throws Exception
    {
        var audit = new CopyOnWriteArrayList<String>();
        var calls = new AtomicInteger();
        var control = Flow.stream(() -> script(when(() -> calls.incrementAndGet() > 20, "late")));
        control.sink(audit::add);
        var result = Flow.stream(() -> script(now(1))).until(control, "halt"::equals).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of(1), runtime.run(result).get(result));
        Assertions.assertEquals(List.of("late"), audit);
    }

    /* The items of related streams may start streams of their own, and what those accumulate can be read or end a stream */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testRelatedStreamsWithNestedOnes(Runtimes runtime) throws Exception
    {
        var joined = new AtomicInteger();
        var summed = new AtomicInteger();
        var sums = Flow.stream(() -> script(now(1), when(() -> joined.get() == 1, 2), when(() -> joined.get() == 2, 3)))
            .stream(i -> script(now(i), now(i * 10)))
            .accumulate(values -> values.stream().mapToInt(Integer::intValue).sum())
        ;
        sums.sink(_ -> summed.incrementAndGet());
        var result = Flow.stream(() -> endless(when(() -> summed.get() == 1, "a"), when(() -> summed.get() == 2, "b")))
            .until(sums, sum -> sum == 33)
            .join(Window.soFar(sums), (s, sum) -> s + sum.orElse(0))
            .stream(s -> script(now(s + "x"), now(s + "y")))
            .accumulate(List::copyOf)
            .pipe(list -> count(joined, list))
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of(List.of("a11x", "a11y"), List.of("b22x", "b22y")), runtime.run(result).get(result));
    }

    /* A predicate runs as a step: its failure is one */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAFailingPredicateFailsTheRun(Runtimes runtime)
    {
        var control = Flow.stream(() -> script(now("x")));
        var result = Flow.<Integer>stream(() -> endless())
            .until(control, _ -> { throw new IllegalStateException("bad predicate"); })
            .accumulate()
        ;

        var thrown = Assertions.assertThrows(RunException.class, () -> runtime.run(result));
        Assertions.assertEquals("bad predicate", thrown.getCause().getMessage());
    }

    private static <T> T count(AtomicInteger counter, T value)
    {
        counter.incrementAndGet();
        return value;
    }

    /**
     * An item, and what must have happened before it is generated.
     */
    private record Scripted<T>(BooleanSupplier ready, T value) {}

    private static <T> Scripted<T> now(T value)
    {
        return new Scripted<>(() -> true, value);
    }

    private static <T> Scripted<T> when(BooleanSupplier ready, T value)
    {
        return new Scripted<>(ready, value);
    }

    /**
     * Generates each item once it is ready, then ends.
     */
    @SafeVarargs
    private static <T> Generator<T> script(Scripted<T>... items)
    {
        return new Script<>(List.of(items), Next.end());
    }

    /**
     * Generates each item once it is ready, then never ends.
     */
    @SafeVarargs
    private static <T> Generator<T> endless(Scripted<T>... items)
    {
        return new Script<>(List.of(items), Next.skip());
    }

    private static final class Script<T> implements Generator<T>
    {
        private final Iterator<Scripted<T>> items;
        private final Next<T> last;
        private Optional<Scripted<T>> pending = Optional.empty();

        Script(List<Scripted<T>> items, Next<T> last)
        {
            this.items = items.iterator();
            this.last = last;
        }

        @Override
        public Next<T> next() throws InterruptedException
        {
            if (this.pending.isEmpty() && this.items.hasNext())
                this.pending = Optional.of(this.items.next());
            if (this.pending.isPresent() && this.pending.get().ready().getAsBoolean())
            {
                var item = this.pending.get();
                this.pending = Optional.empty();
                return Next.item(item.value());
            }
            /* As a generator that has nothing yet should: the runtimes call it again at once */
            Thread.sleep(1);
            return this.pending.isPresent() ? Next.skip() : this.last;
        }
    }
}
