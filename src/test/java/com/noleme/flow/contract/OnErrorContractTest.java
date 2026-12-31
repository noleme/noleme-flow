package com.noleme.flow.contract;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.Endable;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.Wrapper;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.node.Fallible;
import com.noleme.flow.node.Node;
import com.noleme.flow.slice.Slice;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Error branches: the first one that matches handles the failure, and none of the nodes of the others run.
 */
class OnErrorContractTest
{
    /* The failures that each branch received, as "branch value: cause", and the values that went through the main flow */
    private final Set<String> told = ConcurrentHashMap.newKeySet();
    private final Set<Object> written = ConcurrentHashMap.newKeySet();

    /* The four forms of onError at once: for all failures, for a type of exception, with a condition on the exception, and with a
       condition on the value the step was given */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testTheFirstBranchThatMatchesTakesAFailure(Runtimes runtime) throws Exception
    {
        var orders = List.of(new Order(0, false), new Order(1, false), new Order(2, true), new Order(3, false), new Order(4, true), new Order(5, false));
        runtime.run(Flow.stream(() -> new IterableGenerator<>(orders)).setMaxParallelism(4)
            .pipe(order -> switch (order.id()) {
                case 0 -> order;
                case 1, 2 -> throw new FileNotFoundException("missing");
                case 3, 4 -> throw new TimeoutException("late");
                default -> throw new IllegalStateException("odd");
            })
            .onError(IOException.class, errors -> errors.sink(this.tell("io")))
            .onError((order, _) -> order.isUrgent(), errors -> errors.sink(this.tell("urgent")))
            .onError(e -> e.getMessage().equals("late"), errors -> errors.sink(this.tell("late")))
            .onError(errors -> errors.sink(this.tell("other")))
            .sink(this.written::add)
        );

        Assertions.assertEquals(Set.of(orders.get(0)), this.written);
        Assertions.assertEquals(Set.of(
            "io " + orders.get(1) + ": missing",
            /* It's also urgent, but the branch for IOException comes first */
            "io " + orders.get(2) + ": missing",
            "late " + orders.get(3) + ": late",
            "urgent " + orders.get(4) + ": late",
            "other " + orders.get(5) + ": odd"
        ), this.told);
    }

    /* The same branches with failures(…), which can be mixed with onError(…) and follows the same rules */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testBranchesAsNodes(Runtimes runtime) throws Exception
    {
        var orders = List.of(new Order(0, false), new Order(1, false), new Order(2, true), new Order(3, false), new Order(4, false), new Order(5, false));
        var isUp = Flow.from(() -> true);
        var step = Flow.stream(() -> new IterableGenerator<>(orders)).setMaxParallelism(4)
            .pipe(order -> switch (order.id()) {
                case 0 -> order;
                case 1 -> throw new FileNotFoundException("missing");
                case 2, 3 -> throw new TimeoutException("late");
                default -> throw new IllegalStateException("odd");
            })
        ;
        var io = step.failures(IOException.class).pipe(letter -> "io " + letter.value().id());
        var urgent = step.failures((order, _) -> order.isUrgent()).pipe(letter -> "urgent " + letter.value().id());
        step.onError(e -> e.getMessage().equals("late"), errors -> errors.sink(this.tell("late")));
        var never = step.failures(e -> e.getMessage().equals("late")).pipe(letter -> "never " + letter.value().id());
        var backup = step.failures(isUp, up -> up).pipe(letter -> "backup " + letter.value().id());
        var rest = step.failures().pipe(letter -> "rest " + letter.value().id());
        runtime.run(step.pipe(order -> "passed " + order.id()).or(io).or(urgent).or(never).or(backup).or(rest).sink(this.written::add));

        Assertions.assertEquals(Set.of("passed 0", "io 1", "urgent 2", "backup 4", "backup 5"), this.written);
        Assertions.assertEquals(Set.of("late " + orders.get(3) + ": late"), this.told);

        /* A branch that would never be used is refused, as with onError(…) */
        this.assertRefused("would never be used", () -> {
            var any = one().pipe(i -> i);
            any.failures();
            any.failures(IOException.class);
        });
        /* These methods can be called without knowing the type of the node */
        for (Fallible<?, ?> any : List.<Fallible<?, ?>>of(one().pipe(_ -> fail()), one().sink(_ -> fail())))
        {
            this.told.clear();
            any.failures(TimeoutException.class);
            runtime.run(any.nonFatal(letter -> this.told.add("left " + letter.value())));
            Assertions.assertEquals(Set.of("left 1"), this.told);
        }
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testEveryStepThatCanFail(Runtimes runtime) throws Exception
    {
        this.assertTaken(runtime, "null: refused", tells -> anything(Flow.from(() -> fail()).onError(tells)));
        this.assertTaken(runtime, "1: refused", tells -> anything(one().pipe(_ -> fail()).onError(tells)));
        this.assertTaken(runtime, "1: refused", tells -> anything(one().join(Flow.from(() -> 2), (_, _) -> fail()).onError(tells)));
        this.assertTaken(runtime, "1: refused", tells -> anything(one().interruptIf(_ -> fail()).onError(tells)));
        this.assertTaken(runtime, "1: refused", tells -> anything(one().open(_ -> OnErrorContractTest.<InputStream>fail()).onError(tells)));
        this.assertTaken(runtime, "null: refused", tells -> anything(one().interrupt().orElse(() -> fail()).onError(tells)));

        runtime.run(one().sink(_ -> fail()).onError(errors -> errors.sink(this.tell("any"))));
        Assertions.assertEquals(Set.of("any 1: refused"), this.told);
    }

    /* Failures that no branch handles go to nonFatal, or fail the run without it */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatNoBranchTakes(Runtimes runtime) throws Exception
    {
        var left = one().pipe(_ -> fail())
            .onError(TimeoutException.class, errors -> errors.sink(this.tell("late")))
            .nonFatal(letter -> this.told.add("left " + letter.cause().getMessage()))
            .orElse(() -> 2).collect()
        ;
        Assertions.assertEquals(2, runtime.run(left).get(left));
        Assertions.assertEquals(Set.of("left refused"), this.told);

        this.told.clear();
        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(one().pipe(_ -> fail()).onError(TimeoutException.class, errors -> errors.sink(this.tell("late")))));
        Assertions.assertEquals("refused", error.getCause().getMessage());
        Assertions.assertEquals(Set.of(), this.told);

        /* An Error isn't handled by error branches, nor by nonFatal */
        Assertions.assertThrows(StackOverflowError.class, () -> runtime.run(one().pipe(_ -> { throw new StackOverflowError(); }).onError(errors -> errors.sink(this.tell("any")))));
        /* An interruption isn't a failure either */
        runtime.run(one().pipe(_ -> { throw interrupt(); }).onError(errors -> errors.sink(this.tell("any"))));
        Assertions.assertEquals(Set.of(), this.told);
    }

    /* The backup is only used if it's up, which is checked once per run, and this check takes longer than the first failure */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testABranchThatDependsOnAnotherNode(Runtimes runtime) throws Exception
    {
        for (boolean isUp : List.of(true, false))
        {
            this.told.clear();
            this.written.clear();
            var backup = Flow.from(() -> {
                Thread.sleep(20);
                return isUp ? "up" : "down";
            });
            runtime.run(Flow.stream(() -> new IterableGenerator<>(range(0, 10))).setMaxParallelism(4)
                .pipe(failingOn(5))
                .onError(backup, status -> status.equals("up"), errors -> errors.sink(this.tell("backup")))
                .onError(errors -> errors.sink(this.tell("refused")))
                .sink(this.written::add)
            );

            String branch = isUp ? "backup" : "refused";
            Assertions.assertEquals(Set.of(branch + " 0: refused", branch + " 5: refused"), this.told);
            Assertions.assertEquals(Set.of(1, 2, 3, 4, 6, 7, 8, 9), this.written);
        }
    }

    /* If the other node was skipped for an item, the step still runs, and the branches that depend on this node are ignored */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAConditionWithoutAValue(Runtimes runtime) throws Exception
    {
        var orders = Flow.stream(() -> new IterableGenerator<>(range(0, 12))).setMaxParallelism(4);
        var grades = orders.interruptIf(i -> i % 4 < 2).pipe(i -> i % 3 == 0 ? null : i);
        orders.pipe(failingOn(2))
            .onError(grades, grade -> grade == null, errors -> errors.sink(this.tell("ungraded")))
            .onError(grades, grade -> grade > 5, errors -> errors.sink(this.tell("high")))
            .onError(errors -> errors.sink(this.tell("other")))
            .sink(this.written::add)
        ;
        runtime.run(orders);

        /* null is a value like any other: 6 has a null grade, whereas 0, 4 and 8 don't have a grade */
        Assertions.assertEquals(Set.of("ungraded 6: refused", "high 10: refused", "other 0: refused", "other 2: refused", "other 4: refused", "other 8: refused"), this.told);
        Assertions.assertEquals(Set.of(1, 3, 5, 7, 9, 11), this.written);

        this.told.clear();
        var never = Flow.from(() -> 1).interrupt();
        var one = one().pipe(_ -> fail()).onError(never, _ -> true, errors -> errors.sink(this.tell("never"))).onError(errors -> errors.sink(this.tell("other"))).orElse(() -> 2).collect();
        Assertions.assertEquals(2, runtime.run(one).get(one));
        Assertions.assertEquals(Set.of("other 1: refused"), this.told);

        /* There is no other branch to handle the failure, so the run fails */
        Assertions.assertThrows(RunException.class, () -> runtime.run(one().pipe(_ -> fail()).onError(Flow.from(() -> 1).interrupt(), _ -> true, errors -> errors.sink(this.tell("never")))));
    }

    /* When a condition uses the step's own input, the step is still skipped if this input is */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAConditionOnItsOwnInput(Runtimes runtime) throws Exception
    {
        var orders = Flow.stream(() -> new IterableGenerator<>(range(0, 8))).setMaxParallelism(4).interruptIf(i -> i == 4);
        orders.pipe(failingOn(2))
            .onError(orders, i -> i > 5, errors -> errors.sink(this.tell("high")))
            .onError(errors -> errors.sink(this.tell("other")))
            .sink(this.written::add)
        ;
        runtime.run(orders);

        Assertions.assertEquals(Set.of("high 6: refused", "other 0: refused", "other 2: refused"), this.told);
        Assertions.assertEquals(Set.of(1, 3, 5, 7), this.written);
    }

    /* The other node can run for the item that started the stream, or belong to an error branch of another step of the same item */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhereTheOtherNodeCanBe(Runtimes runtime) throws Exception
    {
        var customers = Flow.stream(() -> new IterableGenerator<>(range(1, 5))).setMaxParallelism(2);
        var isKnown = customers.interruptIf(customer -> customer == 3).pipe(customer -> customer % 2 == 0);
        customers.stream(customer -> new IterableGenerator<>(List.of(10 * customer, 10 * customer + 1))).setMaxParallelism(2)
            .pipe(failingOn(10))
            .onError(isKnown, known -> known, errors -> errors.sink(this.tell("known")))
            .onError(customers, customer -> customer == 1, errors -> errors.sink(this.tell("first")))
            .onError(errors -> errors.sink(this.tell("unknown")))
            .sink(this.written::add)
        ;
        runtime.run(customers);
        Assertions.assertEquals(Set.of("first 10: refused", "known 20: refused", "unknown 30: refused", "known 40: refused"), this.told);
        Assertions.assertEquals(Set.of(11, 21, 31, 41), this.written);

        this.told.clear();
        this.written.clear();
        var orders = Flow.stream(() -> new IterableGenerator<>(range(0, 10))).setMaxParallelism(4);
        var first = orders.pipe(failingOn(2));
        orders.pipe(failingOn(3))
            .onError(first.failures(), letter -> letter.value() > 0, errors -> errors.sink(this.tell("both")))
            .onError(errors -> errors.sink(this.tell("second")))
            .sink(this.written::add)
        ;
        runtime.run(orders);
        Assertions.assertEquals(Set.of("second 0: refused", "second 3: refused", "both 6: refused", "second 9: refused"), this.told);
        Assertions.assertEquals(Set.of(1, 2, 4, 5, 7, 8), this.written);
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testEveryStepThatCanDependOnAnotherNode(Runtimes runtime) throws Exception
    {
        this.assertDepends(runtime, "null", () -> Flow.from(() -> fail()));
        this.assertDepends(runtime, "1", () -> one().pipe(_ -> fail()));
        this.assertDepends(runtime, "1", () -> one().join(Flow.from(() -> 2), (_, _) -> fail()));
        this.assertDepends(runtime, "null", () -> one().interrupt().orElse(() -> fail()));
        this.assertDepends(runtime, "1", () -> one().sink(_ -> fail()));
        /* The step that gives items their time, and the ones that create items from other streams */
        this.assertDepends(runtime, "1", () -> Flow.stream(() -> new IterableGenerator<>(List.of(1))).timed(_ -> fail(), Watermarks.bounded(Duration.ZERO)));
        this.assertDepends(runtime, "1", () -> timed(List.of(1)).join(Window.within(Duration.ZERO, timed(List.of(1))).on(i -> i, i -> i), (_, _) -> fail()));
        this.assertDepends(runtime, "[1]", () -> timed(List.of(1)).accumulate(Window.tumbling(Duration.ofSeconds(5)), (_, _) -> fail()));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatABranchCantDependOn(Runtimes runtime)
    {
        this.assertRefused("which doesn't have one when it fails", () -> {
            var price = one().pipe(i -> i);
            price.onError(price, _ -> true, errors -> errors.sink(this.tell("any")));
        });

        /* A node of another stream has several values, and so do the streams that a window join takes its items from */
        this.assertDoesntCompile(runtime, "can have several values", one().pipe(i -> i).onError(Flow.stream(() -> new IterableGenerator<>(List.of(1))), _ -> true, errors -> errors.sink(this.tell("any"))));
        var left = timed(List.of(1));
        this.assertDoesntCompile(runtime, "can have several values", left.join(Window.within(Duration.ZERO, timed(List.of(1))).on(i -> i, i -> i), Integer::sum).onError(left, _ -> true, errors -> errors.sink(this.tell("any"))));

        /* The step would be waiting for its own failure */
        var price = one().pipe(i -> i);
        List<FlowOut<Integer>> asked = new ArrayList<>();
        price.onError(IOException.class, errors -> asked.add(errors.pipe(DeadLetter::value)));
        this.assertDoesntCompile(runtime, "circular", price.onError(asked.getFirst(), _ -> true, errors -> errors.sink(this.tell("any"))));
    }

    /* Accumulators, orElse and or run after an interruption, but not in an error branch that isn't used */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testNothingRunsInABranchThatIsntTaken(Runtimes runtime) throws Exception
    {
        var items = Flow.stream(() -> new IterableGenerator<>(range(0, 60))).setMaxParallelism(8);
        /* These items are interrupted before the step, so none of its branches are used */
        items.interruptIf(i -> i % 2 == 0)
            .pipe(failingOn(3))
            .onError(errors -> {
                errors.pipe(DeadLetter::value).interruptIf(i -> i % 5 == 0).orElse(() -> -1).sink(i -> this.told.add("fallback " + i));
                errors.stream(letter -> new IterableGenerator<>(List.of(letter.value(), letter.value() + 100)))
                    .accumulate((Collection<Integer> pair) -> List.copyOf(pair))
                    .sink(pair -> this.told.add("pair " + pair))
                ;
                errors.stream(letter -> new IterableGenerator<>(List.of(letter.value(), letter.value() + 100)))
                    .accumulate(() -> 0, Integer::sum)
                    .sink(sum -> this.told.add("sum " + sum))
                ;
                errors.interrupt().or(errors.interrupt()).orElse(() -> new DeadLetter<>(0, null)).sink(_ -> this.told.add("neither"));
            })
            .sink(this.written::add)
        ;
        runtime.run(items);

        var failed = range(0, 60).stream().filter(i -> i % 2 != 0 && i % 3 == 0).toList();
        Set<String> expected = new TreeSet<>(Set.of("neither"));
        failed.forEach(i -> expected.addAll(List.of("fallback " + (i % 5 == 0 ? -1 : i), "pair [" + i + ", " + (i + 100) + "]", "sum " + (2 * i + 100))));
        Assertions.assertEquals(expected, new TreeSet<>(this.told));
        Assertions.assertEquals(Set.copyOf(range(0, 60).stream().filter(i -> i % 2 != 0 && i % 3 != 0).toList()), this.written);
    }

    /* The same outside of a stream, where the state of a branch isn't cleared at the end of an item */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testABranchOutsideOfAStream(Runtimes runtime) throws Exception
    {
        for (boolean fails : List.of(true, false))
        {
            this.told.clear();
            var main = Flow.from(() -> 1).pipe(i -> fails ? fail() : i).onError(errors -> {
                errors.interrupt().orElse(() -> new DeadLetter<>(0, null)).sink(_ -> this.told.add("fallback"));
                errors.stream(_ -> new IterableGenerator<Integer>(List.of())).accumulate(Collection::size).sink(size -> this.told.add("size " + size));
            }).orElse(() -> 2).collect();

            Assertions.assertEquals(fails ? 2 : 1, runtime.run(main).get(main));
            Assertions.assertEquals(fails ? Set.of("fallback", "size 0") : Set.of(), this.told);
        }
    }

    /* The fallback receives the failure, and only runs if there is one */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testComingBack(Runtimes runtime) throws Exception
    {
        var asked = new AtomicInteger();
        var price = Flow.stream(() -> new IterableGenerator<>(range(0, 30))).setMaxParallelism(4).pipe(failingOn(3));
        var fallback = price.failures().pipe(letter -> {
            asked.incrementAndGet();
            return -letter.value();
        });
        var all = price.or(fallback).accumulate((Collection<Integer> prices) -> List.copyOf(prices)).collect();

        Assertions.assertEquals(range(0, 30).stream().map(i -> i % 3 == 0 ? -i : i).toList(), runtime.run(all).get(all));
        Assertions.assertEquals(10, asked.get());
    }

    /* Two steps share an error branch, in which orElse only runs if one of them fails */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testBranchesThatMeet(Runtimes runtime) throws Exception
    {
        var first = Flow.stream(() -> new IterableGenerator<>(range(1, 40))).setMaxParallelism(4).pipe(failingOn(3));
        var unreadable = first.failures();
        var second = first.pipe(failingOn(5));
        var unknown = second.failures();
        second.sink(this.written::add);
        unreadable.or(unknown)
            .pipe(DeadLetter::value)
            .interruptIf(i -> i == 9 || i == 10).orElse(() -> 0)
            .sink(i -> this.told.add("" + i))
        ;
        runtime.run(second);

        Assertions.assertEquals(range(1, 40).stream().filter(i -> i % 3 == 0 || i % 5 == 0).map(i -> "" + (i == 9 || i == 10 ? 0 : i)).collect(Collectors.toSet()), this.told);
        Assertions.assertEquals(range(1, 40).stream().filter(i -> i % 3 != 0 && i % 5 != 0).collect(Collectors.toSet()), this.written);
    }

    /* A node that joins or waits for a node of an error branch belongs to this branch, on either side of the join: an orElse after
       it doesn't run for the items that didn't fail */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatJoinsABranch(Runtimes runtime) throws Exception
    {
        List<BinaryOperator<FlowOut<Integer>>> shapes = List.of(
            (item, failed) -> failed.join(item, (_, i) -> i),
            (item, failed) -> item.join(failed, (i, _) -> i),
            (item, failed) -> failed.waitFor(item),
            (item, failed) -> item.waitFor(failed),
            (item, failed) -> item.waitFor(item, failed.pipe(i -> i)),
            (item, failed) -> item.join(item.join(failed, (i, _) -> i), (i, _) -> i)
        );
        for (var shape : shapes)
        {
            this.told.clear();
            var items = Flow.stream(() -> new IterableGenerator<>(range(1, 10))).setMaxParallelism(4);
            var both = shape.apply(items, items.pipe(failingOn(3)).failures().pipe(DeadLetter::value));
            both.interruptIf(i -> i == 6).orElse(() -> -1).sink(i -> this.told.add("" + i));
            both.stream(i -> new IterableGenerator<>(List.of(i))).accumulate(all -> List.copyOf(all)).sink(all -> this.told.add("" + all));
            runtime.run(items);
            Assertions.assertEquals(Set.of("3", "-1", "9", "[3]", "[6]", "[9]"), this.told, "shape " + shapes.indexOf(shape));
        }
    }

    /* A node that needs two branches only runs if both are used, and a node that needs either of them runs if one of them is */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatNeedsSeveralBranches(Runtimes runtime) throws Exception
    {
        var items = Flow.stream(() -> new IterableGenerator<>(range(1, 61))).setMaxParallelism(4);
        var two = items.pipe(failingOn(2)).failures().pipe(DeadLetter::value);
        var three = items.pipe(failingOn(3)).failures().pipe(DeadLetter::value);
        var five = items.pipe(failingOn(5)).failures().pipe(DeadLetter::value);
        items.join(two, (i, _) -> i).join(three, (i, _) -> i).interruptIf(i -> i == 12).orElse(() -> 0).sink(i -> this.told.add("both " + i));
        two.or(three).join(five, (i, _) -> i).interruptIf(i -> i == 10).orElse(() -> 0).sink(i -> this.told.add("any " + i));
        runtime.run(items);

        Set<String> expected = new TreeSet<>();
        range(1, 61).stream().filter(i -> i % 6 == 0).forEach(i -> expected.add("both " + (i == 12 ? 0 : i)));
        range(1, 61).stream().filter(i -> i % 5 == 0 && (i % 2 == 0 || i % 3 == 0)).forEach(i -> expected.add("any " + (i == 10 ? 0 : i)));
        Assertions.assertEquals(expected, new TreeSet<>(this.told));
    }

    /* A node that waits for a whole stream doesn't use its items, so it doesn't belong to the branch in which the stream was started */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitingForAStreamOfABranch(Runtimes runtime) throws Exception
    {
        var fallbacks = new AtomicInteger();
        var items = Flow.stream(() -> new IterableGenerator<>(range(0, 20))).setMaxParallelism(4);
        var parts = items.pipe(failingOn(2)).failures().stream(_ -> new IterableGenerator<>(range(0, 3)));
        items.waitFor(parts).interrupt().orElse(() -> -1).sink(_ -> fallbacks.incrementAndGet());
        runtime.run(items);

        Assertions.assertEquals(20, fallbacks.get());
    }

    /* The other side of the join is interrupted long before the step fails: the nodes that can run after an interruption have to
       wait until the step is over */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testASkipBeforeTheFailure(Runtimes runtime) throws Exception
    {
        var fallbacks = new AtomicInteger();
        var sizes = new AtomicInteger();
        var items = Flow.stream(() -> new IterableGenerator<>(range(0, 6))).setMaxParallelism(3);
        var failed = items.pipe(i -> {
            Thread.sleep(10);
            return failingOn(2).transform(i);
        }).failures();
        var skipped = items.interrupt();
        failed.join(skipped, (_, i) -> i).orElse(() -> -1).sink(_ -> fallbacks.incrementAndGet());
        skipped.waitFor(failed).stream(i -> new IterableGenerator<>(List.of(i))).accumulate(Collection::size).sink(_ -> sizes.incrementAndGet());
        runtime.run(items);

        Assertions.assertEquals(3, fallbacks.get());
        Assertions.assertEquals(3, sizes.get());
    }

    /* The steps of an error branch can fail as well, and have their own error branches */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testABranchOfABranch(Runtimes runtime) throws Exception
    {
        runtime.run(Flow.stream(() -> new IterableGenerator<>(range(0, 20))).setMaxParallelism(4)
            .pipe(failingOn(2)).onError(errors -> errors
                .pipe(letter -> failingOn(4).transform(letter.value()))
                .onError(again -> again.interrupt().orElse(() -> null).sink(_ -> this.told.add("again")))
                .sink(i -> this.told.add("once " + i))
            )
            .sink(this.written::add)
        );
        Assertions.assertEquals(Set.of("again", "once 2", "once 6", "once 10", "once 14", "once 18"), this.told);

        var full = new IOException("full");
        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(one().pipe(_ -> fail()).onError(errors -> errors.sink(_ -> { throw full; }))));
        Assertions.assertSame(full, error.getCause());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAConditionThatFails(Runtimes runtime) throws Exception
    {
        var wrong = new IllegalStateException("wrong");
        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(one().pipe(_ -> fail())
            .onError(_ -> { throw wrong; }, errors -> errors.sink(this.tell("first")))
            .onError(errors -> errors.sink(this.tell("second")))
        ));
        Assertions.assertSame(wrong, error.getCause());
        Assertions.assertEquals("refused", wrong.getSuppressed()[0].getMessage());

        /* A condition can interrupt the item, like any actor */
        runtime.run(one().pipe(_ -> fail())
            .onError(_ -> { throw interrupt(); }, errors -> errors.sink(this.tell("first")))
            .onError(errors -> errors.sink(this.tell("second")))
        );
        Assertions.assertEquals(Set.of(), this.told);
    }

    /* In order to handle unexpected values, a step can check them and throw an exception: its error branch then receives the value */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAValueThatCountsAsAFailure(Runtimes runtime) throws Exception
    {
        record Response(int id, int status) {}
        runtime.run(Flow.stream(() -> new IterableGenerator<>(List.of(200, 503, 404, 200, 500))).setMaxParallelism(2)
            .pipe(status -> new Response(status / 100, status))
            .pipe(response -> {
                if (response.status() >= 400)
                    throw new IOException("status " + response.status());
                return response;
            })
            .onError((response, _) -> response.status() >= 500, errors -> errors.sink(letter -> this.told.add("server " + letter.value().status())))
            .onError(errors -> errors.sink(letter -> this.told.add("client " + letter.value().status())))
            .sink(response -> this.written.add(response.status()))
        );
        Assertions.assertEquals(Set.of("server 503", "server 500", "client 404"), this.told);
        Assertions.assertEquals(Set.of(200), this.written);
    }

    /* A step that gets interrupted because the run is stopping didn't fail, even if it throws another exception: its conditions
       aren't checked, and no branch is used */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatIsCutDidntFail(Runtimes runtime) throws Exception
    {
        var isSending = new CountDownLatch(1);
        var run = runtime.compile(one().pipe(i -> {
                isSending.countDown();
                try {
                    Thread.sleep(5_000);
                    return i;
                }
                catch (InterruptedException e) {
                    throw new IOException("closed", e);
                }
            })
            .onError(e -> this.told.add("condition " + e.getMessage()), errors -> errors.sink(this.tell("any")))
            .nonFatal(letter -> this.told.add("left " + letter.cause().getMessage()))
        ).start();
        isSending.await();
        run.interrupt();

        Assertions.assertThrows(RunException.class, run::output);
        Assertions.assertEquals(Set.of(), this.told);
    }

    /* An item isn't done until its error branch has run, so a source can safely acknowledge it */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnItemWaitsForItsBranch(Runtimes runtime) throws Exception
    {
        List<String> log = Collections.synchronizedList(new ArrayList<>());
        var next = new AtomicInteger();
        runtime.run(Flow.stream(() -> (Generator<Integer>) () -> {
                int i = next.getAndIncrement();
                return i == 10 ? Next.end() : Next.item(i).onDone(() -> log.add("done " + i));
            }).setMaxParallelism(3)
            .pipe(failingOn(2))
            .onError(errors -> errors.pipe(DeadLetter::value).pipe(i -> i).sink(i -> log.add("told " + i)))
        );

        for (int i = 0; i < 10; i++)
            Assertions.assertEquals(i % 2 == 0, log.contains("told " + i) && log.indexOf("told " + i) < log.indexOf("done " + i), log.toString());
        Assertions.assertEquals(10, log.stream().filter(line -> line.startsWith("done")).count());
    }

    /* An accumulator gathers the failures of the whole stream, and runs even if there are none */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAReportOfTheFailuresOfAStream(Runtimes runtime) throws Exception
    {
        for (int multiple : List.of(4, 100))
        {
            List<Node> reports = new ArrayList<>();
            var items = Flow.stream(() -> new IterableGenerator<>(range(1, 13))).setMaxParallelism(4)
                .pipe(failingOn(multiple))
                .onError(errors -> reports.add(errors.pipe(DeadLetter::value).accumulate((Collection<Integer> all) -> List.copyOf(all)).collect("report")))
            ;
            var sum = items.accumulate(() -> 0, Integer::sum).collect("sum");
            var output = runtime.run(sum, reports.getFirst());

            Assertions.assertEquals(multiple == 4 ? List.of(4, 8, 12) : List.of(), output.get("report", Object.class));
            Assertions.assertEquals(multiple == 4 ? 54 : 78, output.get("sum", Object.class));
        }
    }

    /* Unlike the loader of nonFatal, an error branch can use the values that the item had before the step */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testJoiningWithWhatCameBefore(Runtimes runtime) throws Exception
    {
        var names = Flow.stream(() -> new IterableGenerator<>(List.of("a", "bb", "ccc"))).setMaxParallelism(2);
        names.pipe(String::length).pipe(failingOn(2)).onError(errors -> errors
            .join(names, (letter, name) -> name + " has " + letter.value())
            .join(Flow.from(() -> "!"), String::concat)
            .sink(this.told::add)
        ).sink(this.written::add);
        runtime.run(names);

        Assertions.assertEquals(Set.of("bb has 2!"), this.told);
        Assertions.assertEquals(Set.of(1, 3), this.written);
    }

    /* A failure is only handled once the wrappers have given up */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAfterTheWrappers(Runtimes runtime) throws Exception
    {
        var attempts = new AtomicInteger();
        Wrapper twice = step -> {
            try {
                return step.call();
            }
            catch (IOException _) {
                return step.call();
            }
        };
        runtime.run(one().pipe(_ -> {
            attempts.incrementAndGet();
            return fail();
        }).with(twice).onError(errors -> errors.sink(this.tell("any"))));

        Assertions.assertEquals(2, attempts.get());
        Assertions.assertEquals(Set.of("any 1: refused"), this.told);
    }

    /* A failure has the same time as its item, unless the step that failed is the one that gives this time */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWindowsOfFailures(Runtimes runtime) throws Exception
    {
        runtime.run(timed(range(0, 20)).pipe(failingOn(4)).onError(errors -> errors
            .pipe(DeadLetter::value)
            .accumulate(Window.tumbling(Duration.ofSeconds(10)), (start, all) -> start.getEpochSecond() + ": " + all.stream().sorted().toList())
            .sink(this.told::add)
        ).sink(this.written::add));
        Assertions.assertEquals(Set.of("0: [0, 4, 8]", "10: [12, 16]"), this.told);

        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(Flow.stream(() -> new IterableGenerator<>(range(0, 20)))
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO))
            .onError(errors -> errors.accumulate(Window.tumbling(Duration.ofSeconds(10)), (_, all) -> all.size()))
        ));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStepsThatStartAStream(Runtimes runtime) throws Exception
    {
        runtime.run(timed(range(0, 10)).join(Window.within(Duration.ZERO, timed(range(0, 10))).on(i -> i, i -> i), (i, _) -> failingOn(5).transform(i))
            .onError(errors -> errors.interruptIf(letter -> letter.value() == 0).orElse(() -> new DeadLetter<>(-1, new IOException("none"))).sink(this.tell("match")))
            .sink(this.written::add)
        );
        Assertions.assertEquals(Set.of("match 5: refused", "match -1: none"), this.told);
        Assertions.assertEquals(Set.copyOf(range(0, 10).stream().filter(i -> i % 5 != 0).toList()), this.written);

        this.told.clear();
        runtime.run(timed(range(0, 10)).accumulate(Window.tumbling(Duration.ofSeconds(5)), (_, all) -> failingOn(35).transform(all.stream().mapToInt(i -> i).sum()))
            .onError(errors -> errors.sink(letter -> this.told.add(letter.value().stream().sorted().toList() + ": " + letter.cause().getMessage())))
        );
        Assertions.assertEquals(Set.of("[5, 6, 7, 8, 9]: refused"), this.told);
    }

    /* A stream that only serves another one ends along with it, even if its failures are handled: this one would never end otherwise */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamThatOnlyServesAnother(Runtimes runtime) throws Exception
    {
        var next = new AtomicInteger();
        List<Node> reports = new ArrayList<>();
        var read = Flow.stream(() -> (Generator<Integer>) () -> {
                Thread.sleep(1);
                return Next.item(next.getAndIncrement());
            })
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO))
        ;
        var rates = read
            .pipe(failingOn(2))
            .onError(errors -> {
                errors.sink(this.tell("rate"));
                errors.accumulate(Window.tumbling(Duration.ofSeconds(1000)), (_, all) -> all.size()).sink(_ -> {});
                read.join(errors, (rate, _) -> rate).sink(_ -> {});
                errors.interrupt().or(errors).sink(_ -> {});
                read.waitFor(errors).accumulate(Window.tumbling(Duration.ofSeconds(1000)), (_, all) -> all.size()).sink(_ -> {});
                reports.add(errors.accumulate(Collection::size).collect("failures"));
            })
        ;
        var output = runtime.run(Flow.stream(() -> new IterableGenerator<>(range(0, 5)))
            .pipe(i -> {
                Thread.sleep(5);
                return i;
            })
            .join(Window.soFar(rates), (i, _) -> i)
            .sink(this.written::add)
        );

        Assertions.assertEquals(Set.copyOf(range(0, 5)), this.written);
        Assertions.assertEquals(this.told.size(), output.get("failures", Object.class));
    }

    /* A stream keeps running if its items are joined with a failure that occurred outside of it, as with any other use of its items */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamAndAFailureOutsideOfIt(Runtimes runtime) throws Exception
    {
        for (int shape = 0; shape < 3; shape++)
        {
            this.told.clear();
            var failed = Flow.from(() -> fail()).failures();
            var read = Flow.stream(() -> new IterableGenerator<>(range(0, 40)));
            var rates = read.pipe(i -> {
                Thread.sleep(1);
                return failingOn(2).transform(i);
            });
            var report = switch (shape) {
                case 0 -> read.join(failed, (i, _) -> i);
                case 1 -> failed.join(read, (_, i) -> i);
                default -> rates.failures().pipe(DeadLetter::value).or(read.join(failed, (i, _) -> i));
            };
            report.sink(i -> this.told.add("" + i));
            rates.nonFatal();
            runtime.run(Flow.stream(() -> new IterableGenerator<>(range(0, 2))).join(Window.soFar(rates), (i, _) -> i).sink(_ -> {}));
            Assertions.assertEquals(40, this.told.size(), "shape " + shape);
        }
    }

    /* An endless stream that only serves an error branch ends once there can't be any more failures */
    @Timeout(5)
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamThatOnlyServesABranch(Runtimes runtime) throws Exception
    {
        var next = new AtomicInteger();
        var statuses = Flow.stream(() -> (Generator<Integer>) () -> {
            Thread.sleep(1);
            return Next.item(next.getAndIncrement());
        }).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
        runtime.run(timed(range(0, 10)).pipe(failingOn(4))
            .onError(errors -> errors.pipe(DeadLetter::value).join(Window.within(Duration.ZERO, statuses).on(i -> i, i -> i), Integer::sum).sink(i -> this.told.add("" + i)))
            .sink(this.written::add)
        );

        Assertions.assertEquals(Set.of("0", "8", "16"), this.told);
        Assertions.assertEquals(Set.of(1, 2, 3, 5, 6, 7, 9), this.written);
    }

    /* A stream made from failures runs for as long as there can be failures, even if another stream that reads it is over */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamMadeFromFailures(Runtimes runtime) throws Exception
    {
        List<FlowOut<Integer>> counts = new ArrayList<>();
        var orders = timed(range(0, 40))
            .pipe(i -> {
                Thread.sleep(1);
                return failingOn(2).transform(i);
            })
            .onError(errors -> counts.add(errors.accumulate(Window.tumbling(Duration.ofSeconds(4)), (_, all) -> all.size())))
            .sink(this.written::add)
        ;
        counts.getFirst().sink(size -> this.told.add("size " + size));
        var all = counts.getFirst().accumulate(() -> 0, Integer::sum).collect();
        var others = Flow.stream(() -> new IterableGenerator<>(range(0, 2))).join(Window.soFar(counts.getFirst()), (i, _) -> i).sink(i -> this.told.add("other " + i));

        Assertions.assertEquals(20, runtime.run(orders, others, all).get(all));
        Assertions.assertEquals(Set.of("size 2", "other 0", "other 1"), this.told);
        Assertions.assertEquals(20, this.written.size());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatIsOpen(Runtimes runtime) throws Exception
    {
        Set<Integer> closed = ConcurrentHashMap.newKeySet();
        var files = Flow.stream(() -> new IterableGenerator<>(range(0, 6))).setMaxParallelism(3).open(i -> new ByteArrayInputStream(new byte[] { i.byteValue() })
        {
            @Override
            public void close()
            {
                closed.add(i);
            }
        });
        /* The resource is still open in the error branch, and is closed afterwards */
        runtime.run(files.pipe(_ -> fail()).onError(errors -> errors.pipe(letter -> letter.value().read()).pipe(i -> i).sink(i -> this.told.add(i + " " + closed.contains(i)))));
        Assertions.assertEquals(range(0, 6).stream().map(i -> i + " false").collect(Collectors.toSet()), this.told);
        Assertions.assertEquals(Set.copyOf(range(0, 6)), closed);

        /* The DeadLetter holds the opened resource, so it can't be kept after the end of the item either */
        var error = Assertions.assertThrows(CompilationException.class, () -> runtime.compile(Flow.stream(() -> new IterableGenerator<>(range(0, 6)))
            .open(_ -> new ByteArrayInputStream(new byte[0]))
            .pipe(_ -> fail()).onError(errors -> errors.accumulate())
        ));
        Assertions.assertTrue(error.getMessage().contains("closed before it can be read"), error.getMessage());
    }

    /* When the run has to end, the error branches of the items that were already read still run */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testEndingARun(Runtimes runtime) throws Exception
    {
        var isFailing = new CountDownLatch(1);
        var hasEnded = new CountDownLatch(1);
        var next = new AtomicInteger();
        final class Endless implements Generator<Integer>, Endable
        {
            private boolean isEnding;

            @Override
            public void end()
            {
                this.isEnding = true;
            }

            @Override
            public Next<Integer> next()
            {
                return this.isEnding ? Next.stop() : Next.item(next.getAndIncrement());
            }
        }
        var run = runtime.compile(Flow.stream(Endless::new)
            .pipe(_ -> {
                isFailing.countDown();
                hasEnded.await();
                return fail();
            })
            .onError(errors -> errors.pipe(DeadLetter::value).pipe(i -> i).sink(i -> this.told.add("" + i)))
        ).start();
        isFailing.await();
        run.end();
        hasEnded.countDown();
        run.output();

        Assertions.assertEquals(range(0, next.get()).stream().map(i -> "" + i).collect(Collectors.toSet()), this.told);
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatIsRefused(Runtimes runtime)
    {
        this.assertRefused("would never be used", () -> one().pipe(i -> i).nonFatal().onError(errors -> errors.sink(this.tell("any"))));
        this.assertRefused("would never be used", () -> one().pipe(i -> i).onError(errors -> errors.sink(this.tell("any"))).onError(IOException.class, errors -> errors.sink(this.tell("io"))));
        this.assertRefused("would never be used", () -> one().pipe(i -> i).onError(IOException.class, errors -> errors.sink(this.tell("io"))).onError(FileNotFoundException.class, errors -> errors.sink(this.tell("file"))));
        this.assertRefused("is already followed by other nodes", () -> one().pipe(i -> i).driftSink(_ -> {}).onError(errors -> errors.sink(this.tell("any"))));
        this.assertRefused("only passes a value on", () -> one().waitFor(one()).onError(errors -> errors.sink(this.tell("any"))));
        this.assertRefused("only passes a value on", () -> one().collect().onError(errors -> errors.sink(this.tell("any"))));

        /* None of these branches handles all the failures of a later one */
        Assertions.assertDoesNotThrow(() -> runtime.compile(one().pipe(i -> i)
            .onError(e -> e instanceof IOException, errors -> errors.sink(this.tell("io")))
            .onError(FileNotFoundException.class, errors -> errors.sink(this.tell("file")))
            .onError(IOException.class, errors -> errors.sink(this.tell("io")))
            .onError(errors -> errors.sink(this.tell("any")))
            .nonFatal()
        ));
    }

    /* Values are released as soon as they are no longer needed, and an error branch that isn't used doesn't keep them any longer */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAValueIsntKeptForABranch(Runtimes runtime) throws Exception
    {
        var row = new AtomicReference<WeakReference<byte[]>>();
        var isGone = Flow.from(() -> new byte[1_000])
            .onError(errors -> errors.sink(this.tell("any")))
            .pipe(bytes -> {
                row.set(new WeakReference<>(bytes));
                return bytes.length;
            })
            .pipe(_ -> isGone(row.get()))
            .collect()
        ;
        Assertions.assertTrue(runtime.run(isGone).get(isGone));
    }

    /* The value used by a condition is released as soon as the step has run, even if the step didn't fail */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAValueIsntKeptForACondition(Runtimes runtime) throws Exception
    {
        var row = new AtomicReference<WeakReference<byte[]>>();
        var bytes = Flow.from(() -> {
            var read = new byte[1_000];
            row.set(new WeakReference<>(read));
            return read;
        });
        var isGone = one().pipe(i -> i)
            .onError(bytes, read -> read.length > 0, errors -> errors.sink(this.tell("any")))
            .pipe(i -> i)
            .pipe(_ -> isGone(row.get()))
            .collect()
        ;
        Assertions.assertTrue(runtime.run(isGone).get(isGone));
    }

    /* A slice can be used as an error branch, and the same one can be used for several steps */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testASliceAsABranch(Runtimes runtime) throws Exception
    {
        var quarantine = Slice.of("quarantine", (FlowOut<? extends DeadLetter<?>> errors) -> errors.pipe(letter -> letter.value() + ": " + letter.cause().getMessage()).sink(this.told::add));
        runtime.run(Flow.stream(() -> new IterableGenerator<>(List.of("1", "x", "3"))).setMaxParallelism(2)
            .pipe(Integer::parseInt).onError(NumberFormatException.class, quarantine::apply)
            .pipe(failingOn(3)).onError(quarantine::apply)
            .sink(this.written::add)
        );

        Assertions.assertEquals(Set.of("x: For input string: \"x\"", "3: refused"), this.told);
        Assertions.assertEquals(Set.of(1), this.written);
    }

    /**
     * Checks that the error branch handles the failure, and that the main flow continues without a value for this step.
     */
    private void assertTaken(Runtimes runtime, String letter, Failing failing) throws Exception
    {
        this.told.clear();
        this.written.clear();
        runtime.run(failing.with(errors -> errors.sink(taken -> this.told.add(taken.value() + ": " + taken.cause().getMessage()))).orElse(() -> "else").sink(this.written::add));
        Assertions.assertEquals(Set.of(letter), this.told);
        Assertions.assertEquals(Set.of("else"), this.written);
        this.told.clear();
        this.written.clear();
    }

    /**
     * Checks that a step waits for the node that its first error branch depends on, which takes a while. This branch handles the
     * failure if the node has a value, and the second one does if the node was skipped.
     *
     * @param given the value the step was given, as a string
     */
    private <I, N extends Fallible<I, N>> void assertDepends(Runtimes runtime, String given, Supplier<Fallible<I, N>> step) throws Exception
    {
        for (boolean isSkipped : List.of(true, false))
        {
            this.told.clear();
            var other = Flow.from(() -> {
                Thread.sleep(10);
                return 2;
            }).interruptIf(_ -> isSkipped);
            runtime.run(step.get()
                .onError(other, i -> i == 2, errors -> errors.sink(this.tell("asked")))
                .onError(errors -> errors.sink(this.tell("any")))
            );
            Assertions.assertEquals(Set.of((isSkipped ? "any " : "asked ") + given + ": refused"), this.told);
        }
    }

    private void assertDoesntCompile(Runtimes runtime, String message, Node flow)
    {
        var error = Assertions.assertThrows(CompilationException.class, () -> runtime.compile(flow));
        Assertions.assertTrue(error.getMessage().contains(message), error.getMessage());
    }

    private void assertRefused(String message, Executable definition)
    {
        var error = Assertions.assertThrows(IllegalStateException.class, definition);
        Assertions.assertTrue(error.getMessage().contains(message), error.getMessage());
    }

    private <T> Loader<DeadLetter<T>> tell(String branch)
    {
        return letter -> this.told.add(branch + " " + letter.value() + ": " + letter.cause().getMessage());
    }

    /* Creates a new source each time, so that the flows of a test aren't connected to each other */
    private static FlowOut<Integer> one()
    {
        return Flow.from(() -> 1);
    }

    private static boolean isGone(WeakReference<?> value) throws InterruptedException
    {
        for (int i = 0; i < 50 && value.get() != null; i++)
        {
            System.gc();
            Thread.sleep(10);
        }
        return value.get() == null;
    }

    @SuppressWarnings("unchecked")
    private static FlowOut<Object> anything(FlowOut<?> node)
    {
        return (FlowOut<Object>) node;
    }

    private static <O> O fail() throws IOException
    {
        throw new IOException("refused");
    }

    private static Transformer<Integer, Integer> failingOn(int multiple)
    {
        return i -> i % multiple == 0 ? fail() : i;
    }

    private static FlowOut<Integer> timed(List<Integer> items)
    {
        return Flow.stream(() -> new IterableGenerator<>(items)).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
    }

    private static List<Integer> range(int from, int to)
    {
        return IntStream.range(from, to).boxed().toList();
    }

    record Order(int id, boolean isUrgent) {}

    private interface Tells extends Consumer<FlowOut<? extends DeadLetter<?>>> {}

    private interface Failing
    {
        FlowOut<Object> with(Tells tells);
    }
}
