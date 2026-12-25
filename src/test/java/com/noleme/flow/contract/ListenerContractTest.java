package com.noleme.flow.contract;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.PipelineOptions;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.listener.FlowEvent;
import com.noleme.flow.listener.FlowListener;
import com.noleme.flow.listener.FlowRun;
import com.noleme.flow.listener.FlowStep;
import com.noleme.flow.listener.StepState;
import com.noleme.flow.node.Node;
import com.noleme.flow.slice.Slice;
import com.noleme.flow.state.Codecs;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * What a runtime tells its listener. {@link CheckingListener} checks what holds for any flow, in every other contract test.
 */
class ListenerContractTest
{
    private final Queue<FlowEvent> events = new ConcurrentLinkedQueue<>();

    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testARun(Watched runtime) throws Exception
    {
        var total = Flow.stream(() -> new IterableGenerator<>(range(10))).name("orders")
            .pipe(ListenerContractTest::price).name("price").nonFatal()
            .interruptIf(price -> price == 9).name("nines")
            .accumulate(Collection::size).name("total")
            .collect()
        ;
        Assertions.assertEquals(7, runtime.create(this.events::add, total).run().get(total));

        Assertions.assertInstanceOf(FlowEvent.RunStarted.class, this.events.peek());
        Assertions.assertEquals(1, this.count(event -> event instanceof FlowEvent.RunStarted));
        Assertions.assertEquals(Optional.empty(), this.ended().error());
        Assertions.assertEquals(1, this.count(event -> event instanceof FlowEvent.RunEnded));
        Assertions.assertEquals(Map.of(
            "orders COMPLETED", 10L,
            "orders ENDED", 1L,
            "price COMPLETED", 8L,
            "price INTERRUPTED TimeoutException", 2L,
            "nines COMPLETED", 7L,
            "nines INTERRUPTED", 1L,
            "total COMPLETED", 1L
        ), this.told());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testARunThatFails(Watched runtime)
    {
        var refused = new IllegalStateException("refused");
        var runtimeOfAStep = runtime.create(this.events::add, Flow.from(() -> 1).name("one").pipe(_ -> { throw refused; }).name("save"));
        Assertions.assertThrows(RunException.class, runtimeOfAStep::run);
        Assertions.assertEquals(Map.of("one COMPLETED", 1L, "save FAILED IllegalStateException", 1L), this.told());
        Assertions.assertSame(refused, this.ended().error().orElseThrow());

        this.events.clear();
        var error = new StackOverflowError();
        var runtimeOfAnError = runtime.create(this.events::add, Flow.from(() -> { throw error; }).name("one"));
        Assertions.assertThrows(Throwable.class, runtimeOfAnError::run);
        Assertions.assertEquals(Map.of("one FAILED StackOverflowError", 1L), this.told());
        Assertions.assertSame(error, this.ended().error().orElseThrow());

        /* Closing isn't a step's */
        this.events.clear();
        var runtimeOfAResource = runtime.create(this.events::add, Flow.open(() -> (AutoCloseable) () -> { throw refused; }).name("one"));
        Assertions.assertThrows(RunException.class, runtimeOfAResource::run);
        Assertions.assertEquals(Map.of("one COMPLETED", 1L), this.told());
        Assertions.assertSame(refused, this.ended().error().orElseThrow());
    }

    /* At the same time, and on the same runtime: only the uid tells whose event it is */
    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testEachRunHasItsUid(Watched runtime) throws Exception
    {
        var there = new CyclicBarrier(2);
        var flow = runtime.create(this.events::add, Flow.from(() -> there.await(10, TimeUnit.SECONDS)).name("one").pipe(i -> i).name("two"));
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var run : List.of(callers.submit(() -> flow.run()), callers.submit(() -> flow.run())))
                run.get();
        }

        var byRun = this.events.stream().collect(Collectors.groupingBy(event -> event.run().uid(), Collectors.counting()));
        /* Its start, two steps, and its end */
        Assertions.assertEquals(List.of(4L, 4L), List.copyOf(byRun.values()));
    }

    /* The place of a step is its own: a listener may open a span there, and holds nothing else back */
    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testAStepIsToldOnItsThread(Watched runtime) throws Exception
    {
        var ran = new AtomicReference<Thread>();
        var told = new AtomicReference<Thread>();
        runtime.create(event -> {
            if (event instanceof FlowEvent.StepRan)
                told.set(Thread.currentThread());
        }, Flow.from(() -> {
            ran.set(Thread.currentThread());
            return 1;
        })).run();

        Assertions.assertSame(ran.get(), told.get());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testAListenerThatFails(Watched runtime) throws Exception
    {
        var one = Flow.from(() -> 1).pipe(i -> i + 1).collect();
        FlowListener failing = event -> {
            this.events.add(event);
            throw new NoSuchMethodError("another version");
        };

        Assertions.assertEquals(2, runtime.create(failing, one).run().get(one));
        Assertions.assertEquals(4, this.events.size());
    }

    /* Only what runs an actor takes time */
    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testStepsWithoutAnActorAreNotTold(Watched runtime) throws Exception
    {
        var key = Input.key(Integer.class);
        var given = Flow.from(key).name("given");
        var other = Flow.from(() -> 2).name("other");
        var result = given.waitFor(other).name("waited").or(other).name("either").collect("result");

        runtime.create(this.events::add, result).run(Input.of(key, 1));
        Assertions.assertEquals(Map.of("other COMPLETED", 1L), this.told());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testAFallbackIsToldWhenItRuns(Watched runtime) throws Exception
    {
        var orders = Flow.stream(() -> new IterableGenerator<>(range(10))).name("orders").interruptIf(i -> i < 2).name("known").orElse(() -> -1).name("fallback");

        runtime.create(this.events::add, orders.sink(_ -> {}).name("save")).run();
        Assertions.assertEquals(2, this.told().get("fallback COMPLETED"));
        Assertions.assertEquals(10, this.told().get("save COMPLETED"));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testNames(Watched runtime) throws Exception
    {
        Slice<FlowOut<Integer>, FlowOut<Integer>> quote = Slice.of("quote", item -> item.pipe(new Doubled()).pipe(i -> i).pipe(i -> i).name("rounded"));
        Transformer<Integer, Integer> anonymous = new Transformer<>()
        {
            @Override
            public Integer transform(Integer input)
            {
                return input;
            }
        };
        var one = Flow.from(new One());
        var items = one.stream(new Counting());
        var nodes = new Node[] {
            quote.apply(quote.apply(one)).sink(new Ignored()),
            one.join(one.pipe(new Doubled()).name("twice"), new Sum()).pipe(anonymous).pipe(Math::abs).pipe(i -> i),
            one.interrupt().interruptIf(i -> i == 0).orElse(new One()),
            Flow.open(new Opened()).sink(_ -> {}),
            items.timed(new Time(), Watermarks.bounded(Duration.ZERO))
                .join(Window.after(Duration.ZERO, Flow.stream(() -> new IterableGenerator<>(range(1))).timed(new Time(), Watermarks.bounded(Duration.ZERO))).on(i -> i, i -> i), new Sum())
                .sink(_ -> {}),
        };

        runtime.create(this.events::add, nodes).run();

        var steps = this.events.peek().run().steps();
        Assertions.assertEquals(
            Set.of("One", "Counting", "quote#1/Doubled", "quote#1/rounded", "quote#2/Doubled", "quote#2/rounded", "Ignored", "twice", "Sum", "Opened", "Time", "Sum/key", "Sum/other key"),
            steps.stream().flatMap(step -> step.name().stream()).collect(Collectors.toSet())
        );
        /* A step without a name is still told, and told apart */
        Assertions.assertTrue(steps.stream().anyMatch(step -> step.name().isEmpty() && step.label().startsWith("StreamGenerator(ListenerContractTest.java:") && step.kind() == FlowStep.Kind.GENERATOR), steps::toString);
        Assertions.assertTrue(steps.stream().anyMatch(step -> step.name().isEmpty() && step.label().contains("(in quote#2")), steps::toString);
        Assertions.assertTrue(this.ran().anyMatch(ran -> ran.step().name().isEmpty()));
        Assertions.assertEquals(List.of("Sum"), steps.stream().filter(step -> step.kind() == FlowStep.Kind.WINDOW).map(step -> step.name().orElseThrow()).toList());
        Assertions.assertEquals(List.of(FlowStep.Kind.GENERATOR, FlowStep.Kind.GENERATOR), steps.stream().filter(FlowStep::isTimed).map(FlowStep::kind).toList());
    }

    /* One item at a time, so each one finds what those before it left */
    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testWhatARunHolds(Watched runtime) throws Exception
    {
        var run = new AtomicReference<FlowRun>();
        var seen = new ConcurrentLinkedQueue<StepState>();
        var orders = Flow.stream(() -> new IterableGenerator<>(range(4))).name("orders");
        var total = orders
            .pipe(i -> {
                seen.add(state(run.get(), "price"));
                Assertions.assertEquals(1, state(run.get(), "orders").runningItems());
                return i;
            }).name("price")
            .accumulate(Collection::size)
            .collect()
        ;
        runtime.create(event -> run.set(event.run()), total).run();

        Assertions.assertEquals(List.of(0L, 1L, 2L, 3L), seen.stream().map(StepState::values).toList());
        Assertions.assertEquals(new StepState(0, 0, 0, Optional.empty()), state(run.get(), "price"));
        Assertions.assertEquals(new StepState(0, 0, 0, Optional.empty()), state(run.get(), "orders"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> run.get().state(new FlowStep(Optional.of("other"), "other", FlowStep.Kind.STEP, false)));
    }

    /* The orders of 0 s and 9 s have no payment, the payment of 8 s has no order, and the one of 1 s comes after it. Each side of a join has its name */
    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testItemsMissed(Watched runtime) throws Exception
    {
        var orders = seconds("orders", 0, 2, 4, 9);
        var payments = seconds("payments", 2, 4, 8, 1);
        var paid = orders.join(Window.after(Duration.ofSeconds(1), payments).on(at -> at, at -> at), (order, _) -> order).name("paid").sink(_ -> {});

        runtime.create(this.events::add, paid).run();

        Assertions.assertEquals(Map.of("payments LATE", 1L, "paid/key UNMATCHED", 2L, "paid/other key UNMATCHED", 1L), this.missed());
    }

    /* An order waits until the payments are past its time */
    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testItemsThatWait(Watched runtime) throws Exception
    {
        var waiting = new ConcurrentLinkedQueue<Long>();
        var last = seconds("orders", 1, 2, 3).join(Window.before(Duration.ofSeconds(1), seconds("payments", 1, 2, 3)).latest().on(_ -> 1, _ -> 1), (order, _) -> order).sink(_ -> {});

        runtime.create(event -> {
            this.events.add(event);
            if (event instanceof FlowEvent.StepRan(var run, var step, _, _, _, _) && step.name().equals(Optional.of("payments")))
                waiting.add(state(run, "orders").waitingItems());
        }, last).run();

        Assertions.assertTrue(waiting.stream().anyMatch(items -> items > 0), waiting::toString);
        Assertions.assertEquals(0, state(this.ended().run(), "orders").waitingItems());
    }

    /* The payments stop, as when a process is told to: what waits for them isn't done */
    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testItemsDropped(Watched runtime) throws Exception
    {
        var orders = seconds("orders", 1, 2, 3);
        var payments = Flow.stream(() -> Next::<Instant>stop).name("payments").timed(at -> at, Watermarks.bounded(Duration.ZERO));

        runtime.create(this.events::add, orders.join(Window.after(Duration.ofSeconds(10), payments).on(at -> at, at -> at), (order, _) -> order).name("paid").sink(_ -> {})).run();

        /* On the same side of the join as an order without a match */
        Assertions.assertEquals(Map.of("paid/key DROPPED", 3L), this.missed());
        Assertions.assertEquals(Optional.empty(), this.ended().error());
    }

    /* A window that isn't complete when its stream stops */
    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testItemsDroppedByAWindow(Watched runtime) throws Exception
    {
        var left = new ConcurrentLinkedQueue<>(List.of(1L, 2L, 3L));
        var hours = Flow.stream(() -> () -> left.isEmpty() ? Next.<Long>stop() : Next.item(left.poll()))
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO))
            .accumulate(Window.tumbling(Duration.ofHours(1)), (start, items) -> items.size()).name("hours")
        ;
        runtime.create(this.events::add, hours.sink(_ -> {})).run();

        Assertions.assertEquals(Map.of("hours DROPPED", 3L), this.missed());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource
    void testHowFarAStreamIs(Watched runtime) throws Exception
    {
        var seen = new ConcurrentLinkedQueue<Instant>();
        var orders = seconds("orders", 6, 8);

        runtime.create(event -> {
            this.events.add(event);
            state(event.run(), "orders").watermark().ifPresent(seen::add);
        }, orders.join(Window.within(Duration.ZERO, seconds("payments", 6, 8)).on(at -> at, at -> at), (order, _) -> order).sink(_ -> {})).run();

        Assertions.assertTrue(seen.contains(Instant.ofEpochSecond(6)), seen::toString);
        /* Over, so it isn't behind anything */
        Assertions.assertEquals(Optional.empty(), state(this.ended().run(), "orders").watermark());
    }

    /* Two steps for one place: the second waits as long as the first runs */
    @Test
    void testWaits() throws Exception
    {
        Extractor<Integer> slow = () -> {
            Thread.sleep(50);
            return 1;
        };
        Flow.createParallel(ParallelOptions.of(Concurrency.of(1)).withListener(this.events::add), Flow.from(slow).name("a"), Flow.from(slow).name("b")).run();

        var waits = this.ran().map(ran -> ran.waited().orElseThrow().toMillis()).sorted().toList();
        Assertions.assertTrue(waits.getFirst() < waits.getLast(), waits::toString);
        Assertions.assertTrue(waits.getLast() >= 50, waits::toString);
        Assertions.assertTrue(this.ran().allMatch(ran -> ran.took().toMillis() >= 50));
    }

    /* A step only waits from when what it needs is there: the first one takes 50 ms, which the second doesn't count */
    @Test
    void testAStepIsReadyOnceItsInputIsThere() throws Exception
    {
        var firstEnded = new AtomicLong();
        var secondReady = new AtomicLong();
        FlowListener listener = event -> {
            if (event instanceof FlowEvent.StepRan(_, var step, var waited, var took, _, _) && step.name().equals(Optional.of("second")))
                secondReady.set(System.nanoTime() - took.toNanos() - waited.orElseThrow().toNanos());
        };
        Flow.createParallel(ParallelOptions.of(Concurrency.of(1)).withListener(listener), Flow.from(() -> {
            Thread.sleep(50);
            firstEnded.set(System.nanoTime());
            return 1;
        }).pipe(i -> i + 1).name("second")).run();

        Assertions.assertTrue(secondReady.get() - firstEnded.get() >= 0, () -> "ready " + (firstEnded.get() - secondReady.get()) + " ns too early");
    }

    /* Each option keeps the others, whichever comes first */
    @Test
    void testOptions()
    {
        var clock = InstantSource.fixed(Instant.EPOCH);
        Codecs codecs = _ -> Optional.empty();
        FlowListener listener = _ -> {};

        for (var options : List.of(new PipelineOptions().withListener(listener).withClock(clock).withStore(codecs), new PipelineOptions().withStore(codecs).withClock(clock).withListener(listener)))
        {
            Assertions.assertSame(listener, options.listener().orElseThrow());
            Assertions.assertSame(clock, options.clock());
            Assertions.assertTrue(options.storage().isPresent());
        }
        var parallel = ParallelOptions.of(Concurrency.of(3));
        for (var options : List.of(parallel.withListener(listener).withClock(clock).withStore(codecs), parallel.withStore(codecs).withClock(clock).withListener(listener)))
        {
            Assertions.assertSame(listener, options.listener().orElseThrow());
            Assertions.assertSame(clock, options.clock());
            Assertions.assertTrue(options.storage().isPresent());
            Assertions.assertEquals(Concurrency.of(3), options.concurrency());
        }
        Assertions.assertThrows(NullPointerException.class, () -> new PipelineOptions().withListener(null));
        Assertions.assertThrows(NullPointerException.class, () -> parallel.withListener(null));
    }

    private static int price(int order) throws TimeoutException
    {
        if (order < 2)
            throw new TimeoutException("too slow");
        return order;
    }

    private static List<Integer> range(int size)
    {
        return IntStream.range(0, size).boxed().toList();
    }

    private static FlowOut<Instant> seconds(String name, Integer... seconds)
    {
        return Flow.stream(() -> new IterableGenerator<>(List.of(seconds))).name(name).pipe(Instant::ofEpochSecond).timed(at -> at, Watermarks.bounded(Duration.ZERO));
    }

    private static StepState state(FlowRun run, String name)
    {
        return run.state(run.steps().stream().filter(step -> step.name().equals(Optional.of(name))).findFirst().orElseThrow());
    }

    private long count(Predicate<FlowEvent> condition)
    {
        return this.events.stream().filter(condition).count();
    }

    private Stream<FlowEvent.StepRan> ran()
    {
        return this.events.stream().filter(FlowEvent.StepRan.class::isInstance).map(FlowEvent.StepRan.class::cast);
    }

    /**
     * @return how many times each step ended in each way, as "step ENDING error"
     */
    private Map<String, Long> told()
    {
        return this.ran().collect(Collectors.groupingBy(
            ran -> ran.step().name().orElseThrow() + " " + ran.ending() + ran.error().map(error -> " " + error.getClass().getSimpleName()).orElse(""),
            Collectors.counting()
        ));
    }

    /**
     * @return how many items were missed at each step, as "step REASON"
     */
    private Map<String, Long> missed()
    {
        return this.events.stream()
            .flatMap(event -> event instanceof FlowEvent.ItemMissed(_, var step, var reason) ? Stream.of(step.name().orElseThrow() + " " + reason) : Stream.empty())
            .collect(Collectors.groupingBy(miss -> miss, Collectors.counting()))
        ;
    }

    private FlowEvent.RunEnded ended()
    {
        return Assertions.assertInstanceOf(FlowEvent.RunEnded.class, List.copyOf(this.events).getLast());
    }

    private record One() implements Extractor<Integer>
    {
        @Override
        public Integer extract()
        {
            return 1;
        }
    }

    private static final class Doubled implements Transformer<Integer, Integer>
    {
        @Override
        public Integer transform(Integer input)
        {
            return input * 2;
        }
    }

    private record Sum() implements BiTransformer<Integer, Integer, Integer>
    {
        @Override
        public Integer transform(Integer a, Integer b)
        {
            return a + b;
        }
    }

    private record Counting() implements Transformer<Integer, Generator<Integer>>
    {
        @Override
        public Generator<Integer> transform(Integer size)
        {
            return new IterableGenerator<>(range(size));
        }
    }

    private record Time() implements Transformer<Integer, Instant>
    {
        @Override
        public Instant transform(Integer second)
        {
            return Instant.ofEpochSecond(second);
        }
    }

    private record Opened() implements Extractor<AutoCloseable>
    {
        @Override
        public AutoCloseable extract()
        {
            return () -> {};
        }
    }

    private record Ignored() implements Loader<Integer>
    {
        @Override
        public void load(Integer input) {}
    }

    private enum Watched
    {
        PIPELINE,
        PARALLEL;

        FlowRuntime create(FlowListener listener, Node... nodes)
        {
            return switch (this) {
                case PIPELINE -> Flow.createPipeline(new PipelineOptions().withListener(listener), nodes);
                case PARALLEL -> Flow.createParallel(ParallelOptions.of(Concurrency.Strategy.UNBOUNDED).withListener(listener), nodes);
            };
        }
    }
}
