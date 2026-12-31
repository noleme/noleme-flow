package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.parallel.ParallelRunException;
import com.noleme.flow.impl.pipeline.PipelineRunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.ref.WeakReference;
import java.nio.channels.ClosedByInterruptException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * When an actor throws, the run fails with a {@link RunException} whose direct cause is the actor's exception.
 */
class FailureContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testExtractorFailure(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> Flow.from(() -> { throw boom; }).sink(v -> {}));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testTransformerFailure(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> Flow.from(() -> 1).pipe(i -> { throw boom; }).sink(v -> {}));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testBiTransformerFailure(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> Flow.from(() -> 1).join(Flow.from(() -> 2), (a, b) -> { throw boom; }).sink(v -> {}));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testLoaderFailure(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> Flow.from(() -> 1).sink(i -> { throw boom; }));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testGeneratorSupplierFailure(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> Flow.from(() -> 1).stream(i -> { throw boom; }).accumulate().collect());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testGenerateFailure(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> Flow.from(() -> 1).stream(i -> new Failing<>(boom)).accumulate().collect());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamPipeFailurePartway(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> {
            var count = new AtomicInteger();
            return Flow.from(() -> List.of(1, 2, 3, 4))
                .stream(IterableGenerator::new)
                .pipe(i -> {
                    if (count.incrementAndGet() == 3)
                        throw boom;
                    return i;
                })
                .accumulate()
                .collect()
            ;
        });
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testGenerateFailurePartway(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> Flow.from(() -> 1).stream(i -> new FailingAt<>(List.of(1, 2, 3, 4), 3, boom)).pipe(i -> i * 2).accumulate().collect());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testEachRuntimeThrowsItsOwnRunException(Runtimes runtime)
    {
        var flow = Flow.from(() -> { throw new IllegalStateException("boom"); }).collect();

        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(flow));

        Class<? extends RunException> expected = runtime.isParallel() ? ParallelRunException.class : PipelineRunException.class;
        Assertions.assertInstanceOf(expected, error);
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamPipeFailure(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> Flow.from(() -> List.of(1, 2)).stream(IterableGenerator::new).pipe(i -> { throw boom; }).accumulate().collect());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAccumulatorFailure(Runtimes runtime)
    {
        assertFailsWithCause(runtime, boom -> Flow.from(() -> List.of(1, 2)).stream(IterableGenerator::new).accumulate(c -> { throw boom; }).collect());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCompiledFlowRunsAgainAfterAFailure(Runtimes runtime) throws Exception
    {
        var calls = new AtomicInteger();
        var result = Flow.from(() -> 1)
            .pipe(i -> {
                if (calls.incrementAndGet() == 1)
                    throw new IllegalStateException("first call fails");
                return i + 1;
            })
            .collect()
        ;
        var compiled = runtime.compile(result);

        Assertions.assertThrows(RunException.class, () -> compiled.run(Input.empty()));

        Assertions.assertEquals(2, compiled.run(Input.empty()).get(result));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testFailedRunReturnsOnceNoActorIsRunning(Runtimes runtime)
    {
        Assumptions.assumeTrue(runtime.isParallel(), "the pipeline runtime runs one actor at a time");

        var running = new AtomicInteger();
        var slowStarted = new CountDownLatch(1);
        var slow = Flow.from(() -> {
            running.incrementAndGet();
            slowStarted.countDown();
            try {
                Thread.sleep(300);
                return 1;
            }
            finally {
                running.decrementAndGet();
            }
        }).collect();
        var failing = Flow.from(() -> {
            slowStarted.await(5, TimeUnit.SECONDS);
            throw new IllegalStateException("boom");
        }).collect();

        Assertions.assertThrows(RunException.class, () -> runtime.run(slow, failing));

        Assertions.assertEquals(0, running.get(), "an actor of the failed run is still running");
    }

    /* Asking a run to stop isn't a failure of the actor that waits at the time, so it isn't absorbed */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testNonFatalLetsARunStop(Runtimes runtime) throws Exception
    {
        assertStops(runtime, interrupted -> interrupted);
        /* As a channel does, which leaves the thread interrupted */
        assertStops(runtime, _ -> {
            Thread.currentThread().interrupt();
            return new ClosedByInterruptException();
        });
    }

    private static void assertStops(Runtimes runtime, Function<InterruptedException, Exception> thrownWhenInterrupted) throws Exception
    {
        var waiting = new CountDownLatch(1);
        var absorbed = new CopyOnWriteArrayList<Exception>();
        var thrown = new AtomicReference<Exception>();
        var isStillInterrupted = new AtomicBoolean();
        var flow = runtime.compile(Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new)
            .sink(i -> {
                if (i > 1)
                    return;
                waiting.countDown();
                try {
                    Thread.sleep(60_000);
                }
                catch (InterruptedException e) {
                    throw thrownWhenInterrupted.apply(e);
                }
            }).nonFatal(letter -> absorbed.add(letter.cause()))
        );
        var caller = Thread.ofPlatform().start(() -> {
            try {
                flow.run();
            }
            catch (Exception e) {
                thrown.set(e);
                isStillInterrupted.set(Thread.currentThread().isInterrupted());
            }
        });

        waiting.await();
        caller.interrupt();
        caller.join();

        Assertions.assertInstanceOf(RunException.class, thrown.get());
        Assertions.assertTrue(isStillInterrupted.get(), "the caller's interrupt flag was lost");
        Assertions.assertEquals(List.of(), absorbed);
    }

    /* This step only computes and never checks the interrupt flag, so it runs until it's done, but the next ones don't start */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnInterruptedRunStartsNoOtherStep(Runtimes runtime) throws Exception
    {
        var computing = new CountDownLatch(1);
        var isInterrupted = new AtomicBoolean();
        var computed = new CopyOnWriteArrayList<Integer>();
        var next = new CopyOnWriteArrayList<Integer>();
        var thrown = new AtomicReference<Exception>();
        var caller = start(runtime.compile(Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new)
            .pipe(i -> {
                computing.countDown();
                while (!isInterrupted.get())
                    Thread.onSpinWait();
                computed.add(i);
                return i;
            })
            .sink(next::add)
        ), thrown);

        computing.await();
        caller.interrupt();
        isInterrupted.set(true);
        caller.join();

        var failure = Assertions.assertInstanceOf(RunException.class, thrown.get());
        Assertions.assertInstanceOf(InterruptedException.class, failure.getCause());
        Assertions.assertEquals("The run was interrupted", failure.getMessage());
        Assertions.assertEquals(List.of(1), computed);
        Assertions.assertEquals(List.of(), next);
    }

    /* E.g. a step that handles the first interrupt like any other failure, and tries again */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testEveryInterruptReachesTheStepThatRuns(Runtimes runtime) throws Exception
    {
        var firstTry = new CountDownLatch(1);
        var secondTry = new CountDownLatch(1);
        var thrown = new AtomicReference<Exception>();
        var caller = start(runtime.compile(Flow.from(() -> 1).sink(_ -> {
            firstTry.countDown();
            try {
                Thread.sleep(60_000);
            }
            catch (InterruptedException _) {
                secondTry.countDown();
                Thread.sleep(60_000);
            }
        })), thrown);

        firstTry.await();
        caller.interrupt();
        secondTry.await();
        caller.interrupt();
        caller.join();

        Assertions.assertInstanceOf(InterruptedException.class, Assertions.assertInstanceOf(RunException.class, thrown.get()).getCause());
    }

    private static Thread start(FlowRuntime flow, AtomicReference<Exception> thrown)
    {
        return Thread.ofPlatform().daemon().start(() -> {
            try {
                flow.run();
            }
            catch (Exception e) {
                thrown.set(e);
            }
        });
    }

    /* A window looks for it, which isn't a step */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAKeyThatFails(Runtimes runtime)
    {
        var boom = new IllegalStateException("boom");
        var atClose = new IllegalStateException("at close");
        var key = new Object() {
            @Override
            public int hashCode()
            {
                throw boom;
            }
        };
        Supplier<FlowOut<Integer>> items = () -> Flow.stream(() -> new FailingToClose(atClose)).timed(_ -> Instant.EPOCH, Watermarks.bounded(Duration.ZERO));
        var join = items.get().join(Window.within(Duration.ZERO, items.get()).on(_ -> key, _ -> key), Integer::sum).sink(_ -> {});

        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(join));

        Assertions.assertSame(boom, error.getCause());
        Assertions.assertTrue(List.of(error.getSuppressed()).contains(atClose), "a failure to close was lost");
    }

    /* The run still has to end, and to tell which one it was: in a step, as something closes, and out of any step */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAFailureWhoseMessageCantBeRead(Runtimes runtime)
    {
        var mute = new IllegalStateException() {
            @Override
            public String getMessage()
            {
                throw new UnsupportedOperationException();
            }
        };
        var key = new Object() {
            @Override
            public int hashCode()
            {
                throw mute;
            }
        };
        Supplier<FlowOut<Integer>> items = () -> Flow.stream(() -> new IterableGenerator<>(List.of(1))).timed(_ -> Instant.EPOCH, Watermarks.bounded(Duration.ZERO));
        var flows = List.<Node>of(
            Flow.from(() -> 1).sink(_ -> { throw mute; }),
            Flow.open(() -> (AutoCloseable) () -> { throw mute; }).sink(_ -> {}),
            items.get().join(Window.within(Duration.ZERO, items.get()).on(_ -> key, _ -> key), Integer::sum).sink(_ -> {})
        );

        for (Node flow : flows)
            Assertions.assertSame(mute, Assertions.assertThrows(RunException.class, () -> runtime.run(flow)).getCause());
    }

    /* They may be what filled the memory, and closing takes some */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAFailedRunLetsGoOfItsValuesBeforeItCloses(Runtimes runtime)
    {
        assertLetsGo(runtime, rows -> rows.accumulate(Collection::size));
        assertLetsGo(runtime, rows -> rows.accumulate(ArrayList::new, (all, row) -> {
            all.add(row);
            return all;
        }));
    }

    /* It fails once an accumulation that takes its items one by one has added some, which it does a few at a time */
    private static void assertLetsGo(Runtimes runtime, Function<FlowOut<byte[]>, FlowOut<?>> accumulation)
    {
        var first = new AtomicReference<WeakReference<byte[]>>();
        var isLetGo = new AtomicBoolean();
        var file = Flow.open(() -> (AutoCloseable) () -> {
            for (int i = 0; i < 20 && first.get().get() != null; i++)
                System.gc();
            isLetGo.set(first.get().get() == null);
        });
        var rows = Flow.stream(() -> new IterableGenerator<>(IntStream.rangeClosed(1, 40).boxed().toList())).join(file, (i, _) -> {
            if (i == 40)
                throw new IllegalStateException("boom");
            var row = new byte[1_000];
            first.compareAndSet(null, new WeakReference<>(row));
            return row;
        });

        Assertions.assertThrows(RunException.class, () -> runtime.run(accumulation.apply(rows).collect()));

        Assertions.assertTrue(isLetGo.get(), "the first row was still in memory as the file closed");
    }

    /**
     * An actor's Error isn't a failure the run reports: it propagates as is.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testErrorPropagation(Runtimes runtime)
    {
        var error = new AssertionError("actor error");
        var flow = Flow.from(() -> 1).pipe(i -> { throw error; }).collect();

        Assertions.assertSame(error, Assertions.assertThrows(AssertionError.class, () -> runtime.run(flow)));
    }

    private static void assertFailsWithCause(Runtimes runtime, Function<RuntimeException, Node> flow)
    {
        var boom = new IllegalStateException("boom");

        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(flow.apply(boom)));

        Assertions.assertSame(boom, error.getCause());
    }

    /**
     * Generates the given items, and throws instead of generating the one at {@code failingCall} (counted from 1).
     */
    private static class FailingAt<T> implements Generator<T>
    {
        private final List<T> items;
        private final int failingCall;
        private final RuntimeException error;
        private final AtomicInteger calls = new AtomicInteger();

        FailingAt(List<T> items, int failingCall, RuntimeException error)
        {
            this.items = items;
            this.failingCall = failingCall;
            this.error = error;
        }

        @Override
        public Next<T> next()
        {
            if (this.calls.get() >= this.items.size())
                return Next.end();
            int call = this.calls.incrementAndGet();
            if (call == this.failingCall)
                throw this.error;
            return Next.item(this.items.get(call - 1));
        }
    }

    private record FailingToClose(RuntimeException error) implements Generator<Integer>, AutoCloseable
    {
        @Override
        public Next<Integer> next()
        {
            return Next.item(1);
        }

        @Override
        public void close()
        {
            throw this.error;
        }
    }

    private static class Failing<T> implements Generator<T>
    {
        private final RuntimeException error;

        Failing(RuntimeException error)
        {
            this.error = error;
        }

        @Override
        public Next<T> next()
        {
            throw this.error;
        }
    }
}
