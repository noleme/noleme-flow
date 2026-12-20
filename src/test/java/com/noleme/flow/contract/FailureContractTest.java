package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.actor.generator.Generator;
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

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * When an actor throws, the run fails with a {@link RunException} whose direct cause is the actor's exception.
 */
public class FailureContractTest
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
    void testOutputTimesAreSetWhenARunFails(Runtimes runtime)
    {
        var flow = Flow.from(() -> { throw new IllegalStateException("boom"); }).collect();

        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(flow));

        var output = error instanceof PipelineRunException ? ((PipelineRunException) error).getHeap().getOutput() : ((ParallelRunException) error).getHeap().getOutput();
        Assertions.assertNotNull(output.startTime());
        Assertions.assertNotNull(output.endTime());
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
        var compiled = runtime.compiler().compile(result);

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

    /**
     * Pins the 0.18.3 behaviour. The decided target is for an Error to propagate as is from every runtime, which plan 4 brings to the parallel runtime.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testErrorPropagation(Runtimes runtime)
    {
        var error = new AssertionError("actor error");
        var flow = Flow.from(() -> 1).pipe(i -> { throw error; }).collect();

        if (runtime.isParallel())
            Assertions.assertSame(error, Assertions.assertThrows(RunException.class, () -> runtime.run(flow)).getCause());
        else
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
        public boolean hasNext()
        {
            return this.calls.get() < this.items.size();
        }

        @Override
        public T generate()
        {
            int call = this.calls.incrementAndGet();
            if (call == this.failingCall)
                throw this.error;
            return this.items.get(call - 1);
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
        public boolean hasNext()
        {
            return true;
        }

        @Override
        public T generate()
        {
            throw this.error;
        }
    }
}
