package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.Wrapper;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.IntStream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Steps called through a wrapper: what it returns or throws is what the step gives, whatever it did in between.
 */
class WrapperContractTest
{
    /* As the retry of a library does, without a wait: three attempts, whatever the failure is */
    private static final Wrapper RETRY = step -> {
        for (int attempt = 1; ; attempt++)
        {
            try {
                return step.call();
            }
            catch (Exception e) {
                if (attempt == 3)
                    throw e;
            }
        }
    };

    private final Map<Object, Integer> calls = new ConcurrentHashMap<>();
    private final Set<Object> written = ConcurrentHashMap.newKeySet();
    private final Queue<Resource> opened = new ConcurrentLinkedQueue<>();

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testEveryKindOfStep(Runtimes runtime) throws Exception
    {
        this.assertCalledTwice(runtime, "from", Flow.from(() -> this.failOnce("from")).with(RETRY));
        this.assertCalledTwice(runtime, "pipe", one().pipe(_ -> this.failOnce("pipe")).with(RETRY));
        this.assertCalledTwice(runtime, "join", one().join(one(), (_, _) -> this.failOnce("join")).with(RETRY));
        this.assertCalledTwice(runtime, "orElse", one().interrupt().<Object>pipe(i -> i).orElse(() -> this.failOnce("orElse")).with(RETRY));
        this.assertCalledTwice(runtime, "open", Flow.open(() -> this.open(this.failOnce("open"))).with(RETRY).pipe(resource -> resource.name));
        this.assertCalledTwice(runtime, "open one", one().open(_ -> this.open(this.failOnce("open one"))).with(RETRY).pipe(resource -> resource.name));

        this.assertCalledTwice(runtime, "within", timed().join(Window.within(Duration.ZERO, timed()).on(i -> i, i -> i), (_, _) -> this.failOnce("within")).with(RETRY));
        this.assertCalledTwice(runtime, "before", timed().join(Window.before(Duration.ZERO, timed()).latest().on(i -> i, i -> i), (_, _) -> this.failOnce("before")).with(RETRY));
        this.assertCalledTwice(runtime, "all", timed().join(Window.before(Duration.ZERO, timed()).all().on(i -> i, i -> i), (_, _) -> this.failOnce("all")).with(RETRY));
        this.assertCalledTwice(runtime, "latest", timed().join(Window.latest(timed()), (_, _) -> this.failOnce("latest")).with(RETRY));
        this.assertCalledTwice(runtime, "so far", timed().join(Window.soFar(timed()), (_, _) -> this.failOnce("so far")).with(RETRY));

        this.written.clear();
        runtime.run(one().sink(_ -> this.written.add(this.failOnce("sink"))).with(RETRY));
        Assertions.assertEquals(Set.of("sink"), this.written);
        Assertions.assertEquals(2, this.calls.get("sink"));

        Assertions.assertTrue(this.opened.stream().allMatch(resource -> resource.closed == 1), "what was opened is closed once");
    }

    /* Each item has its own attempts, and keeps its place */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testItemsOfAStream(Runtimes runtime) throws Exception
    {
        var result = Flow.stream(() -> new IterableGenerator<>(range(300))).setMaxParallelism(16)
            .pipe(i -> i % 3 == 0 ? this.failOnce(i) : i).with(RETRY)
            .accumulate((Collection<Integer> all) -> List.copyOf(all))
            .collect()
        ;

        Assertions.assertEquals(range(300), runtime.run(result).get(result));
        Assertions.assertEquals(100, this.calls.size());
        Assertions.assertTrue(this.calls.values().stream().allMatch(calls -> calls == 2));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testTheOrderOfAStack(Runtimes runtime) throws Exception
    {
        var said = new ConcurrentLinkedQueue<String>();
        Wrapper inner = step -> saying(said, "inner", step.call());
        Wrapper middle = step -> saying(said, "middle", step.call());
        Wrapper outer = step -> saying(said, "outer", step.call());
        var expected = List.of("inner", "middle", "outer");

        runtime.run(one().pipe(i -> i).with(inner).with(middle).with(outer).collect("result"));
        Assertions.assertEquals(expected, List.copyOf(said));

        said.clear();
        runtime.run(one().pipe(i -> i).with(inner.andThen(middle).andThen(outer)).collect("result"));
        Assertions.assertEquals(expected, List.copyOf(said));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStepThatKeepsFailing(Runtimes runtime) throws Exception
    {
        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(one().pipe(_ -> this.fail("fatal")).with(RETRY)));
        Assertions.assertEquals("fatal 3", error.getCause().getMessage());

        /* Told once all the attempts have failed, wherever it's said */
        var told = new ConcurrentLinkedQueue<String>();
        runtime.run(
            one().pipe(_ -> this.fail("after")).with(RETRY).nonFatal(letter -> told.add(letter.value() + ": " + letter.cause().getMessage())).sink(this.written::add),
            one().pipe(_ -> this.fail("before")).nonFatal(letter -> told.add(letter.value() + ": " + letter.cause().getMessage())).with(RETRY).sink(this.written::add)
        );
        Assertions.assertEquals(Set.of("1: after 3", "1: before 3"), Set.copyOf(told));
        Assertions.assertEquals(2, told.size());
        Assertions.assertEquals(Set.of(), this.written);
    }

    /* It isn't a failure: there is nothing to try again, or to count */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnInterruption(Runtimes runtime) throws Exception
    {
        var failures = ConcurrentHashMap.newKeySet();
        Wrapper counting = step -> {
            try {
                return step.call();
            }
            catch (Exception e) {
                failures.add(e);
                throw e;
            }
        };
        var value = one().pipe(_ -> {
            this.calls.merge("interrupted", 1, Integer::sum);
            throw interrupt();
        }).with(counting).with(RETRY).orElse(() -> 2).collect();

        Assertions.assertEquals(2, runtime.run(value).get(value));
        Assertions.assertEquals(1, this.calls.get("interrupted"));
        Assertions.assertEquals(Set.of(), failures);

        /* One attempt fails, then the next one interrupts */
        var later = one().pipe(_ -> {
            this.failOnce("later");
            throw interrupt();
        }).with(RETRY).orElse(() -> 3).collect();
        Assertions.assertEquals(3, runtime.run(later).get(later));
        Assertions.assertEquals(2, this.calls.get("later"));
    }

    /* A cache, for example, which doesn't call the step at all */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAValueOfTheWrapper(Runtimes runtime) throws Exception
    {
        var value = one().pipe(_ -> this.failOnce("cached")).with(_ -> "from a cache").collect();

        Assertions.assertEquals("from a cache", runtime.run(value).get(value));
        Assertions.assertEquals(Map.of(), this.calls);
    }

    /* The step is over with its wrapper: an actor that ignores its limit goes on by itself, and what it opens then is closed */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnAttemptThatIsLeftRunning(Runtimes runtime) throws Exception
    {
        var isOver = new CountDownLatch(1);
        var attempt = new ConcurrentLinkedQueue<Thread>();
        Wrapper limit = step -> {
            var task = new FutureTask<>(step);
            attempt.add(Thread.startVirtualThread(task));
            return task.get(20, TimeUnit.MILLISECONDS);
        };
        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(
            one().open(_ -> {
                isOver.await();
                return this.open("late");
            }).with(limit).sink(this.written::add)
        ));
        Assertions.assertInstanceOf(TimeoutException.class, error.getCause());
        Assertions.assertEquals(0, this.opened.size());

        isOver.countDown();
        attempt.element().join();
        Assertions.assertEquals(List.of(1), this.opened.stream().map(resource -> resource.closed).toList());
        Assertions.assertEquals(Set.of(), this.written);
    }

    /* As an answer that says to come back later. The runtime closes the one it's given, once it was read */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testResourcesThatArentKept(Runtimes runtime) throws Exception
    {
        Wrapper untilTheThird = step -> {
            Object resource;
            do
                resource = step.call();
            while (this.opened.size() < 3);
            return resource;
        };
        runtime.run(one().open(_ -> this.open("answer " + this.opened.size())).with(untilTheThird).sink(resource -> {
            this.written.add(resource.name);
            Assertions.assertEquals(List.of(1, 1, 0), this.opened.stream().map(opened -> opened.closed).toList());
        }));

        Assertions.assertEquals(Set.of("answer 2"), this.written);
        Assertions.assertEquals(List.of(1, 1, 1), this.opened.stream().map(resource -> resource.closed).toList());
    }

    private void assertCalledTwice(Runtimes runtime, String name, FlowOut<?> node) throws Exception
    {
        this.written.clear();
        runtime.run(anything(node).sink(this.written::add));
        Assertions.assertEquals(Set.of(name), this.written);
        Assertions.assertEquals(2, this.calls.get(name), name);
    }

    private <T> T failOnce(T name) throws IOException
    {
        if (this.calls.merge(name, 1, Integer::sum) == 1)
            throw new IOException("refused");
        return name;
    }

    private Object fail(String name) throws IOException
    {
        throw new IOException(name + " " + this.calls.merge(name, 1, Integer::sum));
    }

    private Resource open(String name)
    {
        var resource = new Resource(name);
        this.opened.add(resource);
        return resource;
    }

    private static Object saying(Queue<String> said, String name, Object value)
    {
        said.add(name);
        return value;
    }

    private static FlowOut<Integer> one()
    {
        return Flow.from(() -> 1);
    }

    /* One item, whose time is that of the one it's joined with */
    private static FlowOut<Integer> timed()
    {
        Transformer<Integer, Instant> time = Instant::ofEpochSecond;
        return Flow.stream(() -> new IterableGenerator<>(List.of(1))).timed(time, Watermarks.bounded(Duration.ZERO));
    }

    @SuppressWarnings("unchecked")
    private static FlowOut<Object> anything(FlowOut<?> node)
    {
        return (FlowOut<Object>) node;
    }

    private static List<Integer> range(int to)
    {
        return IntStream.range(0, to).boxed().toList();
    }

    private static final class Resource implements AutoCloseable
    {
        private final String name;
        private volatile int closed;

        private Resource(String name)
        {
            this.name = name;
        }

        @Override
        public synchronized void close()
        {
            this.closed++;
        }
    }
}
