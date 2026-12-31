package com.noleme.flow.impl.parallel;

import com.noleme.flow.Flow;
import com.noleme.flow.Pipe;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.internal.compiler.Compiler;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * Drives {@link ParallelLoop} through an executor that holds each task until the test starts it: what a run does when an
 * actor fails, throws an {@link Error}, can't be submitted, or when its caller is interrupted. In every case the run
 * returns only once no actor of its runs.
 */
class ParallelLoopTest
{
    @Test
    void testFailureInterruptsTheActorsInFlightAndWaitsForThem() throws Exception
    {
        var actors = new Actors();
        var boom = new IllegalStateException("boom");
        var blocked = new CountDownLatch(1);
        var blocker = Flow.from(() -> actors.run(() -> {
            blocked.countDown();
            return sleep();
        })).collect();
        var failing = Flow.from(() -> actors.run(() -> {
            blocked.await(5, TimeUnit.SECONDS);
            throw boom;
        })).collect();
        var executor = new ManualExecutor(_ -> false);
        var caller = new Caller(executor, blocker, failing);

        executor.startNext();
        executor.startNext();
        var thrown = caller.await();

        var failure = Assertions.assertInstanceOf(RunException.class, thrown);
        Assertions.assertSame(boom, failure.getCause());
        Assertions.assertEquals(1, failure.getSuppressed().length);
        Assertions.assertInstanceOf(InterruptedException.class, failure.getSuppressed()[0], "the blocker wasn't interrupted");
        Assertions.assertEquals(0, actors.running.get(), "an actor of the failed run still runs");
    }

    /* The run fails with an exception, then an actor still in flight throws an Error as the loop drains */
    @Test
    void testErrorDuringTheDrainWins() throws Exception
    {
        var actors = new Actors();
        var boom = new IllegalStateException("boom");
        var error = new AssertionError("error during the drain");
        var blocked = new CountDownLatch(2);
        var blocker = Flow.from(() -> actors.run(() -> {
            blocked.countDown();
            return sleep();
        })).collect();
        var erring = Flow.from(() -> actors.run(() -> {
            blocked.countDown();
            try {
                return sleep();
            }
            catch (InterruptedException _) {
                throw error;
            }
        })).collect();
        var failing = Flow.from(() -> actors.run(() -> {
            blocked.await(5, TimeUnit.SECONDS);
            throw boom;
        })).collect();
        var executor = new ManualExecutor(_ -> false);
        var caller = new Caller(executor, blocker, erring, failing);

        for (int i = 0; i < 3; i++)
            executor.startNext();
        var thrown = caller.await();

        Assertions.assertSame(error, thrown);
        Assertions.assertEquals(2, thrown.getSuppressed().length);
        Assertions.assertSame(boom, thrown.getSuppressed()[0]);
        Assertions.assertInstanceOf(InterruptedException.class, thrown.getSuppressed()[1], "the blocker wasn't interrupted");
        Assertions.assertEquals(0, actors.running.get(), "an actor of the failed run still runs");
    }

    /* Of a batch of three, the first is held, the second rejected, the third never submitted. None of them has begun */
    @Test
    void testARejectedSubmissionFailsTheRun() throws Exception
    {
        var actors = new Actors();
        var executor = new ManualExecutor(submission -> submission == 1);
        var caller = new Caller(
            executor,
            Flow.from(() -> actors.run(() -> 1)).collect(),
            Flow.from(() -> actors.run(() -> 2)).collect(),
            Flow.from(() -> actors.run(() -> 3)).collect()
        );

        var thrown = caller.await();

        var failure = Assertions.assertInstanceOf(RunException.class, thrown);
        Assertions.assertTrue(failure.getMessage().startsWith("The executor refused to run node Source("), failure.getMessage());
        Assertions.assertSame(executor.rejection, failure.getCause());
        Assertions.assertEquals(2, executor.submissions.get(), "the loop went on submitting after a rejection");
        /* An executor may also run what it rejected: a pool that lacks memory for a thread has queued the task */
        executor.next().run();
        executor.rejected.run();
        Assertions.assertEquals(0, actors.ran.get(), "an actor ran after the run failed");
    }

    @Test
    void testCallerInterruptStopsTheRunAndRestoresTheFlag() throws Exception
    {
        var actors = new Actors();
        var started = new CountDownLatch(1);
        var blocker = Flow.from(() -> actors.run(() -> {
            started.countDown();
            return sleep();
        })).collect();
        var executor = new ManualExecutor(_ -> false);
        var caller = new Caller(executor, blocker);

        executor.startNext();
        Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
        caller.thread.interrupt();
        var thrown = caller.await();

        var failure = Assertions.assertInstanceOf(RunException.class, thrown);
        Assertions.assertInstanceOf(InterruptedException.class, failure.getCause());
        Assertions.assertEquals(1, failure.getSuppressed().length, "the blocker wasn't interrupted");
        Assertions.assertTrue(caller.interruptedOnReturn, "the caller's interrupt flag wasn't restored");
        Assertions.assertEquals(0, actors.running.get());
    }

    /* Such as a pool that has no room left, with CallerRunsPolicy. The second one would sleep to its end */
    @Test
    void testAnInterruptOfAnActorThatRunsOnTheCallersThread() throws Exception
    {
        var started = new CountDownLatch(1);
        var sleepers = Stream.generate(() -> Flow.from(() -> {
            started.countDown();
            return sleep();
        }).collect()).limit(2).toArray(Node[]::new);
        var caller = new Caller(Runnable::run, sleepers);

        Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
        caller.thread.interrupt();

        Assertions.assertInstanceOf(InterruptedException.class, Assertions.assertInstanceOf(RunException.class, caller.await()).getCause());
        Assertions.assertTrue(caller.interruptedOnReturn, "the caller's interrupt flag wasn't restored");
    }

    /* The executor is busy with something else */
    @Test
    void testAnInterruptDoesntWaitForWhatHasntBegun() throws Exception
    {
        var actors = new Actors();
        var closed = new AtomicInteger();
        var stream = Flow.stream(() -> closeable(() -> Next.item(1), closed::incrementAndGet)).sink(_ -> actors.run(() -> 1));
        var executor = new ManualExecutor(_ -> false);
        var caller = new Caller(executor, stream);

        executor.startNext();
        var sink = executor.next();
        caller.thread.interrupt();
        var failure = Assertions.assertInstanceOf(RunException.class, caller.await());

        Assertions.assertInstanceOf(InterruptedException.class, failure.getCause());
        Assertions.assertTrue(caller.interruptedOnReturn, "the caller's interrupt flag wasn't restored");
        Assertions.assertEquals(1, closed.get());
        sink.run();
        Assertions.assertEquals(0, actors.ran.get(), "an actor ran after the run returned");
    }

    /* The run is over, apart from what it opened */
    @Test
    void testAnInterruptDoesntWaitForAClosingThatHasntBegun() throws Exception
    {
        var closed = new AtomicInteger();
        var executor = new ManualExecutor(_ -> false);
        var caller = new Caller(executor, Flow.open(() -> (AutoCloseable) closed::incrementAndGet).sink(_ -> {}));

        executor.startNext();
        executor.startNext();
        var closing = executor.next();
        caller.assertRunning();
        caller.thread.interrupt();

        Assertions.assertNull(caller.await());
        Assertions.assertTrue(caller.interruptedOnReturn, "the caller's interrupt flag wasn't restored");
        closing.run();
        Assertions.assertEquals(1, closed.get());
    }

    /* A pool drops its queue as it's shut down. If none of the run's steps was running, nothing else tells */
    @Test
    void testAPoolThatIsShutDownFailsTheRun() throws Exception
    {
        for (boolean isRunning : List.of(true, false))
        {
            var pool = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
            if (!isRunning)
                pool.submit(ParallelLoopTest::sleep);
            var caller = new Caller(pool, Flow.from(ParallelLoopTest::sleep).collect(), Flow.from(ParallelLoopTest::sleep).collect());
            while (pool.getQueue().size() < (isRunning ? 1 : 2))
                Thread.onSpinWait();
            pool.shutdownNow();

            var failure = Assertions.assertInstanceOf(RunException.class, caller.await());
            Assertions.assertEquals(!isRunning, failure.getMessage().contains("The executor was shut down"), failure.getMessage());
        }
    }

    @Test
    void testWhatAPoolDroppedIsClosed() throws Exception
    {
        var closed = new AtomicInteger();
        var isBusy = new CountDownLatch(1);
        var pool = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
        var caller = new Caller(pool, Flow.open(() -> (AutoCloseable) closed::incrementAndGet).sink(_ -> pool.submit(() -> {
            isBusy.countDown();
            return sleep();
        })));

        isBusy.await();
        while (pool.getQueue().isEmpty())
            Thread.onSpinWait();
        pool.shutdownNow();

        Assertions.assertNull(caller.await());
        Assertions.assertEquals(1, closed.get());
    }

    /* A second interrupt arrives while the loop waits for a worker that ignores the first */
    @Test
    void testCallerInterruptDrainsUninterruptibly() throws Exception
    {
        var actors = new Actors();
        var started = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        /* Ignores interrupts until the test releases it, so the loop has to wait for it */
        var stubborn = Flow.from(() -> actors.run(() -> {
            started.countDown();
            while (true)
            {
                try {
                    release.await();
                    return 1;
                }
                catch (InterruptedException _) {
                    interrupted.countDown();
                }
            }
        })).collect();
        var executor = new ManualExecutor(_ -> false);
        var caller = new Caller(executor, stubborn);

        executor.startNext();
        Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
        caller.thread.interrupt();
        Assertions.assertTrue(interrupted.await(5, TimeUnit.SECONDS), "the loop didn't interrupt its worker");
        caller.thread.interrupt();
        caller.assertRunning();
        release.countDown();
        var thrown = caller.await();

        var failure = Assertions.assertInstanceOf(RunException.class, thrown);
        Assertions.assertInstanceOf(InterruptedException.class, failure.getCause());
        Assertions.assertTrue(caller.interruptedOnReturn, "the caller's interrupt flag wasn't restored");
        Assertions.assertEquals(0, actors.running.get());
    }

    /* The report that brings the generator back comes after the run failed: it is closed, and its item isn't done */
    @Test
    void testAGeneratorCreatedAsTheRunFailsIsClosed() throws Exception
    {
        var actors = new Actors();
        var generating = new CountDownLatch(1);
        var closed = new AtomicInteger();
        var done = new AtomicInteger();
        var failing = Flow.from(() -> actors.run(() -> {
            generating.await(5, TimeUnit.SECONDS);
            throw new IllegalStateException("boom");
        })).collect();
        var stream = Flow.stream(() -> closeable(() -> actors.run(() -> {
            generating.countDown();
            try {
                sleep();
            }
            catch (InterruptedException _) {
                /* It yields an item all the same */
            }
            return Next.item(1).onDone(done::incrementAndGet);
        }), closed::incrementAndGet)).accumulate(List::copyOf).collect();
        var executor = new ManualExecutor(_ -> false);
        var caller = new Caller(executor, failing, stream);

        executor.startNext();
        executor.startNext();
        Assertions.assertInstanceOf(RunException.class, caller.await());
        Assertions.assertEquals(1, closed.get());
        Assertions.assertEquals(0, done.get());
    }

    /* A failure interrupts the actors in flight, but not a closing, which may be committing */
    @Test
    void testAFailureWaitsForAClosingWithoutInterruptingIt() throws Exception
    {
        var closing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var closed = new AtomicInteger();
        var stream = Flow.stream(() -> closeable(Next::<Integer>end, () -> {
            closing.countDown();
            release.await();
            closed.incrementAndGet();
        })).sink(_ -> {});
        var failing = Flow.from(() -> {
            closing.await(5, TimeUnit.SECONDS);
            throw new IllegalStateException("boom");
        }).collect();
        var executor = new ManualExecutor(_ -> false);
        var caller = new Caller(executor, stream, failing);

        executor.startNext();
        executor.startNext();
        executor.startNext();
        caller.assertRunning();
        release.countDown();
        var thrown = caller.await();

        Assertions.assertInstanceOf(RunException.class, thrown);
        Assertions.assertEquals(0, thrown.getSuppressed().length, "the closing was interrupted");
        Assertions.assertEquals(1, closed.get());
    }

    /* No worker will close it, so the loop does, and the run goes on */
    @Test
    void testARejectedClosingRunsOnTheCallingThread() throws Exception
    {
        var closedBy = new LinkedBlockingQueue<Thread>();
        var stream = Flow.stream(() -> closeable(Next::<Integer>end, () -> closedBy.add(Thread.currentThread()))).accumulate(List::copyOf).collect();
        var executor = new ManualExecutor(submission -> submission == 1);
        var caller = new Caller(executor, stream);

        /* The generator's only activation, then, its closing being rejected, the accumulation and what collects it */
        executor.startNext();
        executor.startNext();
        executor.startNext();
        Assertions.assertNull(caller.await());
        executor.rejected.run();
        Assertions.assertEquals(List.of(caller.thread), List.copyOf(closedBy));
    }

    /* The run expects a single report from each task */
    @Test
    void testATaskThatTheExecutorRunsAgainDoesNothing() throws Exception
    {
        var rows = new ArrayList<Integer>();
        var closed = new AtomicInteger();
        var stream = Flow.stream(() -> closeable(new IterableGenerator<>(List.of(1, 2, 3)), closed::incrementAndGet)).sink(rows::add);

        new ParallelLoop(Compiler.compile(List.of(stream)), Heap::new).run(Input.empty(), new OutputMap(), task -> { task.run(); task.run(); }, OptionalInt.empty());

        Assertions.assertEquals(List.of(1, 2, 3), rows);
        Assertions.assertEquals(1, closed.get());
    }

    /* A step waits on an input nothing produces */
    @Test
    void testStallFailsTheRun()
    {
        var step = new NodeId("step", Optional.of("step"), "step");
        var ghost = new NodeId("ghost", Optional.of("ghost"), "ghost");
        var flow = new CompiledFlow(
            Map.of(step, new Step.Transform(step, i -> i, ghost)),
            List.of(new Unit.Single(step)),
            Map.of(step, List.of(new Requirement.SameScope(ghost))),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of()
        );

        var thrown = Assertions.assertThrows(RunException.class, () -> new ParallelLoop(flow, Heap::new).run(Input.empty(), new OutputMap(), Runnable::run, OptionalInt.empty()));

        Assertions.assertTrue(thrown.getMessage().startsWith("run stalled"), thrown.getMessage());
    }

    /* Whatever windows and matches held is let go of */
    @Test
    void testNothingIsLeftInTheHeap() throws Exception
    {
        var heap = new Heap();
        List<Pipe<Integer, Integer>> streams = Stream.of("left", "right")
            .map(name -> Flow.stream(() -> {
                int[] next = { 0 };
                return () -> next[0] < 50 ? Next.item(next[0]++) : Next.end();
            }).setMaxParallelism(4).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name(name))
            .toList()
        ;
        var window = Window.within(Duration.ofSeconds(2), streams.getLast()).on((Integer _) -> 0, _ -> 0);
        var joined = streams.getFirst().join(window, Integer::sum).setMaxParallelism(2);
        joined.accumulate(Window.tumbling(Duration.ofSeconds(10)), (_, sums) -> sums.size()).sink(_ -> {});
        streams.getFirst().join(new Window.KeyedLast<>(window, true), (_, latest) -> latest.isPresent()).sink(_ -> {});

        new ParallelLoop(Compiler.compile(List.of(joined)), () -> heap).run(Input.empty(), new OutputMap(), Runnable::run, OptionalInt.empty());

        Assertions.assertEquals(0, heap.size());
    }

    /* If both nodes have a value, the one that isn't taken doesn't stay there */
    @Test
    void testAValueThatIsntTakenIsLetGoOf() throws Exception
    {
        var heap = new Heap();
        var either = Flow.from(() -> 1).or(Flow.from(() -> 2)).sink(_ -> {});

        new ParallelLoop(Compiler.compile(List.of(either)), () -> heap).run(Input.empty(), new OutputMap(), Runnable::run, OptionalInt.empty());

        Assertions.assertEquals(0, heap.size());
    }

    private static <T> Generator<T> closeable(Generator<T> generator, Closing closing)
    {
        return new Closeable<>(generator, closing);
    }

    private static int sleep() throws InterruptedException
    {
        Thread.sleep(TimeUnit.SECONDS.toMillis(10));
        return 0;
    }

    private interface Closing
    {
        void run() throws Exception;
    }

    private record Closeable<T>(Generator<T> generator, Closing closing) implements Generator<T>, AutoCloseable
    {
        @Override
        public Next<T> next() throws Exception
        {
            return this.generator.next();
        }

        @Override
        public void close() throws Exception
        {
            this.closing.run();
        }
    }

    /**
     * Counts the actors that ran, and those running.
     */
    private static final class Actors
    {
        final AtomicInteger ran = new AtomicInteger();
        final AtomicInteger running = new AtomicInteger();

        <T> T run(Callable<T> actor) throws Exception
        {
            this.ran.incrementAndGet();
            this.running.incrementAndGet();
            try {
                return actor.call();
            }
            finally {
                this.running.decrementAndGet();
            }
        }
    }

    /**
     * Holds each task until the test starts it, on a virtual thread of its own, and rejects the submissions it is told
     * to, counted from 0.
     */
    private static final class ManualExecutor implements Executor
    {
        final RejectedExecutionException rejection = new RejectedExecutionException("rejected by the test");
        final AtomicInteger submissions = new AtomicInteger();
        private final BlockingQueue<Runnable> held = new LinkedBlockingQueue<>();
        private final Rejects rejects;
        volatile Runnable rejected;

        ManualExecutor(Rejects rejects)
        {
            this.rejects = rejects;
        }

        @Override
        public void execute(Runnable task)
        {
            if (this.rejects.test(this.submissions.getAndIncrement()))
            {
                this.rejected = task;
                throw this.rejection;
            }
            this.held.add(task);
        }

        /**
         * @return the next task, which the executor forgets
         */
        Runnable next() throws InterruptedException
        {
            var task = this.held.poll(5, TimeUnit.SECONDS);
            Assertions.assertNotNull(task, "no task was submitted");
            return task;
        }

        void startNext() throws InterruptedException
        {
            Thread.ofVirtual().start(this.next());
        }
    }

    private interface Rejects
    {
        boolean test(int submission);
    }

    /**
     * Runs the flow on a thread of its own, as a caller would.
     */
    private static final class Caller
    {
        final Thread thread;
        volatile Throwable thrown;
        volatile boolean interruptedOnReturn;

        Caller(Executor executor, Node... nodes) throws Exception
        {
            var loop = new ParallelLoop(Compiler.compile(List.of(nodes)), Heap::new);
            this.thread = Thread.ofPlatform().start(() -> {
                try {
                    loop.run(Input.empty(), new OutputMap(), executor, OptionalInt.empty());
                }
                catch (Throwable e) {
                    this.thrown = e;
                }
                this.interruptedOnReturn = Thread.currentThread().isInterrupted();
            });
        }

        /**
         * @return what the run threw
         */
        Throwable await() throws InterruptedException
        {
            this.thread.join(TimeUnit.SECONDS.toMillis(5));
            Assertions.assertFalse(this.thread.isAlive(), "the run didn't return");
            return this.thrown;
        }

        void assertRunning() throws InterruptedException
        {
            this.thread.join(100);
            Assertions.assertTrue(this.thread.isAlive(), "the run returned before every dispatch reported");
        }
    }
}
