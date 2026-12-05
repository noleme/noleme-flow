package com.noleme.flow.internal;

import com.noleme.flow.Flow;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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

    /* Of a batch of three, the first is held, the second rejected, the third never submitted */
    @Test
    void testRejectedSubmissionFailsTheRunOnceTheSubmittedOnesReported() throws Exception
    {
        var actors = new Actors();
        var executor = new ManualExecutor(submission -> submission == 1);
        var caller = new Caller(
            executor,
            Flow.from(() -> actors.run(() -> 1)).collect(),
            Flow.from(() -> actors.run(() -> 2)).collect(),
            Flow.from(() -> actors.run(() -> 3)).collect()
        );

        caller.assertRunning();
        executor.startNext();
        var thrown = caller.await();

        var failure = Assertions.assertInstanceOf(RunException.class, thrown);
        Assertions.assertSame(executor.rejection, failure.getCause());
        Assertions.assertEquals(2, executor.submissions.get(), "the loop went on submitting after a rejection");
        Assertions.assertEquals(0, actors.ran.get(), "the held task ran its actor after the run failed");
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

    /* A step waits on an input nothing produces */
    @Test
    void testStallFailsTheRun()
    {
        var step = new NodeId("step", Optional.of("step"));
        var ghost = new NodeId("ghost", Optional.of("ghost"));
        var flow = new CompiledFlow(
            Map.of(step, new Step.Transform(step, i -> i, ghost)),
            List.of(new Unit.Single(step)),
            Map.of(step, List.of(new Requirement.SameScope(ghost))),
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

    private static int sleep() throws InterruptedException
    {
        Thread.sleep(TimeUnit.SECONDS.toMillis(10));
        return 0;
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

        ManualExecutor(Rejects rejects)
        {
            this.rejects = rejects;
        }

        @Override
        public void execute(Runnable task)
        {
            if (this.rejects.test(this.submissions.getAndIncrement()))
                throw this.rejection;
            this.held.add(task);
        }

        void startNext() throws InterruptedException
        {
            var task = this.held.poll(5, TimeUnit.SECONDS);
            Assertions.assertNotNull(task, "no task was submitted");
            Thread.ofVirtual().start(task);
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
