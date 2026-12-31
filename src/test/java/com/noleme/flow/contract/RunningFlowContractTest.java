package com.noleme.flow.contract;

import com.noleme.flow.Endable;
import com.noleme.flow.Flow;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.generator.Rewindable;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

/**
 * What a run that was started does when it's told to end, or interrupted.
 */
class RunningFlowContractTest
{
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatAnEndableStreamGaveGoesThroughAllOfItsSteps(Runtimes runtimes) throws Exception
    {
        var queue = new Queue(1);
        var saved = new CopyOnWriteArrayList<Integer>();
        var stream = Flow.stream(() -> queue).setMaxParallelism(4);
        var sink = stream.pipe(i -> {
            Thread.sleep(3);
            return i;
        }).sink(saved::add);
        var count = stream.accumulate(Collection::size).collect();

        var run = runtimes.compile(sink).start();
        queue.await(10);
        run.end();

        /* An item may still come from the call that was going on */
        int counted = run.output().get(count);
        Assertions.assertEquals(queue.given.get(), counted);
        Assertions.assertEquals(queue.given.get(), saved.size());
        queue.assertAllDone();
    }

    /* Cut in the middle, it would give a result that looks like a whole one */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamThatHasAnEndGoesOnToIt(Runtimes runtimes) throws Exception
    {
        var isUnderway = new CountDownLatch(1);
        var isEnding = new CountDownLatch(1);
        var count = Flow.stream(() -> new IterableGenerator<>(IntStream.range(0, 1_000).boxed().toList()))
            .pipe(i -> {
                if (i == 500)
                {
                    isUnderway.countDown();
                    isEnding.await();
                }
                return i;
            })
            .accumulate(Collection::size)
            .collect()
        ;

        var run = runtimes.compile(count).start();
        isUnderway.await();
        run.end();
        isEnding.countDown();

        Assertions.assertEquals(1_000, run.output().get(count));
    }

    /* A file of the queue is read to its end, then what came from the queue is gathered and sent one by one: nothing is lost on the way */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatComesFromAnItemIsNeverCut(Runtimes runtimes) throws Exception
    {
        var queue = new Queue(0);
        var isUnderway = new CountDownLatch(1);
        var isEnding = new CountDownLatch(1);
        var sent = new CopyOnWriteArrayList<Integer>();
        var flow = Flow.stream(() -> queue)
            .stream(file -> new IterableGenerator<>(IntStream.range(0, 20).boxed().toList()))
            .pipe(line -> {
                if (line == 10)
                {
                    isUnderway.countDown();
                    isEnding.await();
                }
                return line;
            })
            .accumulate(Collection::size)
            .accumulate(List::copyOf)
            .stream(IterableGenerator::new)
            .sink(sent::add)
        ;

        var run = runtimes.compile(flow).start();
        isUnderway.await();
        run.end();
        isEnding.countDown();
        run.output();

        Assertions.assertEquals(queue.given.get(), sent.size());
        Assertions.assertEquals(Set.of(20), Set.copyOf(sent));
        queue.assertAllDone();
    }

    /* It took them from a queue that forgets them at once: nobody else can give them */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatAGeneratorAlreadyTookIsGiven(Runtimes runtimes) throws Exception
    {
        class Batches extends Queue
        {
            private int taken;

            Batches()
            {
                super(1);
            }

            @Override
            public Next<Integer> next() throws Exception
            {
                if (this.given.get() == this.taken)
                {
                    if (this.told.get() > 0)
                        return Next.stop();
                    this.taken += 50;
                }
                int item = this.given.incrementAndGet();
                return Next.item(item).onDone(() -> this.done.add(item));
            }
        }
        var batches = new Batches();
        var isUnderway = new CountDownLatch(1);
        var isEnding = new CountDownLatch(1);
        var run = runtimes.compile(Flow.stream(() -> batches).setMaxParallelism(4).sink(i -> {
            if (i == 60)
            {
                isUnderway.countDown();
                isEnding.await();
            }
        })).start();
        isUnderway.await();
        run.end();
        isEnding.countDown();
        run.output();

        Assertions.assertEquals(0, batches.given.get() % 50);
        batches.assertAllDone();
    }

    /* Nobody will ever give what follows, so it says so: the window that is open is given as it is */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAGeneratorCanHaveItsLastWindowGiven(Runtimes runtimes) throws Exception
    {
        class Last extends Queue
        {
            Last()
            {
                super(0);
            }

            @Override
            public Next<Integer> next() throws Exception
            {
                return this.told.get() > 0 ? Next.end() : super.next();
            }
        }
        var start = Instant.parse("2026-12-31T10:00:00Z");
        var last = new Last();
        var sizes = new CopyOnWriteArrayList<Integer>();
        var run = runtimes.compile(Flow.stream(() -> last)
            .timed(i -> start.plusSeconds(i - 1), Watermarks.bounded(Duration.ZERO))
            .accumulate(Window.tumbling(Duration.ofSeconds(60)), (_, items) -> items.size())
            .sink(sizes::add)
        ).start();
        last.await(150);
        run.end();
        run.output();

        Assertions.assertEquals(last.given.get(), sizes.stream().mapToInt(size -> size).sum());
        last.assertAllDone();
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAGeneratorIsToldOnce(Runtimes runtimes) throws Exception
    {
        class Slow extends Queue
        {
            private int left = 5;

            Slow()
            {
                super(1);
            }

            @Override
            public Next<Integer> next() throws Exception
            {
                if (this.told.get() > 0 && this.left-- == 0)
                    return Next.stop();
                int item = this.given.incrementAndGet();
                return Next.item(item).onDone(() -> this.done.add(item));
            }
        }
        var slow = new Slow();
        var run = runtimes.compile(Flow.stream(() -> slow).sink(_ -> {})).start();
        slow.await(3);
        Assertions.assertEquals(0, slow.told.get());
        run.end();
        run.end();
        run.output();

        Assertions.assertEquals(1, slow.told.get());
        slow.assertAllDone();
    }

    /* As with Next.stop(): what a window holds is left to another run */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAWindowThatIsNotOverIsNotGiven(Runtimes runtimes) throws Exception
    {
        var start = Instant.parse("2026-12-31T10:00:00Z");
        var queue = new Queue(0);
        var sizes = new CopyOnWriteArrayList<Integer>();
        var flow = Flow.stream(() -> queue)
            .timed(i -> start.plusSeconds(i - 1), Watermarks.bounded(Duration.ZERO))
            .accumulate(Window.tumbling(Duration.ofSeconds(60)), (_, items) -> items.size())
            .sink(sizes::add)
        ;

        var run = runtimes.compile(flow).start();
        queue.await(150);
        run.end();
        run.output();

        Assertions.assertEquals(Set.of(60), Set.copyOf(sizes));
        Assertions.assertEquals(sizes.size() * 60, queue.done.size());
        Assertions.assertTrue(queue.done.size() <= queue.given.get());
    }

    /* One is far ahead of the other, which holds it back: it isn't asked for anything when the run is told to end */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testStreamsThatWaitForEachOtherEndTogether(Runtimes runtimes) throws Exception
    {
        var start = Instant.parse("2026-12-31T10:00:00Z");
        var orders = new Queue(0);
        var payments = new Queue(2);
        var live = Watermarks.bounded(Duration.ZERO);
        var paid = Flow.stream(() -> payments).timed(i -> start.plusSeconds(i), live);
        var matched = new CopyOnWriteArrayList<Integer>();
        var flow = Flow.stream(() -> orders).setMaxParallelism(4)
            .timed(i -> start.plusSeconds(10L * i), live)
            .join(Window.after(Duration.ofSeconds(5), paid).on(i -> 10 * i, i -> i), (order, _) -> order)
            .sink(matched::add)
        ;

        var run = runtimes.compile(flow).start();
        payments.await(60);
        run.end();
        run.output();

        Assertions.assertTrue(matched.size() >= 5, matched::toString);
        /* The last ones may come again, as their window isn't over, but none is acknowledged without a match */
        Assertions.assertTrue(matched.containsAll(orders.done));
        Assertions.assertEquals(List.of(1, 1), List.of(orders.closings.get(), payments.closings.get()));
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamThatStartsOverEndsToo(Runtimes runtimes) throws Exception
    {
        class Shared extends Queue implements Rewindable
        {
            final AtomicInteger rewinds = new AtomicInteger();

            Shared()
            {
                super(1);
            }

            @Override
            public Next<Integer> next() throws Exception
            {
                return this.given.get() % 5 == 4 && this.given.incrementAndGet() > 0 ? Next.restart() : super.next();
            }

            @Override
            public void rewind()
            {
                this.rewinds.incrementAndGet();
            }
        }
        var shared = new Shared();
        var flow = Flow.stream(() -> shared).sink(_ -> {});

        var run = runtimes.compile(flow).start();
        while (shared.rewinds.get() < 2)
            Thread.sleep(1);
        run.end();
        run.output();

        Assertions.assertEquals(1, shared.closings.get());
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnInterruptedRunFailsOnceNothingOfItRuns(Runtimes runtimes) throws Exception
    {
        var queue = new Queue(1);
        var run = runtimes.compile(Flow.stream(() -> queue).setMaxParallelism(4).sink(_ -> Thread.sleep(5))).start();
        queue.await(10);
        run.interrupt();

        assertInterrupted(run);
        Assertions.assertEquals(1, queue.closings.get());
        Assertions.assertTrue(queue.done.size() < queue.given.get());
    }

    /* Nothing in it waits, so nothing in it throws an InterruptedException */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAFlowThatOnlyComputesCanBeInterrupted(Runtimes runtimes) throws Exception
    {
        var count = new AtomicInteger();
        var run = runtimes.compile(Flow.<Integer>stream(() -> () -> Next.item(count.incrementAndGet())).pipe(i -> i * 2).sink(_ -> {})).start();
        while (count.get() < 100)
            Thread.onSpinWait();
        run.interrupt();

        assertInterrupted(run);
    }

    /* As a driver or a loop of retries may */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStepThatForgetsAnInterruptionGetsTheNextOne(Runtimes runtimes) throws Exception
    {
        var hasBegun = new CountDownLatch(1);
        var hasForgotten = new CountDownLatch(1);
        var run = runtimes.compile(Flow.from(() -> {
            hasBegun.countDown();
            try {
                Thread.sleep(60_000);
            }
            catch (InterruptedException _) {
                hasForgotten.countDown();
            }
            Thread.sleep(60_000);
            return 1;
        }).sink(_ -> {})).start();
        hasBegun.await();
        run.interrupt();
        hasForgotten.await();
        run.interrupt();

        assertInterrupted(run);
    }

    /* As one that logs whatever it catches: the run would go on as if nothing had happened */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStepThatHidesAnInterruptionDoesNotKeepTheRunGoing(Runtimes runtimes) throws Exception
    {
        var handled = new AtomicInteger();
        var runtime = runtimes.compile(Flow.stream(() -> () -> Next.item(1)).sink(_ -> {
            handled.incrementAndGet();
            sleepWhateverHappens(5);
        }));

        var interrupted = runtime.start();
        while (handled.get() < 3)
            Thread.sleep(1);
        interrupted.interrupt();
        assertInterrupted(interrupted);

        handled.set(0);
        var late = runtime.start();
        while (handled.get() < 3)
            Thread.sleep(1);
        Assertions.assertFalse(late.end(Duration.ofMillis(50)));
        assertInterrupted(late);
    }

    /* It runs on the thread of the run, on every runtime */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testNeitherDoesAnAcknowledgement(Runtimes runtimes) throws Exception
    {
        var done = new AtomicInteger();
        var run = runtimes.compile(Flow.stream(() -> () -> Next.item(1).onDone(() -> {
            done.incrementAndGet();
            sleepWhateverHappens(5);
        })).sink(_ -> {})).start();
        while (done.get() < 3)
            Thread.sleep(1);
        run.interrupt();

        assertInterrupted(run);
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testARunThatTakesTooLongToEndIsInterrupted(Runtimes runtimes) throws Exception
    {
        var queue = new Queue(1);
        var isStuck = new CountDownLatch(1);
        var run = runtimes.compile(Flow.stream(() -> queue).sink(i -> {
            if (i == 3)
            {
                isStuck.countDown();
                Thread.sleep(60_000);
            }
        })).start();
        isStuck.await();

        Assertions.assertFalse(run.end(Duration.ofMillis(50)));
        assertInterrupted(run);
        Assertions.assertEquals(Set.of(1, 2), queue.done);
        Assertions.assertEquals(1, queue.closings.get());
    }

    /* As a pool that is shut down while it closes what it runs */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhoeverIsInterruptedWhileARunEndsLeavesNothingBehind(Runtimes runtimes) throws Exception
    {
        var queue = new Queue(1);
        var isStuck = new CountDownLatch(1);
        var hasForgotten = new CountDownLatch(1);
        var run = runtimes.compile(Flow.stream(() -> queue).sink(_ -> {
            isStuck.countDown();
            try {
                Thread.sleep(60_000);
            }
            catch (InterruptedException _) {
                hasForgotten.countDown();
                Thread.sleep(60_000);
            }
        })).start();
        isStuck.await();
        var hasEnded = new AtomicBoolean(true);
        var isStillInterrupted = new AtomicBoolean();
        var closing = Thread.startVirtualThread(() -> {
            hasEnded.set(run.end(Duration.ofMinutes(1)));
            isStillInterrupted.set(Thread.currentThread().isInterrupted());
        });
        closing.interrupt();
        hasForgotten.await();
        closing.interrupt();
        closing.join();

        Assertions.assertFalse(hasEnded.get());
        Assertions.assertTrue(isStillInterrupted.get());
        Assertions.assertEquals(1, queue.closings.get());
        assertInterrupted(run);
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testARunThatEndsInTimeIsNotInterrupted(Runtimes runtimes) throws Exception
    {
        var queue = new Queue(1);
        var run = runtimes.compile(Flow.stream(() -> queue).sink(_ -> {})).start();
        queue.await(3);

        Assertions.assertTrue(run.end(Duration.ofSeconds(5)));
        run.output();
        queue.assertAllDone();
    }

    /* What comes before it had started. The generator is created, as nothing says it's endless before, and gives nothing */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAGeneratorCreatedAfterTheEndGivesNothing(Runtimes runtimes) throws Exception
    {
        var queue = new Queue(0);
        var isUnderway = new CountDownLatch(1);
        var isEnding = new CountDownLatch(1);
        var run = runtimes.compile(Flow.from(() -> {
            isUnderway.countDown();
            return isEnding.await(5, TimeUnit.SECONDS);
        }).stream(_ -> queue).sink(_ -> {})).start();
        isUnderway.await();
        run.end();
        isEnding.countDown();
        run.output();

        Assertions.assertEquals(1, queue.told.get());
        Assertions.assertEquals(0, queue.given.get());
        queue.assertAllDone();
    }

    /* Imports that have nothing to do with each other: each is whole, or left out, its total included */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatHasNotStartedDoesNotStart(Runtimes runtimes) throws Exception
    {
        var isUnderway = new CountDownLatch(1);
        var isEnding = new CountDownLatch(1);
        var started = ConcurrentHashMap.<Integer>newKeySet();
        var saved = new ConcurrentHashMap<Integer, Integer>();
        var imports = IntStream.range(0, 20).mapToObj(n -> Flow
            .from(() -> {
                started.add(n);
                isUnderway.countDown();
                isEnding.await();
                return List.of(1, 2, 3);
            })
            .stream(IterableGenerator::new)
            .accumulate(Collection::size)
            .sink(size -> saved.put(n, size))
        ).toArray(Node[]::new);

        var run = runtimes.compile(imports).start();
        isUnderway.await();
        run.end();
        isEnding.countDown();
        run.output();

        Assertions.assertEquals(started, saved.keySet());
        Assertions.assertEquals(Set.of(3), Set.copyOf(saved.values()));
        if (!runtimes.isParallel())
            Assertions.assertEquals(1, started.size());
        if (runtimes == Runtimes.CREATE_PARALLEL_2)
            Assertions.assertEquals(2, started.size());
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAGeneratorThatFailsToEndFailsTheRun(Runtimes runtimes) throws Exception
    {
        var boom = new IllegalStateException("boom");
        var queue = new Queue(1)
        {
            @Override
            public void end()
            {
                throw boom;
            }
        };
        var run = runtimes.compile(Flow.stream(() -> queue).name("orders").sink(_ -> {})).start();
        queue.await(3);
        run.end();

        var failure = Assertions.assertThrows(RunException.class, run::output);
        Assertions.assertSame(boom, failure.getCause());
        Assertions.assertTrue(failure.getMessage().startsWith("Node orders("), failure.getMessage());
        Assertions.assertEquals(1, queue.closings.get());
    }

    /* The next run would learn nothing if it had the trainer of the first */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStepThatTakesLongGivesWhatItHas(Runtimes runtimes) throws Exception
    {
        var trainers = new LinkedBlockingQueue<Trainer>();
        var epochs = Flow
            .open(() -> {
                var trainer = new Trainer();
                trainers.add(trainer);
                return trainer;
            })
            .pipe(Trainer::train)
            .collect()
        ;
        var runtime = runtimes.compile(epochs);

        for (int i = 0; i < 2; i++)
        {
            var run = runtime.start();
            var trainer = trainers.take();
            trainer.await(3);
            run.end();
            run.end();
            int learnt = run.output().get(epochs);

            Assertions.assertEquals(trainer.epochs.get(), learnt);
            Assertions.assertEquals(1, trainer.told.get());
            Assertions.assertEquals(1, trainer.closings.get());
        }
    }

    /* The generator itself is only told between two calls to next() */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatAGeneratorWaitsOnCanWakeItUp(Runtimes runtimes) throws Exception
    {
        class Connection implements AutoCloseable, Endable
        {
            private final LinkedBlockingQueue<Integer> lines = new LinkedBlockingQueue<>(List.of(1, 2));

            @Override
            public void end()
            {
                this.lines.add(-1);
            }

            @Override
            public void close() {}
        }
        var done = ConcurrentHashMap.<Integer>newKeySet();
        var run = runtimes.compile(Flow.open(Connection::new)
            .<Integer>stream(connection -> () -> {
                int line = connection.lines.take();
                return line < 0 ? Next.stop() : Next.item(line);
            })
            .sink(done::add)
        ).start();
        while (done.size() < 2)
            Thread.sleep(1);

        Assertions.assertTrue(run.end(Duration.ofSeconds(5)));
        Assertions.assertEquals(Set.of(1, 2), done);
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testARunThatEndsDoesNotEndTheOthers(Runtimes runtimes) throws Exception
    {
        var trainers = new LinkedBlockingQueue<Trainer>();
        var runtime = runtimes.compile(Flow.open(() -> {
            var trainer = new Trainer();
            trainers.add(trainer);
            return trainer;
        }).sink(Trainer::train));

        var first = runtime.start();
        trainers.take().await(1);
        var second = runtime.start();
        var other = trainers.take();
        first.end();
        first.output();
        other.await(other.epochs.get() + 3);

        Assertions.assertEquals(0, other.told.get());
        second.end();
        second.output();
    }

    /* What comes before it had started, so it's opened. Nothing uses it before it knows */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatIsOpenedAfterTheEndIsToldFirst(Runtimes runtimes) throws Exception
    {
        var isUnderway = new CountDownLatch(1);
        var isEnding = new CountDownLatch(1);
        var epochs = Flow
            .from(() -> {
                isUnderway.countDown();
                return isEnding.await(5, TimeUnit.SECONDS);
            })
            .open(_ -> new Trainer())
            .pipe(Trainer::train)
            .collect()
        ;
        var run = runtimes.compile(epochs).start();
        isUnderway.await();
        run.end();
        isEnding.countDown();

        Assertions.assertEquals(0, run.output().get(epochs));
    }

    /* By then, it may serve someone else, as the connections of a pool do */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testNothingIsToldOnceItIsClosed(Runtimes runtimes) throws Exception
    {
        class Pooled extends Trainer
        {
            private volatile boolean isBeingTold;
            private volatile boolean wasClosedMeanwhile;

            @Override
            public void end()
            {
                this.isBeingTold = true;
                super.end();
                sleepWhateverHappens(20);
                this.isBeingTold = false;
            }

            @Override
            public void close()
            {
                this.wasClosedMeanwhile = this.isBeingTold;
                super.close();
            }
        }
        var queue = new Queue(1);
        var trainers = new CopyOnWriteArrayList<Pooled>();
        var run = runtimes.compile(Flow.stream(() -> queue).setMaxParallelism(4)
            .open(_ -> {
                var trainer = new Pooled();
                trainers.add(trainer);
                return trainer;
            })
            .sink(trainer -> {
                if (trainers.indexOf(trainer) > 0)
                    trainer.train();
            })
        ).start();
        while (trainers.size() < 2 || trainers.getFirst().closings.get() == 0)
            Thread.sleep(1);
        trainers.get(1).await(1);
        run.end();
        run.output();

        Assertions.assertEquals(0, trainers.getFirst().told.get());
        Assertions.assertEquals(1, trainers.get(1).told.get());
        Assertions.assertTrue(trainers.stream().allMatch(trainer -> trainer.closings.get() == 1 && !trainer.wasClosedMeanwhile));
        queue.assertAllDone();
    }

    /* Unlike a generator, a step has an end of its own: the run doesn't need this one, and the others are told */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatFailsToEndFailsNothingElse(Runtimes runtimes) throws Exception
    {
        class Failing extends Trainer
        {
            @Override
            public void end()
            {
                super.end();
                throw new IllegalStateException("boom");
            }
        }
        var early = new Failing();
        var late = new Failing();
        var trainer = new Trainer();
        var epochs = Flow.open(() -> early).join(Flow.open(() -> trainer), (_, other) -> other.train());
        var isWhole = epochs.open(_ -> late).pipe(_ -> true).collect();
        var run = runtimes.compile(isWhole).start();
        trainer.await(3);
        run.end();

        Assertions.assertTrue(run.output().get(isWhole));
        for (Trainer each : List.of(early, late, trainer))
        {
            Assertions.assertEquals(1, each.told.get());
            Assertions.assertEquals(1, each.closings.get());
        }
    }

    /* Its end waits for what it should stop. That's its own doing, and the limit still has to hold */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testALimitHoldsForAnEndThatIsStuck(Runtimes runtimes) throws Exception
    {
        class Stuck implements AutoCloseable, Endable
        {
            private final CountDownLatch isTraining = new CountDownLatch(1);

            synchronized void train() throws InterruptedException
            {
                this.isTraining.countDown();
                Thread.sleep(60_000);
            }

            @Override
            public synchronized void end() {}

            @Override
            public void close() {}
        }
        var stuck = new Stuck();
        var run = runtimes.compile(Flow.open(() -> stuck).sink(Stuck::train)).start();
        stuck.isTraining.await();

        Assertions.assertFalse(run.end(Duration.ofMillis(50)));
        assertInterrupted(run);
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatFailsTheRunIsThrownToWhoeverAsks(Runtimes runtimes) throws Exception
    {
        var cause = new IllegalArgumentException("no");
        var failed = runtimes.compile(Flow.from(() -> {
            throw cause;
        }).sink(_ -> {})).start();
        for (int i = 0; i < 2; i++)
            Assertions.assertSame(cause, Assertions.assertThrows(RunException.class, failed::output).getCause());

        var error = new StackOverflowError();
        var broken = runtimes.compile(Flow.from(() -> {
            throw error;
        }).sink(_ -> {})).start();
        Assertions.assertSame(error, Assertions.assertThrows(StackOverflowError.class, broken::output));
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhoeverWaitsCanGiveUpAndTheRunGoesOn(Runtimes runtimes) throws Exception
    {
        var queue = new Queue(1);
        var run = runtimes.compile(Flow.stream(() -> queue).sink(_ -> {})).start();
        var hasGivenUp = new AtomicBoolean();
        var waiting = Thread.startVirtualThread(() -> {
            try {
                run.output();
            }
            catch (InterruptedException _) {
                hasGivenUp.set(true);
            }
            catch (RunException _) {
            }
        });
        waiting.interrupt();
        waiting.join();
        queue.await(queue.given.get() + 5);
        run.end();
        run.end();
        run.output();
        run.end();
        run.interrupt();

        Assertions.assertTrue(hasGivenUp.get());
        queue.assertAllDone();
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStepCanEndItsOwnRunButNotWaitForIt(Runtimes runtimes) throws Exception
    {
        var queue = new Queue(1);
        var ended = new CompletableFuture<RunningFlow>();
        ended.complete(runtimes.compile(Flow.stream(() -> queue).sink(i -> {
            if (i == 3)
                ended.join().end();
        })).start());
        ended.join().output();
        queue.assertAllDone();

        /* It would wait for itself, and nothing could stop it any more */
        for (Loader<RunningFlow> waiting : List.<Loader<RunningFlow>>of(RunningFlow::output, run -> run.end(Duration.ofMillis(50))))
        {
            var waited = new CompletableFuture<RunningFlow>();
            waited.complete(runtimes.compile(Flow.from(() -> {
                waiting.load(waited.join());
                return 0;
            }).sink(_ -> {})).start());

            Assertions.assertInstanceOf(IllegalStateException.class, Assertions.assertThrows(RunException.class, waited.join()::output).getCause());
        }
    }

    /* A virtual thread is a daemon, and what it starts would be one too */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheJvmWaitsForARunWhateverStartsIt(Runtimes runtimes) throws Exception
    {
        var isDaemon = new CompletableFuture<Boolean>();
        /* An item is acknowledged on the thread of the run */
        var runtime = runtimes.compile(Flow.stream(() -> () -> Next.item(1).onDone(() -> isDaemon.complete(Thread.currentThread().isDaemon()))).sink(_ -> {}));
        var run = new CompletableFuture<RunningFlow>();
        Thread.startVirtualThread(() -> run.complete(runtime.start()));

        Assertions.assertFalse(isDaemon.get());
        run.get().interrupt();
        assertInterrupted(run.get());
    }

    private static void assertInterrupted(RunningFlow run)
    {
        Assertions.assertInstanceOf(InterruptedException.class, Assertions.assertThrows(RunException.class, run::output).getCause());
    }

    private static void sleepWhateverHappens(long millis)
    {
        try {
            Thread.sleep(millis);
        }
        catch (Exception _) {}
    }

    /**
     * A queue that always has something, and knows what was done.
     */
    private static class Queue implements Generator<Integer>, Endable, AutoCloseable
    {
        final AtomicInteger given = new AtomicInteger();
        final Set<Integer> done = ConcurrentHashMap.newKeySet();
        final AtomicInteger closings = new AtomicInteger();
        final AtomicInteger told = new AtomicInteger();
        private final long pause;

        Queue(long pause)
        {
            this.pause = pause;
        }

        @Override
        public void end()
        {
            this.told.incrementAndGet();
        }

        @Override
        public Next<Integer> next() throws Exception
        {
            if (this.told.get() > 0)
                return Next.stop();
            Thread.sleep(this.pause);
            int item = this.given.incrementAndGet();
            return Next.item(item).onDone(() -> this.done.add(item));
        }

        @Override
        public void close()
        {
            this.closings.incrementAndGet();
        }

        void await(int items) throws InterruptedException
        {
            while (this.given.get() < items)
                Thread.sleep(1);
        }

        void assertAllDone()
        {
            Assertions.assertEquals(IntStream.rangeClosed(1, this.given.get()).boxed().toList(), this.done.stream().sorted().toList());
            Assertions.assertEquals(1, this.closings.get());
        }
    }

    /**
     * Learns for as long as it isn't told to end, and gives what it has learnt by then.
     */
    private static class Trainer implements AutoCloseable, Endable
    {
        final AtomicInteger epochs = new AtomicInteger();
        final AtomicInteger told = new AtomicInteger();
        final AtomicInteger closings = new AtomicInteger();

        int train() throws InterruptedException
        {
            while (this.told.get() == 0)
            {
                Thread.sleep(1);
                this.epochs.incrementAndGet();
            }
            return this.epochs.get();
        }

        @Override
        public void end()
        {
            this.told.incrementAndGet();
        }

        @Override
        public void close()
        {
            this.closings.incrementAndGet();
        }

        void await(int epochs) throws InterruptedException
        {
            while (this.epochs.get() < epochs)
                Thread.sleep(1);
        }
    }
}
