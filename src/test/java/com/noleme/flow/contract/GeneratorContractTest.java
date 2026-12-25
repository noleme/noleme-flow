package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * What a runtime owes a generator: the callback of each item once it's done, and its closing, however the run ends. Each
 * test keeps a log of what happened, and only relies on the order the contract gives.
 */
@Timeout(20)
class GeneratorContractTest
{
    /* An interrupted item is done too */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnItemIsDoneOnceItsStepsEnded(Runtimes runtime) throws Exception
    {
        var log = new Log();
        var sink = Flow.stream(() -> new Tracked("rows", log, 1, 2, 3)).setMaxParallelism(2)
            .interruptIf(i -> i == 2)
            .sink(i -> log.add("sink " + i))
        ;

        runtime.run(sink);
        log.assertOrder("sink 1", "done 1", "close rows");
        log.assertOrder("sink 3", "done 3", "close rows");
        log.assertOrder("done 2", "close rows");
        Assertions.assertEquals(6, log.entries.size(), log.toString());
    }

    /* What the accumulation leads to comes first; an interrupted item never went into it */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnAccumulatedItemIsDoneWithTheRun(Runtimes runtime) throws Exception
    {
        var log = new Log();
        var sink = Flow.stream(() -> new Tracked("rows", log, 1, 2, 3))
            .interruptIf(i -> i == 2)
            .accumulate(List::copyOf)
            .sink(all -> log.add("sink " + all))
        ;

        runtime.run(sink);
        log.assertOrder("done 2", "sink [1, 3]", "done 1", "close rows");
        log.assertOrder("sink [1, 3]", "done 3", "close rows");
        Assertions.assertEquals(5, log.entries.size(), log.toString());
    }

    /* Its generator is closed then too: the second outer item only comes once the first one's is */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testANestedItemIsDoneWithTheItemEnclosingIt(Runtimes runtime) throws Exception
    {
        var log = new Log();
        var sink = Flow.stream(() -> new Tracked("outer", log, 1, 2).waitingFor(2, "close inner 1"))
            .stream(i -> new Tracked("inner " + i, log, i * 10 + 1, i * 10 + 2))
            .accumulate(List::copyOf)
            .sink(all -> log.add("sink " + all))
        ;

        runtime.run(sink);
        log.assertOrder("sink [11, 12]", "done 11", "close inner 1", "sink [21, 22]", "done 21", "close inner 2");
        log.assertOrder("sink [11, 12]", "done 12", "close inner 1");
        log.assertOrder("sink [21, 22]", "done 22", "close inner 2");
        log.assertOrder("sink [11, 12]", "done 1", "done 2", "close outer");
        Assertions.assertEquals(11, log.entries.size(), log.toString());
    }

    /* Accumulated twice over, up to the root: nothing is done before the run is */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testANestedItemAccumulatedUpToTheRootIsDoneWithTheRun(Runtimes runtime) throws Exception
    {
        var log = new Log();
        var sink = Flow.stream(() -> new Tracked("outer", log, 1))
            .stream(i -> new Tracked("inner", log, 11))
            .accumulate(List::copyOf)
            .accumulate(List::copyOf)
            .sink(all -> log.add("sink " + all))
        ;

        runtime.run(sink);
        log.assertOrder("sink [[11]]", "done 11", "close inner");
        log.assertOrder("sink [[11]]", "done 1", "close outer");
        Assertions.assertEquals(5, log.entries.size(), log.toString());
    }

    /* The one held as the run ends is never done: the next run gets it again */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnItemHeldByLatestIsntDone(Runtimes runtime) throws Exception
    {
        var log = new Log();
        var status = Flow.stream(() -> new Tracked("status", log, 1, 2, 3).endless()).pipe(i -> {
            log.add("status " + i);
            return i;
        });
        var sink = Flow.stream(() -> new Tracked("rows", log, 10).waitingFor(10, "status 3"))
            .join(Window.soFar(status), (i, _) -> i)
            .sink(i -> log.add("sink " + i))
        ;

        runtime.run(sink);
        log.assertOrder("status 2", "done 1", "close status");
        log.assertOrder("status 3", "done 2", "close status");
        log.assertOrder("sink 10", "done 10", "close rows");
        Assertions.assertFalse(log.entries.contains("done 3"), log.toString());
        Assertions.assertEquals(9, log.entries.size(), log.toString());
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAStreamEndedByASignalClosesItsGenerator(Runtimes runtime) throws Exception
    {
        var log = new Log();
        var rows = Flow.stream(() -> new Tracked("rows", log, 1, 2).endless());
        var sink = rows.until(rows, i -> i == 2).sink(i -> log.add("sink " + i));

        runtime.run(sink);
        log.assertOrder("sink 1", "done 1", "close rows");
        log.assertOrder("sink 2", "done 2", "close rows");
        Assertions.assertEquals(5, log.entries.size(), log.toString());
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testEachRunClosesItsOwnGenerator(Runtimes runtime) throws Exception
    {
        var log = new Log();
        var flow = runtime.compile(Flow.stream(() -> new Tracked("rows", log)).accumulate(List::copyOf).collect());

        flow.run();
        flow.run();
        Assertions.assertEquals(List.of("close rows", "close rows"), log.entries);
    }

    /* What follows a stream may read what its generator wrote as it closed: it comes after, however long that takes */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAGeneratorClosesBeforeWhatFollowsItsStream(Runtimes runtime) throws Exception
    {
        var closed = new AtomicBoolean();
        class Slow implements Generator<Integer>, AutoCloseable
        {
            @Override
            public Next<Integer> next()
            {
                return Next.end();
            }

            @Override
            public void close() throws InterruptedException
            {
                Thread.sleep(20);
                closed.set(true);
            }
        }
        var result = Flow.stream(Slow::new).accumulate(_ -> closed.get()).collect();

        Assertions.assertTrue(runtime.run(result).get(result));
    }

    /* The item that fails isn't done, nor is the one that was to be accumulated */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAFailedRunClosesItsGenerators(Runtimes runtime)
    {
        var log = new Log();
        var boom = new IllegalStateException("boom");
        var rows = Flow.stream(() -> new Tracked("rows", log, 1, 2, 3)).pipe(i -> {
            if (i == 2)
                throw boom;
            return i;
        });

        var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(rows.accumulate(List::copyOf).collect()));
        Assertions.assertSame(boom, failure.getCause());
        Assertions.assertEquals(List.of("close rows"), log.entries);
    }

    /* Opening what a generator reads can fail: a supplier may throw a checked exception, as any actor */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testASupplierThatThrowsFailsTheRun(Runtimes runtime)
    {
        var missing = Path.of("missing-file");
        var alone = Flow.stream(() -> lines(missing)).accumulate();
        var bound = Flow.from(() -> missing).stream(GeneratorContractTest::lines).accumulate();

        for (var flow : List.of(alone, bound))
        {
            var thrown = Assertions.assertThrows(RunException.class, () -> runtime.run(flow));
            Assertions.assertInstanceOf(NoSuchFileException.class, thrown.getCause());
        }
    }

    /* Whether or not an earlier call told the runtime about the generator */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAGeneratorThatFailsIsClosed(Runtimes runtime)
    {
        for (List<Integer> before : List.of(List.<Integer>of(), List.of(1, 2)))
        {
            var log = new Log();
            var boom = new IOException("boom");
            var rows = Flow.stream(() -> new Tracked("rows", log, before.toArray(Integer[]::new)).failing(boom));

            var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(rows.accumulate(List::copyOf).collect()));
            Assertions.assertSame(boom, failure.getCause());
            Assertions.assertEquals(List.of("close rows"), log.entries);
        }
    }

    /* A reader that broke keeps on throwing what broke it */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAGeneratorThatFailsAgainAsItCloses(Runtimes runtime)
    {
        var broken = new IOException("connection lost");
        class Reader implements Generator<String>, AutoCloseable
        {
            @Override
            public Next<String> next() throws IOException
            {
                throw broken;
            }

            @Override
            public void close() throws IOException
            {
                throw broken;
            }
        }

        var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(Flow.stream(Reader::new).sink(_ -> {})));

        Assertions.assertSame(broken, failure.getCause());
    }

    /* Some clients refuse to close on an interrupted thread: the flag is set aside, then restored */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnInterruptedRunClosesItsGenerators(Runtimes runtime) throws Exception
    {
        var log = new Log();
        var running = new CountDownLatch(1);
        var sink = Flow.stream(() -> new Tracked("rows", log, 1)).sink(_ -> {
            running.countDown();
            try {
                new CountDownLatch(1).await();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            }
        });
        var thrown = new AtomicReference<Throwable>();
        var flag = new AtomicReference<Boolean>();
        var caller = Thread.ofPlatform().start(() -> {
            try {
                runtime.run(sink);
            }
            catch (Throwable e) {
                thrown.set(e);
            }
            flag.set(Thread.currentThread().isInterrupted());
        });

        running.await();
        caller.interrupt();
        caller.join();
        Assertions.assertInstanceOf(RunException.class, thrown.get());
        Assertions.assertInstanceOf(InterruptedException.class, thrown.get().getCause());
        Assertions.assertTrue(flag.get(), "the caller's interrupt flag was lost");
        Assertions.assertEquals(List.of("close rows"), log.entries);
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testACallbackThatFailsFailsTheRun(Runtimes runtime)
    {
        var log = new Log();
        var boom = new IllegalStateException("boom");

        for (Node node : List.of(
            Flow.stream(() -> new Tracked("rows", log, 1).whenDone(() -> { throw boom; })).sink(_ -> {}),
            Flow.stream(() -> new Tracked("rows", log, 1).whenDone(() -> { throw boom; })).accumulate(List::copyOf).collect()
        ))
        {
            log.entries.clear();
            var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(node));
            Assertions.assertSame(boom, failure.getCause());
            Assertions.assertEquals(List.of("close rows"), log.entries);
        }
    }

    /* Its last commit may be lost */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAClosingThatFailsFailsTheRun(Runtimes runtime)
    {
        var log = new Log();
        var boom = new IOException("boom");
        var sink = Flow.stream(() -> new Tracked("rows", log, 1).failingToClose(boom)).sink(_ -> {});

        var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(sink));
        Assertions.assertSame(boom, failure.getCause());
        Assertions.assertEquals(List.of("done 1", "close rows"), log.entries);
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAClosingThatFailsIsSuppressedByTheRunsFailure(Runtimes runtime)
    {
        var log = new Log();
        var boom = new IllegalStateException("boom");
        var closing = new IOException("closing");
        var sink = Flow.stream(() -> new Tracked("rows", log, 1).failingToClose(closing)).sink(_ -> { throw boom; });

        var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(sink));
        Assertions.assertSame(boom, failure.getCause());
        Assertions.assertEquals(List.of(closing), List.of(failure.getSuppressed()));
        Assertions.assertEquals(List.of("close rows"), log.entries);
    }

    private static Generator<String> lines(Path path) throws IOException
    {
        var lines = Files.readAllLines(path).iterator();
        return () -> lines.hasNext() ? Next.item(lines.next()) : Next.end();
    }

    /**
     * What happened, in order, from any thread.
     */
    private static final class Log
    {
        final List<String> entries = new CopyOnWriteArrayList<>();

        void add(String entry)
        {
            this.entries.add(entry);
        }

        /**
         * Checks that each of these happened exactly once, in this order.
         */
        void assertOrder(String... expected)
        {
            var wanted = List.of(expected);
            Assertions.assertEquals(wanted, this.entries.stream().filter(wanted::contains).toList(), this.toString());
        }

        @Override
        public String toString()
        {
            return this.entries.toString();
        }
    }

    /**
     * Generates some numbers, then logs when each is done and when it is closed itself.
     */
    private static final class Tracked implements Generator<Integer>, AutoCloseable
    {
        private final String name;
        private final Log log;
        private final Integer[] items;
        private int next;
        private Integer waiting;
        private String event;
        private boolean endless;
        private Exception failure;
        private Exception closingFailure;
        private Runnable whenDone;

        Tracked(String name, Log log, Integer... items)
        {
            this.name = name;
            this.log = log;
            this.items = items;
        }

        /* Skips until the event happened, rather than generate the item */
        Tracked waitingFor(Integer item, String event)
        {
            this.waiting = item;
            this.event = event;
            return this;
        }

        /* Skips forever after the last item */
        Tracked endless()
        {
            this.endless = true;
            return this;
        }

        Tracked failing(Exception failure)
        {
            this.failure = failure;
            return this;
        }

        Tracked failingToClose(Exception failure)
        {
            this.closingFailure = failure;
            return this;
        }

        Tracked whenDone(Runnable callback)
        {
            this.whenDone = callback;
            return this;
        }

        @Override
        public Next<Integer> next() throws Exception
        {
            if (this.next == this.items.length)
            {
                if (this.failure != null)
                    throw this.failure;
                return this.endless ? this.pause() : Next.end();
            }

            Integer item = this.items[this.next];
            if (item.equals(this.waiting) && !this.log.entries.contains(this.event))
                return this.pause();
            this.next++;
            return Next.item(item).onDone(this.whenDone != null ? this.whenDone : () -> this.log.add("done " + item));
        }

        private Next<Integer> pause() throws InterruptedException
        {
            Thread.sleep(1);
            return Next.skip();
        }

        @Override
        public void close() throws Exception
        {
            this.log.add("close " + this.name + (Thread.currentThread().isInterrupted() ? ", interrupted" : ""));
            if (this.closingFailure != null)
                throw this.closingFailure;
        }
    }
}
