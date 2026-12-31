package com.noleme.flow.contract;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Endable;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.PipelineOptions;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.interruption.InterruptionException;
import com.noleme.flow.node.Node;
import com.noleme.flow.state.Codec;
import com.noleme.flow.state.Codecs;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * What nodes open, and when the runtime closes it.
 */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class OpenContractTest
{
    private final Desk desk = new Desk();

    /* A resource read through another: the one that reads closes first */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheLastOpenedClosesFirst(Runtimes runtime) throws Exception
    {
        var result = Flow.open(() -> this.desk.open("file"))
            .open(file -> this.desk.open("unzipped " + file.name))
            .pipe(File::read)
            .pipe(text -> text + ", " + this.desk.left() + " open")
            .collect()
        ;

        Assertions.assertEquals("content of unzipped file, 2 open", runtime.run(result).get(result));
        Assertions.assertEquals(List.of("open file", "open unzipped file", "read unzipped file", "close unzipped file", "close file"), this.desk.log());
    }

    /* An item closes its own once its steps are over, and before anything goes on from the accumulation */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnItemClosesWhatItOpened(Runtimes runtime) throws Exception
    {
        var items = IntStream.range(0, 200).boxed().toList();
        var result = Flow.stream(() -> new IterableGenerator<>(items)).setMaxParallelism(4)
            .open(item -> this.desk.open("file " + item))
            .open(file -> this.desk.open("unzipped " + file.name))
            .pipe(File::read)
            .accumulate(texts -> texts.size() + " read, " + this.desk.left() + " open")
            .collect()
        ;

        Assertions.assertEquals("200 read, 0 open", runtime.run(result).get(result));
        Assertions.assertTrue(this.desk.most() <= 8, this.desk.most() + " open at once");
        for (int item : items)
            Assertions.assertTrue(this.desk.log().indexOf("close unzipped file " + item) < this.desk.log().indexOf("close file " + item), "file " + item);
    }

    /* An item is acknowledged once what it wrote is safe */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnItemsCallbackComesAfterTheClosing(Runtimes runtime) throws Exception
    {
        runtime.run(Flow.stream(() -> new Counting(List.of(1), item -> this.desk.log("done " + item)))
            .open(item -> this.desk.open("file " + item))
            .sink(file -> file.write("a"))
        );

        Assertions.assertEquals(List.of("open file 1", "write a", "close file 1", "done 1"), this.desk.log());
    }

    /* One file for a whole stream, which each item writes to */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheItemsOfAStreamShareAResourceOfTheRun(Runtimes runtime) throws Exception
    {
        var file = Flow.open(() -> this.desk.open("file"));
        var written = Flow.stream(() -> new IterableGenerator<>(List.of("a", "b"))).setMaxParallelism(1)
            .join(file, (line, out) -> out.write(line))
            .accumulate()
            .pipe(lines -> this.desk.left())
            .collect()
        ;

        Assertions.assertEquals(1, runtime.run(written).get(written));
        Assertions.assertEquals(List.of("open file", "write a", "write b", "close file"), this.desk.log());
    }

    /* A stream started from what an item opened, and one opened by an item of that stream: the inner ones close first */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testStreamsWithinStreams(Runtimes runtime) throws Exception
    {
        var result = Flow.stream(() -> new IterableGenerator<>(List.of("a", "b"))).setMaxParallelism(2)
            .open(name -> this.desk.open(name))
            .stream(file -> new Counting(List.of(1, 2), Optional.empty(), this.desk.open("lines of " + file.name))).setMaxParallelism(2)
            .open(line -> this.desk.open("part " + line))
            .pipe(File::read)
            .accumulate(Collection::size)
            .accumulate(sizes -> sizes + ", " + this.desk.left() + " open")
            .collect()
        ;

        Assertions.assertEquals("[2, 2], 0 open", runtime.run(result).get(result));
        for (String name : List.of("a", "b"))
            Assertions.assertTrue(this.desk.log().indexOf("close lines of " + name) < this.desk.log().indexOf("close " + name), this.desk.log()::toString);
    }

    /* An item made from those of two streams, and one that gives up as it reads what it opened */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testItemsOfRelatedStreams(Runtimes runtime) throws Exception
    {
        var prices = this.timed(1, 2, 3);
        var result = this.timed(1, 2, 3)
            .join(Window.within(Duration.ZERO, prices).on(i -> i, i -> i), Integer::sum)
            .open(sum -> this.desk.open("file " + sum))
            .pipe(file -> {
                if (file.name.equals("file 4"))
                    throw InterruptionException.interrupt();
                return file.read();
            })
            .accumulate(texts -> Set.copyOf(texts) + ", " + this.desk.left() + " open")
            .collect()
        ;

        var output = runtime.run(result).get(result);

        Assertions.assertTrue(output.endsWith(", 0 open") && output.contains("file 2") && output.contains("file 6") && !output.contains("file 4"), output);
        Assertions.assertEquals(0, this.desk.left());
    }

    /* The other branch fails before anything had a chance to read the file */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAFailureClosesWhatIsOpen(Runtimes runtime)
    {
        var opened = new CountDownLatch(1);
        var file = Flow.open(() -> {
            var open = this.desk.open("file");
            opened.countDown();
            return open;
        });
        var failing = Flow.from(() -> "").waitFor(file).pipe(_ -> {
            opened.await();
            throw new IOException("elsewhere");
        });

        var thrown = Assertions.assertThrows(RunException.class, () -> runtime.run(file.waitFor(failing).pipe(File::read)));

        Assertions.assertEquals("elsewhere", thrown.getCause().getMessage());
        Assertions.assertEquals(List.of("open file", "close file"), this.desk.log());
    }

    /* The run is over by the time the file is open, as its opening can't be interrupted */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testWhatOpensAsTheRunStopsIsClosed(Runtimes runtime)
    {
        var opening = new CountDownLatch(1);
        var file = Flow.open(() -> {
            opening.countDown();
            try {
                Thread.sleep(20);
            }
            catch (InterruptedException _) {}
            return this.desk.open("file");
        });
        var failing = Flow.from(() -> {
            opening.await(1, TimeUnit.SECONDS);
            throw new IOException("elsewhere");
        });

        var thrown = Assertions.assertThrows(RunException.class, () -> runtime.run(file.join(failing, (_, _) -> "")));

        Assertions.assertEquals("elsewhere", thrown.getCause().getMessage());
        Assertions.assertEquals(0, this.desk.left());
    }

    /* Even with a codec for its type: what is open can't be copied */
    @Test
    void testWhatIsOpenedNeverGoesToAStore() throws Exception
    {
        Codec<File> refusing = Codec.of(file -> { throw new IOException("encoded " + file.name); }, _ -> null);
        var result = Flow.open(() -> this.desk.open("file")).pipe(File::read).collect();

        for (var runtime : List.of(
            Flow.createPipeline(new PipelineOptions().withStore(Codecs.of(File.class, refusing)), result),
            Flow.createParallel(ParallelOptions.of(Concurrency.of(2)).withStore(Codecs.of(File.class, refusing)), result)
        ))
            Assertions.assertEquals("content of file", runtime.run().get(result));
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnInterruptedRunClosesWhatIsOpen(Runtimes runtime) throws Exception
    {
        var reading = new CountDownLatch(1);
        var thrown = new AtomicReference<Exception>();
        var flow = runtime.compile(Flow.open(() -> this.desk.open("file")).pipe(file -> {
            reading.countDown();
            Thread.sleep(60_000);
            return file.read();
        }));
        var caller = Thread.ofPlatform().start(() -> {
            try {
                flow.run();
            }
            catch (Exception e) {
                thrown.set(e);
            }
        });

        reading.await();
        caller.interrupt();
        caller.join();

        Assertions.assertInstanceOf(RunException.class, thrown.get());
        Assertions.assertEquals(List.of("open file", "close file"), this.desk.log());
    }

    /* As a file whose last bytes don't fit on the disk: the item isn't acknowledged, and what comes after doesn't run */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAClosingThatFailsFailsTheRunBeforeWhatFollows(Runtimes runtime)
    {
        var flow = Flow.stream(() -> new Counting(List.of(1), item -> this.desk.log("done " + item)))
            .open(_ -> this.desk.open("report", new IOException("disk full"))).name("report")
            .pipe(File::read)
            .accumulate()
            .sink(_ -> this.desk.log("after"))
        ;

        var thrown = Assertions.assertThrows(RunException.class, () -> runtime.run(flow));

        Assertions.assertEquals("disk full", thrown.getCause().getMessage());
        Assertions.assertTrue(thrown.getMessage().contains("report(OpenContractTest.java:"), thrown.getMessage());
        Assertions.assertEquals(List.of("open report", "read report", "close report"), this.desk.log());
    }

    /* The same without an accumulation, which would hold the callback back until the run is done anyway */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnItemWhoseClosingFailsIsNotDone(Runtimes runtime)
    {
        var flow = Flow.stream(() -> new Counting(List.of(1), item -> this.desk.log("done " + item)))
            .open(_ -> this.desk.open("report", new IOException("disk full")))
            .sink(file -> file.write("a"))
        ;

        var thrown = Assertions.assertThrows(RunException.class, () -> runtime.run(flow));

        Assertions.assertEquals("disk full", thrown.getCause().getMessage());
        Assertions.assertEquals(List.of("open report", "write a", "close report"), this.desk.log());
    }

    /* Whatever closing one throws, the others are closed, and no failure is lost */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testEveryResourceClosesWhateverTheOthersThrow(Runtimes runtime)
    {
        var flow = Flow.open(() -> this.desk.open("a"))
            .open(_ -> this.desk.open("b", new IOException("b")))
            .open(_ -> this.desk.open("c", new IOException("c")))
            .pipe(_ -> {
                throw new IOException("reading");
            })
        ;

        var thrown = Assertions.assertThrows(RunException.class, () -> runtime.run(flow));

        Assertions.assertEquals("reading", thrown.getCause().getMessage());
        Assertions.assertEquals(List.of("c", "b"), List.of(thrown.getSuppressed()).stream().map(Throwable::getMessage).toList());
        Assertions.assertEquals(0, this.desk.left());
    }

    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testAnErrorWhileClosing(Runtimes runtime)
    {
        var flow = Flow.open(() -> this.desk.open("a")).open(_ -> this.desk.open("b", new StackOverflowError("b"))).pipe(File::read);

        Assertions.assertEquals("b", Assertions.assertThrows(StackOverflowError.class, () -> runtime.run(flow)).getMessage());
        Assertions.assertEquals(0, this.desk.left());
    }

    /* The JVM throws the same OutOfMemoryError again and again once memory ran out a few times, and an exception can't suppress itself */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testTheSameErrorAgainWhileClosing(Runtimes runtime)
    {
        var error = new StackOverflowError("again");
        Supplier<FlowOut<File>> files = () -> Flow.open(() -> this.desk.open("a", error)).open(_ -> this.desk.open("b", error));

        for (FlowOut<String> read : List.of(files.get().pipe(File::read), files.get().<String>pipe(_ -> { throw error; })))
        {
            Assertions.assertSame(error, Assertions.assertThrows(StackOverflowError.class, () -> runtime.run(read)));
            Assertions.assertEquals(0, this.desk.left());
        }
    }

    /* The node that opened nothing is the one at fault, rather than the one that would read it. What was open is closed */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testNothingOpened(Runtimes runtime)
    {
        var read = new AtomicInteger();
        var from = Flow.open(() -> (File) null).name("source");
        var through = Flow.open(() -> this.desk.open("a")).open(_ -> (File) null).name("entry");

        for (FlowOut<File> opening : List.of(from, through))
        {
            var error = Assertions.assertThrows(RunException.class, () -> runtime.run(opening.sink(_ -> read.incrementAndGet())));

            Assertions.assertTrue(error.getMessage().contains(opening.getName() + "("), error.getMessage());
            Assertions.assertEquals("what an open(…) returns cannot be null", error.getCause().getMessage());
        }
        Assertions.assertEquals(0, read.get());
        Assertions.assertEquals(0, this.desk.left());
    }

    /* It would be closed by the time it's read, wherever it went through before */
    @Test
    void testWhatIsOpenedCantOutliveItsScope()
    {
        var stream = Flow.stream(() -> new IterableGenerator<>(List.of(1)));
        /* One for each: a graph has all that its nodes are related to */
        Supplier<FlowOut<File>> opened = () -> this.timed(1).open(_ -> this.desk.open("file")).name("opened");

        for (Node keeping : List.of(
            Flow.open(() -> this.desk.open("file")).name("opened").collect(),
            Flow.open(() -> this.desk.open("file")).name("opened").waitFor(Flow.from(() -> 1)).interruptIf(_ -> false).collect(),
            opened.get().accumulate(),
            stream.open(_ -> this.desk.open("file")).name("opened").timed(_ -> Instant.EPOCH, Watermarks.bounded(Duration.ZERO)).accumulate(Window.tumbling(Duration.ofMinutes(1)), (_, files) -> files.size()),
            this.timed(1).join(Window.soFar(opened.get()), (_, file) -> file.isPresent()).sink(_ -> {}),
            this.timed(1).join(Window.within(Duration.ZERO, opened.get()).on(_ -> 0, _ -> 0), (_, file) -> file.name).sink(_ -> {}),
            this.timed(1).join(Window.within(Duration.ZERO, opened.get()).latest().on(_ -> 0, _ -> 0), (_, file) -> file.isPresent()).sink(_ -> {}),
            this.timed(1).join(Window.within(Duration.ZERO, opened.get()).all().on(_ -> 0, _ -> 0), (_, files) -> files.size()).sink(_ -> {}),
            this.timed(1).join(Window.within(Duration.ZERO, opened.get()).soFar().on(_ -> 0, _ -> 0), (_, file) -> file.isPresent()).sink(_ -> {}),
            this.timed(1).join(Window.latest(opened.get()), (_, file) -> file.isPresent()).sink(_ -> {})
        ))
        {
            var thrown = Assertions.assertThrows(CompilationException.class, () -> Flow.createPipeline(keeping));
            Assertions.assertTrue(thrown.getMessage().contains("keeps what opened(OpenContractTest.java:"), thrown.getMessage());
        }
    }

    /* Ending one run would also end the others */
    @Test
    void testWhatCanEndIsNeverSharedByRuns()
    {
        class Shared implements Extractor<Integer>, Transformer<Integer, Integer>, BiTransformer<Integer, Integer, Integer>, Loader<Integer>, Accumulator<Integer, Integer>, Endable
        {
            @Override
            public Integer extract()
            {
                return 1;
            }

            @Override
            public Integer transform(Integer input)
            {
                return input;
            }

            @Override
            public Integer transform(Integer left, Integer right)
            {
                return left;
            }

            @Override
            public void load(Integer input) {}

            @Override
            public Integer accumulate(Collection<Integer> items)
            {
                return items.size();
            }

            @Override
            public void end() {}
        }
        class Opener implements Extractor<File>, Endable
        {
            @Override
            public File extract()
            {
                return OpenContractTest.this.desk.open("file");
            }

            @Override
            public void end() {}
        }
        var shared = new Shared();

        for (Node sharing : List.of(
            Flow.from(shared).name("shared"),
            Flow.from(() -> 1).pipe(shared).name("shared"),
            Flow.from(() -> 1).pipe(shared).name("shared").with(Callable::call),
            Flow.from(() -> 1).join(Flow.from(() -> 2), shared).name("shared"),
            Flow.from(() -> 1).sink(shared).name("shared"),
            Flow.stream(() -> new IterableGenerator<>(List.of(1))).accumulate(shared).name("shared"),
            Flow.open(new Opener()).name("shared")
        ))
        {
            var thrown = Assertions.assertThrows(CompilationException.class, () -> Flow.createPipeline(sharing));
            Assertions.assertTrue(thrown.getMessage().startsWith("Node shared(OpenContractTest.java:") && thrown.getMessage().contains("is Endable"), thrown.getMessage());
        }
    }

    /* A stream whose items have their value as their time, in minutes */
    private FlowOut<Integer> timed(Integer... minutes)
    {
        return Flow.stream(() -> new IterableGenerator<>(List.of(minutes))).timed(minute -> Instant.EPOCH.plus(Duration.ofMinutes(minute)), Watermarks.bounded(Duration.ZERO));
    }

    /**
     * Opens files, and writes down what happens to them.
     */
    private static final class Desk
    {
        private final List<String> log = new ArrayList<>();
        private int left;
        private int most;

        File open(String name)
        {
            return this.open(name, null);
        }

        synchronized File open(String name, Throwable closingFailure)
        {
            this.log.add("open " + name);
            this.most = Math.max(this.most, ++this.left);
            return new File(this, name, closingFailure);
        }

        synchronized void log(String event)
        {
            this.log.add(event);
        }

        synchronized List<String> log()
        {
            return List.copyOf(this.log);
        }

        synchronized int left()
        {
            return this.left;
        }

        synchronized int most()
        {
            return this.most;
        }
    }

    /* Refuses to be used once closed, and to close twice */
    private static final class File implements AutoCloseable
    {
        private final Desk desk;
        private final String name;
        private final Throwable closingFailure;
        private volatile boolean closed;

        File(Desk desk, String name, Throwable closingFailure)
        {
            this.desk = desk;
            this.name = name;
            this.closingFailure = closingFailure;
        }

        String read()
        {
            return this.use("read " + this.name, "content of " + this.name);
        }

        String write(String line)
        {
            return this.use("write " + line, line);
        }

        private String use(String event, String result)
        {
            if (this.closed)
                throw new IllegalStateException(this.name + " is closed");
            this.desk.log(event);
            return result;
        }

        @Override
        public void close() throws Exception
        {
            if (this.closed)
                throw new IllegalStateException(this.name + " closes twice");
            this.closed = true;
            synchronized (this.desk) {
                this.desk.log("close " + this.name);
                this.desk.left--;
            }
            if (this.closingFailure instanceof Error error)
                throw error;
            if (this.closingFailure instanceof Exception exception)
                throw exception;
        }
    }

    /* Generates integers. A generator with callbacks only closes after them, which may be at the end of the run */
    private static final class Counting implements Generator<Integer>, AutoCloseable
    {
        private final List<Integer> items;
        private final Optional<IntConsumer> onDone;
        private final AutoCloseable file;
        private int next;

        Counting(List<Integer> items, IntConsumer onDone)
        {
            this(items, Optional.of(onDone), () -> {});
        }

        Counting(List<Integer> items, Optional<IntConsumer> onDone, AutoCloseable file)
        {
            this.items = items;
            this.onDone = onDone;
            this.file = file;
        }

        @Override
        public Next<Integer> next()
        {
            if (this.next == this.items.size())
                return Next.end();
            int item = this.items.get(this.next++);
            var next = Next.item(item);
            return this.onDone.isPresent() ? next.onDone(() -> this.onDone.get().accept(item)) : next;
        }

        @Override
        public void close() throws Exception
        {
            this.file.close();
        }
    }
}
