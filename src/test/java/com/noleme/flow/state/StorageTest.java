package com.noleme.flow.state;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.PipelineOptions;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.node.Node;
import com.noleme.flow.state.store.MapStore;
import com.noleme.flow.state.store.StateStore;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * What a run asks of its store and its codecs, on each runtime.
 */
class StorageTest
{
    private static final Codec<String> TEXT = Codec.of(s -> s.getBytes(StandardCharsets.UTF_8), b -> new String(b, StandardCharsets.UTF_8));
    private static final Codecs TEXTS = Codecs.of(String.class, TEXT);

    @ParameterizedTest
    @EnumSource
    void testOnlyValuesThatACodecCoversAreStored(Runtime runtime) throws Exception
    {
        var stores = new Stores();
        var plain = new Object();
        var read = Flow.from(() -> "a").collect();
        var live = Flow.from(() -> plain).pipe(o -> o).collect();

        var output = runtime.create(stores, TEXTS, read, live).run();

        Assertions.assertEquals("a", output.get(read));
        Assertions.assertNotSame("a", output.get(read), "the value was decoded from the store");
        Assertions.assertSame(plain, output.get(live));
        Assertions.assertEquals(List.of("put [] a", "get []", "remove []", "close"), stores.only().log);
    }

    /* A nested item's key is its position in each stream, and an item's values go away with it */
    @ParameterizedTest
    @EnumSource
    void testKeysAreItemPaths(Runtime runtime) throws Exception
    {
        var stores = new Stores();
        var codecs = Codecs.of(Letter.class, Codec.of(letter -> TEXT.encode(letter.text()), bytes -> new Letter(TEXT.decode(bytes))));
        var letters = Flow.from(() -> "ab")
            .stream(word -> generate(List.of(word.split(""))))
            .stream(letter -> generate(List.of(letter + 0, letter + 1)))
            .pipe(Letter::new)
            .accumulate(items -> String.join(" ", items.stream().map(Letter::text).toList()))
            .accumulate(items -> String.join(" ", items))
            .collect()
        ;

        var output = runtime.create(stores, codecs, letters).run();

        Assertions.assertEquals("a0 a1 b0 b1", output.get(letters));
        Assertions.assertEquals(
            List.of("put [0, 0] a0", "put [0, 1] a1", "put [1, 0] b0", "put [1, 1] b1"),
            stores.only().log.stream().filter(line -> line.startsWith("put")).toList()
        );
        Assertions.assertEquals(List.of(), stores.only().values.keys());
    }

    /* A rule of its own, here by content */
    @ParameterizedTest
    @EnumSource
    void testCodecsCanFollowAnyRule(Runtime runtime) throws Exception
    {
        var stores = new Stores();
        Codecs longTexts = value -> value instanceof String s && s.length() > 3 ? TEXTS.find(value) : Optional.empty();
        var texts = List.of(Flow.from(() -> "abc").collect(), Flow.from(() -> "abcd").collect());

        var output = runtime.create(stores, longTexts, texts.toArray(Node[]::new)).run();

        Assertions.assertEquals(List.of("abc", "abcd"), texts.stream().map(output::get).toList());
        Assertions.assertEquals(List.of("put [] abcd", "get []", "remove []", "close"), stores.only().log);
    }

    /* A codec given for an interface covers the records that implement it, and the first one that fits wins */
    @ParameterizedTest
    @EnumSource
    void testACodecCoversSubtypes(Runtime runtime) throws Exception
    {
        var stores = new Stores();
        var codecs = Codecs
            .of(Shape.class, Codec.of(shape -> TEXT.encode(((Square) shape).side() + ""), bytes -> new Square(Integer.parseInt(TEXT.decode(bytes)))))
            .and(Object.class, Codec.of(_ -> { throw new AssertionError("the first codec covers the value"); }, _ -> ""))
        ;
        var square = Flow.from(() -> new Square(3)).collect();

        Assertions.assertEquals(new Square(3), runtime.create(stores, codecs, square).run().get(square));
        Assertions.assertEquals("put [] 3", stores.only().log.getFirst());
    }

    @ParameterizedTest
    @EnumSource
    void testNullReachesNeitherTheCodecNorTheStore(Runtime runtime) throws Exception
    {
        var stores = new Stores();
        var isNull = Flow.<String>from(() -> null).pipe(s -> s == null).collect();

        Assertions.assertTrue(runtime.create(stores, TEXTS, isNull).run().get(isNull));
        Assertions.assertEquals(List.of("close"), stores.only().log);
    }

    @ParameterizedTest
    @EnumSource
    void testEachRunHasItsOwnStoreForTheSameFlow(Runtime runtime) throws Exception
    {
        var stores = new Stores();
        var flow = runtime.create(stores, TEXTS, Flow.from(() -> "a").pipe(s -> s));

        flow.run();
        flow.run();

        Assertions.assertEquals(2, stores.created.size());
        Assertions.assertEquals(stores.fingerprints.getFirst(), stores.fingerprints.getLast());
        Assertions.assertTrue(stores.created.stream().allMatch(store -> store.values.isClosed()));
    }

    @ParameterizedTest
    @EnumSource
    void testCodecFailureFailsTheRunAndNamesTheNode(Runtime runtime)
    {
        var error = new IllegalStateException("no such format");
        Codec<String> encodes = Codec.of(_ -> { throw error; }, _ -> "");
        Codec<String> decodes = Codec.of(_ -> new byte[0], _ -> { throw error; });

        List<Codecs> failures = List.of(Codecs.of(String.class, encodes), Codecs.of(String.class, decodes), _ -> { throw error; });
        for (Codecs failing : failures)
        {
            var stores = new Stores();
            var flow = runtime.create(stores, failing, Flow.from(() -> "a").name("letters").pipe(s -> s));

            var thrown = Assertions.assertThrows(RunException.class, flow::run);

            Assertions.assertSame(error, thrown.getCause());
            Assertions.assertTrue(thrown.getMessage().contains("letters"), thrown.getMessage());
            Assertions.assertTrue(stores.only().values.isClosed());
        }
    }

    @ParameterizedTest
    @EnumSource
    void testStoreFailureFailsTheRun(Runtime runtime)
    {
        for (String call : List.of("put", "get", "remove", "close"))
        {
            var stores = new Stores();
            stores.failing = call;
            var flow = runtime.create(stores, TEXTS, Flow.from(() -> "a").pipe(s -> s));

            var thrown = Assertions.assertThrows(RunException.class, flow::run, call);

            Assertions.assertSame(stores.error, thrown.getCause(), call);
            Assertions.assertEquals("close", stores.only().log.getLast(), call);
        }
    }

    @ParameterizedTest
    @EnumSource
    void testStoreCreationFailureFailsTheRunBeforeItStarts(Runtime runtime)
    {
        var error = new IllegalStateException("the disk is full");
        var extracted = new AtomicInteger();
        var flow = runtime.create(_ -> { throw error; }, TEXTS, Flow.from(extracted::incrementAndGet));

        var thrown = Assertions.assertThrows(RunException.class, flow::run);

        Assertions.assertSame(error, thrown.getCause());
        Assertions.assertEquals(0, extracted.get());
    }

    @ParameterizedTest
    @EnumSource
    void testAnActorsFailureWinsOverTheStoresClosing(Runtime runtime)
    {
        var stores = new Stores();
        stores.failing = "close";
        var error = new Exception("the actor failed");
        var flow = runtime.create(stores, TEXTS, Flow.from(() -> "a").pipe(_ -> { throw error; }));

        var thrown = Assertions.assertThrows(RunException.class, flow::run);

        Assertions.assertSame(error, thrown.getCause());
        Assertions.assertSame(stores.error, thrown.getSuppressed()[0].getCause());
    }

    /* A store may write as it closes, which an interrupted thread can't do through a channel */
    @ParameterizedTest
    @EnumSource
    void testAnInterruptIsSetAsideWhileTheStoreCloses(Runtime runtime)
    {
        var stores = new Stores();
        var flow = runtime.create(stores, TEXTS, Flow.from(() -> "a").pipe(s -> s));

        Thread.currentThread().interrupt();
        try {
            flow.run();
        }
        /* The parallel runtime gives up when its caller is interrupted, and the pipeline goes on */
        catch (RunException e) {
            Assertions.assertInstanceOf(InterruptedException.class, e.getCause());
        }

        Assertions.assertTrue(Thread.interrupted(), "the caller's interrupt is still set");
        Assertions.assertFalse(stores.only().interruptedAtClose);
        Assertions.assertTrue(stores.only().values.isClosed());
    }

    private static <T> Generator<T> generate(Collection<T> items)
    {
        Iterator<T> iterator = items.iterator();
        return () -> iterator.hasNext() ? Next.item(iterator.next()) : Next.end();
    }

    private record Letter(String text) {}

    private sealed interface Shape {}

    private record Square(int side) implements Shape {}

    enum Runtime
    {
        PIPELINE,
        PARALLEL,
        ;

        FlowRuntime create(Function<FlowFingerprint, StateStore> store, Codecs codecs, Node... nodes)
        {
            return switch (this) {
                case PIPELINE -> Flow.createPipeline(new PipelineOptions().withStore(store, codecs), nodes);
                case PARALLEL -> Flow.createParallel(ParallelOptions.of(Concurrency.Strategy.UNBOUNDED).withStore(store, codecs), nodes);
            };
        }
    }

    /**
     * Creates the runs' stores, and keeps them for the test to read.
     */
    private static final class Stores implements Function<FlowFingerprint, StateStore>
    {
        final List<LoggedStore> created = new ArrayList<>();
        final List<FlowFingerprint> fingerprints = new ArrayList<>();
        final Exception error = new Exception("the store failed");
        /* The store's method that throws, if any */
        String failing = "";

        @Override
        public StateStore apply(FlowFingerprint fingerprint)
        {
            this.fingerprints.add(fingerprint);
            this.created.add(new LoggedStore(this));
            return this.created.getLast();
        }

        LoggedStore only()
        {
            Assertions.assertEquals(1, this.created.size());
            return this.created.getFirst();
        }
    }

    private static final class LoggedStore implements StateStore
    {
        final MapStore values = new MapStore();
        final List<String> log = new ArrayList<>();
        private final Stores stores;
        boolean interruptedAtClose;

        LoggedStore(Stores stores)
        {
            this.stores = stores;
        }

        @Override
        public void put(StateKey key, byte[] value) throws Exception
        {
            this.call("put", " " + key.item() + " " + new String(value, StandardCharsets.UTF_8));
            this.values.put(key, value);
        }

        @Override
        public byte[] get(StateKey key) throws Exception
        {
            this.call("get", " " + key.item());
            return this.values.get(key);
        }

        @Override
        public void remove(StateKey key) throws Exception
        {
            this.call("remove", " " + key.item());
            this.values.remove(key);
        }

        @Override
        public void close() throws Exception
        {
            this.interruptedAtClose = Thread.currentThread().isInterrupted();
            this.call("close", "");
            this.values.close();
        }

        private void call(String method, String details) throws Exception
        {
            this.log.add(method + details);
            if (this.stores.failing.equals(method))
                throw this.stores.error;
        }
    }
}
