# Runtime Management

Once a graph is ready, it can be compiled into a `FlowRuntime`, which accepts an `Input` and returns an `Output`.

## Running a Flow

`Flow` has a method for creating each type of runtime, they compile the graph and return something you can `run`:

```java
var flow = Flow.from(() -> 1).sink(System.out::println);

/* Runs nodes one after another, on the current thread */
Flow.createPipeline(flow).run();

/* Runs nodes in parallel, at most 4 at a time */
Flow.createParallel(Concurrency.of(4), flow).run();
```

More details on the parallel runtime can be found in [its own section](/doc/05-streams-parallelism.md#parallel-runtime).

Both methods also have a variant that takes options, `PipelineOptions` and `ParallelOptions`, which will come up in the sections that need them.

### Compiling Once, Running Many Times

If a flow has to run several times, you can hold on to the runtime:

```java
var name = Input.key(String.class);
var flow = Flow
    .from(name)
    .pipe(n -> "Hello " + n)
    .sink(System.out::println)
;

var runtime = Flow.createPipeline(flow);

runtime.run(Input.of(name, "Alice"));
runtime.run(Input.of(name, "Bob"));
```

Each run has its own state, so a runtime can be used by several threads at the same time.
Actors, on the other hand, are shared between runs: if you wrote a stateful actor, its state will carry over.

### Starting a Run (Experimental)

`run` only returns once the flow is over, which can take a while, or never happen if the flow reads from a queue.
`start` runs the flow in the background instead, and immediately returns a `RunningFlow`, which you can use for ending the run:

```java
var run = Flow.createParallel(Concurrency.of(8), orders).start();

/* When the process stops, we stop reading orders, and leave up to 20 seconds for processing the ones we already have */
Runtime.getRuntime().addShutdownHook(new Thread(() -> run.end(Duration.ofSeconds(20))));
```

`RunningFlow` has the following methods:

| Method | What it does | Outcome of the run |
|---|---|---|
| `end()` | asks the run to finish what it has started, and returns immediately | success |
| `end(Duration)` | does the same, then waits for the run to be over, and interrupts it if it takes longer than the given duration | success, or failure if it had to be interrupted |
| `interrupt()` | interrupts the nodes that are running, and returns immediately | failure, with a `RunException` |
| `output()` | waits for the run to be over, then returns its [`Output`](#output) or throws its `RunException` | not affected |

`end(Duration)` returns `true` if the run ended by itself, and `false` if it had to be interrupted.

Once you have called `end`:
* generators that implement `Endable` [stop providing items](/doc/05-streams-parallelism.md#ending-early-experimental)
* other generators keep going until their last item: a file is read entirely, as reading half of it would produce a total that looks right, but isn't
* items that were already read go through all of their remaining steps, and accumulators run as usual
* a step that takes a long time can [return a partial result](/doc/02-dag-building.md#ending-a-long-step-experimental), provided that it uses an opened resource that implements `Endable`
* if the flow has several parts that aren't connected to each other, e.g. two unrelated imports, those that haven't started yet are skipped: `output.has(…)` returns `false` for the values they would have collected

There are a few things to keep in mind:
* the run can't end while a generator is waiting for its next item, so `next` should use a short timeout
* `end(Duration)` can take longer than the duration you provide, as nodes still have to return once they are interrupted, and open resources have to be closed
* a node can call `end()` on its own run, but `end(Duration)` and `output()` throw an `IllegalStateException`, since the node would be waiting for itself
* the JVM doesn't exit by itself until the run is over
* if the run fails and you never call `output()`, the message of the exception is logged, but its stack trace isn't
* the run has its own thread, so your actors can't access the `ThreadLocal` variables of the thread that called `start`, e.g. the MDC of your logger

## Input

The `Input` is a container for values that are only known when running the flow.

### By Key

The preferred way is to use a `Key`, which holds the type of the expected value:

```java
var path = Input.key(Path.class);

var flow = Flow
    .from(path)
    .open(Files::newInputStream)
    .sink(stream -> stream.transferTo(System.out))
;

Flow.createPipeline(flow).run(Input.of(path, Path.of("data/my.csv")));
```

A key is identified by its instance, so the one used in `from` has to be the one used in the `Input`.
As a result, a class exposing a flow will typically expose its keys as well.

A key is typed by a class, so a generic type requires a cast:

```java
@SuppressWarnings("unchecked")
Key<List<String>> names = (Key<List<String>>) (Key<?>) Input.key(List.class);
```

### By Identifier

You can also use a `String` as identifier, in which case you have to provide the type yourself:

```java
var flow = Flow
    .<String>from("my_input")
    .pipe(String::toUpperCase)
    .sink(System.out::println)
;

Flow.createPipeline(flow).run(Input.of("my_input", "hello"));
```

Nothing checks that the value has the right type here, so a mismatch will only surface as a failed run, caused by a `ClassCastException`.

### Multiple Values

Values can be chained with the `and` method, and both flavours can be mixed:

```java
var count = Input.key(Integer.class);

var input = Input.of(count, 42)
    .and("some_id", "some value")
    .and("other_id", 12.3)
;
```

An `Input` is immutable: `and` returns a new one, and leaves the one it is called on as it is.

If a flow requires an input that wasn't provided, the run fails with a `RunException`.
Note that a `null` value is refused when building the `Input`, an `Optional` is a possible alternative if a value can be missing.

## Output

The `Output` is what you get from a run, it aggregates:
* all values collected via `collect` and `sample`
* the start and end time of the run

### `collect`

The `collect` method returns a `Recipient`, which can then be used for recovering the value from the `Output`:

```java
var recipient = Flow
    .from(() -> 42)
    .collect()
;

var output = Flow.createPipeline(recipient).run();

Integer value = output.get(recipient); // the type is inferred from the recipient
```

You can also provide a name, and use it for retrieving the value:

```java
var flow = Flow
    .from(() -> 42)
    .collect("my_result")
;

var output = Flow.createPipeline(flow).run();

Integer value = output.get("my_result", Integer.class);
Object untyped = output.get("my_result");
```

Names have to be unique within a graph, if two nodes are collected under the same name one of them will overwrite the other.

If nothing was collected for a given recipient or name (e.g. because of [an interruption](/doc/03-control-flow-interruption.md#interruption)), `get` returns `null`.
You can use `has` to distinguish between a missing value and a value that is actually `null`.

### `sample`

`sample` collects the output of a node under a given name, but returns the node itself.
It is mostly useful for peeking at intermediate values, for debugging or testing purposes:

```java
var flow = Flow
    .from(() -> 1)
    .sample("raw")
    .pipe(i -> i * 10)
    .collect("result")
;

var output = Flow.createPipeline(flow).run();

output.get("raw");    // 1
output.get("result"); // 10
```

Like `collect`, it only works on standard flows.

### Execution Time

The `Output` keeps track of when the run started and ended:

```java
var output = Flow.createPipeline(Flow.from(() -> 42)).run();

Instant start = output.startTime();
Instant end = output.endTime();
Duration elapsed = output.elapsedTime();

System.out.println("Ran in " + output.elapsedTimeString()); // e.g. "Ran in 1min, 12s, 345ms"
```

## Listening to a Run (Experimental)

Both `PipelineOptions` and `ParallelOptions` accept a `FlowListener`, which is told what each run does, as it does it.
This is what you need for feeding metrics, logs or traces, without touching the flow:

```java
FlowListener listener = event -> {
    switch (event) {
        case FlowEvent.StepRan(_, var step, _, var took, _, var error) when error.isPresent() ->
            logger.warn("{} failed after {} ms", step.label(), took.toMillis(), error.get());
        case FlowEvent.RunEnded(_, var took, _) -> logger.info("Done in {} ms", took.toMillis());
        default -> {}
    }
};

Flow.createPipeline(new PipelineOptions().withListener(listener), flow).run();
Flow.createParallel(ParallelOptions.of(Concurrency.of(4)).withListener(listener), flow).run();
```

There are four events:

| Event | When | What it tells |
|---|---|---|
| `RunStarted` | before anything else | the run |
| `StepRan` | each time an actor ran, so once per item in a stream | how long it took, how long it waited for a place or a thread, how it ended, and its error if there was one |
| `ItemMissed` | an item of a [stream with a time](/doc/09-time-and-windows.md) isn't in a result it could have been in | whether it was late, unmatched, or dropped because a stream stopped before |
| `RunEnded` | after everything else, even if the run failed | how long the run took, and its error if there was one |

There are a few things to know about `StepRan`:
* nodes that don't run an actor aren't told, e.g. `waitFor`, `or`, `collect`, or an `orElse` that had its value
* a failure that was handled by [`nonFatal`](/doc/03-control-flow-interruption.md#nonfatal) or [`onError`](/doc/03-control-flow-interruption.md#onerror-experimental) has the `INTERRUPTED` ending, along with its error, whereas an `interruptIf` has no error
* for a generator, it is one call to `next()`: a long one usually means that the source had nothing to give
* `waited` is empty for a pipeline, where nothing waits

Runs of the same runtime share its listener, and `event.run().uid()` tells them apart: each call to `run` has its own `UUID`, which every event of that run gives.

> 💡 Always have a `default` in the `switch`, as other events may be added later.

> 🚨 A listener is called on the thread that ran the step, and shared by concurrent runs: it must be thread-safe, and it should be quick, as the step's place is held in the meantime.
> A listener that throws doesn't fail the run, this is logged once per run.

### Naming Steps

A listener typically needs a name that remains the same from one version to the next, for a dashboard or an alert.
`FlowStep.name()` is:
* the one given with `name("price")`, if any
* otherwise the type of the actor, e.g. `PriceTransformer`, if it is a class or a record of its own
* otherwise empty, for a lambda, a method reference or an anonymous class

A node created by a [slice](/doc/06-flow-slices.md) has the path of the slice before its name, e.g. `quote#2/price`.
The two sides of a join with a window have a step each, which tells their key, e.g. `paid/key` and `paid/other key`.

A generator is created by a function, usually a lambda, so a stream has no name unless you give it one:

```java
var orders = Flow
    .stream(() -> new Orders(file)).name("orders")
    .pipe(new PriceTransformer())                   // "PriceTransformer"
    .pipe(order -> order.withTax(0.2)).name("tax")  // "tax", it would have no name otherwise
;
```

`FlowStep.label()` is always there: it is what logs and errors call the step, e.g. `Pipe(Orders.java:42)`.
It changes with the file, so it is best kept for humans.

> 💡 Name what you alert on.

### Looking at a Run

Each event has its `FlowRun`, which tells where each step is at any time, from any thread:

```java
FlowRun run = event.run();

for (FlowStep step : run.steps())
{
    StepState state = run.state(step);

    state.values();       // how many of its values are held in memory, for another node
    state.runningItems(); // for a stream, how many items are being processed
    state.waitingItems(); // for a stream, how many items wait for another stream, or for one with the same key
    state.watermark();    // for a stream that goes through a window, how far it is, until it's over
}
```

The run doesn't wait for whoever asks, so each number is a recent one, on its own.

## Storing Values Outside of Memory (Experimental)

A run holds each value in memory until the last node that reads it has run.
When some values are too large or too many for that, e.g. documents that wait for a slow service, a run can keep them in a `StateStore` instead, in an encoded form.
The flow doesn't change, only the runtime's options do:

```java
record Document(String text) {}

var lengths = Flow
    .stream(() -> new Documents())
    .pipe(Document::new)
    .pipe(document -> document.text().length())
    .accumulate()
    .collect()
;

var codecs = Codecs.of(Document.class, Codec.of(
    document -> document.text().getBytes(StandardCharsets.UTF_8),
    bytes -> new Document(new String(bytes, StandardCharsets.UTF_8))
));

var pipeline = Flow.createPipeline(new PipelineOptions().withStore(codecs), lengths);
var parallel = Flow.createParallel(ParallelOptions.of(Concurrency.of(4)).withStore(codecs), lengths);
```

> 🚨 After an `OutOfMemoryError`, the threads of the JVM itself may have died, in which case a parallel run may never return.
> With `-XX:+ExitOnOutOfMemoryError`, the process ends instead, and can be started again.

### Codecs

`Codecs` say which values leave memory, and how each one turns into bytes and back.
A value without a codec stays in memory.

`Codecs.of(type, codec)` covers a type and its subtypes, and `and(type, codec)` adds another one ; when several of them cover a value, the first one given wins.
A type is a class, which can't tell a `List<A>` from a `List<B>`: give such a value a record of its own.

`Codecs` is also an interface with a single method, for any other rule.
This is typically how you would use a serializer that handles many types, such as Kryo:

```java
Codecs codecs = value -> value instanceof Document || value instanceof Invoice
    ? Optional.of(serializer)   // a Codec<Object>
    : Optional.empty();
```

There are a few things to keep in mind:
* every value that has a codec goes to the store, whichever node returned it, even if the next node reads it at once ; two nodes that return the same document store it twice, so it is best to have a type for the values that wait
* a codec never receives `null`
* codecs are shared by concurrent runs, so they must be thread-safe, which many serializers aren't by themselves
* what a node [opens](/doc/02-dag-building.md#open) never goes to the store

### Stores

With codecs alone, `withStore(codecs)` keeps values off-heap, apart from those of 256 bytes or less once encoded, which stay on the heap: they are faster to reach there, and take about as much room as what it takes to keep track of an off-heap one.

You can choose the store by providing a function, which is called once per run:

```java
new PipelineOptions().withStore(_ -> new OffHeapStore(512_000_000), codecs);
```

| Store | Where values are | When to use it |
|---|---|---|
| `OffHeapStore` | native memory | large values, without the garbage collector's cost |
| `OnHeapStore` | the heap, as bytes | small values, or values that are much smaller once encoded |
| `SplitStore(cutoff, small, large)` | values above `cutoff` bytes in one store, the others in another | values of mixed sizes ; the default is `new SplitStore(256, new OnHeapStore(), new OffHeapStore())` |

Each value in an `OffHeapStore` still takes about 320 bytes of heap to keep track of, so a value under 200 bytes or so takes less heap in an `OnHeapStore`.

> 🚨 The JVM's settings don't bound an `OffHeapStore`, `-Xmx` included, and neither does the default.
> Give it a limit in bytes if the process has one, e.g. in a container: a value that goes over it fails the run, where the system would kill the process.

Each node that reads a stored value gets a copy of its own, so a value read by every item of a stream is decoded for each of them.

### Writing a Store

A store puts, reads and removes bytes, and nothing else.
The runtime decides when to do so: it calls the store and the codecs from a single thread, the one that called `run`, and closes the store when the run ends, even when it fails.

Each value is identified by a `StateKey`, which only holds numbers: the node's position in the compiled flow, and the item's position in each stream around it.
The `FlowFingerprint` identifies the shape of the flow, so that a store can tell which flow its keys belong to.

The store below writes a file per value, it can be used with `withStore(FileStore::new, codecs)`:

```java
final class FileStore implements StateStore
{
    private final Path directory;

    FileStore(FlowFingerprint flow)
    {
        try {
            this.directory = Files.createTempDirectory("flow-" + flow.hash() + "-");
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void put(StateKey key, byte[] value) throws IOException
    {
        Files.write(this.file(key), value);
    }

    @Override
    public byte[] get(StateKey key) throws IOException
    {
        return Files.readAllBytes(this.file(key));
    }

    @Override
    public void remove(StateKey key) throws IOException
    {
        Files.delete(this.file(key));
    }

    /* Some values may still be there when the run ends */
    @Override
    public void close() throws IOException
    {
        try (var files = Files.list(this.directory)) {
            for (Path file : files.toList())
                Files.delete(file);
        }
        Files.delete(this.directory);
    }

    private Path file(StateKey key)
    {
        return this.directory.resolve(key.step().rank() + "-" + key.item());
    }
}
```
