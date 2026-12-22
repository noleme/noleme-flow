# Runtime Management

Once a graph is ready, it can be compiled into a `FlowRuntime`, which accepts an `Input` and returns an `Output`.

## Running a Flow

The simplest way to run a flow is to use one of the `Flow.runAs` methods, they compile the graph and run it immediately:

```java
var flow = Flow.from(() -> 1).sink(System.out::println);

/* Runs nodes one after another, on the current thread */
Flow.runAsPipeline(flow);

/* Runs nodes in parallel, with one thread per available processor */
Flow.runAsParallel(flow);

/* Runs nodes in parallel, with a pool of 4 threads */
Flow.runAsParallel(4, flow);
```

More details on the parallel runtime can be found in [its own section](/doc/05-streams-parallelism.md#parallel-runtime).

### Compiling Once, Running Many Times

If a flow has to run several times, you can use the compiler directly and hold on to the resulting runtime:

```java
var name = Input.key(String.class);
var flow = Flow
    .from(name)
    .pipe(n -> "Hello " + n)
    .sink(System.out::println)
;

var runtime = new PipelineCompiler().compile(flow);

runtime.run(Input.of(name, "Alice"));
runtime.run(Input.of(name, "Bob"));
```

Each run has its own state, but actors are shared between runs: if you wrote a stateful actor, its state will carry over.

## Input

The `Input` is a container for values that are only known when running the flow.

### By Key

The preferred way is to use a `Key`, which holds the type of the expected value:

```java
var path = Input.key(String.class);

var flow = Flow
    .from(path)
    .pipe(new FileStreamer())
    .sink(stream -> stream.transferTo(System.out))
;

Flow.runAsPipeline(Input.of(path, "data/my.csv"), flow);
```

A key is identified by its instance, so the one used in `from` has to be the one used in the `Input`.
As a result, a class exposing a flow will typically expose its keys as well.

### By Identifier

You can also use a `String` as identifier, in which case you have to provide the type yourself:

```java
var flow = Flow
    .<String>from("my_input")
    .pipe(String::toUpperCase)
    .sink(System.out::println)
;

Flow.runAsPipeline(Input.of("my_input", "hello"), flow);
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

> 🚨 `and` modifies the current `Input` instead of returning a copy, so avoid sharing an instance that is still being altered.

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

var output = Flow.runAsPipeline(recipient);

Integer value = output.get(recipient); // the type is inferred from the recipient
```

You can also provide a name, and use it for retrieving the value:

```java
var flow = Flow
    .from(() -> 42)
    .collect("my_result")
;

var output = Flow.runAsPipeline(flow);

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

var output = Flow.runAsPipeline(flow);

output.get("raw");    // 1
output.get("result"); // 10
```

It is available on `Source`, `Pipe`, `Join` and `StreamAccumulator` nodes.

### Execution Time

The `Output` keeps track of when the run started and ended:

```java
var output = Flow.runAsPipeline(Flow.from(() -> 42));

Instant start = output.startTime();
Instant end = output.endTime();
Duration elapsed = output.elapsedTime();

System.out.println("Ran in " + output.elapsedTimeString()); // e.g. "Ran in 1min, 12s, 345ms"
```
