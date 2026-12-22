# Building your Flow DAG

The `Flow` class is the entry point for building a graph: it offers methods for creating its first nodes, and each node then offers methods for adding more nodes downstream.

> 💡 Be mindful of the import, `java.util.concurrent` also has a class named `Flow`, the one you want is `com.noleme.flow.Flow`.

## Introducing Data

### `from`

A standard flow starts with `Flow.from`, which returns a `Source` node.

It accepts several types of arguments:

```java
/* An Extractor */
var a = Flow.from(() -> "some data");

/* A Transformer along with a static input, effectively using it as an Extractor */
var b = Flow.from(new FileStreamer(), "data/my.csv");

/* An identifier or a Key, the value will be provided upon running the flow */
var c = Flow.<String>from("my_input");
var d = Flow.from(Input.key(String.class));
```

The last two are covered in the [runtime input section](/doc/04-runtime-management.md#input).
`from` also accepts a `SourceSlice`, as described in the [slices section](/doc/06-flow-slices.md).

### `stream`

A stream flow starts with `Flow.stream`, which takes a function supplying a `Generator`:

```java
var flow = Flow.stream(() -> new IterableGenerator<>(List.of(1, 2, 3)));
```

A stream can also be initiated from an existing standard flow.
Streams have [their own documentation section](/doc/05-streams-parallelism.md).

> 💡 `noleme-flow` doesn't provide any `Generator` implementation, `IterableGenerator` comes from the [`noleme-flow-connect-commons`](/doc/08-practical-usage-and-connectors.md) library.

## Transforming and Dumping Data

### `pipe`

`pipe` binds a `Transformer` to the current node:

```java
var flow = Flow
    .from(() -> 1)
    .pipe(i -> i + 1)
    .pipe(i -> "value: " + i)
;
```

### `sink`

`sink` binds a `Loader` to the current node, and ends the branch: a `Sink` has no output so nothing can be added after it.

```java
var flow = Flow
    .from(() -> 1)
    .sink(System.out::println)
;
```

### `driftSink`

`driftSink` also binds a `Loader`, but returns the current node instead of the `Sink`, so you can keep going.
Typical uses would be logging, or persisting an intermediate result.

```java
var flow = Flow
    .from(() -> "data")
    .driftSink(System.out::println)
    .pipe(String::toUpperCase) // takes the output of the source, as if the driftSink wasn't there
;
```

It should be noted that the `driftSink` is a branch of its own: there is no guarantee that it runs before the nodes that come next.

### `into`

`into` is the generic version of `pipe` and `sink`: given a `Transformer` it behaves like `pipe`, and given a `Loader` it behaves like `sink`.

In practice you will want to stick to `pipe` and `sink`: a method reference, or a lambda made of a single method call (e.g. `s -> doStuff(s)`), could be either a `Transformer` or a `Loader`, and the compiler will refuse to pick one.
The same goes for the static helpers `Flow.into`, `Flow.pipe`, `Flow.sink` and `Flow.join`, which do the same thing as their node counterparts.

## Branching and Joining

Any node output can be used several times, each use creates a new branch:

```java
var source = Flow.from(() -> 10);

var branchA = source.pipe(i -> i * 2);
var branchB = source.pipe(i -> i + 5);
```

Note that both branches receive the same instance.
If it is mutable and one of the branches alters it, the other one may see the change.

### `join`

`join` merges two branches with a `BiTransformer`:

```java
var branchA = Flow.from(() -> 10);
var branchB = Flow.from(() -> 20);

var recipient = branchA
    .join(branchB, (a, b) -> a + b)
    .collect()
;

var output = Flow.runAsPipeline(recipient);

System.out.println(output.get(recipient)); // prints 30
```

A stream can be joined with a standard flow, see [the relevant section](/doc/05-streams-parallelism.md#joining-with-a-standard-flow).

### `after`

`after` declares that a node has to wait for another one, without using its output.
This can be useful when a node depends on a side effect, e.g. a table that needs to exist before we write in it:

```java
var init = Flow.from(() -> {
    System.out.println("creating tables");
    return true;
});
var flow = Flow.from(() -> "some data").pipe(String::toUpperCase);

flow.after(init); // the pipe will only run once init is done
```

There are a few things to keep in mind:
* the constraint applies to the node you call `after` on, not to its whole branch: in the example above, the `Source` can still run before `init`
* if the node we're waiting for ends up [interrupted](/doc/03-control-flow-interruption.md#interruption), it is considered done and the waiting node will run
* it must not create a cycle: calling `after` with a direct downstream node fails immediately, longer cycles are detected at compilation, which throws a `CompilationException`

> 🚨 `after` isn't reliable on stream nodes: a `StreamPipe` ignores it, and a `StreamGenerator` only takes it into account with the `ParallelRuntime`.
> If a stream has to wait for something, a workaround is to start it from a standard node, and call `after` on that node.

## Collecting Data

### `collect`

`collect` marks the output of a node as something we want to recover once the flow has run, it returns a `Recipient`.
It is only available on standard flows, streams have to go through an [accumulator](/doc/05-streams-parallelism.md#accumulating) first.

### `sample`

`sample` does the same thing, but returns the current node instead of the `Recipient`.

Both are covered in the [runtime output section](/doc/04-runtime-management.md#output).

## Adapters

### `Flow.aggregate`

`Flow.aggregate` takes an actor working on a single item, and returns one that works on a collection of them:

```java
var flow = Flow
    .from(() -> List.of("a", "bb", "ccc"))
    .pipe(Flow.aggregate((String s) -> s.length())) // outputs a list containing 1, 2 and 3
;
```

It accepts `Transformer`, `BiTransformer` and `Loader` actors, and is a simple alternative to a stream when the whole collection already sits in memory.

### `Flow.nonFatal`

`Flow.nonFatal` wraps an actor so that its exceptions don't stop the whole flow, it is covered in the [error handling section](/doc/03-control-flow-interruption.md#nonfatal).

## What Gets Compiled

When you run or compile a flow, you only need to provide one of its nodes: the compiler explores the graph from there, in both directions.

```java
var source = Flow.from(() -> 1);
var branchA = source.pipe(i -> i + 1).sink(System.out::println);
var branchB = source.pipe(i -> i + 2).sink(System.out::println);

Flow.runAsPipeline(branchA); // runs both branches, they are part of the same graph
```

If you have several graphs that aren't connected to each other, you can provide one node from each: `Flow.runAsPipeline(flowA, flowB)`.
