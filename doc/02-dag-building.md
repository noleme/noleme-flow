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
var b = Flow.from(Files::readString, Path.of("data/my.csv"));

/* An identifier or a Key, the value will be provided upon running the flow */
var c = Flow.<String>from("my_input");
var d = Flow.from(Input.key(String.class));
```

The last two are covered in the [runtime input section](/doc/04-runtime-management.md#input).
`from` also accepts a slice that takes no input, as described in the [slices section](/doc/06-flow-slices.md).

### `stream`

A stream flow starts with `Flow.stream`, which takes a function supplying a `Generator`:

```java
var flow = Flow.stream(() -> new IterableGenerator<>(List.of(1, 2, 3)));
```

A stream can also be initiated from an existing node.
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

var output = Flow.createPipeline(recipient).run();

System.out.println(output.get(recipient)); // prints 30
```

A stream can be joined with a standard flow, see [the relevant section](/doc/05-streams-parallelism.md#joining-with-a-standard-flow).
The items of two different streams can't be joined that way, but an item can be joined with the [last value](/doc/05-streams-parallelism.md#sofar) of another stream, or with the items [around its own time](/doc/09-time-and-windows.md).

### `or`

`or` also merges two branches, for when only one of them has a value: `a.or(b)` takes that of `b` if `a` was [interrupted](/doc/03-control-flow-interruption.md#interruption).
It is covered in the [control-flow section](/doc/03-control-flow-interruption.md#or), along with `orElse`.

### `waitFor`

`waitFor` passes the value of a node through once other nodes are done, without using their output.
This can be useful when a node depends on a side effect, e.g. a table that needs to exist before we write in it:

```java
var init = Flow.from(() -> "orders").sink(database::createTable);

var flow = Flow
    .from(() -> List.of("a", "b"))
    .waitFor(init)
    .sink(database::insertAll) // will only run once the table exists
;
```

There are a few things to keep in mind:
* it creates a new node: in the example above, the `Source` can still run before `init`, only what comes after `waitFor` waits
* it accepts any number of nodes, sinks included: `node.waitFor(a, b, c)`
* if one of the nodes we're waiting for ends up [interrupted](/doc/03-control-flow-interruption.md#interruption), so does the `waitFor`, just like a `join` would
* the item of a stream can wait for another step of the same item, or for a node outside of the stream
* from outside of a stream, waiting for one of its nodes is waiting for the whole stream: `path.waitFor(lines.sink(file::append))` goes on once every line is written ; as with an accumulator, items that were interrupted on the way don't change that
* two streams next to each other can't wait for one another, unless they both [have a time](/doc/09-time-and-windows.md)
* it must not create a cycle: a stream can't wait for its own accumulator, this makes the compilation throw a `CompilationException`

## Opening Resources

### `open`

`open` binds an actor that returns something to close, e.g. a file or a connection, which the nodes that follow can then read from.
It works like `from` and `pipe`, except that the runtime takes care of closing what the actor returns:

```java
var count = Flow
    .open(() -> Files.newInputStream(path))
    .open(GZIPInputStream::new)
    .pipe(InputStream::readAllBytes)
    .pipe(bytes -> bytes.length) // both are still open here
    .collect()
;
```

This leaves each node with a single thing to do: the ones that read don't have to know where the data comes from, nor who closes it.

When it is closed depends on where the node runs:
* in a standard flow, once the run is over, whether it succeeded or not
* in a [stream](/doc/05-streams-parallelism.md), as soon as the item is done with all of its steps

As a result, a stream of a thousand files only has as many of them open as it has items in progress:

```java
var total = Flow
    .stream(() -> new IterableGenerator<>(paths))
    .open(Files::newBufferedReader)
    .pipe(reader -> reader.lines().count())
    .accumulate(counts -> counts.stream().mapToLong(Long::longValue).sum()) // every file is closed by now
    .collect()
;
```

A few things to keep in mind:
* what was opened last is closed first
* an actor that has nothing to open can't return `null`, the run fails if it does, e.g. with a `getResourceAsStream` that finds nothing
* if closing fails the run fails, since a file that can't be closed may not be complete ; the others are closed regardless
* the run waits for `close`, so it has to return ; an interrupt doesn't reach it, unless it comes while the `PipelineRuntime` is closing, as this happens on the thread that called `run`
* a resource opened in a standard flow can be [joined](#join) with the items of a stream, e.g. for writing them all to the same file ; items may use it at the same time if the stream has a [`setMaxParallelism`](/doc/05-streams-parallelism.md#stream-parallelism)

> 🚨 What a node opens can't leave the place it was opened in, as it would be closed by the time you read it.
> Collecting it, accumulating it or relating it to another stream makes the compilation throw a `CompilationException`: read it first, and pass on what you have read.
> The compiler only sees the opened value itself: if a `pipe` wraps it in something else, or returns something lazy such as `reader.lines()`, it is up to you to consume it in time.

### Ending a Long Step (Experimental)

Some steps take a long time, but could return a partial result before they are done, e.g. when training a model or looking for the best route.
When [the run has to end](/doc/04-runtime-management.md#starting-a-run-experimental), this is usually better than waiting for them to complete.

In order to do this, a step has to use an opened resource that implements `Endable`.
The runtime calls the `end` method of the resource when the run has to end, and the resource can then tell the step to return what it has so far:

```java
public class Trainer implements Endable, AutoCloseable
{
    private volatile boolean isEnding; // end() is called from another thread, while train() is running

    public Model train(List<Row> rows)
    {
        var model = new Model();
        do {
            model.learn(rows);
        } while (!this.isEnding && !model.isAccurate());
        return model;
    }

    @Override
    public void end()
    {
        this.isEnding = true;
    }

    @Override
    public void close() {}
}

var saved = Flow
    .open(Trainer::new)
    .join(rows, Trainer::train)
    .sink(models::save) // saves the model, even if its training was cut short
;
```

The partial result goes through the downstream nodes like any other value.
If it isn't worth keeping, the step can [interrupt its branch](/doc/03-control-flow-interruption.md#from-an-actor) instead, and downstream nodes are skipped.

A few things to keep in mind:
* `end` is called at most once, and never after `close`
* if a resource is opened after the run was asked to end, `end` is called before any node uses it
* if `end` throws an exception, it is only logged, and the step runs until it's done

> 🚨 Each run has to open its own instance, otherwise ending one run would also end the others.
> This is why actors can't implement `Endable` themselves: if one does, the compilation throws a `CompilationException`.
> The compiler can't detect everything though: if you create a `Trainer` outside of the flow, `.pipe(trainer::train)` compiles, but the `end` method of this `Trainer` is never called.

## Collecting Data

### `collect`

`collect` marks the output of a node as something we want to recover once the flow has run, it returns a `Recipient`.
It only works on standard flows, streams have to go through an [accumulator](/doc/05-streams-parallelism.md#accumulating) first: collecting the items of a stream makes the compilation throw a `CompilationException`.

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

It accepts `Transformer` and `BiTransformer` actors, and is a simple alternative to a stream when the whole collection already sits in memory.

## What Gets Compiled

When you run or compile a flow, you only need to provide one of its nodes: the compiler explores the graph from there, in both directions.

```java
var source = Flow.from(() -> 1);
var branchA = source.pipe(i -> i + 1).sink(System.out::println);
var branchB = source.pipe(i -> i + 2).sink(System.out::println);

Flow.createPipeline(branchA).run(); // runs both branches, they are part of the same graph
```

If you have several graphs that aren't connected to each other, you can provide one node from each: `Flow.createPipeline(flowA, flowB)`.
