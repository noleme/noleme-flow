# Streams & Parallelism

A standard flow handles a single value per node, a stream flow handles any number of them: each node downstream from a `Generator` runs once per item.

Streams are useful when:
* data doesn't fit in memory, or arrives gradually
* each item has to go through its own sequence of steps, with its own interruptions
* you want to control how many items are processed at the same time

If you have a small collection and a single operation to run on it, a standard flow with [`Flow.aggregate`](/doc/02-dag-building.md#flowaggregate) is often simpler.

## Streams

```mermaid
flowchart LR

SOURCE(from):::node

subgraph STREAM[Runs once per item]
    direction LR
    GENERATOR(stream):::stream
    PIPE_A(pipe):::stream
    PIPE_B(pipe):::stream
end

ACCUMULATOR(accumulate):::node
SINK(sink):::node

SOURCE --> GENERATOR --> PIPE_A --> PIPE_B --> ACCUMULATOR --> SINK

classDef node stroke:#0f0;
classDef stream stroke:yellow;
```

### Generators

The `Generator` is responsible for producing the items of a stream.
Its contract has two methods:
* `hasNext` returns `true` as long as there are more items to provide
* `generate` returns the next item

A simple implementation can look like this:

```java
public class RangeGenerator implements Generator<Integer>
{
    private final int end;
    private int current;

    public RangeGenerator(int start, int end)
    {
        this.current = start;
        this.end = end;
    }

    @Override
    public boolean hasNext()
    {
        return this.current < this.end;
    }

    @Override
    public Integer generate()
    {
        return this.current++;
    }
}
```

A generator is expected to be stateful, this is why flows accept a function creating it rather than the generator itself.
That function is called once per run, and `generate` is never called concurrently, so there is no need for making your implementation thread-safe.

If there is no way of knowing whether there is a next item without attempting to read it, `generate` can throw an [interruption](/doc/03-control-flow-interruption.md#from-an-actor): the item will be ignored.

The [`noleme-flow-connect-commons`](/doc/08-practical-usage-and-connectors.md) library has implementations for the most common situations (iterables, readers, etc.).

### Starting a Stream

A stream can be the starting point of a flow:

```java
var flow = Flow
    .stream(() -> new IterableGenerator<>(List.of(1, 2, 3)))
    .pipe(i -> i * 2)
    .sink(System.out::println)
;
```

...or it can be initiated from a standard flow, in which case the function receives the output of the upstream node:

```java
var flow = Flow
    .from(() -> List.of(1, 2, 3))
    .stream(IterableGenerator::new)
    .pipe(i -> i * 2)
    .sink(System.out::println)
;
```

### Joining with a Standard Flow

A stream can be joined with a standard flow, in which case the value of the standard flow is computed once, and used for each item:

```java
var rate = Flow.from(() -> 1.2);

var flow = Flow
    .stream(() -> new IterableGenerator<>(List.of(10.0, 20.0, 30.0)))
    .join(rate, (price, r) -> price * r)
    .sink(System.out::println)
;
```

### Accumulating

`accumulate` gathers the items once the stream is exhausted, and gets us back to a standard flow:

```java
var recipient = Flow
    .stream(() -> new IterableGenerator<>(List.of(1, 2, 3)))
    .pipe(i -> i * 2)
    .accumulate(items -> items.stream().mapToInt(i -> i).sum())
    .collect()
;

Flow.runAsPipeline(recipient).get(recipient); // 12
```

Without an argument, `accumulate` simply returns the collection of items.

Accumulating is optional, a stream can also end with a `sink`.
If you're working with a large or unbounded stream you will want to do just that: an accumulator requires all of its items to be held in memory until the stream ends.

> 🚨 The order of accumulated items isn't guaranteed to match the order in which they were generated, regardless of the runtime.
> If order matters, keep something to sort on in your items.

### Limitations

At the time of this writing:
* a stream can't be initiated from within another stream, you will need to `accumulate` first
* two streams can't be joined together, one of them has to be accumulated first

> 🔮 Having streams cascade into other streams is something [we've been exploring](https://github.com/noleme/noleme-flow/pull/14), this could come in a future update.

## Parallel Runtime

The `ParallelRuntime` runs any node that can satisfy its input on a thread pool, without any change required on the flow:

```java
/* These two sources don't depend on each other, so they will run at the same time */
var users = Flow.from(() -> List.of("alice", "bob"));
var scores = Flow.from(() -> List.of(12, 34));

var flow = users
    .join(scores, (u, s) -> u + " " + s)
    .sink(System.out::println)
;

Flow.runAsParallel(4, flow); // with a pool of 4 threads
```

If the number of threads isn't specified, the pool will have one per available processor.

There is no shorthand accepting both a number of threads and an `Input`, in that case you can go through the compiler:

```java
var name = Input.key(String.class);
var flow = Flow.from(name).sink(System.out::println);

var runtime = new ParallelCompiler(4, true).compile(flow);

runtime.run(Input.of(name, "Alice"));
```

See the [advanced features section](/doc/07-advanced-features.md#custom-thread-pool) for the meaning of the second argument, and for using your own `ExecutorService`.

### Stream Parallelism

By default, a stream only processes one item at a time, even with the `ParallelRuntime`.
This can be changed on the `StreamGenerator` with the `setMaxParallelism` method:

```java
var flow = Flow
    .stream(() -> new IterableGenerator<>(List.of("a", "b", "c", "d", "e")))
    .setMaxParallelism(4) // up to 4 items can be processed at the same time
    .pipe(String::toUpperCase)
    .sink(System.out::println)
;

Flow.runAsParallel(8, flow);
```

The two settings work together: the thread pool determines how many actors can run at the same time across the whole graph, `setMaxParallelism` determines how many items a given stream can have in progress.
The latter has no effect on the `PipelineRuntime`.

### Things to Keep in Mind

* actors can be called from several threads: nothing special is needed if they are stateless, otherwise they need to be thread-safe
* items of a stream can end in a different order than the one they were generated in
* an actor that blocks (e.g. waiting on an HTTP response) holds on to its thread, so I/O-heavy flows will typically need a larger pool than the default
* parallelism has a cost, a flow made of very short actors is likely to run faster on the `PipelineRuntime`
