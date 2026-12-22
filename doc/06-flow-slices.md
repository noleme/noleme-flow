# Flow Slices

A slice is a portion of graph that can be reused across flows.

It works like a function: it takes a node as input, adds its own nodes after it, and returns the last one.
Once applied, a slice leaves no trace in the graph, everything happens as if you had written its content directly in the flow.

> 💡 Slices are flagged as `@Experimental`, their API may change in a future version.

## Types of Slices

There are three types of slices, one for each position in a flow:
* `SourceSlice<O>` starts a flow, it can be used with `Flow.from`
* `PipeSlice<I, O>` sits in the middle of a flow, it can be used with `pipe`
* `SinkSlice<I>` ends a flow, it can be used with `sink`

All of them are abstract classes with a single `out` method to implement.

## Creating a Slice

A `PipeSlice` receives the upstream node, and returns its last node:

```java
public class Normalize extends PipeSlice<String, String>
{
    @Override
    public CurrentOut<String> out(CurrentOut<String> upstream)
    {
        return upstream
            .pipe(String::trim)
            .interruptIf(String::isEmpty)
            .pipe(String::toLowerCase)
        ;
    }
}
```

A `SourceSlice` doesn't have an upstream, so it is responsible for creating its own source:

```java
public class ReadLines extends SourceSlice<List<String>>
{
    private final String path;

    public ReadLines(String path)
    {
        this.path = path;
    }

    @Override
    public CurrentOut<List<String>> out()
    {
        return Flow.from(() -> Files.readAllLines(Path.of(this.path)));
    }
}
```

...and a `SinkSlice` returns a node that has an input:

```java
public class PrintAll extends SinkSlice<String>
{
    @Override
    public CurrentIn<?> out(CurrentOut<String> upstream)
    {
        return upstream
            .pipe(s -> "> " + s)
            .sink(System.out::println)
        ;
    }
}
```

## Using a Slice

Slices are used just like actors:

```java
var flow = Flow
    .from(() -> "  Some Value  ")
    .pipe(new Normalize())
    .sink(new PrintAll())
;
```

The same slice instance can be applied several times, it will create new nodes each time.

### Getting Back to a Specific Flow

A slice manipulates `CurrentOut` nodes, meaning it doesn't know whether it's being used in a standard flow or in a stream.
The upside is that the `Normalize` slice above works with both of them.
The downside is that the resulting node only has the methods that are common to both, so `collect`, `stream` or `accumulate` aren't available right after it.

You can get them back by using `asFlow` or `asStream`, depending on which type of flow you started from:

```java
/* With a standard flow */
var single = Flow
    .from(() -> "  Some Value  ")
    .pipe(new Normalize()).asFlow()
    .collect()
;

/* With a stream */
var multiple = Flow
    .stream(() -> new IterableGenerator<>(List.of(" A ", " B ", "   ")))
    .pipe(new Normalize()).asStream()
    .accumulate()
    .collect()
;
```

These are type assertions: using the wrong one throws a `RuntimeException` when building the flow.

### Slices With Several Inputs

A slice only has one upstream, if it needs other nodes you can provide them via its constructor:

```java
public class Convert extends PipeSlice<Double, Double>
{
    private final FlowOut<Double> rate;

    public Convert(FlowOut<Double> rate)
    {
        this.rate = rate;
    }

    @Override
    public CurrentOut<Double> out(CurrentOut<Double> upstream)
    {
        return upstream.join(this.rate, (price, r) -> price * r);
    }
}
```

There is no equivalent for returning several nodes, in that case a regular method returning a structure of your own is the way to go.
