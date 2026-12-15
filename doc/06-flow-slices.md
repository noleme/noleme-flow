# Flow Slices

A slice is a portion of graph that can be reused across flows.

It works like a function: it takes a node as input, adds its own nodes after it, and returns the last one.
Once applied, a slice leaves no trace in the graph, everything happens as if you had written its content directly in the flow.

> 💡 Slices are flagged as `@Experimental`, their API may change in a future version.

## Types of Slices

There is a single type, `Slice<I, O>`, where `I` is what the slice takes and `O` is what it returns.
What these are depends on where the slice is meant to be used:

| the slice                 | its type                          | used with                    |
|---------------------------|-----------------------------------|------------------------------|
| starts a flow             | `Slice<Void, FlowOut<O>>`         | `Flow.from(slice)`           |
| sits in the middle        | `Slice<FlowOut<I>, FlowOut<O>>`   | `node.pipe(slice)`           |
| ends a flow               | `Slice<FlowOut<I>, Sink<I>>`      | `node.sink(slice)`           |
| handles several nodes     | a record of nodes as `I` or `O`   | `slice.apply(new Inputs(…))` |

## Creating a Slice

The shortest way of creating a slice is to use a lambda, which receives the upstream node and returns the last one:

```java
static final Slice<FlowOut<String>, FlowOut<String>> NORMALIZE = Slice.of(upstream -> upstream
    .pipe(String::trim)
    .interruptIf(String::isEmpty)
    .pipe(String::toLowerCase)
);
```

A slice that has settings of its own can be a class, in which case `define` is the method to implement:

```java
public class Truncate extends Slice<FlowOut<String>, FlowOut<String>>
{
    private final int length;

    public Truncate(int length)
    {
        this.length = length;
    }

    @Override
    protected FlowOut<String> define(FlowOut<String> upstream)
    {
        return upstream.pipe(value -> value.substring(0, Math.min(value.length(), this.length)));
    }
}
```

A slice that starts a flow doesn't have an upstream, so it is responsible for creating its own source:

```java
public class ReadLines extends Slice<Void, FlowOut<List<String>>>
{
    private final Path path;

    public ReadLines(Path path)
    {
        this.path = path;
    }

    @Override
    protected FlowOut<List<String>> define(Void nothing)
    {
        return Flow.from(() -> Files.readAllLines(this.path));
    }
}
```

...and a slice that ends a flow returns a node that has an input:

```java
static final Slice<FlowOut<String>, Sink<String>> PRINT = Slice.of(upstream -> upstream
    .pipe(s -> "> " + s)
    .sink(System.out::println)
);
```

## Using a Slice

Slices are used just like actors:

```java
var flow = Flow
    .from(() -> "  Some Value  ")
    .pipe(NORMALIZE)
    .pipe(new Truncate(4))
    .sink(PRINT)
;
```

The same slice instance can be applied several times, it will create new nodes each time.

A slice doesn't know whether it's being used in a standard flow or in a stream, so the ones above work with both:

```java
var multiple = Flow
    .stream(() -> new IterableGenerator<>(List.of(" A ", " B ", "   ")))
    .pipe(NORMALIZE)
    .accumulate()
    .collect()
;
```

It can also start a stream and accumulate it, so that it returns one value for each value it receives.

### Several Inputs and Outputs

A slice that takes several nodes takes a record of them, and one that returns several nodes returns a record.
These records are the contract of the slice: each component is a named and typed node, and the Java compiler checks that all of them are provided.

```java
record Priced(String item, Integer price) {}
record Quote(FlowOut<String> items, FlowOut<Map<String, Integer>> prices) {}
record Quoted(FlowOut<Priced> priced, FlowOut<Priced> unknown) {}

static final Slice<Quote, Quoted> QUOTE = Slice.of(in -> {
    var items = in.items().join(in.prices(), (item, prices) -> new Priced(item, prices.get(item)));

    return new Quoted(
        items.interruptIf(p -> p.price() == null),
        items.interruptIf(p -> p.price() != null)
    );
});
```

From there, using it is a matter of filling the first record, and picking from the second one:

```java
var items = Flow.from(new ItemExtractor()).stream(IterableGenerator::new);
var prices = Flow.from(new PriceTableExtractor());

var quoted = QUOTE.apply(new Quote(items, prices));

quoted.priced().sink(new PricedLoader());
quoted.unknown().sink(new UnknownLoader());
```

Each input runs where the node provided for it does: here, `items` runs once per item of the stream, and `prices` once per run.

> 💡 Two inputs of the same type can be swapped without the Java compiler noticing.
> If that is a risk, you can give each of them a type of its own by wrapping the node in a record, e.g. `record Expected(FlowOut<String> node) {}`.

### Opening Something

A slice can [open](/doc/02-dag-building.md#open) a resource and read it, without the flow that uses it having to know:

```java
static final Slice<FlowOut<Path>, FlowOut<byte[]>> GUNZIP = Slice.of(path -> path
    .open(Files::newInputStream)
    .open(GZIPInputStream::new)
    .pipe(InputStream::readAllBytes)
);
```

It can also return what it opened, and leave the reading to the nodes that follow: the resource stays open until the item, or the run, is over.

## Naming a Slice

A slice can be given a name, as in `Slice.of("quote", in -> …)`, or `super("quote")` in the constructor of a class.

Errors and logs tell which slice created the node they are about, as a path followed by the line of your flow that it starts from.
For example, `Node Pipe(Quote.java:12) (in report#1/quote#2, Main.java:40)` is about a node created by the second use of `quote` in the flow, which happened within the first use of `report`, itself applied at line 40 of `Main.java`.
The same information is available through `Node.getOrigin`.

## Sharing a Node Between Flows

Compiling a flow compiles [the whole graph](/doc/02-dag-building.md#what-gets-compiled) connected to the nodes you provide.

As a result, two flows sharing a node (e.g. a table given as input to a slice in both of them) are actually a single graph, and running either of them runs the other one too.
Give each flow its own node if you want to keep them apart.
