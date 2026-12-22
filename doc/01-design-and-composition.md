# Design & Composition

The core idea of `noleme-flow` is to describe a data processing program as a DAG of "actions", and to leave the question of how that graph gets executed to a separate component.

There are three things to know about, each covered in the following sections:
* actors: the functions holding your business logic
* nodes: what the graph is made of, each node binds an actor to its upstream and downstream
* compilers and runtimes: what turns a graph into something that can `run`

## Actors

Actors are the functions you provide, they mirror the steps of an ETL process.
Each of them is an interface with a single method (`Generator` being the exception, with two), so lambdas and method references are perfectly valid actors.

| actor                      | role                                                 | signature                                   |
|----------------------------|------------------------------------------------------|---------------------------------------------|
| `Extractor<T>`             | introduces data into the flow                        | `T extract()`                               |
| `Transformer<I, O>`        | alters data, or infers new data from it              | `O transform(I input)`                      |
| `BiTransformer<I1, I2, O>` | merges data coming from two flows                    | `O transform(I1 input1, I2 input2)`         |
| `Loader<T>`                | dumps data out of the flow                           | `void load(T input)`                        |
| `Generator<O>`             | gradually introduces data, one item at a time        | `boolean hasNext()` and `O generate()`      |
| `Accumulator<I, O>`        | gathers all items from a stream into a single output | `O accumulate(Collection<I> input)`         |

The last two are related to stream flows, they are covered in the [streams section](/doc/05-streams-parallelism.md).

An actor doesn't know anything about the graph it is used in, it only concerns itself with its input and its output.
As a result, a given actor can be reused across any number of flows, and can be unit-tested without involving `noleme-flow` at all.

A typical reusable actor may look like this:

```java
public class Multiplier implements Transformer<Integer, Integer>
{
    private final int factor;

    public Multiplier(int factor)
    {
        this.factor = factor;
    }

    @Override
    public Integer transform(Integer input)
    {
        return input * this.factor;
    }
}
```

All actors are allowed to throw any `Exception`, see the [error handling section](/doc/03-control-flow-interruption.md#error-handling) for what happens when they do.

> 💡 The `ExtractionException`, `TransformationException`, `LoadingException`, `GenerationException` and `AccumulationException` types used to be the only checked exceptions an actor could throw.
> They are still available, but there is no longer any obligation to use them.

## Nodes

Binding an actor to a flow creates a node, and this is how the graph gets built:

```java
var source = Flow.from(() -> 2);          // a Source node, holding an Extractor
var doubled = source.pipe(i -> i * 2);    // a Pipe node, holding a Transformer
var squared = source.pipe(i -> i * i);    // another Pipe node, source now has two downstream nodes
var sum = doubled.join(squared, Integer::sum); // a Join node, holding a BiTransformer
sum.sink(System.out::println);            // a Sink node, holding a Loader
```

```mermaid
flowchart LR

SOURCE(source):::source
DOUBLED(doubled):::pipe
SQUARED(squared):::pipe
SUM(sum):::pipe
SINK(sink):::sink

SOURCE --> DOUBLED --> SUM
SOURCE --> SQUARED --> SUM
SUM --> SINK

classDef source stroke:yellow;
classDef pipe stroke:#0f0;
classDef sink stroke:#f00;
```

Nodes come in two families, depending on whether they handle a single value or a stream of values:
* standard nodes: `Source`, `Pipe`, `Join`, `Sink`
* stream nodes: `StreamGenerator`, `StreamPipe`, `StreamJoin`, `StreamSink`, with `StreamAccumulator` standing in between, as it takes a stream and outputs a single value

You will rarely need to name these types, `var` does a good job of keeping them out of the way.
What is worth knowing is the contracts they share:
* `CurrentOut` is any node which output can be used by another node
* `FlowOut` is a `CurrentOut` with a single value, this is where you will find `stream` and `collect`
* `StreamOut` is a `CurrentOut` with a stream of values, this is where you will find `accumulate`

The available methods are covered in the [DAG building section](/doc/02-dag-building.md).

## Composition

Since nodes are regular java objects, a portion of graph can be produced by a method, assigned to a variable, passed around, and expanded upon by another portion of your program.

When a sequence of nodes needs to be reused across flows, `noleme-flow` offers a dedicated construct: slices.
They are covered in the [slices section](/doc/06-flow-slices.md).

## Compilation and Runtime

A graph doesn't do anything on its own, it has to be compiled into a `FlowRuntime` by a `FlowCompiler`.

At the time of this writing, there are two available implementations:
* the `PipelineCompiler` produces a serial `PipelineRuntime`, it runs one node after another on the calling thread
* the `ParallelCompiler` produces a `ParallelRuntime`, it runs any node that can satisfy its input on a thread pool

The graph has no knowledge of the runtime, so the same flow can be run by either of them:

```java
var flow = Flow
    .from(() -> 1)
    .pipe(i -> i + 1)
    .sink(System.out::println)
;

Flow.runAsPipeline(flow);
Flow.runAsParallel(flow);
```

There is more to be said about running flows, which we'll cover in the [runtime management section](/doc/04-runtime-management.md).
