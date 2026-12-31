# Advanced Features

## Naming Nodes

Logs and exceptions refer to a node by its type and the line of code that created it, such as `Sink(Orders.java:42)`.
If that isn't enough, typically because the node is created by a helper or within a loop, you can give it a name with the `name` method:

```java
var flow = Flow
    .from(() -> "data").name("read-data")
    .pipe(String::toUpperCase).name("to-upper")
    .sink(System.out::println).name("print")
;
```

The name applies to the node it is called on, it doesn't propagate to the nodes downstream.
It replaces the type in logs and in the message of the exception thrown when the node fails, e.g. `print(Orders.java:42)`.

`Node.getLocation` gives the line that created a node, should you need it for your own tools.

## Logging

`noleme-flow` logs through [slf4j](https://www.slf4j.org), its loggers are all located under `com.noleme.flow`:
* at the `ERROR` level, you will get the failures that make a run stop
* at the `INFO` level, you will get the total run time at the end of each run
* at the `DEBUG` level, you will get the exceptions absorbed by `nonFatal` and `onError`

Flows relying on time have logs of their own, see [the relevant section](/doc/09-time-and-windows.md#what-the-log-says).

## Custom Executor

By default, each run of a `ParallelRuntime` creates its own virtual threads.
You can have it use an `ExecutorService` of your own instead, by providing a function in its `ParallelOptions`:

```java
ExecutorService shared = Executors.newFixedThreadPool(16);

var flow = Flow.from(() -> 1).sink(System.out::println);
var runtime = Flow.createParallel(ParallelOptions.of(Concurrency.of(16), () -> shared), flow);

runtime.run();
runtime.run(); // uses the same threads as the first run
```

The function is called once, by the first run, and all runs then use the same executor.

> 🚨 The runtime never shuts it down, this is up to you.
> If you forget about it, the threads of a pool such as the one above will stay alive and prevent your program from exiting.

A few things to keep in mind:
* a run waits for what it hands to the pool, which should run all of it or throw: if tasks are dropped silently, as with a `DiscardPolicy`, the run never returns
* a node that runs another flow keeps its thread until that flow is over: on the same fixed pool, there may be no thread left for the latter to start with, so give each of them its own
* a run fails if the pool rejects one of its nodes, or is shut down before the run is over
* a run that failed, or that you interrupted, doesn't wait for a busy pool: nodes that haven't started never will, and what is still open gets closed on virtual threads

## Finding the Sources of a Flow

`Flow.sources` returns the entry points that lead to a given node.
This can be useful when exploring a graph, as the builder pattern will usually leave you with a reference to the last node only:

```java
var flow = Flow
    .from(() -> 1)
    .pipe(i -> i + 1)
;

Flow.sources(flow); // contains the Source node
```

## Custom Runtimes

`FlowCompiler` and `FlowRuntime` are both interfaces, so you can provide an implementation of your own:

```java
/* Given a FlowCompiler implementation of your own */
new MyCompiler().compile(flow).run();
```

Nodes expose their actor, upstream, downstream and requirements.

> 💡 The existing runtimes share a compiled form of the graph which is internal to the library, so a custom one has to work from the nodes.
