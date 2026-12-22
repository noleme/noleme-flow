# Advanced Features

## Naming Nodes

Each node has a randomly generated UID, which doesn't tell you much when reading logs.
You can give it a name with the `name` method:

```java
var flow = Flow
    .from(() -> "data").name("read-data")
    .pipe(String::toUpperCase).name("to-upper")
    .sink(System.out::println).name("print")
;
```

The name applies to the node it is called on, it doesn't propagate to the nodes downstream.
It will appear in execution logs, and in the message of the exception thrown when the node fails.

## Logging

`noleme-flow` logs through [slf4j](https://www.slf4j.org), its loggers are all located under `com.noleme.flow`:
* at the `INFO` level, you will get the total run time at the end of each run
* at the `DEBUG` level, you will get a line for each node being launched, for each interruption, and for each exception absorbed by `nonFatal`

With the names set up above, `DEBUG` logs would look something like this:

```
[main] DEBUG com.noleme.flow.impl.pipeline.runtime.execution.Execution - Launching flow source read-data#6c6b2a4e-(...) of extractor MyFlow$$Lambda$25/0x(...)
[main] DEBUG com.noleme.flow.impl.pipeline.runtime.execution.Execution - Launching flow pipe to-upper#8f4d9c52-(...) of transformer MyFlow$$Lambda$26/0x(...)
[main] DEBUG com.noleme.flow.impl.pipeline.runtime.execution.Execution - Launching flow sink print#0b1c7e9d-(...) of loader MyFlow$$Lambda$27/0x(...)
```

## Custom Thread Pool

The `ParallelRuntime` gets its `ExecutorService` from an `ExecutorServiceProvider`, which you can supply yourself:

```java
var flow = Flow.from(() -> 1).sink(System.out::println);

Flow.runAsParallel(() -> Executors.newCachedThreadPool(), Input.empty(), flow);
```

The provider is expected to create a new instance each time it is called: with `runAsParallel`, the pool is shut down at the end of the run.

> 🚨 As a result, don't use `runAsParallel` with a pool that is shared with the rest of your application, it would be shut down as well.

### Keeping the Pool Between Runs

When using the `ParallelCompiler` directly, its second argument (`autoRefresh`) determines what happens to the pool after a run:
* `true` shuts down the pool at the end of each run, and creates a new one for the next run
* `false` keeps the pool, you are then responsible for shutting it down

```java
var flow = Flow.from(() -> 1).sink(System.out::println);

var runtime = new ParallelCompiler(4, false).compile(flow);

runtime.run();
runtime.run(); // uses the same threads as the first run

runtime.shutdownThreadPool();
```

If you forget about the last line, the threads will stay alive and prevent your program from exiting.

This is also how you can use a shared pool, by having the provider return it and leaving its shutdown to whoever created it:

```java
ExecutorService shared = Executors.newFixedThreadPool(16);

var flow = Flow.from(() -> 1).sink(System.out::println);
var runtime = new ParallelCompiler(() -> shared, false).compile(flow);

runtime.run();
```

A given `ParallelRuntime` only handles one run at a time: if `run` is called while another run is in progress, it will wait for its turn.

## Finding the Sources of a Flow

`Flow.sources` returns the entry points that lead to a given node.
This can be useful when connecting portions of a graph, as the builder pattern will usually leave you with a reference to the last node only:

```java
var flow = Flow
    .from(() -> 1)
    .pipe(i -> i + 1)
;
var init = Flow.from(() -> "some initialization");

/* The whole flow will wait for init, instead of only its last node */
Flow.sources(flow).forEach(source -> source.after(init));
```

## Custom Runtimes

`FlowCompiler` and `FlowRuntime` are both interfaces, and `Flow.runAs` accepts any implementation of the former:

```java
/* Given a FlowCompiler implementation of your own */
Flow.runAs(new MyCompiler(), Flow.from(() -> 1));
```

Nodes expose their actor, upstream, downstream and requirements, which is what the existing implementations are built upon.
