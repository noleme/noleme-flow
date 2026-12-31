# Control-flow & Interruption

There are two ways a node can end without producing an output:
* it is interrupted: nodes that depend on it are skipped, the rest of the flow continues
* it fails: the whole run stops with an exception

## Interruption

### `interrupt` and `interruptIf`

`interruptIf` interrupts the current branch if the value satisfies a predicate, `interrupt` does so unconditionally:

```java
var source = Flow.from(() -> 10);

source
    .interruptIf(i -> i > 5)
    .sink(System.out::println) // this will not run
;

source
    .pipe(i -> i * 2)
    .sink(System.out::println) // this will run, and print 20
;
```

An interruption blocks every node downstream from it, including a `join` with another branch, or a node that [waits](/doc/02-dag-building.md#waitfor) for it.
Branches that don't depend on the interrupted node aren't affected:

```mermaid
flowchart LR

SOURCE(source):::node
INTERRUPT(interruptIf):::node
SINK_A(sink):::disabled
PIPE(pipe):::node
SINK_B(sink):::node

SOURCE --> INTERRUPT --x SINK_A
SOURCE --> PIPE --> SINK_B

classDef node stroke:#0f0;
classDef disabled stroke-dasharray: 3 3;
```

The condition is a step like any other, so it can read something in order to decide, e.g. `.interruptIf(path -> Files.size(path) == 0)`.
If it throws, the run fails: a condition that can't tell isn't an interruption.

If a `collect` ends up being blocked, the `Output` won't have any value for it: `has` returns `false`, and `get` returns `null`.

### `orElse`

An interruption doesn't have to take everything that follows with it: `orElse` binds an `Extractor` that provides another value to go on with.

```java
var discounts = Flow
    .from(() -> Path.of("discounts.csv"))
    .interruptIf(Files::notExists)
    .pipe(Files::readAllLines)
    .orElse(List::of) // there may be no discounts today
;

var flow = orders
    .join(discounts, Orders::withDiscounts)
    .sink(new OrderLoader())
;
```

There are a few things to keep in mind:
* the interruption can be anywhere before the `orElse`, the nodes in between don't have to know about it
* the `Extractor` only runs if it's needed, and like any actor it can fail, or interrupt in turn
* a node that returned `null` wasn't interrupted, so its value is used
* if the origin of a stream is interrupted there are no items to replace, `orElse` has to come before `stream`

### `or`

`or` does the same with the value of another node:

```java
var current = lines.interruptIf(Line::isLegacy).pipe(Line::parse);
var legacy = lines.interruptIf(line -> !line.isLegacy()).pipe(LegacyParser::parse);

var flow = current
    .or(legacy)
    .sink(new RecordLoader())
;
```

This is typically how you would write an "if / else": each branch interrupts what the other one takes care of, and `or` brings them back together.

Both branches run, and `or` waits for both of them: if they both have a value it takes that of the current node (`a` in `a.or(b)`), and if neither does it is interrupted as well.
Like for a [`join`](/doc/02-dag-building.md#join), the two nodes have to be part of the same item, or one of them has to run outside of the stream.

### In a Stream

In a stream, an interruption only applies to the current item, which makes `interruptIf` the idiomatic way of filtering a stream:

```java
var recipient = Flow
    .stream(() -> new IterableGenerator<>(List.of(1, 2, 3, 4)))
    .interruptIf(i -> i % 2 == 0)
    .accumulate()
    .collect()
;

Flow.createPipeline(recipient).run().get(recipient); // contains 1 and 3
```

An interruption within a stream never blocks an accumulator: it will gather the items that went through, or an empty collection if there are none.
The same goes for a node that [waits for the whole stream](/doc/02-dag-building.md#waitfor).
If the item is itself at the origin of [another stream](/doc/05-streams-parallelism.md#streams-within-streams), the items of the latter are blocked as well.

### From an Actor

Under the hood, an interruption is a specific type of exception which any actor can throw:

```java
public class PositiveOnly implements Transformer<Integer, Integer>
{
    @Override
    public Integer transform(Integer input)
    {
        if (input < 0)
            throw InterruptionException.interrupt();
        return input;
    }
}
```

## Error Handling

If an actor throws any other exception, the run stops and `run` throws a `RunException`, which cause is the original exception:

```java
var flow = Flow.from(() -> Files.readString(Path.of("does/not/exist")));

try {
    Flow.createPipeline(flow).run();
}
catch (CompilationException e) {
    /* The graph itself is invalid, e.g. it contains a cycle */
}
catch (RunException e) {
    /* Here, e.getCause() is the NoSuchFileException thrown by the source */
}
```

`RunException` is a checked exception, `CompilationException` is not.
Nodes that already ran are not rolled back.

With the `ParallelRuntime`, other actors may be running when the failure occurs: the runtime interrupts their threads and waits for them to end before throwing, so nothing is still running in the background once you get the exception.
If some of them fail in turn, their exceptions are found in `getSuppressed()`.

A few other things make a run fail in the same way:
* a [generator](/doc/05-streams-parallelism.md#closing-a-generator) or an [opened resource](/doc/02-dag-building.md#open) that fails to close
* a callback of an item that [is done](/doc/05-streams-parallelism.md#knowing-when-an-item-is-done)
* the [store](/doc/04-runtime-management.md#storing-values-outside-of-memory-experimental) of a run, or one of its codecs

### `nonFatal`

By default, a step that fails stops the whole run.
Calling `nonFatal` right after a step turns its failures into interruptions instead:

```java
var flow = Flow
    .from(() -> List.of("1", "two", "3"))
    .stream(IterableGenerator::new)
    .pipe(Integer::parseInt).nonFatal() // "two" is dropped, the others go through
    .sink(System.out::println)
;
```

The exception is only logged, at the `DEBUG` level, so it can easily go unnoticed.
You can provide a loader for doing something about it, it receives a `DeadLetter` with the value the step was given, and the exception:

```java
var flow = Flow
    .from(() -> List.of("1", "two", "3"))
    .stream(IterableGenerator::new)
    .pipe(Integer::parseInt).nonFatal(letter -> logger.warn("Skipping {}: {}", letter.value(), letter.cause().getMessage()))
    .sink(System.out::println)
;
```

This loader is a part of the step: with the `ParallelRuntime` it can be called for several items at once, and the run fails if it does.
Throwing `letter.cause()` from there is a way to only let some of the failures go.

Along with [`orElse`](#orelse), this is how you would read from a backup when the main source is unavailable:

```java
var prices = Flow
    .from(() -> client.fetchPrices()).nonFatal()
    .orElse(() -> Prices.read(Path.of("prices.json")))
;
```

`nonFatal` is available on sources, pipes, joins, sinks, and accumulations of a [window](/doc/09-time-and-windows.md):

| Step | `letter.value()` |
|------|------------------|
| `pipe`, `open`, `sink`, `interruptIf`, `timed` | the value it was given |
| `join` | the value of the node `join` was called on |
| `accumulate` with a window | the items of the window |
| `from`, `orElse` | `null`, these aren't given anything |

An exception thrown by a `Generator` or an `Accumulator` always stops the run.

The loader is only called for actual failures, which leaves out two situations:
* an actor that [interrupts its branch](#from-an-actor) on purpose
* a step that is cut short because the run is being stopped, either with [`interrupt`](/doc/04-runtime-management.md#starting-a-run-experimental) or by interrupting the thread that called `run`

> 🚨 `nonFatal` is about a single step, the one right before it, whereas `orElse` is about everything that comes before.
> Calling it once other nodes follow the step throws an exception, this includes calling it after `driftSink`, which returns the node it was called on.

### `onError` (Experimental)

`nonFatal` is all you need for ignoring a failure, or logging it.
If there is more to do, e.g. sending a report or writing to another queue, `onError` lets you handle the failure with other nodes instead:

```java
var flow = orders
    .pipe(client::fetchPrice)
    .onError(UnknownProductException.class, errors -> errors.accumulate(Report::of).sink(mail::send))
    .onError(errors -> errors.sink(letter -> refused.send(letter.value())))
    .sink(new PriceLoader()) // skipped for the orders that failed
;
```

Each call to `onError` adds an error branch to the step right before it.
The function you provide receives the first node of that branch, `errors` in this example, and can bind any other node to it.
The output of `errors` is the same `DeadLetter` as the one `nonFatal` provides: it holds the value the step was given, and the exception.

Error branches work like the `catch` blocks of a `try`: they are checked in the order you added them, and only the first one that matches the failure runs.
Nodes downstream from the step are skipped, as they are with `nonFatal`.

In the example above, this is what happens to an order if `fetchPrice` throws an `IOException`:

```mermaid
flowchart LR

ORDERS(orders):::node
PRICE(fetchPrice):::failed
SINK(PriceLoader):::disabled
REPORT(report by mail):::disabled
REFUSED(refused orders):::node

ORDERS --> PRICE --x SINK
PRICE --x|UnknownProductException| REPORT
PRICE -->|any other exception| REFUSED

classDef node stroke:#0f0;
classDef failed stroke:#f00;
classDef disabled stroke-dasharray: 3 3;
```

There are several ways of choosing which failures a branch handles:

| Method | Handled failures |
|---|---|
| `onError(branch)` | any failure |
| `onError(IOException.class, branch)` | exceptions of this type, including its subclasses |
| `onError(e -> e.getCause() instanceof IOException, branch)` | exceptions that satisfy a predicate |
| `onError((order, e) -> order.isUrgent(), branch)` | failures that satisfy a predicate, which receives the value the step was given and the exception |
| `onError(backup, status -> status.isUp(), branch)` | any failure, provided that the value of another node satisfies a predicate |

If no branch matches, the failure goes to `nonFatal` if you called it on that step, otherwise it stops the run as usual.

The last form is meant for a branch that relies on something that isn't always available, such as a backup service:

```java
var backup = Flow.from(client::backupStatus).nonFatal();

var flow = orders
    .pipe(client::send)
    .onError(backup, status -> status.isUp(), errors -> errors.sink(letter -> client.sendToBackup(letter.value())))
    .onError(errors -> errors.sink(letter -> refused.send(letter.value())))
;
```

Here, the orders that can't be sent go to the backup service if it is up, and to the `refused` queue otherwise.

A few rules apply to the node whose value is checked, which is `backup` in this example:
* it has to be part of the same item as the step, or to run outside of the stream, like for a [`join`](/doc/02-dag-building.md#join)
* the step always waits for it, even though its value is only used if the step fails
* if it is interrupted, the step still runs, but the branch is ignored: if the status of the backup service can't be read, all the orders that can't be sent go to the `refused` queue

An error branch can also compute a value to replace the missing one, and [`or`](#or) then merges it back into the main flow.
In that case, `failures` is a better fit than `onError`: it accepts the same arguments, apart from the function, and returns the first node of the branch:

```java
var prices = orders.pipe(client::fetchPrice);
var fallback = prices.failures().pipe(letter -> catalogue.find(letter.value()));

var flow = prices
    .or(fallback)
    .sink(new PriceLoader())
;
```

This is similar to an [`orElse`](#orelse), except that the fallback receives the order and the exception, whereas the `Extractor` of an `orElse` isn't given anything.

There are a few things to keep in mind:
* `onError` is available on the same steps as `nonFatal`, and also has to be called right after the step ; if you use both, `nonFatal` comes last
* predicates are called as a part of the step: with the `ParallelRuntime` this can happen for several items at once, and the run fails if a predicate throws an exception
* if a step of an error branch fails in turn, the run stops, unless that step has a `nonFatal` or an `onError` of its own
* an item isn't [done](/doc/05-streams-parallelism.md#knowing-when-an-item-is-done) until its error branch has run
* an accumulator in an error branch gathers the failures of the whole stream, and runs even if there are none: in the first example, a report is always sent
* when an error branch isn't used, none of its nodes run, not even an `orElse` ; this doesn't include sources, which always run since they don't depend on the step
* a node that joins or waits for a node of an error branch becomes a part of that branch: `orders.join(errors, …)` only runs for the orders that failed, and adding an `orElse` after it doesn't provide a value for the others
* `onError(IOException.class, …)` only checks the exception itself: if the one you are looking for is wrapped in another exception, use a predicate on `getCause()`, as in the table above
* a [slice](/doc/06-flow-slices.md) can be used as an error branch, e.g. for handling the failures of several steps in the same way: `.onError(quarantine::apply)`

### `with`

Some failures are worth another attempt, and some calls should not last forever.
Calling `with` right after a step runs it through a `Wrapper`, which decides when and how many times the step is called:

```java
@FunctionalInterface
public interface Wrapper
{
    Object call(Callable<Object> step) throws Exception;
}
```

We don't provide any implementation, this is a job for a library such as [resilience4j](https://resilience4j.readme.io), most of which fits as is:

```java
var retry = Retry.of("prices", RetryConfig.custom()
    .maxAttempts(3)
    .ignoreExceptions(InterruptedException.class) // the run is being stopped
    .build()
);

var flow = Flow
    .stream(() -> new IterableGenerator<>(orders)).setMaxParallelism(8)
    .pipe(client::fetchPrice).with(breaker::executeCallable).with(retry::executeCallable).nonFatal()
    .sink(new PriceLoader()).with(retry::executeCallable)
;
```

Wrappers stack up, each one goes around the ones before it: here, every attempt of the `retry` goes through the `breaker`.
`nonFatal` and `onError` come after all of them: they only handle a failure once the wrappers have given up.

If several steps share the same stack, `andThen` makes a single `Wrapper` of it:

```java
Wrapper guarded = breaker::executeCallable;
Wrapper resilient = guarded.andThen(retry::executeCallable);
```

There are a few things to keep in mind:
* what the wrapper returns or throws is what the step gives, we don't look at what happens in between
* the same wrapper is used for all items and all runs, possibly at the same time, so it has to be thread-safe
* a step that waits for its next attempt keeps its place in the [`Concurrency`](/doc/04-runtime-management.md) of the run
* an interruption isn't a failure: the wrapper gets an object that stands for it instead of an exception, and should return it as is
* stopping a run interrupts the step, so a retry has to ignore `InterruptedException` as above, otherwise it tries again and the run goes on ; the same goes for a circuit breaker, which would count it as a failure
* a time limit can only interrupt an actor: one that ignores it is left running, possibly alongside its next attempt or after the end of the run

`with` is available on sources, pipes, joins and sinks.
As for generators and accumulators, what they do for an item can't be done twice: the call that may fail has to be in a step of its own, or be wrapped within the actor.

> 🚨 Only the step itself is called again, with the same input, and an input that was partially consumed stays that way.
> In `.open(FlowHttp.get(client)).pipe(this::readAll).with(retry::executeCallable)`, the second attempt would silently read what the first one left.
> Opening and reading have to be a single step for this to work.
