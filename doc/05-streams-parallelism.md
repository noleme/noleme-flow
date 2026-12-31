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
It has a single method, `next`, which returns what comes next:

| result             | meaning                                                                                       |
|--------------------|-----------------------------------------------------------------------------------------------|
| `Next.item(value)` | an item, which goes through the nodes of the stream                                           |
| `Next.skip()`      | nothing this time but the stream goes on, e.g. for a header line, or if nothing arrived yet   |
| `Next.stop()`      | nothing more in this run, although another one may have some, e.g. once a queue has been read |
| `Next.end()`       | nothing more, in this run or any other                                                        |
| `Next.restart()`   | go back to what isn't done, see [below](#starting-over-within-a-run)                          |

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
    public Next<Integer> next()
    {
        return this.current < this.end ? Next.item(this.current++) : Next.end();
    }
}
```

A generator is expected to be stateful, this is why flows accept a function creating it rather than the generator itself.
That function is called once per run, and calls to `next` never overlap, so there is no need for making your implementation thread-safe.
They may come from different threads though, so it shouldn't rely on thread-local state.

There are a few more things to know when writing one:
* after a skip, `next` is called again immediately ; a generator that has nothing to provide yet should wait for a moment before skipping, e.g. with the timeout of a poll, otherwise the runtime will spin
* in a pipeline, streams that relate to one another share a single thread, so the others wait along with it ; they then run for as long before it is called again, so the shorter the timeout, the sooner its next item is noticed
* an exception makes the run fail, whether it is thrown by `next` or by the function creating the generator
* an [interruption](/doc/03-control-flow-interruption.md#from-an-actor) is the same thing as `Next.stop()`, and the stream is empty if it comes from the function creating the generator
* the value of an item can be `null`, but `next` itself can't return `null`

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

...or it can be initiated from an existing node, in which case the function receives the output of the upstream node:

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

Flow.createPipeline(recipient).run().get(recipient); // 12
```

Without an argument, `accumulate` simply returns the collection of items.

Items are accumulated in the order in which they were generated, regardless of the runtime.

Accumulating is optional, a stream can also end with a `sink`.
If you're working with an unbounded stream you will want to do just that.

### Accumulating Item by Item

The accumulators above require all of the items to be held in memory until the stream ends.
If there are too many of them for that, `accumulate` can also add them up as they come, given what to start with and how to add an item to it:

```java
var totals = Flow
    .stream(() -> new LineGenerator(Files.newInputStream(path)))
    .pipe(Order::parse)
    .accumulate(HashMap<String, Long>::new, (perCustomer, order) -> {
        perCustomer.merge(order.customer(), order.amount(), Long::sum);
        return perCustomer;
    })
    .collect()
;
```

There are a few things to keep in mind:
* the first argument is called once per run, or once per item of the enclosing stream if there is one ; what it returns is also the result when there is no item
* what you're adding to is yours to modify, as in the example above: nothing else reads it before the stream ends, and two items are never added at the same time
* if adding an item is [interrupted](/doc/03-control-flow-interruption.md#interruption), that item is left out and the next ones are still added
* the `ParallelRuntime` adds items by batches of 16 or more, so a few dozens of them can be waiting in memory: if they are large, only keep what you need in a `pipe` beforehand
* if adding is slower than the rest, the stream waits for it
* as items are added in order, one that takes much longer than the next ones keeps these in memory until it is over

> 💡 If you only need to know that a stream is over, there is no need to accumulate it: use [`waitFor`](/doc/02-dag-building.md#waitfor) on its last step.

### Closing a Generator

If a generator is `AutoCloseable`, the runtime closes it once its stream is over, including when the run fails or is interrupted:

```java
public class LineGenerator implements Generator<String>, AutoCloseable
{
    private final BufferedReader reader;

    public LineGenerator(InputStream stream)
    {
        this.reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8));
    }

    @Override
    public Next<String> next() throws IOException
    {
        String line = this.reader.readLine();
        return line == null ? Next.end() : Next.item(line);
    }

    @Override
    public void close() throws IOException
    {
        this.reader.close();
    }
}
```

A few things to keep in mind:
* a generator owns what it closes, so the function creating it should be the one opening the resource: `Flow.stream(() -> new LineGenerator(Files.newInputStream(path)))` ; if it was opened outside of the function, the first run would close it for all the others
* what follows an accumulator runs once the generator is closed, so it can e.g. read a file that the generator completes as it closes ; the exception is a generator whose items have [callbacks](#knowing-when-an-item-is-done), as it is closed after them
* if closing fails, the run fails
* the run waits for `close`, so it has to return ; an interrupt doesn't reach it, unless it comes while the `PipelineRuntime` is closing, as this happens on the thread that called `run`

If the items of your stream have to open something themselves, have a look at [`open`](/doc/02-dag-building.md#open).

### Knowing When an Item Is Done

A generator reading from a queue typically needs to know when a message was handled, in order to acknowledge it.
This can be done by giving a callback to the item, with `onDone`:

```java
public class QueueGenerator implements Generator<Message>, AutoCloseable
{
    private final QueueClient queue;
    private final Queue<Message> done = new ConcurrentLinkedQueue<>();

    public QueueGenerator(QueueClient queue)
    {
        this.queue = queue;
    }

    @Override
    public Next<Message> next()
    {
        this.acknowledge();
        Message message = this.queue.receive(Duration.ofMillis(200)); // null if nothing arrived in time
        return message == null ? Next.skip() : Next.item(message).onDone(() -> this.done.add(message));
    }

    @Override
    public void close()
    {
        try (this.queue) {
            this.acknowledge();
        }
    }

    private void acknowledge()
    {
        for (Message message = this.done.poll(); message != null; message = this.done.poll())
            this.queue.acknowledge(message);
    }
}
```

The callback runs once, when the item and everything derived from it is done:

| the item                                                            | it is done                                                                                                        |
|---------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------|
| ran all of its steps, or was interrupted on the way                 | once its last step ended, and what it [opened](/doc/02-dag-building.md#open) is closed                            |
| went into an accumulator                                            | with the item of the enclosing stream, or at the end of the run if there is none                                  |
| gave the last value of a stream, for [others to read](#sofar)       | once a later value replaced it                                                                                    |
| is in a [window](/doc/09-time-and-windows.md), or kept for one      | once the result of the window is done, or once no window can need it any more                                     |
| was still held, or running, when the run ended or failed            | never: the callback doesn't run                                                                                   |

As a result, what isn't done is read again by the next run, provided that the source delivers it again.
Some items will then be handled twice, so writing the same result again has to be harmless: it can either replace the one that is there, or be ignored if there is one.
For the results of a window it has to be the latter, as [the first one is the complete one](/doc/09-time-and-windows.md#stopping-and-starting-again).

There are a few things to keep in mind:
* a callback has to be quick and thread-safe, as it runs on the runtime's own thread, possibly at the same time as `next` ; in the example above it only records the message, and the generator does the rest from `next` and `close`
* `close` is called after the last callback, and an exception thrown by a callback makes the run fail
* an item that always fails would make every run fail in turn, calling [`nonFatal`](/doc/03-control-flow-interruption.md#nonfatal) on the step that fails is a way out: the item is interrupted, hence done ; you can also send it to another queue with [`onError`](/doc/03-control-flow-interruption.md#onerror-experimental), in which case it is done once that queue has received it
* accumulating an endless stream keeps all of its items from being done until the run ends, you will want to end it with a `sink` instead

### Starting Over Within a Run

A source may take back what it gave: typically, a group of processes share the partitions of a topic, and when one of them comes or goes, the partitions are dealt again.
What was being read then belongs to another process, which starts from the first item that isn't done.

A generator can tell this by returning `Next.restart()`, in which case it also has to implement `Rewindable`:

```java
public class SharedGenerator implements Generator<Message>, Rewindable, AutoCloseable
{
    // ...

    @Override
    public Next<Message> next()
    {
        if (this.wasTakenBack)
            return Next.restart();
        Message message = this.partitions.poll(Duration.ofMillis(200));
        return message == null ? Next.skip() : Next.item(message).onDone(() -> this.done(message));
    }

    @Override
    public void rewind()
    {
        this.partitions.goBackToWhatIsNotDone();
        this.wasTakenBack = false;
    }
}
```

From there, the runtime does the following:
* the stream isn't asked for anything more, and neither are the ones it relates to with a join, a window or a `waitFor`
* the items that are running go through their remaining steps, whereas those that are waiting for another stream are dropped
* `rewind` is called on each of their generators, and the callbacks of the items that aren't done are forgotten
* the streams start again, with nothing in their windows

> 🚨 When streams that are joined share their source, any of them has to return `Next.restart()` if it is asked first, even if it gave nothing yet.
> If it returns `Next.skip()` until the other one has started over, the run can hang: a stream that is ahead isn't asked for anything until the ones it is joined with catch up.

The other streams of the flow aren't affected, and what was [opened](/doc/02-dag-building.md#open) for the run stays open.

This only loses nothing if everything that was dropped comes again, which is why the run fails in the following cases, the first two as soon as the generators are created:
* a stream that may start over is accumulated as a whole, as some of its items would count twice ; accumulating its [windows](/doc/09-time-and-windows.md) is fine
* it is joined with a stream whose generator isn't `Rewindable` ; reading the last value of such a stream with [`Window.soFar`](#sofar) is fine
* it starts over after a stream it is joined with has ended ; a generator should only end once the ones it shares its source with can't start over any more

> 💡 Most generators don't need any of this: a run that ends and [starts again](/doc/09-time-and-windows.md#stopping-and-starting-again) does the same thing, if it is fine for the whole flow to stop each time.

### Ending Early (Experimental)

A generator that reads from a queue keeps going until you [end the run](/doc/04-runtime-management.md#starting-a-run-experimental).
If it implements `Endable`, the runtime then calls its `end` method, and the generator can decide how to stop:

```java
public class QueueGenerator implements Generator<Message>, Endable, AutoCloseable
{
    private boolean isEnding;

    // ...

    @Override
    public void end()
    {
        this.isEnding = true;
    }

    @Override
    public Next<Message> next()
    {
        this.acknowledge();
        if (this.isEnding)
            return Next.stop();
        Message message = this.queue.receive(Duration.ofMillis(200));
        return message == null ? Next.skip() : Next.item(message).onDone(() -> this.done.add(message));
    }
}
```

`end` is called at most once, right before a call to `next` and from the same thread, so you don't have to synchronize anything.

A few things to keep in mind:
* if the generator holds items that it can't give back to its source, e.g. a batch of messages it has already received, it should provide all of them before it stops
* with `Next.stop()`, [windows that are still open](/doc/09-time-and-windows.md#stopping-and-starting-again) are left to the next run, whereas `Next.end()` closes them with the items they have so far
* a generator that isn't `Endable` keeps going until its last item, which is what you want for a file ; if there is no last item, its stream needs an [`until`](#until), otherwise you will have to interrupt the run
* `end` can't be called while `next` is waiting for an item, so `next` should use a short timeout
* if you can't set a timeout, have the generator read from a connection that was [opened](/doc/02-dag-building.md#ending-a-long-step-experimental) and implements `Endable`: the `end` method of an opened resource can be called at any time, so it can make `next` return
* if `end` throws an exception, the run fails

> 💡 If your generator wraps another one, it should only implement `Endable` if the other one does, and pass the call to `end` on to it.

### Streams Within Streams

A stream can be started from the items of another stream, in which case there is one such stream per item:

```java
var perDirectory = Flow
    .from(() -> directories)
    .stream(DirectoryGenerator::new)  // one item per directory
    .stream(FileGenerator::new)       // one item per file, in each directory
    .stream(LineGenerator::new)       // one item per line, in each file
    .pipe(String::length)
    .accumulate(Sums::of)             // once per file: the sum of its line lengths
    .accumulate(Sums::of)             // once per directory: the sum of its files
    .accumulate(List::copyOf)         // once per run: a list with one sum per directory
    .collect()
;
```

`accumulate` always closes the innermost stream, and its value goes on in the stream around it.

A node can only be joined with a node that runs in the same item, in an item around it, or outside of any stream.
In the example above, a line could be joined with the name of its file, but the items of two unrelated streams can't be joined: this makes the compilation throw a `CompilationException`.
The same goes for [`waitFor`](/doc/02-dag-building.md#waitfor).

## Endless Streams (Experimental)

A stream reading from a queue or a topic has no end of its own: its generator never returns `Next.end()`.
Two such streams can still be related: one can end another, or read its last value, and if their items have a time they can be joined with [windows](/doc/09-time-and-windows.md).

### `until`

`until` ends a stream once a node of another stream produces a value satisfying a predicate:

```java
var commands = Flow.stream(() -> new QueueGenerator(connect("commands")));

var saved = Flow
    .stream(() -> new QueueGenerator(connect("orders")))
    .until(commands, command -> command.text().equals("stop"))
    .pipe(Order::parse)
    .sink(database::save)
;

Flow.createPipeline(saved).run(); // returns once "stop" arrives
```

The generator isn't called again after that, items that were already generated go through all of their steps, and accumulators run with what they received.

> 🚨 `until` only ends the stream it is called on.
> Any other endless stream with a sink or an accumulator needs an `until` of its own, or the run will go on for as long as that stream does.
> If the two streams are related, a log tells which one is still running after a minute.

`until` can be called several times, in which case the first match ends the stream.
If its condition throws, the run fails.
The signal can also be a node of the same stream: `numbers.until(numbers, i -> i == 4)` runs item 4 to its end, and stops there.

### `soFar`

A `join` with `Window.soFar` pairs each item with the last value that a node of another stream has produced so far.
It is a good fit for settings that change now and then, when a slightly outdated value does no harm:

```java
var rates = Flow.stream(() -> new QueueGenerator(connect("rates"))).pipe(Rate::parse);

var saved = Flow
    .stream(() -> new QueueGenerator(connect("orders")))
    .pipe(Order::parse)
    .join(Window.soFar(rates), (order, rate) -> order.at(rate.orElse(Rate.DEFAULT)))
    .sink(database::save)
;
```

If you need the value that was the right one at the time of the item, or one value per key, see [the other ways of reading a single value](/doc/09-time-and-windows.md#a-single-value-latest-or-sofar).

There are a few things to keep in mind:
* the join never waits: it receives an `Optional`, which is empty as long as the other stream hasn't produced a value, or if the last one is `null`
* which value is the last one depends on how both streams advance, so two runs over the same items may differ
* an interrupted item leaves the previous value in place, and an item that ends late doesn't replace the value of a later one

### How Related Streams Run

* a stream that only serves others, like `commands` and `rates` above, needs no sink and doesn't have to be provided to `createPipeline` or `createParallel` ; it ends once every stream it serves has ended
* related streams are started once per run: starting one from the items of another stream makes the compilation throw a `CompilationException`
* with the `PipelineRuntime` they take turns, an item at a time, so a generator waiting for its next item delays the others and its timeout should be short
* a run ends once the calls to its generators have returned, so a generator that waits for a minute may delay the end of the run by as much

To stop a run from the outside without losing any item, launch it with [`start`](/doc/04-runtime-management.md#starting-a-run-experimental) and call `end`.

You can also interrupt the thread that called `run`: the nodes that are running get interrupted, and no other node starts.
Once everything is closed, `run` throws a `RunException`, and the interrupt flag of the thread is set again.

If an actor catches the `InterruptedException`, e.g. for logging it or trying again, it has to restore the flag by calling `Thread.currentThread().interrupt()`: without this, the `PipelineRuntime` can't know that it was interrupted, and moves on to the next node.
The run also waits for this actor to return, but you can interrupt the thread again if it doesn't: the actor will be interrupted again as well.

## Parallel Runtime

The `ParallelRuntime` runs any node that can satisfy its input at the same time as the others, without any change required on the flow.

It isn't always the faster one, as each item has to go back and forth between threads:
* start with the `PipelineRuntime`, which goes through hundreds of thousands of items per second, or millions if their steps are short
* switch to the `ParallelRuntime` if the steps wait, e.g. for a database or an API, or if each item takes a few hundred microseconds of computing or more
* it handles up to 60,000 to 100,000 items per second, and less with a `maxParallelism` of 1, e.g. 35,000 if they go through 3 steps: beyond that, an item should hold more work, e.g. a batch of lines instead of a single one

```java
/* These two sources don't depend on each other, so they will run at the same time */
var users = Flow.from(() -> List.of("alice", "bob"));
var scores = Flow.from(() -> List.of(12, 34));

var flow = users
    .join(scores, (u, s) -> u + " " + s)
    .sink(System.out::println)
;

Flow.createParallel(Concurrency.of(4), flow).run(); // at most 4 nodes at once
```

There is no default for the number of nodes that can run at once, you have to provide a `Concurrency`:
* `Concurrency.of(n)` for at most `n` nodes
* `Concurrency.Strategy.UNBOUNDED` for running every node that is ready, which suits actors that spend their time waiting
* `Concurrency.Strategy.PROCESSORS` for one node per available processor, which suits actors that spend their time computing
* `Concurrency.Strategy.HALF_PROCESSORS` for half of that, leaving some room for the rest of the application

Nodes run on virtual threads, the [advanced features section](/doc/07-advanced-features.md#custom-executor) describes how to provide an `ExecutorService` of your own.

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

Flow.createParallel(Concurrency.of(8), flow).run();
```

The two settings work together: the `Concurrency` determines how many actors can run at the same time across the whole graph, `setMaxParallelism` determines how many items a given stream can have in progress.
For a stream [within another one](#streams-within-streams), this applies to each instance of the stream.
The latter has no effect on the `PipelineRuntime`.

### Keeping Items in Order

With several items in progress, nothing says which one ends first.
When the order matters for some of them, e.g. the events of a same customer, `setMaxParallelism` accepts a second argument which tells the key of an item:

```java
var flow = Flow
    .stream(() -> new QueueGenerator(connect("orders")))
    .setMaxParallelism(8, Message::customer) // up to 8 customers at the same time, each of them in order
    .pipe(Order::parse)
    .sink(database::save)
;
```

Items with the same key go through the stream one at a time, in the order they were generated, while the ones with other keys run beside them.
An item that waits for its turn doesn't take the place of another, so a customer with a lot of orders doesn't slow the others down.
There is a limit to this: once 16 items per unit of parallelism are waiting, the generator isn't called until some of them have gone through.

There are a few things to know about keys:
* an item whose key is `null` doesn't have one, and never waits for its turn
* a key can't be an array, as it would only be equal to itself
* for a stream within another one, each instance of the stream has its own keys

If the stream [has a time](/doc/09-time-and-windows.md), its items tell it without waiting for their turn, and so do the steps before `timed`.
Its `timed` should typically come first, and anything that depends on the order after it.
The items produced by a `join` with a window keep the key of their left side, in the order the matches are found.
An item that waits for another stream lets the next ones with the same key go on in the meantime, up to the step where it waits: they go through it in order.

> 💡 This only orders the items of a single run: after a restart, a generator typically provides again those that weren't [done](#knowing-when-an-item-is-done).

### Things to Keep in Mind

* actors can be called from several threads: nothing special is needed if they are stateless, otherwise they need to be thread-safe
* actors must not modify the values they receive, as several nodes may be reading the same instance ; the exception is what an accumulation [adds its items to](#accumulating-item-by-item)
* items of a stream can end in a different order than the one they were generated in, unless [they have the same key](#keeping-items-in-order), although an accumulator will receive them in the right one
* an actor that blocks (e.g. waiting on an HTTP response) counts as a running node, so I/O-heavy flows will typically need a larger `Concurrency` than the number of processors
