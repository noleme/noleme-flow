# Time & Windows (Experimental)

The items of a stream often tell when they happened: a sale, a temperature reading, a payment.
`timed` tells the flow about that time, and a `Window` makes use of it, either for adding up what happened within an hour, or for relating the items of two streams, such as orders and their payments.

Only the items' own time counts, not the moment they are processed: a job that goes through yesterday's sales today gives yesterday's totals.

If a stream has an end and fits in memory, you probably don't need any of this: [accumulate it](/doc/05-streams-parallelism.md#accumulating), and work on the collection.

The examples below read from queues, using the `QueueGenerator` described in [Streams & Parallelism](/doc/05-streams-parallelism.md#knowing-when-an-item-is-done), but any generator will do.

## One Stream: Sales per Hour

```java
var totals = Flow
    .stream(() -> new QueueGenerator(connect("sales"))).name("sales")
    .pipe(Sale::parse)
    .timed(Sale::at, Watermarks.bounded(Duration.ofMinutes(1)))
    .accumulate(Window.tumbling(Duration.ofHours(1)), Total::of) // Total.of(Instant hour, Collection<Sale> sales)
    .sink(database::insertIfAbsent)
;
```

There are two things to look at here:
* `timed` receives the time of an item, and how far out of order items may come ; here, up to a minute
* `accumulate` receives a window, and as a result yields one value per hour as soon as that hour is over, where a plain `accumulate` waits for the end of the stream

The stream is considered to have reached the highest time it has seen, minus the minute we allowed: this is its watermark.
With the following sales, in the order they arrive:

| Sale | Amount | What happens |
|---|---|---|
| 09:10:00 | 1 | goes into the window of 9:00 |
| 10:00:30 | 10 | goes into the window of 10:00 ; the previous one stays open, as a sale of 9:59 could still come |
| 09:59:50 | 100 | goes into the window of 9:00 |
| 10:02:00 | 1000 | the stream has reached 10:01, the window of 9:00 closes with a total of 101 |
| 09:59:00 | 10000 | is late, and left out |

> 🚨 A window closes because a later item has come, the runtime doesn't look at the clock.
> The last hour before a shop closes is only given when the first sale of the next morning comes in.
> If this is a problem, have your generator produce an item of its own every minute or so, and leave it out right after `timed` with an [`interruptIf`](/doc/03-control-flow-interruption.md).

> 🚨 A single item from the future makes every item that follows late.
> If you don't trust the clocks your items come from, leave those out *before* `timed`, e.g. with `.interruptIf(sale -> sale.at().isAfter(Instant.now().plus(tolerance)))`.

> 🚨 A stream has a single watermark, so a generator that reads from several places at once, e.g. the partitions of a topic, should provide the oldest item first and wait for the ones that are slow to answer.
> Otherwise, the first partition to answer after a pause takes the stream ahead, and the items of the others are late.

## Two Streams: Too Hot, Unless Under Maintenance

Here, we want to be alerted when a machine is too hot, unless someone is working on it:

```java
var lateness = Watermarks.bounded(Duration.ofSeconds(10)).idleAfter(Duration.ofMinutes(1));

var maintenance = Flow
    .stream(() -> new QueueGenerator(connect("maintenance"))).name("maintenance")
    .pipe(Maintenance::parse)
    .timed(Maintenance::at, lateness)
;

var alerts = Flow
    .stream(() -> new QueueGenerator(connect("readings"))).name("readings")
    .pipe(Reading::parse)
    .timed(Reading::at, lateness)
    .interruptIf(reading -> reading.degrees() < 90)
    .join(
        Window.before(Duration.ofHours(12), maintenance).latest().on(Reading::machine, Maintenance::machine),
        Alert::new // new Alert(Reading reading, Optional<Maintenance> maintenance)
    )
    .interruptIf(Alert::isExpected)
    .sink(pager::send)
;
```

The window reads as a sentence:
* `before` looks at what `maintenance` has in the 12 hours before the reading, up to the time of the reading itself
* `latest` only keeps the last one, if there is any
* `on` only considers those of the same machine

The join waits for `maintenance` to reach the time of the reading, so that the result doesn't depend on which of the two queues is read faster.
This is also why it has an `idleAfter`: there may be no maintenance for days, and readings shouldn't wait for as long.

## Something That Didn't Happen: Unpaid Orders

An `after` window looks the other way.
Here, we want to send a reminder for the orders that haven't been paid within 30 minutes:

```java
var reminders = orders
    .join(
        Window.after(Duration.ofMinutes(30), payments).latest().on(Order::id, Payment::order),
        Outcome::new // new Outcome(Order order, Optional<Payment> payment)
    )
    .interruptIf(Outcome::isPaid)
    .sink(mailer::remind)
;
```

Each order goes through the join once, as soon as `payments` is past its 30 minutes, whether there was a payment or not.
If there are few payments, give their time an [`idleAfter`](#quiet-streams): once they are quiet, the 30 minutes are told by the orders that follow, or by the clock if there are none.

Without the `latest`, we get the other half of the story, with one result for each payment of an order and none for the orders without any:

```java
orders
    .join(Window.after(Duration.ofMinutes(30), payments).on(Order::id, Payment::order), Paid::new)
    .sink(shipping::prepare)
;
```

## Picking the Right Operation

| You need | Use | It yields |
|---|---|---|
| totals for each hour | `x.accumulate(Window.tumbling(size), f)` | one item per window that isn't empty |
| every match | `x.join(window.on(…), f)` | one item per match, in a stream of its own |
| all the matches at once, as a list | [`x.join(window.all().on(…), f)`](#all-the-matches-of-an-item-at-once-all) | one item per item of `x` |
| the last match, or whether there is one | `x.join(window.latest().on(…), f)`, or [one of its variants](#a-single-value-latest-or-sofar) | one item per item of `x` |
| the other stream to be done with its own work first | `x.waitFor(window)` | the items of `x` |

In all of these except for the totals, `window` is one of:
* `Window.before(distance, other)`, from `distance` before the item up to its time
* `Window.after(distance, other)`, from the item's time up to `distance` after it
* `Window.within(distance, other)`, which is both

`waitFor` is useful when the other stream has a side effect you rely on.
For instance, `reports.waitFor(Window.after(Duration.ofMinutes(5), saved))`, where `saved` is the sink of the payments, only lets a report through once every payment up to 5 minutes after it has been saved.
A join doesn't need one: it already waits for what its window needs.

> 💡 `waitFor(node)` waits for a node to complete, except between two timed streams, where it waits for the other stream to reach the time of the item.

An item that comes late has no match, and with `all`, `latest` or `soFar` it may miss a value that isn't kept any more.

The results have a time as well, and can go through other windows: a match takes the later of its two times, and a total takes the end of its window.

> 🚨 The Java compiler accepts keys of different types, but a `Long` never equals a `String`.
> If nothing matches, the number of unmatched items at the end of the run in the [log](#what-the-log-says) should give it away.
> It doesn't count those of `all`, `latest` and `soFar`, whose results would all come without a match.

### All the Matches of an Item at Once: `all`

A join gives its matches one by one, as soon as each is found.
With `all`, an item waits until the other stream is past its window, and gets all of them at once:

```java
var baskets = orders
    .join(
        Window.after(Duration.ofMinutes(10), lines).all().on(Order::id, Line::order),
        Basket::new // new Basket(Order order, List<Line> lines)
    )
;
```

There is one result per order, with an empty list if it has no lines.
The list is in order of time, so its last element is the one that `latest` would have given.

It also helps when what matters is how many there are, e.g. for finding out who failed to log in three times within 5 minutes:

```java
var alerts = logins
    .join(
        Window.before(Duration.ofMinutes(5), sameLogins).all().on(Login::user, Login::user),
        Attempts::new // new Attempts(Login login, List<Login> all)
    )
    .interruptIf(attempts -> attempts.all().size() < 3)
    .sink(security::alert)
;
```

A stream can't be related to itself, so `sameLogins` reads the same topic, using a generator of its own.
The login itself is in the list, since the window goes up to its own time.

### A Single Value: `latest` or `soFar`

There are four ways of joining an item with a single value of another stream, depending on whether it has to wait, and on how far to look:

| | `latest` waits until the other stream is past the window | `soFar` takes what has arrived, and never waits |
|---|---|---|
| the last value of its key, up to some distance | `window.latest().on(…)` | `window.soFar().on(…)` |
| the last value of all, however old | `Window.latest(node)` | [`Window.soFar(node)`](/doc/05-streams-parallelism.md#sofar) |

They all give one result per item, with an `Optional` that is empty if there is no such value.
Which one to pick depends on what a wrong answer costs:
* `window.latest().on(…)` for a value that has to be the right one, such as the payment of an order
* `Window.latest(node)` for a value that applies until the next one, such as an exchange rate: an order gets the one that was in force at its own time
* `window.soFar().on(…)` for a value that is only useful right away, such as the last known position of a vehicle, provided that it's recent enough
* `Window.soFar(node)` for settings, when a slightly outdated value does no harm ; it is the only one that doesn't need any `timed`

```java
var priced = orders
    .join(Window.latest(rates), (order, rate) -> order.at(rate.orElse(Rate.DEFAULT)))
;

var dispatched = requests
    .join(
        Window.before(Duration.ofMinutes(10), positions).soFar().on(Request::vehicle, Position::vehicle),
        Dispatch::new // new Dispatch(Request request, Optional<Position> position)
    )
;
```

With `soFar`, two runs over the same items may give different results, as it depends on which stream is read faster.

> 🚨 With `latest`, an item waits until the other stream has reached its time.
> If the rate changes once a month, that may be a month: give the time of `rates` an [`idleAfter`](#quiet-streams).

## Quiet Streams

A stream that waits for another waits for as long as it takes, which may be forever if a queue is empty.
With `idleAfter`, a stream that hasn't produced anything for that long stops holding the others back, until it produces something again.

This says that nothing older is about to come, it doesn't tell the future: with an `after` or a `within` window, an item still waits until that much time went by.
What tells it is how far both streams are, and for how long they have been quiet.
Once the item's own stream is over, it doesn't wait any longer.

There are a few things to consider when choosing it:
* it should be longer than the time it takes for your generator to connect and receive its first item, otherwise the other streams start without it
* items that arrive after a quiet time may be late for the streams that went on without them
* on the serial runtime, a stream is also quiet while the steps of the others are running
* with a `maxParallelism` of 1, a generator that is waiting for its next item takes the only place there is, so an item that is done waiting for another stream only goes on once the generator has answered: it should return `Next.skip()` after a short while, or the stream should have a `maxParallelism` of 2
* it doesn't close the windows of an `accumulate`, only a later item does

> 💡 If only a few items of a stream are of interest, filter them *after* `timed`: the ones you leave out still tell how far the stream has got.

## What Is Kept in Memory

The runtime keeps an item for as long as a window may need it, and discards it afterwards.
In a join that gives every match, the stream that is ahead isn't read any further than what the other one can match, which means that catching up on a day's worth of items doesn't load a day's worth of items.
With `latest` and `soFar`, what is kept is one value per key, along with those that the other stream hasn't reached yet.
With `all`, everything in the window is.
In all three cases, the stream they look into can be further ahead, by up to 10,000 items, as it often has work of its own to do.

> 🚨 A stream that is held back doesn't do its own work either, e.g. saving the payments that orders look into.
> If one of the two may have nothing to say for a while, give its time an [`idleAfter`](#quiet-streams), so that the other one goes on without it.

> 🚨 With `soFar`, a stream is only held back while the other one has items to give, as waiting for it would make the values older.
> If the other one is quiet and has no `idleAfter`, everything that is read in the meantime is kept.

As a result, the distance of a window is what determines its cost: with a year, a year of items is kept, and none of these is [done](/doc/05-streams-parallelism.md#knowing-when-an-item-is-done) until then.
They are also read again each time the flow starts, which takes a minute or so for a few million items.
If your items are large, they can be [stored outside of the heap](/doc/04-runtime-management.md#storing-values-outside-of-memory-experimental).

## Stopping, and Starting Again

What happens to windows that are still open, and to items that are still waiting, depends on how a stream ends:

| The stream ends with | Open windows and waiting items | The next run |
|---|---|---|
| `Next.end()` | are given as they are, nothing else will ever come | goes on from there |
| `Next.stop()` | are given if the other streams can still provide what's missing, or else dropped | reads what was dropped again |
| `Next.restart()` | are dropped | isn't needed: [the same run](/doc/05-streams-parallelism.md#starting-over-within-a-run) reads what was dropped again |
| `until(…)` | are dropped | reads what was dropped again |
| a failure of the run | are dropped | reads everything that wasn't done again |

This relies on the generator reading again what wasn't [done](/doc/05-streams-parallelism.md#knowing-when-an-item-is-done), as our `QueueGenerator` does.
A job that runs every hour on a queue should use `Next.stop()` once it has caught up: with `Next.end()`, it would give a partial total for the current hour.

> 🚨 After a restart, a window may be given a second time, with only some of its items.
> The first result is the complete one, so insert it if it's absent, and never replace it.

> 🚨 If several processes share the partitions of a topic, each of them gives a total of its own partitions.
> Use both the window and the partition as the key, or the first total would hide the others.

> 🚨 If a condition follows the total, e.g. an alert below 100, write the total first, or the partial one may raise the alert.

> 🚨 Two streams that look into each other with `latest` can miss a value after a restart, on the parallel runtime: an item that is read again may look for one that was already done.
> Look into only one of the two, or use a join that gives every match.

This happens because items come out of order: if a sale of 10:00 came before one of 9:59, stopping before 11:00 leaves the first one to be read again, and the other one with it.
Also, a lookup kept in memory by your own actors starts empty again, while the items it was made from may be done.

> 💡 If a flow is restarted automatically, wait for a bit in between, and have someone told after a few attempts.
> Each run starts by reading again what wasn't done, so a flow that fails before it gets through that never makes any progress.

### Stopping from the Outside

A run that was launched with [`start`](/doc/04-runtime-management.md#starting-a-run-experimental) can be ended at any time:

```java
var run = Flow.createParallel(Concurrency.of(8), totals, alerts).start();

Runtime.getRuntime().addShutdownHook(new Thread(() -> run.end(Duration.ofSeconds(20))));
```

Generators that implement [`Endable`](/doc/05-streams-parallelism.md#ending-early-experimental) then stop, typically by returning `Next.stop()`.
The items they have already provided are processed, except for the ones that are dropped as described in the table above, which the next run will read again.

> 🚨 Be careful if you join the lines of a file with a stream that stops this way.
> The lines that are still waiting for that stream are dropped, but the run succeeds, so an incomplete result can easily be mistaken for a complete one.
> This doesn't happen with [`soFar`](/doc/05-streams-parallelism.md#sofar), which never waits for the other stream.

If the generator of an endless stream isn't `Endable`, ending the run doesn't stop it, so the stream needs its own [`until`](/doc/05-streams-parallelism.md#until).
A typical signal is a small stream around a `CountDownLatch`:

```java
var stopping = new CountDownLatch(1);
var signal = Flow.stream(() -> () -> stopping.await(100, TimeUnit.MILLISECONDS) ? Next.item(true) : Next.skip());

var totals = Flow
    .stream(() -> new QueueGenerator(connect("sales"))).name("sales")
    .until(signal, _ -> true)
    .pipe(Sale::parse)
    // ...
;
```

On the `PipelineRuntime`, the time spent waiting for the signal is time that the other streams don't have: if they are busy, `stopping.getCount() == 0` tells the same without waiting.

From there, a shutdown hook can call `stopping.countDown()`, then wait for `run` to return, as the JVM exits as soon as its hooks are done.

## Testing

A list is enough for testing a flow, there is no need for a queue, nor for waiting:
* a generator that returns `Next.end()` after its last item closes every window, which gives you everything the flow has to say
* a generator that returns `Next.stop()` instead shows what the flow doesn't say yet
* `idleAfter` is the only part that looks at the clock, and both `PipelineOptions` and `ParallelOptions` have a `withClock` for providing your own

```java
var now = new AtomicReference<>(Instant.parse("2026-12-22T10:00:00Z"));
var options = new PipelineOptions().withClock(now::get);

Flow.createPipeline(options, alerts).run(); // the test moves the clock, e.g. from its generator
```

## What the Log Says

Mistakes about time don't make a flow fail, they make it wait or leave things out.
The runtime tells about it through SLF4J, at most once a minute for each stream, using the names you gave to your streams or else the line that created them:

| Level | When |
|---|---|
| `WARN` | items are late, with their number and the time of the last one |
| `WARN` | a stream hasn't been read for a minute, with the name of the one it waits for |
| `INFO` | a stream is quiet, and the others go on without it |
| `INFO` | a stream is still running a minute after a related one was told to end, typically because it lacks an `until` |
| `INFO` | the streams are over, with the number of items that were late, unmatched or dropped, and how many were kept at most |

A late item runs through its other steps as usual, but there is no way of getting only the late ones at the time of this writing.

## What Isn't Covered

* relating a stream to itself, although [reading it twice](#all-the-matches-of-an-item-at-once-all) does the job
* sessions, i.e. windows that end once nothing has come for some time
* merging two streams into a single one
* windows in local time: they start at multiples of their size since 1970-01-01T00:00Z, so a window of a day is a UTC day
