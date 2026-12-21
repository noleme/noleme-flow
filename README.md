# Noleme Flow

[![Maven Build](https://github.com/noleme/noleme-flow/actions/workflows/maven-build.yml/badge.svg?branch=master)](https://github.com/noleme/noleme-flow/actions/workflows/maven-build.yml)
[![Maven Central Version](https://img.shields.io/maven-central/v/com.noleme/noleme-flow)](https://central.sonatype.com/artifact/com.noleme/noleme-flow)
[![javadoc](https://javadoc.io/badge2/com.noleme/noleme-flow/javadoc.svg)](https://javadoc.io/doc/com.noleme/noleme-flow)
[![coverage](https://codecov.io/gh/noleme/noleme-flow/branch/master/graph/badge.svg?token=Y9FD38RLDE)](https://codecov.io/gh/noleme/noleme-flow)
![GitHub](https://img.shields.io/github/license/noleme/noleme-flow)
[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fnoleme%2Fnoleme-flow.svg?type=shield)](https://app.fossa.com/projects/git%2Bgithub.com%2Fnoleme%2Fnoleme-flow?ref=badge_shield)

This library provides features enabling DAG structuring of data processing programs such as ETLs.

_Note (2025-12): Looking back on this project, I remain convinced that there are quite a few "nuggets of truth" in this library's design ; I got bogged down when attempting to fix some of its core internals, but its composition model is still something I find myself longing for in most of my projects. I plan to restore it and work on its shortcomings in a hopefully not too far future, possibly by relying on concurrency APIs provided by newer JDKs, and most likely with a more marked focus on observability features_

## I. Installation

The library requires Java 25+, in order to use it, add the following in your `pom.xml`:

```xml
<dependency>
    <groupId>com.noleme</groupId>
    <artifactId>noleme-flow</artifactId>
    <version>0.19.0</version>
</dependency>
```

If you need to stay on an older JDK, the `0.18.x` versions work with Java 11 and above.

## II. Notes on Structure and Design

The core idea behind this library is to structure the program as a DAG of "actions" to perform, then compile that graph into concrete runnable instance which properties will depend on the implementation.
 
These actions can be of three different types, mirroring an ETL process:

* `Extractor` for introducing data into the flow, they would typically be connectors for a variety of data sources 
* `Transformer` for manipulating data and returning an altered version of it, or new data inferred from the input (along with its `BiTransformer` variant, for joining two flows)
* `Loader` for dumping data out of the flow

Additionally, there are two actions related to stream flows:

* `Generator` for gradually introducing data into the flow, they can be iterating through a `Collection`, reading off an `InputStream` or generating data on-the-fly
* `Accumulator` for doing the reverse operation, they accumulate all outputs from a stream flow and continue with a standard (ie. non-stream) flow

Once a DAG has been defined, it can be compiled into a runnable instance, a `FlowRuntime`.

At the time of this writing, there are two available implementations:

* the serial `PipelineRuntime` which will run one node after another, making sure each one can satisfy its input ; it is created with `Flow.createPipeline`
* the parallel `ParallelRuntime` which will attempt to run any node that can satisfy its input in a parallel fashion, on virtual threads by default ; it is created with `Flow.createParallel`

Once a `FlowRuntime` has been produced, we can simply `run` it, as many times as needed.

More details on these concepts can be found in the [documentation](#iv-documentation).

## III. Usage

First, let us start by the end and have a look at what it can look like "in practice".

Starting with a CSV located at `data/my.csv` such that:

```csv
key,value,metadata,flag
0,234,interesting,false
1,139,not_interesting,false
3,982,interesting,true
4,389,interesting,false
5,093,not_interesting,false
```

Below is a flow that will leverage [tablesaw](https://github.com/jtablesaw/tablesaw) for transforming this local CSV, perform some transformations, and dump it back on the filesystem.

```java
var flow = Flow
    .from(() -> Path.of("data/my.csv"))
    .open(Files::newInputStream) // the runtime closes it
    .pipe(FlowTablesaw.readCsv(Map.of("flag", BOOLEAN))) // the other columns are strings
    .pipe(table -> table.where(t -> t.stringColumn("metadata").isEqualTo("interesting")))
    .pipe(table -> table.where(t -> t.booleanColumn("flag").isFalse()))
    .pipe(FlowTablesaw.writeCsv())
    .join(Flow.from(() -> Path.of("data/my-filtered.csv")), FlowFile.write())
    .collect()
;
```

The overarching goal for `noleme-flow` is to have a simple yet flexible API that can enable both:
* simplistic scenarios like this one, where ease of use and not being locked-in by a heavy ecosystem is paramount: `noleme-flow` aims to remain first and foremost a lightweight library enabling quick drafts
* intermediate and complex scenarios joining multiple data-sources where `noleme-flow`'s main goal shifts towards enabling better code reuse, with the help of [noleme-vault](https://github.com/noleme/noleme-vault) for configuration management, by making it easy to bundle flow sequences for reuse into larger flow graphs 

Implementations mentioned above can be found over at [noleme-flow-connectors](https://github.com/noleme/noleme-flow-connectors).

Going back, here is a very basic example of pipeline we could create:

```java
/* We initialize a flow */
var flow = Flow
    .from(() -> 1)
    .pipe(i -> i + 1)
    .pipe(i -> i * 2)
    .sink(System.out::println)
;

/* We run it as a Pipeline */
Flow.createPipeline(flow).run();
```

Which, upon running should print `4`.

Another example:

```java
/* We initialize a flow */
var flow = Flow
    .from(() -> 2)
    .pipe(i -> i * 2)
;

/* We branch the flow in two branches */
var branchA = flow.pipe(i -> i * i);
var branchB = flow.pipe(i -> i * 5);

/* We join the two branches and collect the end result */
var recipient = branchA
    .join(branchB, Integer::sum)
    .pipe(i -> i * 2)
    .collect()
;

var output = Flow.createPipeline(flow).run();

System.out.println(output.get(recipient));
```

Upon running this should print `72` (`2*(((2*2)^2)+((2*2)*5))`).

Now a final example with a stream flow going on:

```java
/* Let's have a "standard" flow doing its thing */
var branch = Flow
    .from(() -> 2)
    .pipe(i -> i + 1)
;

/* Create a "stream" flow from a list of integers  */
var flow = Flow
    .from(() -> List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9))
    .stream(IterableGenerator::new)
    .pipe(i -> i * i)
    .join(branch, (f, b) -> f * b) /* All values in the main flow will be multiplied by the output from the branch flow */
    .accumulate(values -> values.stream() /* Once the generator is exhausted and all stream nodes have run, we gather the output integers and sum them ; note that accumulation is optional (you could also end the stream with a sink) */
        .reduce(Integer::sum)
        .orElseThrow(() -> new AccumulationException("Could not sum data."))
    )
    .pipe(i -> i + 1) /* After the accumulation step, the flow is back to being a "standard" flow so we can queue further transformations */
    .sink(System.out::println)
;

Flow.createPipeline(flow).run();
```

Upon running this should print `856`.

Note that `noleme-flow` itself doesn't provide any `Generator` implementation, but the `IterableGenerator` class mentioned above is part of the `noleme-flow-connect-commons` library ([over there](https://github.com/noleme/noleme-flow-connectors)).

## IV. Documentation

A more thorough look at the library's features can be found in the following documentation sections:

* [Design & Composition](doc/01-design-and-composition.md)
* [Building your Flow DAG](doc/02-dag-building.md)
  * [Introducing Data](doc/02-dag-building.md#introducing-data)
  * [Transforming and Dumping Data](doc/02-dag-building.md#transforming-and-dumping-data)
  * [Branching and Joining](doc/02-dag-building.md#branching-and-joining)
  * [Opening Resources](doc/02-dag-building.md#opening-resources)
* [Control-flow & Interruption](doc/03-control-flow-interruption.md)
  * [Interruption](doc/03-control-flow-interruption.md#interruption)
  * [Error Handling](doc/03-control-flow-interruption.md#error-handling)
* [Runtime Management](doc/04-runtime-management.md)
  * [Running a Flow](doc/04-runtime-management.md#running-a-flow)
  * [Input](doc/04-runtime-management.md#input)
  * [Output](doc/04-runtime-management.md#output)
  * [Storing Values Outside of Memory](doc/04-runtime-management.md#storing-values-outside-of-memory-experimental)
* [Streams & Parallelism](doc/05-streams-parallelism.md)
  * [Streams](doc/05-streams-parallelism.md#streams)
  * [Endless Streams](doc/05-streams-parallelism.md#endless-streams-experimental)
  * [Parallel Runtime](doc/05-streams-parallelism.md#parallel-runtime)
* [Flow Slices](doc/06-flow-slices.md)
* [Advanced Features](doc/07-advanced-features.md)
* [Practical Usage & Connectors](doc/08-practical-usage-and-connectors.md)
* [Time & Windows](doc/09-time-and-windows.md)

The decisions behind the library's design are documented as [Architecture Decision Records](adr/README.md).

## V. Dev Installation

This project will require you to have the following:

* Java 25+
* Git (versioning)
* Maven (dependency resolving, publishing and packaging) 


## License
[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fnoleme%2Fnoleme-flow.svg?type=large)](https://app.fossa.com/projects/git%2Bgithub.com%2Fnoleme%2Fnoleme-flow?ref=badge_large)
