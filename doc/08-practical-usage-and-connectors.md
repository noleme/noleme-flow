# Practical Usage & Connectors

`noleme-flow` only provides the means for building and running a graph, it doesn't come with any actor.
You can write your own, and for common use cases there is a good chance that [`noleme-flow-connectors`](https://github.com/noleme/noleme-flow-connectors) already has what you need.

## Connectors

The `noleme-flow-connectors` repository is made up of several libraries, which can be added individually:

| library                              | description                                                                                         |
|--------------------------------------|-----------------------------------------------------------------------------------------------------|
| `noleme-flow-connect-commons`        | files, JSON and other formats, text, gzip, HTTP, `Generator` implementations                        |
| `noleme-flow-connect-s3`             | the objects of Amazon S3, and of compatible stores                                                  |
| `noleme-flow-connect-kafka`          | reading topics as streams, and sending records                                                      |
| `noleme-flow-connect-jdbc`           | querying and writing SQL databases                                                                  |
| `noleme-flow-connect-tablesaw`       | tables, with [Tablesaw](https://github.com/jtablesaw/tablesaw)                                      |
| `noleme-flow-connect-dflib`          | tables, with [DFLib](https://dflib.org)                                                             |
| `noleme-flow-connect-archive`        | the files of a tar or a zip                                                                         |

> 🚨 This page is about version `0.9` of the connectors. Version `0.8` relies on `noleme-flow` `0.18.x`, and doesn't work with `0.19`.

The repository's [documentation](https://github.com/noleme/noleme-flow-connectors#iv-documentation) has a page for each of them.

## Example: from an HTTP API to a CSV File

The goal of this example is to have a flow for:
* fetching a CSV report from an HTTP API
* filtering its content
* writing the result to another CSV file

First, we'll need the `commons` and `tablesaw` libraries:

```xml
<dependency>
    <groupId>com.noleme</groupId>
    <artifactId>noleme-flow-connect-commons</artifactId>
    <version>${noleme-flow-connectors.version}</version>
</dependency>
<dependency>
    <groupId>com.noleme</groupId>
    <artifactId>noleme-flow-connect-tablesaw</artifactId>
    <version>${noleme-flow-connectors.version}</version>
</dependency>
```

Then, the flow itself is a matter of putting the pieces together:

```java
var report = Input.key(URI.class);
var client = HttpClient.newHttpClient();

var flow = Flow
    .from(report)
    .open(FlowHttp.get(client)) // sends the request, and returns the body as an InputStream, which the runtime closes
    .pipe(FlowTablesaw.readCsv(Map.of("revenue", LONG))) // the other columns are strings
    .pipe(table -> table.where(table.longColumn("revenue").isGreaterThan(1000)))
    .pipe(FlowTablesaw.writeCsv())
    .join(Flow.from(() -> Path.of("high-revenue.csv")), FlowFile.write())
    .collect()
;
```

Now, we can run it with an actual address:

```java
var input = Input.of(report, URI.create("https://my-api.com/report.csv"));

Flow.createPipeline(flow).run(input);
```

### Making It Reusable

If several reports share the same processing, we can extract it as a [slice](/doc/06-flow-slices.md):

```java
static final Slice<FlowOut<InputStream>, FlowOut<Table>> REVENUE_BY_CATEGORY = Slice.of(upstream -> upstream
    .pipe(FlowTablesaw.readCsv(Map.of("revenue", LONG)))
    .pipe(table -> table.summarize("revenue", sum).by("category"))
    .pipe(table -> table.sortDescendingOn("Sum [revenue]"))
);
```

From there, it can be used with any source of `InputStream`, like a local file:

```java
var flow = Flow
    .from(() -> Path.of("data/report.csv"))
    .open(Files::newInputStream)
    .pipe(REVENUE_BY_CATEGORY)
    .pipe(FlowTablesaw.writeCsv())
    .join(Flow.from(() -> Path.of("revenue-by-category.csv")), FlowFile.write())
    .collect()
;
```

### Handling Several Sources

Now, let us say we have a list of reports to go through, and we don't want an unavailable one to prevent the others from being processed.

This is a good fit for a stream, along with [`nonFatal`](/doc/03-control-flow-interruption.md#nonfatal):

```java
/* Given a list of addresses */
var recipient = Flow
    .from(() -> addresses)
    .stream(IterableGenerator::new).setMaxParallelism(4)
    .open(FlowHttp.get(client)).nonFatal(letter -> logger.warn("Could not fetch {}: {}", letter.value(), letter.cause().getMessage()))
    .pipe(REVENUE_BY_CATEGORY)
    .accumulate(tables -> tables.stream().reduce(Table::append).orElseThrow())
    .collect()
;

Table table = Flow.createParallel(Concurrency.of(4), recipient).run().get(recipient);
```

Up to 4 reports will be fetched and processed at the same time, and the ones that couldn't be fetched are left out of the result.
