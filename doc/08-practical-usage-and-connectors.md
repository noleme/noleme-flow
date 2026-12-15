# Practical Usage & Connectors

`noleme-flow` only provides the means for building and running a graph, it doesn't come with any actor.
You can write your own, and for common use cases there is a good chance that [`noleme-flow-connectors`](https://github.com/noleme/noleme-flow-connectors) already has what you need.

## Connectors

The `noleme-flow-connectors` repository is made up of several libraries, which can be added individually:

| library                              | description                                                                                         |
|--------------------------------------|-----------------------------------------------------------------------------------------------------|
| `noleme-flow-connect-commons`        | `Generator` implementations, filesystem access, JSON/YAML parsing                                   |
| `noleme-flow-connect-http`           | HTTP sources, relying on `java.net.http.HttpClient`                                                 |
| `noleme-flow-connect-tablesaw`       | reading, writing and manipulating [tablesaw](https://github.com/jtablesaw/tablesaw) dataframes      |
| `noleme-flow-connect-archive`        | manipulating file archives                                                                          |
| `noleme-flow-connect-aws`            | manipulating files on AWS S3                                                                        |
| `noleme-flow-connect-jsoup`          | extracting data from HTML documents with [jsoup](https://jsoup.org)                                 |
| `noleme-flow-connect-kafka`          | Kafka consumers and producers                                                                       |
| `noleme-flow-connect-text`           | text manipulation, basic tokenization                                                               |
| `noleme-flow-connect-bitey-dataframe`| manipulating Bitey dataframes                                                                       |
| `noleme-flow-connect-etl`            | a base class for packaging a flow along with its compiler                                           |

> 🚨 At the time of this writing, the published connectors (`0.8.3`) rely on `noleme-flow` `0.18.x`, and don't work with `0.19`.
> The examples below show what flows look like with the current API, they will require the next version of the connectors.

They stand at various maturity levels and some are still experimental, the repository's [README](https://github.com/noleme/noleme-flow-connectors#ii-notes-on-structure-and-design) has more details on that.

## Example: from an HTTP API to a CSV File

The goal of this example is to have a flow for:
* fetching a JSON report from an HTTP API
* filtering its content
* writing the result as a CSV file

First, we'll need the `http` and `tablesaw` libraries:

```xml
<dependency>
    <groupId>com.noleme</groupId>
    <artifactId>noleme-flow-connect-http</artifactId>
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
var request = Input.key(HttpRequest.class);

var flow = Flow
    .from(request)
    .pipe(new BasicHttpStreamer()) // sends the request, and returns the body as an InputStream
    .pipe(new TablesawJSONParser())
    .pipe(table -> table.where(table.numberColumn("revenue").isGreaterThan(1000)))
    .sink(new TablesawCSVWrite("high-revenue.csv"))
;
```

Now, we can run it with an actual request:

```java
var input = Input.of(request, HttpRequest.newBuilder(URI.create("https://my-api.com/report.json")).build());

Flow.createPipeline(flow).run(input);
```

### Making It Reusable

If several reports share the same processing, we can extract it as a [slice](/doc/06-flow-slices.md):

```java
static final Slice<FlowOut<InputStream>, FlowOut<Table>> REVENUE_BY_CATEGORY = Slice.of(upstream -> upstream
    .pipe(new TablesawJSONParser())
    .pipe(table -> table.summarize("revenue", sum).by("category"))
    .pipe(table -> table.sortDescendingOn("Sum [revenue]"))
);
```

From there, it can be used with any source of `InputStream`, like a local file:

```java
var flow = Flow
    .from(new FileStreamer(), "data/report.json")
    .pipe(REVENUE_BY_CATEGORY)
    .sink(new TablesawCSVWrite("revenue-by-category.csv"))
;
```

### Handling Several Sources

Now, let us say we have a list of reports to go through, and we don't want an unavailable one to prevent the others from being processed.

This is a good fit for a stream, along with [`nonFatal`](/doc/03-control-flow-interruption.md#nonfatal):

```java
/* Given a list of requests */
var recipient = Flow
    .from(() -> requests)
    .stream(IterableGenerator::new).setMaxParallelism(4)
    .pipe(Flow.nonFatal(
        new BasicHttpStreamer(),
        e -> logger.warn("Could not fetch report: {}", e.getMessage())
    ))
    .pipe(REVENUE_BY_CATEGORY)
    .accumulate(tables -> tables.stream().reduce(Table::append).orElseThrow())
    .collect()
;

Table table = Flow.createParallel(Concurrency.of(4), recipient).run().get(recipient);
```

Up to 4 reports will be fetched and processed at the same time, and the ones that couldn't be fetched are left out of the result.
