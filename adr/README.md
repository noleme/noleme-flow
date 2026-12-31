# Architecture Decision Records

This directory is for centralizing the design decisions behind `noleme-flow`.

## ADRs

* [20200228-01 - Describing flows as a typed DAG of actions](20200228-01.core-graph-api.md)
* [20200302-01 - Separating the graph from its runtime](20200302-01.graph-runtime-separation.md)
* [20200302-02 - Running flows serially](20200302-02.serial-runtime.md)
* [20200303-01 - Running flows in parallel](20200303-01.parallel-runtime.md)
* [20201216-01 - Introducing stream flows](20201216-01.stream-flows.md)
* [20201224-01 - Providing inputs and retrieving outputs at runtime](20201224-01.runtime-input-output.md)
* [20211105-01 - Reusing portions of graph with slices](20211105-01.flow-slices.md)
* [20261218-01 - Compiling flows into a model shared by all runtimes](20261218-01.compiled-model.md)
* [20261218-02 - Running flows serially by walking the compiled order](20261218-02.serial-runtime.md)
* [20261220-01 - Running flows in parallel with a thread-free scheduler](20261220-01.parallel-runtime.md)
* [20261220-02 - Using the same nodes for standard flows and streams](20261220-02.node-model.md)
* [20261220-03 - Generating stream items with a single method](20261220-03.generator-contract.md)
* [20261221-01 - Defining slices as functions over nodes](20261221-01.slices-as-functions.md)
* [20261221-02 - Relating endless streams](20261221-02.endless-streams.md)
* [20261222-01 - Keeping encoded values in a store](20261222-01.state-storage.md)
* [20261222-02 - Closing what nodes open](20261222-02.opened-resources.md)
* [20261231-01 - Ending a run from the outside](20261231-01.ending-a-run.md)
* [20261231-02 - Sending failures to a branch](20261231-02.error-branches.md)

ADRs from the 18th to the 22nd of December 2026 cover the rewrite of runtimes for `0.19`, and were written while this version was still in development.

## About Retrospective ADRs

ADRs with the `retrospective` status were written in December 2026, long after the decisions they describe, based on the git history, the source code and GitHub issues.

As a result:
* their date is the one of the decision, not the one of the document
* they describe the design as it was first introduced, what happened next is found in their "Amendments" section
* alternatives considered at the time were rarely written down, they are only mentioned when there is a trace of them

The repository was migrated to GitHub with version `0.7` in November 2020, and the history before that is not available.
Decisions that predate the migration are dated using the creation date found in the header of the relevant classes.
