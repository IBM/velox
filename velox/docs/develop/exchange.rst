========
Exchange
========

Exchange, also called shuffle, redistributes rows between the stages of a
distributed query. The producing stage's tasks split their output rows into
partitions, and each task of the consuming stage receives one partition: the
rows of that partition from all producing tasks. Other kinds of exchange:

* Gather sends all rows to a single consumer. It is partitioned output with one
  partition and no keys (``PartitionedOutputNode::single()``).
* Broadcast gives every consumer all rows.
* Arbitrary output delivers each row to exactly one consumer, in a
  non-deterministic order, for example to whichever consumer asks for data
  first.

Velox defines the plan nodes, operators and interfaces of an exchange, and
provides an in-memory implementation. An application provides the rest: how
bytes cross the network, or where durable output is stored. This page
describes the pieces and how they fit.

Plan Fragments and Exchanges
----------------------------

A distributed query plan is a graph of plan fragments, and an exchange is a
directed edge that connects two of them. The edge points the way data moves:
it starts at the ``PartitionedOutputNode`` that ends the producing fragment
and ends at the ``ExchangeNode`` that starts the consuming fragment:

.. image:: images/exchange-plan-edge.svg
    :align: center

For example, a join of ``t`` and ``u`` on ``k`` runs as three fragments
connected by two exchanges. Fragments 1 and 2 scan the tables and partition
the rows by the join key, so that rows with equal keys reach the same task of
fragment 3:

.. image:: images/exchange-join-fragments.svg
    :align: center

Each fragment runs as a set of tasks, so an exchange connects two sets of
tasks:

* Producing tasks run plan fragments that end in a ``PartitionedOutputNode``,
  which splits their output rows into partitions.
* Consuming tasks run plan fragments that start with an ``ExchangeNode`` (or a
  ``MergeExchangeNode``), which yields the rows of the task's partition from
  all producing tasks.

.. image:: images/exchange-aggregation-partitions.svg
    :align: center

A distributed aggregation may look like this: producers compute partial
aggregates and split them by grouping keys into partitions 0 and 1. Consumer 0
receives partition 0, which holds rows from both producers, and computes final
aggregates for its keys; consumer 1 does the same for partition 1.

Streaming and Durable Shuffle
-----------------------------

There are two ways to move the data:

* Streaming all-to-all shuffle: each consumer pulls its partition from every
  producer.

  * The data can be encoded in different ways, for example as serialized
    pages or as raw GPU buffers.
  * The data can travel over different networks and protocols, for example
    HTTP, Thrift or gRPC over TCP, or UCX, which moves data between GPU
    memories over NVLink or RDMA.

* Durable shuffle: producers and consumers are decoupled. Producers write to a
  shuffle service, which stores the data durably, can combine small outputs
  into larger ones and may sort them. Consumers read from the shuffle service.

The optimal choice depends on the use case, hence the exchange in Velox is
extensible: an application plugs in the kind of shuffle, the data encoding and
the network it needs.

Each exchange plan node holds a ``ShuffleOptions``, which records these
choices as two strings:

* ``transportKind`` selects the kind of shuffle and the network; it defaults
  to ``TransportKind::kInMemory``.
* ``serdeKind`` selects the data encoding, by ``VectorSerde`` name; it
  defaults to ``"Presto"``.

For the other properties of these nodes, see
:ref:`PartitionedOutputNode<PartitionedOutputNode>`,
:ref:`ExchangeNode<ExchangeNode>` and
:ref:`MergeExchangeNode<MergeExchangeNode>`.

Execution
---------

A task runs its plan fragment in one or more drivers. Each exchange plan node
becomes an operator in every driver of its pipeline, plus a per-task object
that those operators share.

Producer side, for a ``PartitionedOutputNode``:

* Output buffer manager (``OutputBufferManager``): one instance serves many
  tasks. It holds each task's output, by partition, until consumers fetch it.
* Output operator: one per driver. It splits its input rows into partitions
  and enqueues them in the manager.

.. image:: images/exchange-execution-output.svg
    :align: center

Consumer side, for an ``ExchangeNode``:

* Exchange client (``ExchangeClient``): one per ``ExchangeNode`` in a task. It
  receives the node's splits, which name the producers to read from, and
  holds the input queue that the task's drivers share.
* Exchange operator: one per driver. All operators of the node read from its
  client.

.. image:: images/exchange-execution-input.svg
    :align: center

``Task`` sets up the shared objects and ``LocalPlanner`` builds the operators:

* Producer side: the output buffer manager comes with its transport's registry
  entry and serves every task that resolves to that entry. Velox constructs
  the in-memory manager, a process-wide singleton, on first use and registers
  it under ``kInMemory``. An application may create and register a manager
  for a different transport. ``Task`` registers itself with the manager when
  it starts and removes itself when it terminates. ``LocalPlanner`` creates
  each driver's ``PartitionedOutput`` and hands it the manager.
* Consumer side: ``Task`` creates one exchange client per ``ExchangeNode`` and
  forwards the node's splits to it. ``LocalPlanner`` creates each driver's
  ``Exchange`` and passes it the client.

Customizing the Exchange
------------------------

An application customizes the exchange by registering a transport under a
transport kind. A plan node selects a transport by naming its kind in
``ShuffleOptions``. There is one registry per side. Each registry has a global
scope and optional per-query scopes installed on ``QueryCtx``, so an
application can register a transport for one query.

``OutputTransportRegistry`` maps a kind to an output buffer manager and a
factory for the output operator:

.. code-block:: c++

   // Task, at start.
   auto entry = OutputTransportRegistry::tryGet(
       queryCtx, partitionedOutputNode->transportKind());
   entry->manager->initializeTask(
       task, kind, numPartitions, numDrivers, outputTransportOptions);

   // LocalPlanner, once per driver.
   auto op = entry->makeOutputOperator(
       operatorId, driverCtx, partitionedOutputNode, eagerFlush);

   // Task, at termination.
   entry->manager->removeTask(taskId);

``ExchangeTransportRegistry`` maps a kind to two factories, one for the
exchange client and one for the exchange operator:

.. code-block:: c++

   // Task, once per ExchangeNode.
   auto entry = ExchangeTransportRegistry::tryGet(
       queryCtx, exchangeNode->transportKind());
   auto client = entry->makeClient(exchangeClientContext);

   // Task, for each split of the ExchangeNode.
   client->addRemoteTaskId(split.taskId);

   // Task, on noMoreSplits for the ExchangeNode.
   client->noMoreRemoteTasks();

   // LocalPlanner, once per driver.
   auto op = entry->makeExchangeOperator(
       operatorId, driverCtx, exchangeNode, client);

An exchange split is a ``RemoteConnectorSplit`` that carries one opaque
string, named ``taskId``, which only the transport interprets. The name is
historical: in durable shuffle the string describes stored data.

``OutputBufferManager`` and ``ExchangeClient`` hold only the operations that
``Task`` calls to set up and tear down an exchange, the control plane. The
calls that move data, the data plane, live on the concrete classes, because
payloads are transport-specific: serialized pages for in-memory, GPU buffers
for UCX. An entry binds its operator factory to the concrete manager or client
type, so the operator reaches the data plane directly.

The in-memory transport is extended one level down, through
``ExchangeSource``. Its exchange client, ``InMemoryExchangeClient``, creates
one ``ExchangeSource`` per split. ``ExchangeSource::create()`` asks the
factories registered with ``ExchangeSource::registerFactory()`` in order and
uses the first source a factory returns. The examples below show both kinds
of shuffle built this way.

Example: Presto All-to-All Shuffle
----------------------------------

The diagrams in this and the next example show data flowing up; dashed boxes
mark the pieces an application provides.

Presto's native worker runs a streaming shuffle over the in-memory transport
(``kInMemory``).

Producer:

* ``PartitionedOutput`` operators split rows into partitions and enqueue them
  in ``DefaultOutputBufferManager``, which keeps them in memory.
* Presto's HTTP endpoint ``/v1/task/{taskId}/results/{buffer}/{token}``
  reads pages from the buffers in ``DefaultOutputBufferManager``.

Consumer:

* ``Exchange`` operators read from the task's ``InMemoryExchangeClient``,
  which manages one ``PrestoExchangeSource`` per split.
* Presto's coordinator creates one split per producing task. The split holds
  the URI of the producing task's output buffer,
  ``http://{worker}/v1/task/{taskId}/results/{buffer}``.
* ``PrestoExchangeSource`` takes the worker's address and the path from that
  URI and pulls pages with HTTP GET ``{path}/{token}``.

.. image:: images/exchange-presto-shuffle.svg
    :align: center

Example: Durable Shuffle
------------------------

Axel, a distributed query engine built on Velox, runs a durable shuffle over
the materialized transport (``kMaterialized``), with Meta's Cosco shuffle
service for storage.

Producer:

* ``MaterializedPartitionedOutput`` operators serialize rows and enqueue them
  by partition in ``MaterializedOutputBufferManager``.
* The manager flushes them to the application's ``ExchangeSink``, which
  writes them to Cosco.
* When the task finishes, its ``MaterializedOutputBuffer`` commits the sink:
  ``ExchangeSink::finish()`` returns the location of each partition's data,
  and the manager keeps the locations by task.
* The application reads them with
  ``MaterializedOutputBufferManager::outputLocations(taskId)`` and reports
  them to its coordinator.

Coordinator:

* Axel's coordinator turns the committed outputs of all producing tasks into
  splits for each partition. Where a streaming split names a producing task, a
  durable split names stored data. Each consumer task gets one split: its whole
  partition, with the data from all producers.

Consumer:

* ``Exchange`` operators read from the task's ``InMemoryExchangeClient``, the
  same client as in streaming shuffle, which manages one ``ExchangeSource``
  per split.
* The application's ``ExchangeSource`` reads the split's data from Cosco.

One split per partition is a choice of the coordinator: a coordinator could
divide a partition into several splits and have several sources read it
concurrently. Even with one split, the task processes the partition
concurrently. All ``Exchange`` operators pull pages from the client's shared
queue, so several drivers can, for example, probe one hash table at once. A
single source limits only how fast pages arrive.

.. image:: images/exchange-durable-shuffle.svg
    :align: center

Sorted Exchange
---------------

``MergeExchangeNode`` supports one plan shape: a distributed ORDER BY.

* Each producing task sorts its rows in each driver, merges the drivers'
  streams with a ``LocalMergeNode``, and feeds the result from that one driver
  into a ``PartitionedOutputNode`` with a single partition. The task's output
  is then one sorted stream.
* One consumer task gathers that partition from all producing tasks with a
  ``MergeExchangeNode``. Its sorting keys and orders describe how each
  producer's stream is sorted, and its operator, ``MergeExchange``, merges one
  stream per producing task into the final order, the way the local ``Merge``
  operator merges a task's own sorted inputs. It runs in a single driver.

The final merge runs on one task. A distributed sort that scales past that
needs range partitioning by the sort keys, so that several consumers each
merge one key range and the results are read in range order.

A merge exchange runs differently from a regular one:

* ``Task`` creates an exchange client for the ``MergeExchangeNode``, but does
  not forward splits to it while the task runs. It queues the splits for the
  operator, as it does for a table scan. Task uses the client only for splits
  that arrive after the task stopped: it forwards them to the closed client,
  which tells their producers that the data is no longer needed.
* ``LocalPlanner`` passes the client to the transport's merge operator
  factory, which ignores it and creates the ``MergeExchange`` operator.
* ``MergeExchange`` takes the splits, waits for all of them, and creates a new
  client of its own for each split, so that each producer's stream stays
  separate for the merge.
