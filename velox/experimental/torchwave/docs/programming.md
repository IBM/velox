# TorchWave Programming Guide

## Introduction

This guide is for two audiences:

1. **Operator developers** who want to add support for new PyTorch operations (aten ops or custom ops) to TorchWave.
2. **TorchWave engine developers** who work on the compiler, executor, and runtime.

It covers the executor API, the compilation pipeline, the runtime, the operator registration system, kernel calling conventions, and the three execution modes (single-block, multi-kernel, and cooperative grid). The running example is `aten.masked_select`, which has implementations in all three modes. For building, running models, flags, and the performance report, see the [User's Guide](users_guide.md).

## Executor API

### TorchWaveModel

`TorchWaveModel` (`Model.h`) is the entry point for serving a model. `load` reads a `.pt2` archive, prepares the graph for the GPU (see [Graph Preparation](#graph-preparation)), and builds a `WaveGraphExecutor`. `run` executes it:

```cpp
#include "velox/experimental/torchwave/Model.h"

auto model = torch::wave::TorchWaveModel::load("model.pt2");
auto outputs = model->run(inputs);   // positional user inputs; device outputs
```

`runReuse` keeps one frame across calls for a single caller, `runTensors` takes and returns tensors, and `executor()` exposes the underlying `WaveGraphExecutor`. The Python module `_torchwave` wraps the same class (see the User's Guide).

### WaveGraphExecutor

`WaveGraphExecutor` is a `nativert::GraphExecutorBase`. Its constructor takes a `ModelContext` (which owns the nativert `Graph`, `Weights`, and config), compiles it into a `WaveGraph` of fused kernel operations, and creates `OpKernel`s for the nodes that run as standalones. The graph must already be prepared; constructing an executor on a raw exported graph skips the preparation `TorchWaveModel::load` does.

```cpp
#include "velox/experimental/torchwave/Executor.h"

WaveGraphExecutor executor(std::move(modelContext));

// Takes a pooled frame, fills the user inputs, executes, and returns the frame.
auto outputs = executor.runInputs(inputs);
```

Key points:

- The `WaveGraphExecutor` constructor takes ownership of the graph and mutates it during compilation. The graph must not be used externally after construction.
- `runInputsReuse(inputs)` keeps one frame for a single caller, with weights and constants set once.
- A caller that fills frames itself (the test harness does) uses the frame-level calls. `getFrame()` / `returnFrame()` pool execution frames so that device-side weight buffers survive across calls; always return frames after use. `executeWithPrefilledFrame(frame)` moves host inputs to the device, runs the compiled WaveGraph, and returns the output IValues. To execute a frame again without returning it, call `resetFrame(frame)` before refilling it; otherwise the standalone ops of the second run see their outputs as already computed and are skipped.
- With `WaveConfig::throwOnError` (the default), a device-side error throws from `executeWithPrefilledFrame`. Otherwise `errorString()` returns a description of the errors of the most recent execution.

### Configuration

`WaveConfig` (`WaveConfig.h`) holds every compile and runtime switch. `WaveConfig::get()` returns the process-wide configuration, or a per-graph one: a `ModelContext::configOverride` is installed as a thread-local override while that graph compiles and while each of its executions runs. Kernel ids are per graph, so graphs with different configurations can compile concurrently.

`Executor.h` has a setter for each switch a caller commonly changes (`setWaveTrace`, `setIsCg`, `setFreeIntermediates`, `setPartitionLaunches`, `setRunAhead`, `setKernelCacheDir`, and others). Use them from code outside the engine's translation units, such as a Python extension: they write the configuration instance the executor reads. `WaveConfig::enableDeviceSetup()` turns on the [device setup path](#device-setup-path) in its tested configuration.

### Thread Safety and WaveThreadInfo

A single `WaveGraphExecutor` can be called from multiple threads concurrently. Each call takes its own pooled frame and its own pooled `ExecutionState`, which holds the bound step programs, parameter buffers, and allocation arena of one execution. However, `executeWithPrefilledFrame` is inherited from `nativert::GraphExecutorBase`, which returns only a `vector<IValue>`. There is no way to pass back execution metadata (errors, debug info, timing) through the return value.

TorchWave solves this with a thread-local: `WaveThreadInfo`. After each execution, the executor writes per-execution results into the calling thread's `WaveThreadInfo`. The caller retrieves it via `waveThreadInfo()`:

```cpp
auto outputs = executor.executeWithPrefilledFrame(*frame);

const auto& info = waveThreadInfo();
if (!info.errors.empty()) {
  LOG(ERROR) << "Kernel errors: " << info.errors;
}
```

`WaveThreadInfo` contains:

| Field | Type | Description |
|-------|------|-------------|
| `launches` | `vector<LaunchDebugInfo>` | One entry per kernel launch, parallel to `launchMeta`: where its blocks' `DebugInfo`s are, block count, sequence number, step index, and its offset in the clock buffer. |
| `clocks` | `const int64_t*` | The pinned copy of the execution's block clock buffer. Valid until the same `ExecutionState` runs again. |
| `errorCount` | `int64_t` | Number of blocks that recorded an error. `DebugInfo`s are copied back to the host only when this is not 0. |
| `launchMeta` | `vector<LaunchMeta>` | Per-launch metadata: step index, block count, host timing breakdown, GPU and idle time from CUDA events, bytes in and out, grid statistics, and how the launch was split. Timing fields are filled only under `kTiming`. |
| `errors` | `string` | Human-readable error string from `errorString()`. Maps device-side errors back to the originating kernel op and formats them with the node expression, block index, and error message. |
| `standaloneTimes`, `standaloneLabels`, `standaloneTargets` | parallel vectors | Execution times of standalone ops, sorted descending, with their node descriptions and targets. Filled under `kTiming`. |
| `peakBytes`, `startBytes`, `allocCalls`, `gpuIdleUs`, ... | counters | Whole-run statistics behind the summary lines of the performance report: memory, allocator calls, GPU idle, last-use releases, run-ahead depth, deferred transfers, and forced drains. |
| `perfReport` | `string` | The [performance report](users_guide.md#understanding-the-performance-report). Populated when the `kTiming` trace flag is on. |

`blockDebugInfos()` returns the per-block clocks and `DebugInfo`s of the last execution on this thread. The thread-local is populated at the end of `executeWave` when `WaveConfig::keepStatsOnThread` is true (the default). Block clocks are read back in one copy of the used range of the clock buffer.

## Processing Stages

This section follows a model from the exported graph through compilation. [Execution](#execution) covers what happens at run time.

### Graph Preparation

`TorchWaveModel::load` (`Model.cpp`) prepares the nativert graph before building the executor. The passes are in `GraphPrep.h` (`setGraphDevice` is in `Utils.h`):

1. `stripDataAsserts` removes `_assert_async` and `_assert_scalar` nodes and the symbolic computations that only feed them.
2. `setGraphDevice` moves the graph to CUDA, so standalone ops run on the GPU.
3. `rewriteGpuIncompatibleOps` replaces ops that have no GPU kernel with equivalents that do.
4. `insertCpuOnlyCopies` inserts a copy to CPU in front of every argument whose `ArgumentMeta` is `cpuOnly`.
5. With `WaveConfig::packInputs`, `rewritePackedInputs` (`PackRewrite.h`) rewrites packed inputs into per-feature `tw.unpack_slot` nodes and returns the recipes the caller encodes inputs with. Out-of-tree code can add rewrites here with `registerPackRewrite`.

### WaveGraph Construction

`WaveGraph` is the top-level container that drives compilation. Its constructor (`WaveGraph::WaveGraph(ModelContext*)`) performs these stages in order. Stages with a `WaveConfig` switch are listed with its default.

| Stage | Function | Switch | What it does |
|-------|----------|--------|--------------|
| Types | `initValueTypes` | | Builds `ValueTypes` from the graph's tensor metadata. |
| Reinplace scatters | `reinplaceScatterChains` | `reinplaceScatters` (on) | Turns chains of functional `select_scatter`, `slice_scatter`, `index_put` and `scatter_add` into in-place ops on the chain's root. |
| Disjoint copies | `rewriteDisjointCopies` | `recognizeDisjointCopies` (on) | Rewrites a run of `copy_(select(T, i), src_i)` into one copy from a `stack`. |
| Registered passes | `registerGraphPass` | | Passes added by out-of-tree code. |
| Normalize | `normalizeAndAnnotateGraph` | | Runs each op's `Metadata::normalize`, fills missing attribute defaults from the `c10::FunctionSchema`, and normalizes negative dimension attributes. |
| Optimize | `Optimizer::optimizeGraph` | | Walks from the graph outputs into their producers and sets each value's `ValueConstraint` (rank, contiguity, static dimensions). Inserts casts for arithmetic promotion. Applies every op's `Metadata::maybeReplace` rewrite. |
| Clone elision | `elideReadOnlyClones` | `enableReuse` and `elideClones` (on) | Removes clones whose source and copy are never written and that are not graph outputs. |
| CSE | `commonSubexpressions` | `cseCompute`, `cseViews` (off) | Merges equal pure nodes. |
| List decomposition | `decomposeListOps` | `decomposeLists` (on) | Rewrites ops that produce a tensor list into one node per tensor, using `Metadata::decompose`. |
| Registered passes | `registerDecomposedGraphPass` | | Out-of-tree passes that run on the decomposed graph. |
| Partition | `ParallelNodes::makeParallelNodes` | | Splits the graph into nodes (see below). |
| In-place rewrite | `ParallelNodes::rewriteInPlace` | `enableReuse` (on) | Within a node, removes clones so in-place writers mutate the original buffer. |
| Compile | `CompileCtx::compileNode` per node | | Generates the CUDA code and grids of each node (see below). |
| Warm up | `CompositeKernel::warmup` | | Waits for the parallel NVRTC compiles. |
| Allocation groups | `installGraphAllocGroupPlans` | `isCg` set | Plans which values share an allocation (see [Allocation Groups and the Arena](#allocation-groups-and-the-arena)). |

The result is a vector of `CompiledNode`, each owning a `CompositeInvocation` that executes the node at run time.

### Partitioning into Nodes

`ParallelNodes::makeParallelNodes` (`ParallelExpr.cpp`) divides the graph into consecutive nodes, each represented by a `ProjectNode`. Within a node, the top-level expressions are **data-independent** — they share no intermediate values and can execute in any order or in parallel. Node boundaries fall at shared values: a value read by more than one expression is computed in an earlier node than its readers.

The algorithm works backward from the graph outputs. It assigns every node a level (its depth from the outputs), then repeatedly takes the deepest set of non-overlapping shared values as the border of a new `ProjectNode`. In-place mutations are always borders, and ordering edges keep a mutation after the reads it must follow. A cost-based split keeps a node from growing too large. The expressions that produce the graph outputs form the last node.

After partitioning, `computeLastUse` records the last node that reads each value, and `computeReuseEligibility` records which inputs an op may overwrite in place.

Each `ProjectNode` stores:
- `nodes_` — the top-level expression roots of this node.
- `inputs_` — the values from earlier nodes that this node reads.
- `input_` — pointer to the preceding `ProjectNode`.
- `lastUse` — values whose last use is in this node.
- `reusableValues_`, `overwritableTemps_` — values ops in this node may write in place.

Nodes execute sequentially. Within a node, everything is free to run in parallel, and multi-stage operations split the node into **steps**.

### Compile.cpp — Grid Generation and Code Generation

`CompileCtx::compileNode` takes a single `ProjectNode` and produces a `CompiledNode`. For each top-level expression in the node:

1. **Extract subgraph** (`extractSubgraph`) — Walks the expression tree from root to its leaf inputs, collecting all nodes and their input values.

2. **Deduplicate** (`makeProjectionOperation` with `SubgraphMap`) — Expressions that have the same tree structure, same operation types, same ranks, dtypes and static dimensions, but differ only in their leaf input values or scalar constants, are deduplicated. The first occurrence creates a `ProjectOperation` with a **formal** subgraph. Subsequent matches reuse the same `ProjectOperation` and bind their **actual** values through an `OpInvocation`. The formal subgraph defines the code; each invocation maps formal value IDs to actual value IDs via `FormalToActual` and formal nodes to actual nodes via `NodeMap`. Constants from the actual subgraph are stored in the `OpInvocation` and patched into the parameter buffer at launch time. This deduplication dramatically reduces generated code size — a node with 100 identical `a + b * c` expressions generates code once and binds it 100 times. Deduplication is within one node.

3. **Place kernels** (`placeKernels`) — Walks each subgraph and decides which nodes run as fused GPU kernel code and which run as standalone OpKernel invocations. Elementwise chains are fused together. Nodes marked `isStandalone` or with unsupported rank are pushed to standalone execution.

4. **Generate grids** — A `LaunchGrid` lists the kernel operations of each step. Which grids are built depends on the configuration:
   - With `isCg` true: the **CG grid**, where multi-stage ops use their `cgVariant` and `opBarrier` instead of kernel breaks. It is stored as the default grid.
   - With `useSingleBlock` true: only the **single-block grid**.
   - Otherwise: the **multi-kernel grid** (`grid_`), where multi-stage ops are expanded by `makeMultiKernelVariant` into a sequence of kernel launches. When some op is `singleBlockIfFused`, the single-block grid (`singleBlockGrid_`) and CG grid (`cgGrid_`) are built too.

   Which grid runs is fixed when the node is first bound (see [Binding](#binding-a-step-program)); there is no choice by input size at run time.

5. **Place concatenations** — A fused `cat` or `stack` gets a layout (`ConcatLayout`, `Cat.h`): each operand's band of the result. An operand computed in an earlier step writes its band directly when the producer can write strided output (`mayWriteStrided`) and the concat is its only consumer. Other operands are copied in, each by its own kernel op, so a wide concatenation fills in parallel.

6. **Generate CUDA code** — For each `KernelOperation`, `CompileCtx` emits CUDA code:
   - Elementwise operations go through `generateElementwise` which produces grid-strided loops calling per-element device functions.
   - Non-elementwise ops go through `fusedCode` → `functionLoop` → `makeCall` which emit a device function call with the correct parameter bindings.
   - The generated code is compiled by NVRTC into a `CompositeKernel`, with one module per distinct set of ops that share a step. Each module's entry point switches on the op code in the block's `BlockInfo`.

### Elementwise.cpp — Elementwise Code Generation

The elementwise code generator (`generateElementwise`) produces a grid-strided loop that processes one element per thread across all fused elementwise operations. Several mechanisms handle the complexity of real-world tensor shapes:

**Complex indices and broadcast.** When all input tensors are contiguous and have the same shape, the loop index directly addresses elements — this is the "fast path". When tensors are non-contiguous (strided) or have different shapes that broadcast against each other, the "slow path" uses `complexIdx`:

- Each non-contiguous tensor gets an `IntDivider`-based index calculator (set up in the kernel by `Tensor::init` and `Tensor::initIndexCalculator`) that decomposes a linear index into per-dimension coordinates and applies strides via `indexToOffset`.
- For broadcast, a lower-rank tensor's index calculator is initialized with the *output* tensor's dimensions (via `dimOffset = output->rank - rank`), so that its coordinates are derived from the output's linear index rather than its own.
- The fast path is guarded by a runtime bitmask: each tensor input has a bit that is set to 1 if the tensor is contiguous and matches the output shape. If all bits are set, the fast path runs; otherwise the slow path runs with `complexIdx` calls. The `--no_elementwise_fast_path` flag forces the slow path for debugging.

**Static dimensions.** When the optimizer proved a dimension constant, leaf indexing divides by a literal instead of an `IntDivider`, and a dense loop runs to a literal bound (`staticLeafIndex`, on by default).

**Fusion through views and into reductions.** A view between two elementwise ops does not end the fused section (`fuseThroughViews`). An op with `Metadata::rowReduction` reduces each row of the fused expression inside the same loop (`fuseRowReductions`).

**Output shapes for non-materialized results.** Elementwise expressions may produce intermediate values that are never written to memory — they stay in registers and flow directly into the next fused operation. Even so, an output shape is computed and an `ElementExpr` is created for each such value. This is because the output shape determines the loop bounds: the element count of the elementwise section is the maximum element count across all inputs and outputs. Without tracking the shape of non-materialized intermediates, the loop could iterate over the wrong number of elements when broadcast is involved.

**ElementExpr.** Each `ElementExpr` represents one output of the elementwise section, recording:
- `output` — the output value.
- `inputs` — the input values that need index computation for this particular output.
- `altParamOffset` — maps values to alternative parameter offsets for broadcast adjustments. When a lower-rank tensor broadcasts against a higher-rank output, its `Tensor` descriptor may need a separate copy with the output's dims for index calculation.
- `leafRefs` — leaves read through a view, with the view applied at the read.
- `shapeFromThisOp` — true if the output shape is determined by this operation (as opposed to being inherited from an input).

The code generator produces one loop per elementwise section. Each iteration computes all fused elementwise expressions for one element index. The generated code reads inputs, evaluates the expression tree bottom-up, and writes outputs. Subtrees larger than `outOfLineExprSize` characters become `__noinline__` device functions.

### KernelOperation.cpp — Managing a Fused Kernel

A `KernelOperation` represents a single operation within a `CompositeKernel` — for example, one elementwise fusion group or one `masked_select` call. It manages:

**Parameter layout.** Each input and output value is assigned an offset in the kernel's parameter buffer (`BlockInfo::params`). Tensor arguments occupy `sizeof(Tensor)` bytes, scalars occupy 8 bytes. The `paramOffsets_` map records these. At runtime, the host writes `Tensor` descriptors (storage pointer, dims, strides) and scalar values at these offsets in a pinned buffer, which is then copied to device memory before the kernel launches.

**OutputDesc — what to allocate.** `setOutputs` walks the subgraph and produces an `OutputDesc` for each output value. The `OutputDesc` tells the runtime:
- `reserveFn` and `reserveInputs`: the function that computes the output's shape and the operands it reads (see [Reserve Functions](#reserve-functions)).
- `shapeSetOnDevice`: the kernel writes the actual shape (e.g. stream compaction result size). The host allocates worst-case and reads back the real size after execution.
- `neededOnHost`: the output must be D2H copied after the kernel finishes.
- `shapeOnly`: a fake tensor is needed to carry shape metadata but no backing memory is allocated.
- `sizeExpr`: a `SizeExpr` tree that computes the element count from input values.
- `aliasSelfId`, `viewRecipe`, `concatLayout`: the output is an input written in place, a view built on the host, or a band of a concatenation.

**SizeExpr — fast element count.** The `SizeExpr` tree gives the number of elements an op processes, which sizes its share of the grid. For elementwise ops it is the broadcast of the fused leaves. Size shortcuts give `kMax`, `kSum`, or `kProduct` over the size arguments.

## Execution

### Binding a Step Program

The first execution on an `ExecutionState` binds every node into a step program (`CompositeInvocation::bindLaunches` and `bindPrograms`, `Bind.cpp`). Binding happens once per `ExecutionState`; later executions run the bound program. Binding:

1. Pins each op to one grid with `allocGroupGrid`: the single-block grid if `useSingleBlock` is forced, the CG grid if `isCg` is true and the op has one, and the multi-kernel grid otherwise.
2. Resolves every operand a reserve function, fill, or launch reads to a slot in the `ValueTable`, the per-execution table of value descriptors. A reserve whose operands do not resolve is a bind error.
3. Lays out each step's parameter block at fixed offsets and writes constants and `TensorList` arrays into it once. Sizes that are fully static are computed at bind time.
4. Turns metadata-only ops into `DeriveOp`s over the table (`Derive.cpp`).
5. Packs each step into flat `StepCode` records (size, output, fill, launch, derive) that the runtime walks.

### Executing a Step

`executeWave` (`Executor.cpp`) takes a pooled `ExecutionState`, makes the wave stream wait for work the caller left on the PyTorch stream, publishes inputs and weights into the value table, binds if needed, and runs each `CompiledNode`. For each step of a node, `executeBound` (`StepRunner.cpp`) and `finishStep` (`CompiledOp.cpp`):

1. **Size and allocate outputs** — Run each launch's reserve functions over the value table and place the outputs. Outputs in an allocation group are carved from the group's buffer. Launches that depend on a value an earlier step returned to the host wait for that transfer first.

2. **Fill the parameter buffer** — Write `Tensor` descriptors and scalar values from the table into the step's pinned parameter block.

3. **Release** — Free values whose last reading step has completed.

4. **Make the grid** — `makeGrid` gives each op a number of blocks proportional to its element count times its cost (see [Grids and Cost Feedback](#grids-and-cost-feedback)). The previous grid is reused while the counts stay within its bounds. `BlockInfo` headers (op code, block index, block count, params pointer) are rewritten only when the grid changed.

5. **Launch** — Copy the parameter block and `BlockInfo`s to the device and launch the kernel, once per launch if the step was split. A launch is cooperative only when an op with an inter-block barrier has more than one block. Queue the device-to-host copy of returned values and record the step's completion event.

6. **Run standalones** — Run the step's standalone ops while the kernel executes. Metadata-only ops run on the host. Eager ops run on the PyTorch stream after waiting on the wave stream's event, and record an event the next wave step waits on.

7. **Read returns** — With `deferD2h` (the default), the host reads a step's returned values only at the first later step that needs them. This updates `at::Tensor` sizes for compacted outputs and copies scalar results to the host.

The execution ends with both streams synchronized. The executor then collects block clocks, adjusts costs, and fills `WaveThreadInfo`.

### Runtime Mechanisms

**Freeing at last use.** With `freeIntermediates` and `stepLastUse` (both on), each value is released after the last step that reads it. Graph outputs, view bases, and values a multi-stage variant reads more than once (`WaveGraph::declareMultiplyReferencedInput`) are never released early. The memory is freed only after the step's completion event fires, so the host can release a value while the GPU is still reading it.

**Run-ahead.** With `runAhead` (on), the host does not wait for the GPU at node boundaries. It can be many steps ahead. Released values held by steps still in flight count toward `maxDelayedFree` (1 GiB). Past that ceiling, the host waits for the GPU before allocating more.

**Stream ordering.** The wave stream runs fused kernels; standalone eager ops run on the PyTorch stream. Each step records CUDA events, and each stream waits on the other's events where data flows between them, so the host does not block. Under `kTiming`, the same events measure each step's GPU time and the time the GPU sat idle before it.

#### Allocation Groups and the Arena

An allocation group is one buffer shared by several values (`AllocGroup.h`). The plan is made at compile time over the (node, step) points of the compiled grids:

- **Lifetime groups** put values whose lifetimes are compatible into one buffer, which saves allocator calls.
- **Concat groups** lay out a concatenation's result with its operands' bands in it, so operands written in place need no copy.

The plan needs grid step indices that cannot change, so groups are built only when the grid mode is fixed, that is, when `isCg` is set (`--cg 0` or `--cg 1`). Under the default automatic mode there are no groups.

At run time, groups smaller than `groupArenaMaxBytes` (16 MB) are carved from a persistent per-`ExecutionState` arena (`GroupArena`, `GroupAlloc.h`). Slots are laid out from the previous execution's sizes, and groups with non-overlapping lifetimes share addresses. The arena is laid out again only when a group is new or outgrows its slot.

#### Grids and Cost Feedback

`makeGrid` gives each op `elements × unitCost × adjustment` worth of blocks. `alwaysSingleBlock` ops get exactly one block. In a cooperative launch, all blocks must be resident at once, so blocks are trimmed one at a time from the op whose per-block cost stays lowest until the total fits.

With `autoAdjustCost` (on), the executor measures each op's block clocks after every execution and updates its cost adjustment, so the next grid is better balanced.

**Launch partitioning** (`LaunchPartition.h`, `partitionLaunches`, on) splits a step into up to `maxLaunchWaves` back-to-back launches when it is badly balanced. A step that has not run yet is split when its predicted skew reaches `launchSkewThreshold`; a measured step when its blocks idled for at least `launchSplitMinUs`. While partitioning is on, a cooperative launch with more blocks than fit on the GPU is always split.

#### Device Setup Path

The device setup path (off by default; `WaveConfig::enableDeviceSetup()` or `--device_setup` turns it on) moves the per-step host work onto the GPU:

- A setup kernel computes each launch's grid from counts already on the device (`DeviceGrid.cpp`).
- Shapes, strides and addresses of every parameter are computed on the device from symbolic shape expressions over the input dimensions (`SymShape.h`, `DeviceSymbols.h`).
- The host allocates each step's groups once at a capacity with a margin. Steps covered this way skip host sizing, carving and fills. A step whose data exceeds its capacity marks the execution failed; the host then reallocates and replays from that step.

An op takes part only if its shapes can be expressed symbolically (see [Shape Rules for the Device Setup Path](#shape-rules-for-the-device-setup-path)). Steps that cannot use the device path run the host path.

### Caching

Several levels of caching avoid redundant work across repeated executions:
- **Bound programs**: Each `ExecutionState` keeps its step programs, parameter blocks, and arena across executions.
- **Grid**: If all input element counts fall within the bounds from the previous run, the block assignment is reused.
- **Frame generation**: A generation counter tracks frame reuse. When the frame is returned to the pool and re-obtained, the counter increments to invalidate cached frame offsets.
- **Kernels**: With `kernelCacheDir` set, compiled modules are cached on disk.

## Declaring Operators

Every operation that TorchWave can fuse or execute must be registered in the `Registry` via a `Metadata` entry. Core registration happens in `registerBuiltins()` (`Builtins.cpp`), which runs when the runtime is initialized. A later registration of the same name replaces an earlier one.

### The Metadata Structure

`Metadata` (`Registry.h`) describes everything TorchWave needs to know about an operation. The fields every op has:

- **`functionSchema`**: The `c10::FunctionSchema` that defines the operation's argument names, types, and defaults. For aten ops this is looked up from the PyTorch dispatcher. For TorchWave intrinsics (like `tw.masked_select_head`), a custom schema is constructed.

- **`argumentMeta`**: A vector of `ArgumentMeta`, one per schema argument. Controls how each argument is passed to device code. Must match `functionSchema->arguments().size()`.

- **`returnMeta`**: A vector of `ArgumentMeta`, one per schema return. Controls output allocation, size computation, and device-to-host transfer. Must match `functionSchema->returns().size()`.

- **`deviceFunc`**: Name of the `__device__` function to call (e.g. `"masked_select"`).

- **`headerFile`**: Repository-relative path of the `.cuh` file containing the device function (e.g. `"velox/experimental/torchwave/Scan.cuh"`). It must match the name the header is registered under (see [Registering Ops Outside TorchWave](#registering-ops-outside-torchwave)).

The other fields are set through `MetadataBuilder` methods, listed [below](#metadatabuilder).

### ArgumentMeta

`ArgumentMeta` controls how a single argument or return value is handled. Designated initializers must follow this declaration order:

| Field | Default | Meaning |
|-------|---------|---------|
| `isRegister` | false | If true, the value is passed as a scalar register (per-element for elementwise ops). If false, passed as a `Tensor*` pointer. |
| `reserve` | nullptr | For a materialized output, the [reserve function](#reserve-functions) that computes the shape to allocate. |
| `reserveInputs` | {} | The operands `reserve` reads. |
| `shapeFromInput` | -1 | Ordinal of the input whose shape `reserve` returns, if any. Concat layout uses it to know when the shape can be computed. |
| `shapeSetOnDevice` | false | If true, the actual output size is written by the kernel (e.g. stream compaction). The host allocates a worst-case buffer and reads the final size after execution. |
| `neededOnHost` | false | If true, the output must be transferred back to the host after the kernel completes. Ends the step. |
| `cpuOnly` | false | If true, this argument stays on CPU even when the graph targets GPU. |
| `linkOnly` | false | Not a real argument: only an ordering dependency between kernels. Left out of the device call. |
| `nonRootOutput` | false | An output of a non-last part of an op split into several kernel ops. Never released as an intermediate. |
| `wholeTensor` | false | For elementwise ops: pass the entire `Tensor*` instead of just the element at the current index. Used for ops like `index_elt` that need random access into a tensor. |
| `randomAccess` | false | If true and the value is produced in the same kernel, a kernel-wide barrier is required between producer and consumer. |
| `hasPresentTemplateParam` | false | Emits a `bool` template parameter indicating whether this argument has a non-None value. |
| `mayWriteStrided` | false | For an output: the kernel writes through the output's strides, so a concatenation may give it a strided band of its result to write in place. |
| `sizeShortcut` | kNone | How to compute the output element count: `kMax`, `kSum`, or `kProduct` over `sizeArgs`. |
| `sizeArgs` | {} | Which argument ordinals determine the output size. For example, `{.ordinal = {0}}` means "use argument 0's element count". |

### Reserve Functions

A reserve function computes the shape of an output to allocate. It is a plain function pointer:

```cpp
using ReserveFn = bool (*)(const ReserveArgs& args, Shape* out, int32_t numOut);
```

It writes one `Shape` per output tensor (several for a `TensorList` output) and returns false only on an internal error. `ReserveInputs` names the operands it reads, by input ordinal or by input or attribute name:

| Field | Operands |
|-------|----------|
| `tensors` | Tensor or TensorList inputs; a TensorList becomes one group. |
| `scalars` | Integer inputs or attributes. |
| `intLists` | Integer list inputs or attributes. |
| `optionalScalars` | Integer inputs or attributes the node may lack. |
| `hostTensors` | Integer tensors whose elements the function reads. Each gets a host copy right after the step that produces it, and the function runs after that copy lands. |
| `elementwiseLeaves` | An input whose fused elementwise leaves form one more tensor group. |

The binder resolves these operands once, and `ReserveArgs` gives the function their current values: `tensor(group, element)`, `scalar(i)`, `present(i)`, `intList(i)`, `hostInt(i, k)`, and `blockSize`.

Common functions are in `Reserve.h` (`maxShapeReserve`, `broadcastShapeReserve`, `largestInputReserve`, `sumCountReserve`, ...) and `Builtins.cpp`. For example, the per-block count output of `masked_select_head`:

```cpp
bool numBlocksReserve(const ReserveArgs& args, Shape* out, int32_t /*numOut*/) {
  const int64_t numel = args.tensor(0).numEl;
  const int64_t blockSize = args.blockSize;
  out[0].setVector(
      std::max<Dim>(1, static_cast<Dim>((numel + blockSize - 1) / blockSize)));
  return true;
}
```

### Size Shortcuts

`sizeArgs` and `sizeShortcut` give the number of elements an op processes, which sizes its grid:

- **`SizeShortcut::kMax`** with `sizeArgs = {{0}}`: The size of argument 0. `MetadataBuilder::sizeOrdinal` sets this.
- **`SizeShortcut::kSum`** with `sizeArgs = {{0, 1}}`: The sum of arguments 0 and 1. Used for concatenation.
- **`SizeShortcut::kProduct`**: The product of the arguments.
- **`SizeShortcut::kNone`**: The size of the output.

Elementwise ops set no size arguments; their size is the broadcast of the fused leaves.

### MetadataBuilder

The fluent `MetadataBuilder` API is the preferred way to register ops. This is the registration of `aten.masked_select`:

```cpp
// Simple elementwise op — add, mul, sub, etc.
Registry::registerElementwise("torch.ops.aten.add.Tensor");

// Op with custom metadata
MetadataBuilder("torch.ops.aten.masked_select.default")
    .sizeOrdinal({0})
    .hasBarrier()
    .singleBlockIfFused()
    .argumentMeta({{.isRegister = true}, {.isRegister = true}})
    .returnMeta(
        {{.isRegister = false,
          .reserve = maxShapeReserve,
          .reserveInputs = {.elementwiseLeaves = 0},
          .shapeSetOnDevice = true}})
    .makeMultiKernelVariant(makeMaskedSelectVariant)
    .cgVariant(makeMaskedSelectCgVariant)
    .headerFile("velox/experimental/torchwave/Scan.cuh")
    .deviceFunc("masked_select")
    .sharedDecls({{"Int32X32", "warpSums"}, {"uint32_t", "counter"}})
    .typeTemplateParams({0})
    .hasBlockSizeTemplateParam()
    .alwaysSingleBlock()
    .outputConstraints(rank1Constraint)
    .registerOp();
```

There are three constructors: `MetadataBuilder(qualifiedName)` takes the schema from the dispatcher, `MetadataBuilder(std::unique_ptr<c10::FunctionSchema>)` is for intrinsics, and `MetadataBuilder(name, NoSchema{})` is for schema-less ops (the caller sets the arguments and their names). Key builder methods:

| Method | Purpose |
|--------|---------|
| `elementwise()` | Mark as elementwise; calls `__<opname>` per element and sets `inPlaceIfLastUse`. |
| `deviceFunc(name)` | Name of the `__device__` function. |
| `headerFile(path)` | `.cuh` file to include. |
| `typeTemplateParams({0})` | Argument 0's dtype becomes a template parameter. |
| `hasBlockSizeTemplateParam()` | Block size becomes the first template parameter. |
| `sharedDecls({...})` | Declare `__shared__` variables passed as trailing args. |
| `makeMultiKernelVariant(fn)` | Function to create the multi-kernel variant graph. |
| `cgVariant(fn)` | Function to create the cooperative grid variant graph. |
| `decompose(fn)` | Rewrite an op that produces a tensor list into one node per tensor. |
| `hasBarrier()` | The op needs all block values ready before executing. |
| `singleBlockIfFused()` | When fused, force single-block grid. |
| `alwaysSingleBlock()` | Always use single-block grid regardless of context. |
| `multiBlockReturnBarrier()` | Needs a barrier after output before consumers can read. In multi-kernel mode this ends the step. |
| `inputFromPreviousKernel(n)` | Argument `n` is always an output of the previous kernel stage. |
| `numBarriers(n)` | Number of `opBarrier` calls in a CG device function. |
| `cost(f)`, `costFunction(fn)` | Per-element cost `makeGrid` uses to apportion blocks. |
| `minBlocksPerSm(n)`, `blockSize(n)` | Launch bounds and block size preference. |
| `outputConstraints(fn)`, `rankArgument(n)` | Rank and contiguity of the outputs (see [Standalone Kernels](#standalone-kernels)). |
| `maybeReplace(fn)`, `normalize(fn)` | Graph rewrites applied during optimization and normalization. |
| `inPlaceIfLastUse()`, `mutatesArg(n)`, `viewOfArg(n)` | In-place and view semantics. |
| `mayWriteStrided()` | All outputs may be written through strides. |
| `rowReduction(r)` | Reduce rows inside a fused elementwise loop. |
| `isStandalone()`, `only1d()`, `metadataOnly()` | Standalone execution (see [Standalone Kernels](#standalone-kernels)). |

`Registry.h` documents the full set.

### Registering Ops Outside TorchWave

Code outside the TorchWave directory can register its own ops:

1. Write the device code in a `.cuh` file.
2. Stringify it into a header that registers the text with the JIT at static initialization (each stringified header ends in a call to `facebook::velox::wave::registerHeader`). TorchWave's own `Headers.h` is generated this way by `make_headers.sh`, run from the Velox root; regenerate it after editing any header it includes, including `KernelParams.h`. Include the generated header once from the file that registers the ops.
3. Pass the same repository-relative path to `headerFile`.
4. Put the registrations in a function and call it after `registerBuiltins()`. A later registration of the same name replaces the core one.

Graph rewrites can be added with `registerGraphPass` and `registerDecomposedGraphPass` (`WaveGraph.h`), and packed-input rewrites with `registerPackRewrite` (`PackRewrite.h`).

### Shape Rules for the Device Setup Path

The [device setup path](#device-setup-path) sizes outputs from symbolic expressions instead of calling reserve functions. An op takes part when its shapes can be expressed:

- `registerSymShapeRule(target, rule)` (`SymShape.h`) adds a rule that gives a node's output shapes as `SymExpr`s over its input shapes. The aten rules are in `AtenShapeRules.cpp`.
- `registerSymReserve(fn, sym)` gives the symbolic form of a reserve function.

An op without them still runs; its steps stay on the host path.

## Standalone Kernels

When TorchWave encounters an operation it cannot fuse — either because it has no `Metadata` entry, or because the metadata marks it as standalone — it falls back to executing the operation through the nativert `OpKernel` mechanism (PyTorch's standard per-op dispatch). Standalone ops are scheduled into the steps of the bound step program like fused ops.

Even for standalone ops, TorchWave needs to know the **rank and contiguity** of each output so it can:

1. Allocate output tensors in the correct shape before launching subsequent fused kernels that consume them.
2. Propagate constraints through the graph during optimization.

If an op lacks metadata entirely, TorchWave infers what it can from the graph's `TensorMeta` annotations (which come from `torch.export`'s shape inference). But when metadata exists, the `outputConstraints` function provides more precise information:

```cpp
MetadataBuilder("torch.ops.aten.some_standalone_op.default")
    .isStandalone()
    .outputConstraints([](NodeCP node, const ValueTypes& types)
        -> std::vector<ValueConstraint> {
      // Output has the same rank as input 0.
      return {{.rank = types.rank(node->inputs()[0].value),
               .contiguity = Contiguity::kUnknown}};
    })
    .registerOp();
```

`rankArgument(n)` is a shorthand for an output with the rank of argument `n`.

Other standalone forms:

- **`only1d`**: the op is fusable for 1D inputs but falls back to standalone when any input has rank > 1.
- **`isStandaloneFunc(fn)`**: decides per node whether the op runs standalone.
- **`metadataOnly`**: the op only computes sizes or views. It runs on the host, as a `StandaloneShortcut` or a `DeriveOp` over the value table, with no PyTorch dispatch and no GPU work.

## Writing Kernels

### Device-Side Data Types

TorchWave kernels operate on these device-side types defined in `KernelParams.h`:

**`Tensor`** — A device-side tensor descriptor. Not a PyTorch `at::Tensor`; it is a lightweight struct that lives in the kernel parameter buffer:

```cpp
constexpr int kMaxDims = 4;

struct Tensor {
  void* storage;               // Pointer to the raw data on device
  int8_t rank;                 // Number of dimensions (max kMaxDims)
  uint8_t elementSize;         // Bytes per element
  uint8_t elementType;         // c10::ScalarType enum value
  int32_t dims[kMaxDims];      // Dimension sizes
  int32_t strides[kMaxDims];   // Strides in elements
  uint32_t numEl;              // Total number of elements
  uint32_t status;             // Index calculator init state
  bool contiguous;             // True if row-major contiguous
  IntDivider sizes[kMaxDims];  // Fast dividers for index decomposition
};
```

`Core.cuh` has the accessors: `storage<T>(const Tensor*)` returns the data pointer and `numEl(const Tensor&)` the element count.

**`TensorList`** — A list of tensor pointers:

```cpp
struct TensorList {
  int64_t size;       // Number of tensors
  Tensor** tensors;   // Array of Tensor pointers
};
```

**`ScalarList`** — A list of int64 scalars:

```cpp
struct ScalarList {
  int64_t size;
  int64_t* data;
};
```

**`BlockInfo`** — Per-block execution context, loaded from shared memory at kernel entry:

```cpp
struct BlockInfo {
  int32_t op;             // Operation index within the kernel
  int32_t blockInOp;      // This block's index within the operation
  int32_t numBlocksInOp;  // Total blocks assigned to this operation
  void* params;           // Base pointer to the parameter buffer
  DebugInfo* debugInfo;   // Per-block debug/error output
  int64_t start;          // clock64() at the start of the block
  int64_t barrierClocks;  // Clocks spent in barriers
};
```

The kernel entry copies a `BlockState`, which extends `BlockInfo` with the execution's failure words, to shared memory. Device functions take `BlockInfo&`.

**Reporting errors.** At a bad operand (an index out of range, mismatched sizes), call `kernelError(block, __LINE__)`. It marks the execution failed from the next step on, so later kernels return at entry instead of running on bad data, and the host raises the error. It returns true when the block also has a `DebugInfo` to fill in with a message.

### Calling Conventions

A TorchWave device function receives arguments in this order:

1. **Template parameters** (compile-time):
   - Block size (`TW_BLOCK_SIZE` in generated code) if `hasBlockSizeTemplateParam` is set.
   - Element types from `typeTemplateParams` (e.g. `typename T` resolved from input 0's dtype).
   - Dtype template if `hasDtypeTemplateParam` is set.
   - Attribute templates from `templateAttrs`, then any text from `generateTemplateArg`.
   - Presence booleans from `hasPresentTemplateParam`.

2. **Schema arguments**, inputs and attributes in schema order:
   - `Tensor*` for tensor arguments (when `isRegister` is false).
   - For `isRegister = true`, the element value (e.g. `T input`) rather than a pointer.
   - Scalar attributes as values, `None` as 0, integer lists as `ScalarList`.
   - `linkOnly` arguments are left out.

3. **Returns**, as `Tensor*` (`linkOnly` returns are left out).

4. **Shared memory variables** (from `sharedDecls` and `dynamicSharedDecls`), declared `__shared__` in the kernel and passed by reference.

5. **`idx` and `size`** for a non-elementwise op with register inputs.

6. **Barrier offsets**, one per `numBarriers` (CG only).

7. **BlockInfo&** — always the last argument.

### Example: Single-Block masked_select

```cpp
template <int32_t kBlockSize, typename T>
__device__ void masked_select(
    T input,             // arg 0: input element (isRegister)
    bool flag,           // arg 1: mask element (isRegister)
    Tensor* output,      // return 0: output tensor
    void* temp,          // shared: Int32X32 warpSums
    uint32_t& counter,   // shared: uint32_t counter
    uint32_t idx,        // loop index
    uint32_t size,       // total element count
    BlockInfo& block) {  // always last
  // ...
}
```

The generated kernel wraps this in a loop over the op's blocks. Thread 0 reads the size, and with `hasBarrier` the loop runs to the size rounded up to a multiple of the block size, so every thread reaches the barriers inside the call:

```cuda
if (threadIdx.x == 0) {
  size = numEl(*param<Tensor>(blockInfo, ...));
  rounded = roundUpPwr2(size, blockDim.x);
}
__syncthreads();
for (uint32_t idx = blockInfo.blockInOp * blockDim.x + threadIdx.x;
     idx < rounded; idx += blockInfo.numBlocksInOp * blockDim.x) {
  masked_select<TW_BLOCK_SIZE, float>(input, mask, output,
      warpSums_Int32X32, counter_uint32_t, idx, size, blockInfo);
}
```

### Elementwise Kernel Functions

Elementwise functions take scalar values (not tensor pointers) and return a scalar. Every schema argument is passed, including scalar attributes, each with its own template type:

```cpp
// In Elementwise.cuh
template <typename T, typename T2, typename TAlpha>
__device__ inline T __add(T a1, T2 a2, TAlpha alpha) {
  return arithCast(a1) + arithCast(a2) * arithCast(alpha);
}
```

These are called per-element inside a grid-strided loop. The framework handles loading from and storing to tensors, including non-contiguous access via `indexToOffset`. The optimizer inserts casts for arithmetic promotion before the call.

When an elementwise argument has `wholeTensor = true`, that argument is passed as `Tensor*` instead of as a scalar element. This is used for operations like `index_elt` that need to index into the tensor at arbitrary offsets.

### Shared Memory

Shared memory variables are declared via `sharedDecls` in the metadata:

```cpp
.sharedDecls({{"Int32X32", "warpSums"}, {"uint32_t", "counter"}})
```

This declares `__shared__` variables at the top of the generated kernel function and passes them as trailing arguments (before `idx`, `size`, and `BlockInfo`) to the device function. The generated name has the type appended (`warpSums_Int32X32`, `counter_uint32_t`), so two fused ops can use the same name with different types. A type may contain `{blockSize}`, which is replaced by the kernel's block size.

`dynamicSharedDecls` works similarly but the type depends on the runtime dtype of an input argument. The variable name is suffixed with the type name to avoid collisions when multiple types appear in one kernel.

### The `Int32X32` Type

`Int32X32` (`Core.cuh`) is a 256-byte shared memory scratch buffer used as the `void* temp` argument for scan and reduce operations:

```cpp
struct Int32X32 {
  uint64_t data[32];
  operator void*() { return data; }
};
```

It is large enough to hold one warp-reduce result per warp (up to 32 warps for a 1024-thread block).

## Execution Modes

TorchWave supports three execution modes. Each mode handles inter-block coordination differently. The configuration picks one for the whole run (see [Choosing Between Modes](#choosing-between-modes)).

### Single-Block Mode

A single thread block processes the entire input. The block iterates over all elements in a grid-strided loop. Synchronization within the block uses `__syncthreads()`.

This is the simplest mode. It works well for small inputs where launch overhead dominates. Some operations always run single-block (`alwaysSingleBlock`), and others run single-block when fused with other ops (`singleBlockIfFused`).

The single-block `masked_select` does an inclusive prefix sum in one pass:

```cpp
template <int32_t kBlockSize, typename T>
__device__ void masked_select(
    T input, bool flag, Tensor* output,
    void* temp, uint32_t& counter,
    uint32_t idx, uint32_t size, BlockInfo& block) {
  T* out = storage<T>(output);
  if (idx == 0) counter = 0;
  if (idx >= size) flag = false;
  int32_t sum = inclusiveSum<uint32_t, kBlockSize>(
      threadIdx.x == 0 ? uint32_t(flag) + counter : uint32_t(flag),
      &counter, (uint32_t*)temp);
  if (flag) out[sum - 1] = input;
  if (idx == size - 1) output->dims[0] = sum;
  __syncthreads();
}
```

The `counter` shared variable carries the running sum across iterations of the grid-strided loop. `__syncthreads()` at the end ensures the counter is visible to all threads before the next iteration.

### Multi-Kernel Mode

For large inputs, a single block cannot saturate the GPU. Multi-kernel mode splits the work into multiple kernel launches separated by implicit barriers (the kernel launch boundary itself). It is the default mode.

A multi-kernel variant is created by the `makeMultiKernelVariant` function, which takes the original single node and creates a sequence of nodes connected by intermediate tensors. Each node in the sequence becomes a separate kernel launch.

**`masked_select` multi-kernel variant** has three stages:

1. **`tw.masked_select_head`** — Each of N blocks counts the number of selected elements in its chunk. Writes one `int32_t` per block to a `counts` tensor. Marked with `multiBlockReturnBarrier` to force a kernel break.

2. **`tw.add_sizes`** — A single block computes the inclusive prefix sum of the `counts` tensor, converting per-block counts into per-block output offsets. Also marked with `multiBlockReturnBarrier`. Writes the total count to a scalar output, which is returned to the host to size the output.

3. **`tw.masked_select_final`** — Each block scatters its selected elements to the correct positions using the prefix-summed offsets. Takes `input`, `mask`, `counts`, and `total` as inputs.

The variant graph is constructed in `makeMaskedSelectVariant`:

```cpp
nativert::Node* makeMaskedSelectVariant(NodeCP single, WaveGraph* waveGraph) {
  auto* graph = variantNodeGraph(waveGraph);

  // Stage 1: per-block counts
  auto* headNode = graph->createNode("tw.masked_select_head",
      {{"input", single->inputs()[0].value},
       {"mask", single->inputs()[1].value}});
  auto* headOutput = newVariantTensorValue(headNode, waveGraph,
      "masked_select_counts", c10::ScalarType::Int);

  // Stage 2: prefix sum of counts
  auto* addSizesNode = graph->createNode("tw.add_sizes",
      {{"input", headOutput}});
  auto* addSizesOutput = newVariantScalarValue(addSizesNode, waveGraph,
      "masked_select_total", c10::ScalarType::Int);

  // Stage 3: scatter
  auto* finalNode = graph->createNode("tw.masked_select_final",
      {{"input", single->inputs()[0].value},
       {"mask", single->inputs()[1].value},
       {"counts", headOutput},
       {"total", addSizesOutput}});

  // input, mask and counts are each read by more than one stage.
  waveGraph->declareMultiplyReferencedInput(single->inputs()[0].value);
  waveGraph->declareMultiplyReferencedInput(single->inputs()[1].value);
  waveGraph->declareMultiplyReferencedInput(headOutput);
  copyOriginalOutputs(finalNode, single, waveGraph);
  return finalNode;
}
```

A value read by more than one stage of a variant must be declared with `declareMultiplyReferencedInput`. Otherwise it is released after the first stage that reads it.

Each stage must be registered as its own intrinsic with a custom `c10::FunctionSchema`:

```cpp
MetadataBuilder(std::make_unique<c10::FunctionSchema>(
    "tw.masked_select_head", "",
    std::vector<c10::Argument>{
        c10::Argument("input", c10::TensorType::get()),
        c10::Argument("mask", c10::TensorType::get())},
    std::vector<c10::Argument>{
        c10::Argument("output", c10::TensorType::get())}))
    .sizeOrdinal({0})
    .hasBarrier()
    .returnMeta(
        {{.isRegister = false,
          .reserve = numBlocksReserve,
          .reserveInputs = {.tensors = {0}}}})
    .headerFile("velox/experimental/torchwave/Scan.cuh")
    .deviceFunc("masked_select_head")
    .sharedDecls({{"Int32X32", "warpSums"},
                  {"uint32_t", "size"},
                  {"uint32_t", "rounded"}})
    .typeTemplateParams({0})
    .hasBlockSizeTemplateParam()
    .multiBlockReturnBarrier()
    .outputConstraints(rank1Constraint)
    .registerOp();
```

The `inputFromPreviousKernel` field on later stages tells the compiler which input must be produced by the preceding stage, ensuring correct ordering. Each stage must also handle an empty input; `masked_select_head` writes a count of 0 and returns.

### Cooperative Grid (CG) Mode

Cooperative grid mode uses `cudaLaunchCooperativeKernel` so that all thread blocks in a kernel launch can synchronize with each other via device-side barriers — without returning to the host between stages.

A CG variant is created by the `cgVariant` function. Unlike multi-kernel variants, a CG variant is a single node that performs all stages internally, using `opBarrier(block, barN)` calls between stages.

**`masked_select_cg`** combines all three stages into one function:

```cpp
template <int32_t kBlockSize, typename T>
__device__ void masked_select_cg(
    Tensor* input, Tensor* mask,
    Tensor* output, Tensor* counts,
    void* temp,
    uint32_t& size, uint32_t& rounded, uint32_t& counter,
    int32_t bar0, int32_t bar1, int32_t bar2,
    BlockInfo& block) {
  // Stage 1: per-block counts
  masked_select_head<kBlockSize, T>(
      input, mask, counts, temp, size, rounded, block);
  opBarrier(block, bar0);

  // Stage 2: prefix sum (single block only)
  if (block.blockInOp == 0) {
    add_sizes<kBlockSize>(counts, (int32_t*)nullptr,
        temp, size, rounded, counter, block);
  }
  opBarrier(block, bar1);

  // Stage 3: scatter
  masked_select_final<kBlockSize, T>(
      input, mask, counts, (int32_t*)nullptr,
      output, temp, size, rounded, block);
  opBarrier(block, bar2);
}
```

Key CG concepts:

- **`opBarrier(block, barN)`** is a device-side inter-block barrier. All blocks assigned to this operation must reach the barrier before any can proceed. The `barN` argument is the offset of a barrier counter in the parameter buffer, allocated by the compiler; each is used once per invocation.

- **`numBarriers(N)`** in the metadata tells the compiler how many `opBarrier` calls the function makes. The compiler passes that many barrier offsets.

- **Single-block stages**: When only one block should execute a stage (like `add_sizes`), guard with `if (block.blockInOp == 0)`. All blocks still must call the surrounding `opBarrier` calls.

- **Extra outputs**: CG variants often need extra tensor outputs for intermediate storage (e.g. `counts`). These are added via `newVariantTensorValue` in the `cgVariant` function and appear as additional return values in the schema.

- **Residency**: All blocks of a cooperative launch must be resident on the GPU at once, so `makeGrid` trims the grid to fit, and launch partitioning splits a step that still does not fit.

### Single-Pass Scans

With `WaveConfig::singlePass`, `masked_select` and the scans built on the same code (`cumsum`, exclusive sums) use one kernel with a decoupled look-back scan (`tw.masked_select_1pass`) in both multi-kernel and CG mode. Each block publishes its count, and later blocks read their predecessors' counts as they become ready instead of waiting at a barrier. The switch is read once, when the builtins are registered.

### Choosing Between Modes

The mode is fixed for the whole run by the configuration; there is no choice by input size:

1. **`useSingleBlock`** (`--single_block 1`): every op runs on its single-block grid.
2. **`isCg`** true (`--cg 1`): ops that have a CG variant run it as one cooperative launch; the others run their multi-kernel grid.
3. **Otherwise** (`--cg 0` or the default automatic mode): the multi-kernel grid.

Within any mode, `alwaysSingleBlock` ops get one block, and a `singleBlockIfFused` op on a multi-block grid runs on block 0 between barriers. An op whose multi-kernel variant does not exist runs its single implementation.

### Adding New Temporary State

To introduce new shared or scratch storage for a kernel:

1. **Shared memory**: Add entries to `sharedDecls`:
   ```cpp
   .sharedDecls({{"uint32_t", "counter"}, {"Int32X32", "warpSums"}})
   ```
   These become `__shared__` variables and trailing arguments.

2. **Dynamic shared memory** (type depends on input dtype): Use `dynamicSharedDecls`:
   ```cpp
   .dynamicSharedDecls({{0, "accumulator"}})
   ```
   The type is resolved from input 0's dtype. The name is suffixed (e.g. `accumulatorFloat`).

3. **Intermediate tensors** (for multi-kernel and CG variants): Create them in the variant function using `newVariantTensorValue` or `newVariantScalarValue`, register a reserve function for them, and declare them with `declareMultiplyReferencedInput` if more than one stage reads them. They are allocated by the runtime between stages.

4. **Barrier indices** (CG only): Barrier slots are passed as `int32_t bar0, bar1, ...` arguments. Declare the count with `.numBarriers(N)`.

### Summary: masked_select in Three Modes

| Mode | Kernel launches | Synchronization | Registration |
|------|----------------|-----------------|--------------|
| Single-block | 1 | `__syncthreads()` in loop, `counter` shared var | Base `masked_select` with `alwaysSingleBlock` |
| Multi-kernel | 3 (`head`, `add_sizes`, `final`) | Implicit (kernel launch boundary) | `makeMultiKernelVariant` + 3 intrinsic registrations |
| Cooperative grid | 1 | `opBarrier(block, barN)` between stages | `cgVariant` + 1 intrinsic registration with `numBarriers(3)` |

All three modes produce the same output.
