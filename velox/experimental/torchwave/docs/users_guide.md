# TorchWave User's Guide

## Introduction

### What is TorchWave?

TorchWave is a fused GPU execution engine for PyTorch FX graphs. It takes an exported PyTorch model (a `.pt2` file produced by `torch.export`) and executes it on the GPU using fused CUDA kernels. Instead of launching one CUDA kernel per operation — as PyTorch's eager mode or the nativert serial executor does — TorchWave fuses multiple operations into a single kernel launch, reducing launch overhead, improving data locality, and increasing GPU utilization. Operations TorchWave has no kernel for run as standalone nativert kernels, so any exported graph can run.

TorchWave is designed for feature preprocessing workloads in recommendation models. These workloads typically consist of many small elementwise operations, scatter/gather indexing, masked selects, and concatenations — exactly the kind of operations that benefit most from kernel fusion.

Key capabilities:

- **Elementwise fusion**: Chains of pointwise operations (add, mul, clamp, relu, etc.) are compiled into a single grid-strided CUDA kernel. Fusion continues through views and into row reductions.
- **Multi-block kernels**: Operations like `cat`, `index_put`, `masked_select`, and `cumsum` that need all blocks to cooperate run either as a sequence of kernel launches (multi-kernel mode, the default) or as one cooperative launch with inter-block barriers (CG mode).
- **Cost-balanced grids**: The runtime gives each fused operation a share of the thread blocks proportional to its cost, learns per-op cost multipliers from measured block clocks, and splits a badly balanced step into several back-to-back launches.
- **Memory management**: Intermediates are freed after the last step that reads them. Values with compatible lifetimes share one allocation (allocation groups), carved from a persistent per-execution arena. Fused concatenations write their operands directly into the result.
- **Asynchronous host**: The host runs ahead of the GPU. The GPU stream and the PyTorch stream used by standalone ops are ordered with CUDA events, and device-to-host transfers are read only when a later step needs them.
- **JIT CUDA compilation**: Kernels are compiled at runtime via NVRTC, with optional on-disk caching.
- **Whole-graph API**: A `.pt2` can be loaded and run from C++ (`TorchWaveModel`) or Python (`_torchwave`), as an alternative to AOTInductor.
- **Reference frame verification**: Every intermediate value can be compared against a CPU reference to pinpoint the first divergent operation.

## Building

### Buck

The engine is `//velox/experimental/torchwave:torch_wave`. Tests and tools are in `//velox/experimental/torchwave/tests`. The Python extension is `//velox/experimental/torchwave:_torchwave`, with the Python modules `:aot`, `:multi_signature`, and `:dynamo_backend`.

### CMake

TorchWave builds in the open-source Velox tree against a released libtorch. nativert, which libtorch does not ship, is compiled from the PyTorch source at the libtorch revision. CMake downloads that source unless `-DTORCHWAVE_PYTORCH_SOURCE_DIR=<pytorch checkout>` points at one. This is the build the CI job (`.github/workflows/torchwave.yml`) runs:

```bash
export TORCH_DIR=/opt/libtorch          # unzipped libtorch-shared-with-deps
cmake -B _build/release -GNinja \
  -DCMAKE_BUILD_TYPE=Release \
  -DVELOX_MONO_LIBRARY=OFF \
  -DVELOX_BUILD_TESTING=ON \
  -DVELOX_ENABLE_TORCHWAVE=ON \
  -DCMAKE_CUDA_ARCHITECTURES=70 \
  -DCMAKE_CUDA_COMPILER=/usr/local/cuda-12.9/bin/nvcc
targets=$(sed -n 's/^add_executable(\(torchwave_[a-z_]*\).*/\1/p' \
  velox/experimental/torchwave/tests/CMakeLists.txt)
cmake --build _build/release --target torch_wave torch_wave_graph_view $targets
```

`VELOX_ENABLE_TORCHWAVE` turns on `VELOX_ENABLE_WAVE`. The test binaries are named `torchwave_<name>` (for example `torchwave_executor_test`, `torchwave_graph_tool`) and are written to `_build/release/velox/experimental/torchwave/tests`. Run them with ctest from that directory:

```bash
ctest --label-exclude cuda_driver --output-on-failure   # tests that need no GPU
ctest --label-regex cuda_driver --output-on-failure     # GPU tests
```

Environment variables that help on smaller or older GPUs:

| Variable | Effect |
|----------|--------|
| `WAVE_CUDA_ARCH=70` | Compile the generated kernels as PTX for an older compute capability (same as `--cuda_arch`). |
| `WAVE_NVRTC_INCLUDE_PATH` | CUDA include directory for NVRTC, e.g. `/usr/local/cuda-12.9/include`. |
| `TORCHWAVE_SKIP_TIMING_CHECKS=1` | Skip test assertions on GPU clock measurements. |

## Running a Model

### From Python

`aot.compile_and_package` writes an exported program to a `.pt2`. `_torchwave.load` compiles it, and `run` executes it:

```python
import torch
from velox.experimental.torchwave import _torchwave as tw
from velox.experimental.torchwave.aot import compile_and_package

ep = torch.export.export(model, example_args)
compile_and_package(ep, "/tmp/model.pt2")      # decompose=True by default
tw.set_kernel_cache_dir("/tmp/twcache")        # optional; set knobs before load
m = tw.load("/tmp/model.pt2")                  # model_name="" picks the first model
outs = m.run(list(example_args),
             stream=torch.cuda.current_stream().cuda_stream)
```

- `run(inputs, stream=0)` takes one value per graph user input, in order. `None` and `str` fill a dead input slot, `int` and `float` become scalars, and anything else must be a tensor on host or device. It returns a list of device tensors.
- `run_reuse` keeps one execution frame across calls, so weights and constants are set once. Use it for a single caller; use `run` for concurrent callers.
- `stream` is the CUDA stream the run waits on and synchronizes; pass the caller's current stream. The GIL is released during the run.
- Configuration setters: `set_trace`, `set_num_sms`, `set_is_cg`, `set_enable_reuse`, `set_kernel_cache_dir`, `set_pack_inputs`. `wave_config()` returns the configuration, with `block_size` and `all_standalone` writable.
- `last_perf_report()` returns the [performance report](#understanding-the-performance-report) of the last run on this thread when the trace includes `kTiming` (16).

A compiled model runs any input sizes, but it is tied to the dtypes, ranks, and None structure of the exported graph. `multi_signature.MultiSignatureModel(model)` wraps an `nn.Module` and exports and compiles one TorchWave model per distinct signature, with every dimension dynamic. Scalars are part of the signature because export bakes them into the graph.

`dynamo_backend.register()` registers a `torch.compile` backend named `"torchwave"`:

```python
from velox.experimental.torchwave import dynamo_backend
dynamo_backend.register()
compiled = torch.compile(model, backend="torchwave", dynamic=True)
```

### From C++

`TorchWaveModel` (`Model.h`) is the C++ entry point, used in place of an AOTInductor model container:

```cpp
#include "velox/experimental/torchwave/Model.h"

auto model = torch::wave::TorchWaveModel::load("model.pt2");
std::vector<c10::IValue> inputs = ...;   // graph user-input order
auto outputs = model->run(inputs);       // device tensors
```

`load` also has forms that take a model name and a `nativert::ExecutorConfig`, and `loadFromReader` takes an open archive reader. `runReuse` and `runTensors` mirror the Python methods. `load` prepares the graph for the GPU before compiling it: it removes data-dependent asserts, moves the graph to CUDA, rewrites operations that have no GPU kernel, and inserts copies to CPU for arguments that must stay on the host. See the [Programming Guide](programming.md) for the lower-level `WaveGraphExecutor` API.

### Packed Inputs

A recommendation model's sparse features often arrive as one rank-1 `int64` input holding all features back to back, which the graph immediately splits into per-feature tensors. With packing on, TorchWave rewrites that split so the host can send the input compressed. Each feature is stored at its narrowest byte width as an offset from its minimum value, and a `tw.unpack_slot` kernel decodes it on the device.

To use it, enable packing before load, then encode the inputs before every run:

```python
tw.set_pack_inputs(True)
m = tw.load("/tmp/model.pt2")
for index, value, stats in m.encode_packed_inputs(inputs, num_threads=4):
    inputs[index] = value
outs = m.run(inputs)
```

`m.pack_recipes()` describes what was rewritten. In C++, call `setPackInputs(true)` before `TorchWaveModel::load`, then encode with `encodePackedInputs(model->packRecipes(), inputs, options, /*stats=*/nullptr)` from `PackedInput.h`. The encoder is the separate library `:packed_input`, so a data loader can encode batches without linking the engine. An input qualifies only if its sole consumer is a `split_with_sizes` on dimension 0, with every split size a distinct symbolic input or a constant.

## Test Model Workflow

The test workflow runs a model through `executor_test`, which compares serial CPU, serial GPU, and TorchWave execution. It has two steps:

1. **Export the model** from Python to a `.pt2` archive (and a `_results.pt` reference file).
2. **Run the model** through `executor_test`.

### Step 1: Write a Test Model

Create an `nn.Module` that exercises the operations you want to test. Place it in `torchwave/tests/`. For example:

```python
import torch
from torch import nn, Tensor

class ElementTest(nn.Module):
    def forward(self, a: Tensor, b: Tensor) -> tuple[Tensor, Tensor]:
        s = a + b
        d = a - b
        return s * d, torch.clamp(s, 0, 100)
```

Then write a companion `_run_pt2.py` script that creates sample inputs, runs the module eagerly to produce reference outputs, and exports the model. The existing scripts take `--output_dir` (default: a `data/` directory next to the script) and write `<name>.pt2` and `<name>_results.pt` there:

```python
module = ElementTest()
a = torch.arange(10000, dtype=torch.float)
b = torch.arange(10000, dtype=torch.float) * 0.5
results = module(a, b)
torch.save(list(results), f"{output_dir}/element_test_results.pt")

with torch.no_grad():
    exported = torch.export.export(module, (a, b), strict=False)
torch.export.save(exported, f"{output_dir}/element_test.pt2")
```

Add corresponding `python_library` and `python_binary` targets to the `BUCK` file (see existing entries for the pattern), then generate the data straight into the test data directory. Run from `fbcode/`:

```bash
buck run velox/experimental/torchwave/tests:element_test_run_pt2 -- \
  --output_dir $PWD/velox/experimental/torchwave/tests/data
```

An optional third file, `<name>_inputs.pt`, holds a flat list of input values (one per graph user input). When present it replaces the sample inputs stored in the archive.

### Step 2: Run with executor_test

```bash
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test
```

The `--custom` flag takes a base name (without the `.pt2` / `_results.pt` suffix), or an absolute path. A relative name resolves under `velox/experimental/torchwave/tests` when the working directory is `fbcode/`, and under the working directory otherwise. Running from anywhere else gives "file not found" errors. The test:

1. Loads the `.pt2` model, the `_results.pt` reference outputs, and `_inputs.pt` if present. A missing reference file only skips verification.
2. Runs the model through the **nativert serial CPU executor** and verifies outputs match the reference.
3. Runs through the **nativert serial GPU executor** (one PyTorch kernel launch per op) and verifies.
4. Compiles the model into a **WaveGraph** and runs it through the **Wave executor**, then verifies.
5. Prints timing for all three paths, including the cold first run and host-to-device copy time.

Add `--wave_only` to skip the serial CPU and serial GPU runs (useful when iterating on Wave-specific issues):

```bash
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test --wave_only
```

To run several batches through one compiled graph, pass `--batch_inputs a_inputs.pt,b_inputs.pt`. Each batch is checked against its `_results.pt` if there is one, then timed.

### Using graph_tool

`graph_tool` is a standalone binary for inspecting `.pt2` files without running them:

```bash
buck run @//mode/opt velox/experimental/torchwave/tests:graph_tool -- \
  --pt2 path/to/model.pt2 --print_graph
```

Useful flags:

| Flag | Description |
|------|-------------|
| `--pt2 PATH` | Path to the `.pt2` file (required unless `--describe_pt` is given). |
| `--list_models` | List model names in the archive and exit. |
| `--model_name S` | Only process models whose name contains `S`. |
| `--print_graph` | Print the graph signature and output node as an expression tree. |
| `--print_params` | Print model parameters and sample input metadata. |
| `--compile` | Compile the graph into a WaveGraph and print the result. |
| `--full_load` | Run each model through the full `TorchWaveModel::load` pipeline (graph preparation, optimization, partitioning, compilation) and report any errors. |
| `--optimize` | Apply graph optimization passes before printing. |
| `--value_meta` | Show value type and rank annotations. |
| `--describe_pt PATH` | Describe the contents of a `.pt` file (tensor shapes, dtypes). |
| `--print_options OPTS` | Set NodePrinter formatting (see [Print Options](#print-options)). |

Example — inspect a model's compiled WaveGraph structure (run from `velox/experimental/torchwave/tests`, since `--pt2` is relative to the working directory):

```bash
buck run @//mode/opt velox/experimental/torchwave/tests:graph_tool -- \
  --pt2 data/element_test.pt2 --compile
```

## Common Flags

The examples in this guide use Buck. A CMake build produces the same binaries as `torchwave_executor_test`, `torchwave_graph_tool`, and so on, with the same flags; run them from `velox/experimental/torchwave/tests` so relative `data/...` paths resolve. `select_report.sh` runs the Buck target.

The flags below are defined in the executor test harness, so every test binary built on it accepts them (`executor_test`, `model_test`, `compile_test`, and others). Most map to fields of `WaveConfig`. The harness copies them into the configuration once per test suite. `--cg` and `--single_block` are applied per test.

### WaveConfig Flags

| Flag | Default | WaveConfig Field | Description |
|------|---------|-----------------|-------------|
| `--block_dim N` | 256 | `blockSize` | CUDA thread block size (threads per block). |
| `--standalone_kernels` | false | `allStandalone` | Treat all operations as standalone kernel launches (no fusion). Useful for isolating bugs to individual ops. |
| `--single_block N` | -1 | `useSingleBlock` | 1 = run every op on its single-block grid. -1 and 0 leave the choice to `--cg`. |
| `--cg N` | -1 | `isCg` | 1 = run ops that have a cooperative variant as one cooperative launch. -1 (auto) and 0 run the multi-kernel grid. Allocation groups are built only when this is 0 or 1 (see [Memory and Scheduling Flags](#memory-and-scheduling-flags)). |
| `--trace N` | 0 | `trace` | Trace bit mask (see [Using Tracing](#using-tracing)). |
| `--trace_values IDS` | "" | `traceValues` | Comma-separated value ids to trace (see [Using Tracing](#using-tracing)). |
| `--tensor_print_limit N` | 100 | `tensorPrintElementLimit` | Max elements printed per tensor when tracing. 0 = no limit. |
| `--kernel_cache_dir DIR` | "" | `kernelCacheDir` | Directory for caching compiled CUDA kernels (cubin files). Avoids recompilation across runs. |
| `--max_elementwise_vars N` | 7 | `maxElementwiseVars` | Max pointer variables in elementwise codegen. Beyond this threshold, storage expressions are inlined instead of using named variables. |
| `--out_of_line_expr_size N` | 10000 | `outOfLineExprSize` | Character threshold for extracting elementwise subtrees into `__noinline__` device helper functions. 0 disables extraction. |
| `--no_elementwise_fast_path` | false | `noElementwiseFastPath` | Skip the elementwise fast path; always generate the slow path with `complexIdx`. Useful for debugging fast-path-specific bugs. |
| `--throw_on_error` | true | `throwOnError` | Throw after execution if a device-side error is detected. Set to false to print the error and continue. |
| `--continue_after_mismatch` | false | `continueAfterMismatch` | Log reference frame mismatches but continue instead of throwing. Useful for seeing all mismatches at once. |
| `--kernel_debug_output` | false | `kernelDebugOutput` | Enable device-side debug `printf`. Emergency use only — floods output. |
| `--kernel_line_info` | false | `kernelLineInfo` | Compile kernels with `-lineinfo` so compute-sanitizer and profilers can map to source lines. Keeps `-O3`. |
| `--debug_single_ops` | false | `debugSingleOps` | Launch each kernel op as a standalone invocation, waiting between launches. Makes device-side errors attributable to a single op. |
| `--reverify` | false | `reverify` | Re-verify all previously-passed reference values on every step to detect value corruption. |
| `--auto_adjust_cost` | true | `autoAdjustCost` | Adjust per-op cost multipliers after each execution based on actual thread block clock distribution. Improves block allocation balance across repeated runs. Pass `--auto_adjust_cost=false` for a fixed grid. |
| `--print_timing` | false | `printTiming` | Print per-step host timing. |
| `--per_op_standalone_timing` | false | `perOpStandaloneTiming` | Synchronize after every eager standalone op to time it individually. Distorts the GPU idle numbers in the performance report. |

### Memory and Scheduling Flags

These control the runtime mechanisms described in the [Programming Guide](programming.md#runtime-mechanisms). All map to `WaveConfig` fields of the same name in camel case. The defaults are the tested configuration; the flags exist to measure what each mechanism contributes.

| Flag | Default | Description |
|------|---------|-------------|
| `--free_intermediates` | true | Release each intermediate after its last use. |
| `--step_last_use` | true | Release at the last step that reads a value rather than at the end of its node. |
| `--max_delayed_free N` | 1073741824 | Bytes of released-but-not-yet-freed memory that steps still in flight may hold before the host waits for the GPU. 0 disables the ceiling. |
| `--group_arena` | true | Carve allocation groups from a persistent per-execution arena. |
| `--group_arena_max_bytes N` | 16777216 | Groups at least this large are allocated directly instead of from the arena. |
| `--run_ahead` | true | Let the host queue later nodes without waiting for the GPU at node boundaries. |
| `--defer_d2h` | true | Read a step's device-to-host results only when a later step needs them. |
| `--enable_reuse` | true | Let an op write in place into an input at that input's unique last use. |
| `--elide_clones` | true | Remove clones whose source and copy are never written. Needs `--enable_reuse`. |
| `--decompose_lists` | true | Rewrite ops that produce a tensor list into one node per tensor. |
| `--input_contiguous` | false | Assume inputs and weights are contiguous (verified at run time). |
| `--sync_each_step` | false | Drain the streams after every step, for exact peak-memory measurement. Slows the run. |

### Launch Partitioning Flags

A step whose ops cannot keep the GPU busy evenly is split into several back-to-back launches. These map to `WaveConfig` fields of the same name, except `--prefer_per_sm`, which fills `WaveConfig::preferBlocksPerSm`.

| Flag | Default | Description |
|------|---------|-------------|
| `--partition_launches` | true | Enable launch partitioning. |
| `--max_launch_waves N` | 3 | Maximum launches a step is split into. |
| `--launch_skew_threshold X` | 1.3 | Predicted makespan of a step that has not run yet, over that of a perfectly balanced, fully occupied one, at which the step is split. |
| `--launch_split_min_us X` | 30 | Block idle time, in GPU microseconds, measured on the step's previous execution, at which the step is split. |
| `--min_block_us X` | 100 | GPU microseconds of work a block should carry before partitioning adds another block. |
| `--prefer_per_sm OPS` | "" | Comma-separated `<opcode>=<blocks>` overrides of blocks per SM, with opcodes as printed in the Op Legend of the performance report. |

### Execution Flags

These flags control `executor_test` behavior but do not map to `WaveConfig`:

| Flag | Default | Description |
|------|---------|-------------|
| `--custom NAME` | "" | Base name of the test model (e.g. `data/element_test`). The test appends `.pt2`, `_results.pt`, and `_inputs.pt`. |
| `--wave_only` | false | Skip serial CPU and serial GPU runs. |
| `--num_repeats N` | 1 | Number of timed repetitions, at least 1. Timing stats (min/avg/median/p90/max) are printed for each executor. |
| `--print_repeat_times` | false | Print the wall time of each timed repetition. |
| `--verify_repeats` | false | Verify the outputs of every timed repetition, not only the first run. |
| `--single_ops N` | -1 | -1 = after the timed runs, also run in debug-single-ops mode; 0 = normal only; 1 = single-ops only. Use 0 when profiling. |
| `--batch_inputs FILES` | "" | Comma-separated `_inputs.pt` files to run through the same compiled graph. |
| `--standalone_timing` | false | Print per-op standalone execution times after the Wave run. |
| `--print_full_mismatch` | false | Print full tensor contents for mismatched outputs. |
| `--list N` | 0 | List the WaveGraph before execution: 0 = off, 1 = expressions (kExprs), 2 = grid info (kGrids). |
| `--save_reference_frame PATH` | "" | Save a reference frame from the serial CPU run (see [Using Reference Frames](#using-reference-frames)). |
| `--reference_frame PATH` | "" | Load a reference frame and verify Wave intermediates against it. |
| `--pack_inputs` | false | Rewrite and encode [packed inputs](#packed-inputs) for each run. |
| `--save_model NAME` | "" | With `--custom`, save the graph as `NAME.pt2` plus a synthetic-data spec `NAME.spec`. |
| `--run_synthetic NAME` | "" | Load `NAME.pt2` and `NAME.spec`, generate synthetic inputs, and compare the serial GPU executor against Wave. |

### Print Options

The `--print_options` flag (available on both `graph_tool` and `executor_test`) controls how node expressions are formatted. It takes a comma-separated list of tokens. Prefix a token with `-` to turn it off (e.g. `-II`).

| Token | Effect |
|-------|--------|
| `D<n>` | Set max recursion depth. `D3` shows at most 3 levels of nested expressions. |
| `L<n>` | Set max argument list length. `L4` truncates argument lists beyond 4 entries. |
| `S` | Short names — strip `torch.ops.aten.` prefix and `.default` / `.Tensor` suffixes. |
| `V` | Per-line values — each node is printed on its own line with output ids, rather than inlined. |
| `NA` | No attributes — suppress node attributes in the output. |
| `VN` | Value names — print values by their graph name instead of `%id`. |
| `GN` | Graph names — print leaf values with their tensor metadata and shape. |
| `II` | Inline intermediates (default). |
| `OI` | Show output ids before expressions. |
| `CR` | Compress consecutive output id ranges (e.g. `[%5 - %8]`). |
| `T` | Show type annotations (e.g. `(2Df)` for 2D float). |
| `OF` | Show output descriptor flags. |

Example:

```bash
buck run @//mode/opt velox/experimental/torchwave/tests:graph_tool -- \
  --pt2 data/element_test.pt2 --print_graph --print_options "D3,S,VN"
```

## Using Reference Frames

Reference frames let you compare every intermediate value produced by the Wave executor against the values produced by the nativert serial CPU executor. This is the primary tool for debugging correctness issues.

### Step 1: Generate a Reference Frame

Run the model through `executor_test` with `--save_reference_frame` to capture all intermediate values from the serial CPU execution. The serial CPU run is needed, so do not pass `--wave_only`:

```bash
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test \
  --save_reference_frame /tmp/ref_frame.twref
```

This saves every `ValueId`'s tensor or scalar value as computed by the nativert serial executor on CPU. The file uses TorchWave's own format, which is memory-mapped and loaded in parallel, so frames of many gigabytes load quickly. Frames saved in the older pickled `.pt` format still load.

### Step 2: Run Wave with the Reference Frame

Pass the saved frame back with `--reference_frame`:

```bash
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test --wave_only \
  --reference_frame /tmp/ref_frame.twref
```

After each execution step (each kernel launch or standalone op), the Wave executor compares every output value against the reference. The first mismatch throws with a message identifying the value id, the producing node, and the magnitude of the difference. The performance report warns when reference checking is on and leaves the checking time out of the wall time.

### Related Flags

- **`--continue_after_mismatch`**: Instead of throwing on the first mismatch, log all mismatches and continue. This is useful for seeing the full scope of a problem — sometimes a single root cause (e.g. a bad constant cast) manifests as mismatches on many downstream nodes.

- **`--reverify`**: On every step, re-check all previously-verified values. This detects corruption — a value that was correct after step N but gets overwritten before step N+2 (e.g. because two ops share a buffer or a barrier is missing). Without `--reverify`, each value is checked only once, immediately after it is produced.

- **`--throw_on_error`**: Controls whether device-side errors (out-of-range indices, etc.) throw or are printed. When debugging with reference frames, you usually want this set to `true` (the default) so execution stops at the first error. Set to `false` when you want to see all errors and mismatches in a single run.

### Workflow Tips

A typical debugging session:

```bash
# 1. Generate the reference frame (runs serial CPU, saves intermediates)
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/my_model \
  --save_reference_frame /tmp/ref.twref

# 2. Run Wave with the reference, see all mismatches
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/my_model --wave_only \
  --reference_frame /tmp/ref.twref --continue_after_mismatch

# 3. Narrow down: add --reverify to detect corruption
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/my_model --wave_only \
  --reference_frame /tmp/ref.twref --reverify

# 4. Debug a specific value: trace it
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/my_model --wave_only \
  --reference_frame /tmp/ref.twref --trace_values "42,43,44"
```

To tell a fusion bug from a mode-specific one, rerun with `--standalone_kernels`, `--cg 0`, `--cg 1`, or `--single_block 1`. To find a device-side memory error, add `--kernel_line_info` and run under compute-sanitizer.

## Using the Select Benchmark

The select benchmark measures TorchWave's performance on `masked_select` workloads with varying numbers of fused operations and input sizes.

### Generating Benchmark Data

The benchmark script generates `.pt2` and `_results.pt` files for a matrix of configurations:

- **N** (number of `masked_select` operations): 1, 2, 4, 8, 16, 32, 64, 128
- **Size** (input tensor length): 1K to 1M elements

```bash
buck run velox/experimental/torchwave/tests:select_benchmark -- \
  --output_dir $PWD/velox/experimental/torchwave/tests/data
```

This writes files named `select_<N>_<size>.pt2` and `select_<N>_<size>_results.pt` into the output directory.

### Running the Benchmark

Run individual configurations through `executor_test`:

```bash
# 32 masked_selects on 64K-element inputs
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/select_32_64000 \
  --wave_only --num_repeats 10 --single_ops 0
```

The output shows timing for the Wave executor with min/avg/median/p90/max over the repeated runs. Compare against the serial GPU timing (drop `--wave_only`) to see the speedup from fusion.

### Running the Full Sweep

The `select_report.sh` script sweeps all N x size combinations and prints a table with p90 timings for serial GPU, wave (multi-block), wave (CG), and wave (single-block) modes. Each configuration runs 40 repeats.

```bash
bash velox/experimental/torchwave/tests/select_report.sh path/to/data/directory
```

The script takes the directory containing the generated `select_*.pt2` files as its argument. Output is a formatted table:

```
n     size     serial_gpu_p90      wave_p90      wave_cg_p90  wave_1blk_p90
----  --------  ---------------  ---------------  ---------------  ---------------
1      1000              12              8             10              7
1      2000              14              9             11              8
...
```

## Using Tracing

### The `--trace` Flag

The `--trace` flag takes a bit mask that controls what execution information is printed:

| Bit | Value | Name | Output |
|-----|-------|------|--------|
| 0 | 1 | `kNodes` | Node headers — prints the node target and its expression tree for each operation as it executes. |
| 1 | 2 | `kLaunches` | Launch details — prints per-launch info including thread block count, element count, and the operations in each launch. Also prints standalone node invocations. |
| 2 | 4 | `kTensors` | Tensor outputs — after each standalone node, prints the shape and first elements of each output tensor. |
| 3 | 8 | `kFrame` | Frame values — prints value ids and tensor summaries for output slots after standalone execution. |
| 4 | 16 | `kTiming` | Performance report — times every step with CUDA events and, at the end of execution, prints the [performance report](#understanding-the-performance-report). |
| 5 | 32 | `kGrid` | Grid lines — one line per step from the block allocator: ops, blocks, cost, predicted skew, occupancy, and the launches when the step is split. |

Combine bits by adding them. For example, `--trace 3` enables both node headers and launch details. `--trace 16` enables only the timing report.

```bash
# Node headers + launch details
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test --wave_only --trace 3

# Timing report only
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test --wave_only --trace 16
```

### The `--trace_values` Flag

`--trace_values` takes a comma-separated list of value ids (the `%N` numbers from the graph) and prints the full tensor contents for those values as they flow through the serial CPU and Wave executors. Value tracing does not apply to the serial GPU executor.

```bash
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test \
  --trace_values "5,10,15"
```

Each traced value is printed once — the first time it appears in the frame after being computed. The output includes a label indicating which executor and phase produced it: `serial input`, `serial in`, and `serial out` for the CPU serial path; `input` and `output` for the Wave path.

Use `--tensor_print_limit N` to control how many elements are printed per tensor. The default is 100. Set to 0 for no limit (prints the entire tensor), but be cautious with large tensors.

```bash
# Print up to 500 elements per traced tensor
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test \
  --trace_values "5,10" --tensor_print_limit 500
```

### Finding Value IDs

To figure out which value ids to trace, use `graph_tool` to print the graph with value ids visible:

```bash
buck run @//mode/opt velox/experimental/torchwave/tests:graph_tool -- \
  --pt2 data/element_test.pt2 --print_graph --print_options "V,S"
```

The `V` option prints each node on its own line with output ids (e.g. `(%5) = add(%1, %2)`). The `S` option shortens operation names. You can then pick the ids of interest for `--trace_values`.

### The `--list` Flag

Use `--list` to print the compiled WaveGraph structure before execution:

```bash
# Print fused expression trees (how ops are grouped)
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test --wave_only --list 1

# Print grid info (block counts, element counts per launch)
buck run @//mode/opt velox/experimental/torchwave/tests:executor_test -- \
  --gtest_filter="*.custom" --custom data/element_test --wave_only --list 2
```

## Understanding the Performance Report

The performance report is printed when `--trace 16` (`kTiming`) is set. From Python, read it with `_torchwave.last_perf_report()`. It provides a structured breakdown of where time is spent during Wave execution. With `--num_repeats N`, the report is printed for every timed repetition, under a `--- repeat i ---` header, so you can observe how the cost adjustment converges.

Timing uses CUDA events recorded around every step, so the host does not wait for the GPU to measure it. Host times (what the CPU spent issuing work) and GPU times (what the device spent running it) are reported separately.

### Run Summary

The report opens with whole-run figures. Lines for mechanisms that are off are omitted.

```
=== Performance Report ===
E2E wall time: 113318 us (0.113 s)
Input throughput: 18.79 GB/s (2129.2 MB input)
Internal throughput: 187.03 GB/s (21193.8 MB total data)
Peak GPU RAM: ...
```

| Line | Meaning |
|------|---------|
| E2E wall time | Wall clock time of the execution, from the first launch through the final stream synchronization. Reference-check time is excluded. |
| Input throughput | Total user input tensor bytes divided by wall time. When this exceeds the host-to-device transfer bandwidth, the preproc is faster than the data can arrive. |
| Internal throughput | Sum of all kernel input and output bytes divided by wall time. Measures the memory bandwidth used by all fused kernels. |
| Peak GPU RAM | Highest device memory in use during the run, and how much of it was allocated after the run started. |
| Last-use release | Values released after their last use, and how many of them before their node's last step. |
| Host run-ahead | How many steps the host had queued ahead of the GPU, on average and at most, and how often the queue was empty. |
| Alloc groups | Groups and the tensors in them, which is how many allocator calls the groups saved. Also the allocator calls on the step path and the group arena's hits and misses. |
| Delayed frees | Peak memory held by released values whose steps were still in flight, and how often the `--max_delayed_free` ceiling forced a wait. |
| Host waits on returned values | Steps where the host waited for a device-to-host result, and how long. Also how many transfers were deferred. |
| Kernel time / Standalone time / GPU idle / Interpretation time | Where the run went: fused kernels, standalone ops, the GPU waiting for work, and host time spent issuing work, broken down by phase. |
| D2H dependencies | Steps that read a value an earlier step returned to the host. Each such read limits run-ahead. |
| Grid balance | Steps grouped by predicted skew (slowest block over average), the worst step, and how many steps were split into several launches. |
| WaveConfig | The configuration fields that differ from their defaults. |

### Nodes

Nodes correspond to `CompiledNode` objects — the units of computation the WaveGraph is partitioned into (see the [Programming Guide](programming.md#partitioning-into-nodes)). They are listed in order of **decreasing wall time** (most expensive first).

```
Node 10: 25948 us
  step 0: 260 us  blocks=422  GPU RAM=1.2GB  in=1748572.6KB out=2215952.5KB  ...
    [gather=152 grid=0 alloc=0(call=0 setup=0) fill=48 kernel=60 gpu=13007 idle=0] standalone=182
```

A node's wall time is its host interpretation time plus the larger of its kernel and standalone GPU times, plus GPU idle time.

### Steps

Within a node, steps execute sequentially. Multi-kernel operations (like multi-block reductions) produce multiple steps separated by kernel boundaries. Steps are listed in **execution order**.

The figure after the step index is host time: the sum of `gather`, `grid`, `alloc`, `fill` and `kernel` below. Each kernel step shows:

- **blocks**: Total thread blocks launched across all ops in this step.
- **GPU RAM**: Device memory in use at this step.
- **in/out**: Input and output data volume from the kernel parameter tensors.
- **GB/s**: Input plus output bytes divided by the `kernel` time below.
- **elided copies**, **allocGroups**: Copies removed in this step, and allocation groups carved in it.
- **[gather=... grid=... alloc=... fill=... kernel=... gpu=... idle=...]**: Time breakdown in microseconds:
  - **gather**: Resolving the step's operands from the value table.
  - **grid**: Computing block assignments via `makeGrid`. Zero when the previous grid still fits.
  - **alloc**: Allocating output tensors, split into allocator calls (`call`) and computing sizes and building views (`setup`).
  - **fill**: Writing `Tensor` descriptors and scalar values into the pinned parameter buffer.
  - **kernel**: Host time to issue the launch and its transfers.
  - **gpu**: Device time of the step's kernels, from CUDA events.
  - **idle**: Device time the step's stream waited before the step started.
- **shortcut=N**: Microseconds spent on metadata-only standalone ops run on the host.
- **standalone=N**: Microseconds spent issuing standalone ops in this step. A trailing `*` means standalone time exceeded kernel time (the step was standalone-bound, not GPU-bound). **standaloneGpu** is their device time.
- **d2hDep=[...]**: Ops in this step that read a value returned to the host by an earlier step.
- **[target xN, ...]**: The standalone ops in this step, by target.
- **noDtoH**: No device-to-host transfer was needed for this step (all outputs stay on device).

Standalone-only steps (no kernel launch) show a simpler format:

```
  step 2: 1 standalones  GPU RAM=1.2GB  35444 us
```

### Thread Block Balance

For kernel steps, the balance report shows how evenly work is distributed across thread blocks:

```
    balance: util=71.5% sync=4.8% maxClk=18212443 blocks=422
```

- **util**: Utilization — `totalClocks / (maxClocks * numBlocks) * 100`. 100% means all blocks finished at the same time. Lower values mean some blocks finished early and waited.
- **sync**: Percentage of total clock cycles spent in barrier synchronization (CG `opBarrier` calls).
- **maxClk**: The slowest thread block's clock cycle count. This determines the step's GPU time.
- **blocks**: Total thread blocks in this step.

A step split into several launches adds `makespan=` (the sum of the launches' slowest blocks) and `launches=N` to the balance line, then one line per launch with its utilization, slowest block, and block count. Utilization is then computed per launch.

### Per-Op Breakdown

Within each step, ops are listed in order of **decreasing max thread block clock** (the op with the highest max time first):

```
      op 33 (1 blocks, 42.0K): clk max/avg/min=18212443/18212443/18212443 barrier=0
      op 50 (379 blocks, 4.6M): clk max/avg/min=13108060/13088815/13062912 barrier=266094907
```

- **op N**: The op code (index into the kernel's operation table).
- **blocks**: Number of thread blocks assigned to this op.
- **42.0K / 4.6M**: Number of elements this op processes (K = thousands, M = millions).
- **clk max/avg/min**: Thread block clock cycles. max is the slowest block, min is the fastest. Large max/min spread indicates uneven data distribution or memory access patterns.
- **barrier**: Total barrier clock cycles across all blocks (from CG `opBarrier` calls).

In a split step, each op line also shows how many of its blocks went to each launch.

When an op's max clock is much higher than other ops in the same step, it's the bottleneck. `--auto_adjust_cost` (on by default) increases the cost multiplier for such ops so they get more blocks on subsequent iterations.

### Top Consumers

```
=== Top Consumers ===
  Node 10: 25948 us (22.8%)
  Node 8: 4561 us (4.0%)
```

Lists the top 10 nodes by wall time, with percentage of total node time. Helps identify which nodes dominate execution.

### Standalones by Target

```
Standalones by target (% wall time):
  35443 us (31.3%) x1: torch.ops.aten.unique_consecutive.default
```

Lists every standalone target with its total time, share of E2E wall time, and call count. These ops run through PyTorch's standard dispatch rather than fused TorchWave kernels. They represent optimization opportunities — either by fusing them into kernels or by optimizing the standalone implementation.

### Op Legend

```
=== Op Legend ===
  Top ops by clocks: op 50 41.2%, op 0 9.8%, ...
  Op 0 cost=98.0 clocks=... (9.8%) (%351) = to.dtype(%350, ...) ...
  Op 50 cost=2172.0 clocks=... (41.2%) (%5538) = to.dtype(...)  ...
```

Maps each op code referenced in the per-op breakdown to its expression tree, cost, and share of all thread block clocks. The first line lists the ten ops with the most clocks. Entries are sorted by op code. The cost is the per-element weight used by `makeGrid` to distribute thread blocks proportionally. Higher cost means more blocks per element. The expression tree shows what the op computes, with inner nodes abbreviated when the tree is deep.
