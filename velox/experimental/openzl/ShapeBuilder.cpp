/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "velox/experimental/openzl/ShapeBuilder.h"

#include <array>

#include "velox/experimental/openzl/FrameHeader.h"
#include "velox/experimental/openzl/OpenZlFormat.h"

namespace facebook::velox::openzl::setup {
namespace {

// Collects the key words.
struct KeySink {
  std::vector<uint32_t>& words;
  void put(uint32_t word) {
    words.push_back(word);
  }
};

// The decoder's fixed inputs of a standard codec, which are the encoder's
// singleton outputs (miGraphDesc.nbSOs in OpenZL's decoder registry);
// -1 for a codec the GPU path does not decode.
int fixedInputsOf(uint32_t codecId) {
  switch (codecId) {
    case codec::kDeltaInt:
    case codec::kZstd:
    case codec::kBitpackSerial:
    case codec::kBitpackInt:
    case codec::kRangePack:
    case codec::kConstantSerial:
    case codec::kConstantFixed:
    case codec::kConvertSerialToStruct:
    case codec::kConvertStructToSerial:
    case codec::kConvertStructToNumLe:
    case codec::kConvertNumToStructLe:
    case codec::kConvertSerialToNumLe:
    case codec::kConvertNumToSerialLe:
    case codec::kFseDeprecated:
    case codec::kHuffmanDeprecated:
    case codec::kHuffmanFixedDeprecated:
      return 1;
    case codec::kFseNcount:
      return 1;
    case codec::kQuantizeOffsets:
    case codec::kQuantizeLengths:
    case codec::kTokenizeFixed:
    case codec::kTokenizeNumeric:
    case codec::kFlatpack:
    case codec::kFseV2:
    case codec::kHuffmanV2:
      return 2;
    case codec::kFieldLz:
      return 5;
    case codec::kTransposeSplit:
    case codec::kSplitN:
    case codec::kSplitNStruct:
    case codec::kSplitNNum:
      // All inputs are variable.
      return 0;
    default:
      return -1;
  }
}

bool isConversion(uint32_t codecId) {
  return codecId >= codec::kConvertSerialToStruct &&
      codecId <= codec::kConvertNumToSerialLe;
}

// The most inputs of a transpose or splitn run, as in TransposeRun.cuh
// and ConcatRun.cuh.
constexpr uint32_t kMaxRunPointers = 16;

// The fused kernel member of a codec, in the order of DeviceSetup.cu's
// Member, or 0xFF.
uint8_t memberOf(uint32_t codecId) {
  switch (codecId) {
    case codec::kFseDeprecated:
    case codec::kHuffmanDeprecated:
    case codec::kHuffmanFixedDeprecated:
      return 0;
    case codec::kFieldLz:
      return 1;
    case codec::kQuantizeOffsets:
    case codec::kQuantizeLengths:
      return 2;
    case codec::kTransposeSplit:
      return 3;
    case codec::kDeltaInt:
      return 4;
    case codec::kTokenizeFixed:
    case codec::kTokenizeNumeric:
      return 5;
    case codec::kBitpackSerial:
    case codec::kBitpackInt:
      return 6;
    case codec::kRangePack:
      return 7;
    case codec::kConstantSerial:
    case codec::kConstantFixed:
      return 8;
    case codec::kFlatpack:
    case codec::kFseV2:
    case codec::kHuffmanV2:
    case codec::kFseNcount:
      return 9;
    case codec::kSplitN:
    case codec::kSplitNStruct:
    case codec::kSplitNNum:
      return 10;
    default:
      return 0xFF;
  }
}

// The fields of a shape key, see ShapeProgram.h.
struct KeyFields {
  uint32_t formatVersion;
  uint32_t numNodes;
  uint32_t numStored;
  uint32_t outputType;
  const uint32_t* codecTypes;
  const uint32_t* codecIds;
  const uint32_t* variableOutputs;
  const uint32_t* regens;
  const uint32_t* distances;
  uint32_t numRegens;
};

bool readKey(const std::vector<uint32_t>& key, KeyFields& k) {
  if (key.size() < kShapeKeyHeaderWords) {
    return false;
  }
  k.formatVersion = key[0];
  k.numNodes = key[1];
  k.numStored = key[2];
  k.outputType = key[5];
  const size_t n = k.numNodes;
  if (key[4] != 1 || key.size() < kShapeKeyHeaderWords + 5 * n) {
    return false;
  }
  const uint32_t* p = key.data() + kShapeKeyHeaderWords;
  k.codecTypes = p;
  k.codecIds = p + n;
  k.variableOutputs = p + 2 * n;
  k.regens = p + 3 * n;
  k.distances = p + 5 * n;
  uint64_t numRegens = 0;
  for (size_t u = 0; u < n; ++u) {
    numRegens += k.regens[u];
  }
  if (key.size() != kShapeKeyHeaderWords + 5 * n + numRegens) {
    return false;
  }
  k.numRegens = static_cast<uint32_t>(numRegens);
  return true;
}

class Builder {
 public:
  Builder(const KeyFields& key, std::string* why) : key_{key}, why_{why} {}

  bool build(ShapeProgram& program) {
    const uint64_t numStreams = uint64_t{key_.numStored} + key_.numRegens;
    if (key_.outputType == kTypeString) {
      return fail("string output");
    }
    if (key_.numNodes > kMaxShapeNodes || key_.numNodes > kMaxShapeRuns ||
        numStreams > kMaxShapeStreams || numStreams == 0) {
      return fail("too many nodes or streams");
    }
    prog_ = ShapeProgram{};
    prog_.formatVersion = key_.formatVersion;
    prog_.numStreams = static_cast<uint16_t>(numStreams);
    prog_.numRuns = static_cast<uint16_t>(key_.numNodes);
    prog_.numNodes = static_cast<uint16_t>(key_.numNodes);
    prog_.numStored = static_cast<uint16_t>(key_.numStored);
    if (!wire() || !chooseKinds() || !placeFinal() || !linkFused()) {
      return false;
    }
    program = prog_;
    return true;
  }

 private:
  bool fail(const std::string& reason) {
    if (why_ != nullptr) {
      *why_ = reason;
    }
    return false;
  }

  static std::string codecName(uint32_t codecId) {
    return "codec " + std::to_string(codecId);
  }

  // As OpenZL's chunk decode: node u reads the next fixed + variable
  // slots, last slot first, its regenerated streams are at the end of its
  // inputs plus their distances, and the other slots are the stored streams
  // in slot order.
  bool wire() {
    for (uint32_t s = 0; s < prog_.numStreams; ++s) {
      prog_.streams[s].producer = kNone;
    }
    uint32_t slot = 0;
    uint32_t io = 0;
    uint32_t distance = 0;
    for (uint32_t u = 0; u < key_.numNodes; ++u) {
      if (key_.codecTypes[u] != kStandardCodec) {
        return fail("custom codec");
      }
      const int fixed = fixedInputsOf(key_.codecIds[u]);
      if (fixed < 0) {
        return fail("no GPU decoder for " + codecName(key_.codecIds[u]));
      }
      const uint64_t numInputs =
          static_cast<uint64_t>(fixed) + key_.variableOutputs[u];
      const uint64_t inputEnd = slot + numInputs;
      const uint32_t numOutputs = key_.regens[u];
      if (inputEnd > prog_.numStreams || numInputs == 0 ||
          numInputs > UINT8_MAX || numOutputs != 1 ||
          io + numInputs + numOutputs > kMaxShapeIo) {
        return fail(
            "inputs or outputs of " + codecName(key_.codecIds[u]) + ": " +
            std::to_string(numInputs) + " in, " + std::to_string(numOutputs) +
            " out");
      }
      ShapeRun& run = prog_.runs[u];
      run.trid = static_cast<uint16_t>(key_.codecIds[u]);
      run.node = static_cast<uint16_t>(u);
      run.numInputs = static_cast<uint8_t>(numInputs);
      run.numOutputs = static_cast<uint8_t>(numOutputs);
      run.firstIo = static_cast<uint16_t>(io);
      // The decoder's inputs are its slots in reverse order.
      for (uint32_t i = 0; i < numInputs; ++i) {
        prog_.io[io++] = static_cast<uint16_t>(inputEnd - 1 - i);
      }
      for (uint32_t r = 0; r < numOutputs; ++r) {
        const uint64_t out = inputEnd + key_.distances[distance++];
        if (out >= prog_.numStreams || prog_.streams[out].producer != kNone) {
          return fail("regenerated stream");
        }
        prog_.streams[out].producer = static_cast<uint16_t>(u);
        prog_.io[io++] = static_cast<uint16_t>(out);
      }
      slot = static_cast<uint32_t>(inputEnd);
    }
    uint16_t stored = 0;
    for (uint32_t s = 0; s < prog_.numStreams; ++s) {
      ShapeStream& stream = prog_.streams[s];
      if (stream.producer != kNone) {
        stream.kind = StreamKind::Arena;
        continue;
      }
      stream.kind = StreamKind::Stored;
      stream.type = kTypeSerial;
      stream.eltWidth = 1;
      stream.ref = stored++;
    }
    if (stored != key_.numStored) {
      return fail("stored stream count");
    }
    // A run's inputs come from earlier runs.
    for (uint32_t u = 0; u < key_.numNodes; ++u) {
      const ShapeRun& run = prog_.runs[u];
      for (uint32_t i = 0; i < run.numInputs; ++i) {
        const uint16_t p = prog_.streams[prog_.io[run.firstIo + i]].producer;
        if (p != kNone && p >= u) {
          return fail("input of a later run");
        }
      }
    }
    return true;
  }

  bool chooseKinds() {
    for (uint32_t u = 0; u < prog_.numRuns; ++u) {
      ShapeRun& run = prog_.runs[u];
      const uint16_t in0 = prog_.io[run.firstIo];
      const bool storedInput = prog_.streams[in0].kind == StreamKind::Stored;
      ShapeStream& out = prog_.streams[prog_.io[run.firstIo + run.numInputs]];
      if (isConversion(run.trid)) {
        if (run.numInputs != 1) {
          return fail("conversion inputs");
        }
        run.kind = RunKind::View;
        out.kind = StreamKind::View;
        out.ref = in0;
      } else if (run.trid == codec::kZstd) {
        if (!storedInput) {
          return fail("zstd input is not stored");
        }
        run.kind = RunKind::Zstd;
        ++prog_.numZstd;
      } else {
        run.kind = RunKind::Fused;
        run.member = memberOf(run.trid);
        // The entropy kernel reads its input with __ldg, and the setup
        // kernel reads its block headers: the input must be in the frame.
        if (run.member == 0xFF || (run.member == 0 && !storedInput)) {
          return fail("entropy input is not stored: " + codecName(run.trid));
        }
        // Transpose and the splitn codecs keep one pointer per input.
        if ((run.member == 3 || run.member == 10) &&
            run.numInputs > kMaxRunPointers) {
          return fail(
              "too many inputs of " + codecName(run.trid) + ": " +
              std::to_string(run.numInputs));
        }
        // The entropy v2 member reads its coded input with __ldg, and the
        // setup kernel reads flatpack's and fse_ncount's: it must be in the
        // frame.
        const uint32_t coded = run.trid == codec::kFseNcount ? 0 : 1;
        if (run.member == 9 &&
            prog_.streams[rootOf(prog_.io[run.firstIo + coded])].kind !=
                StreamKind::Stored) {
          return fail("coded input is not stored: " + codecName(run.trid));
        }
      }
    }
    return true;
  }

  // The stream that @p s views, through any chain of views.
  uint16_t rootOf(uint16_t s) const {
    while (prog_.streams[s].kind == StreamKind::View) {
      s = prog_.streams[s].ref;
    }
    return s;
  }

  // The final output is the last slot. A run writes it straight into the
  // caller's buffer, or it is stored and copied.
  bool placeFinal() {
    prog_.finalStream = static_cast<uint16_t>(prog_.numStreams - 1);
    ShapeStream& root = prog_.streams[rootOf(prog_.finalStream)];
    if (root.kind == StreamKind::Arena) {
      root.kind = StreamKind::Destination;
    } else if (root.kind == StreamKind::Stored) {
      prog_.finalCopy = 1;
    } else {
      return fail("final output");
    }
    return true;
  }

  // The run that writes the bytes of input @p i of @p run, or kNone.
  uint16_t producerOf(const ShapeRun& run, uint32_t i) const {
    return prog_.streams[rootOf(prog_.io[run.firstIo + i])].producer;
  }

  // The zstd runs whose outputs @p run reads directly, by @p zstdOrder.
  void linkZstdWaits(ShapeRun& run, const uint8_t* zstdOrder) const {
    run.numZstdWaits = 0;
    for (uint32_t i = 0; i < run.numInputs; ++i) {
      const uint16_t p = producerOf(run, i);
      if (p == kNone || prog_.runs[p].kind != RunKind::Zstd) {
        continue;
      }
      bool seen = false;
      for (uint32_t k = 0; k < run.numZstdWaits; ++k) {
        seen = seen || run.zstdWaits[k] == zstdOrder[p];
      }
      if (seen) {
        continue;
      }
      if (run.numZstdWaits == kMaxShapeZstdWaits) {
        run.numZstdWaits = kWaitAllZstd;
        return;
      }
      run.zstdWaits[run.numZstdWaits++] = zstdOrder[p];
    }
  }

  // Marks the runs that wait for zstd, numbers the fused runs (early,
  // then late) and links each to the fused runs of its launch that
  // produce its inputs.
  bool linkFused() {
    for (uint16_t r = 0; r < prog_.numRuns; ++r) {
      ShapeRun& run = prog_.runs[r];
      run.late = run.kind == RunKind::Zstd;
      for (uint32_t i = 0; i < run.numInputs; ++i) {
        const uint16_t p = producerOf(run, i);
        if (p != kNone) {
          run.late = run.late || prog_.runs[p].late;
        }
      }
    }
    uint16_t numFused = 0;
    for (const uint8_t late : {0, 1}) {
      for (uint16_t r = 0; r < prog_.numRuns; ++r) {
        ShapeRun& run = prog_.runs[r];
        if (run.kind == RunKind::Fused && run.late == late) {
          run.fusedIndex = numFused++;
        }
      }
      if (late == 0) {
        prog_.numEarly = numFused;
      }
    }
    prog_.numFused = numFused;
    std::array<uint8_t, kMaxShapeRuns> zstdOrder{};
    for (uint16_t r = 0, z = 0; r < prog_.numRuns; ++r) {
      if (prog_.runs[r].kind == RunKind::Zstd) {
        zstdOrder[r] = static_cast<uint8_t>(z++);
      }
    }
    for (uint16_t r = 0; r < prog_.numRuns; ++r) {
      ShapeRun& run = prog_.runs[r];
      if (run.kind != RunKind::Fused) {
        continue;
      }
      linkZstdWaits(run, zstdOrder.data());
      std::array<uint16_t, kMaxShapeRuns> producers{};
      uint32_t numProducers = 0;
      for (uint32_t i = 0; i < run.numInputs; ++i) {
        const uint16_t p = producerOf(run, i);
        // An early producer of a late run is done before the late launch
        // starts.
        if (p == kNone || prog_.runs[p].kind != RunKind::Fused ||
            prog_.runs[p].late != run.late) {
          continue;
        }
        bool seen = false;
        for (uint32_t k = 0; k < numProducers; ++k) {
          seen = seen || producers[k] == p;
        }
        if (!seen) {
          producers[numProducers++] = p;
        }
      }
      run.numProducers = static_cast<uint8_t>(numProducers);
      for (uint32_t k = 0; k < numProducers; ++k) {
        ShapeRun& producer = prog_.runs[producers[k]];
        if (producer.numConsumers == kMaxShapeConsumers) {
          return fail("too many consumers");
        }
        producer.consumers[producer.numConsumers++] = run.fusedIndex;
      }
    }
    return true;
  }

  const KeyFields& key_;
  std::string* why_;
  ShapeProgram prog_{};
};

} // namespace

FrameStatus shapeKeyOf(
    const uint8_t* frame,
    size_t size,
    std::vector<uint32_t>& key,
    bool wholeFrame) {
  key.clear();
  KeySink sink{key};
  HeaderParse header{};
  return parseHeaders(frame, size, sink, nullptr, header, wholeFrame);
}

bool buildShape(
    const std::vector<uint32_t>& key,
    ShapeProgram& program,
    std::string* why) {
  KeyFields fields{};
  if (!readKey(key, fields)) {
    if (why != nullptr) {
      *why = "malformed key";
    }
    return false;
  }
  return Builder{fields, why}.build(program);
}

} // namespace facebook::velox::openzl::setup
