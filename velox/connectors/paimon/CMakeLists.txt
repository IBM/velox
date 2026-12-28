# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

velox_add_library(
  velox_paimon_split
  PaimonConnectorSplit.cpp
  PaimonDataFileMeta.cpp
  PaimonDeletionFile.cpp
  PaimonRowKind.cpp
  HEADERS
  PaimonConnectorSplit.h
  PaimonDataFileMeta.h
  PaimonDeletionFile.h
  PaimonRowKind.h
)

velox_link_libraries(velox_paimon_split velox_connector velox_dwio_common velox_encode fmt::fmt)

velox_add_library(velox_paimon_column_handle PaimonColumnHandle.cpp HEADERS PaimonColumnHandle.h)

velox_link_libraries(velox_paimon_column_handle velox_file_connector velox_type)

velox_add_library(velox_paimon_table_options PaimonTableOptions.cpp HEADERS PaimonTableOptions.h)

velox_link_libraries(velox_paimon_table_options velox_exception Folly::folly fmt::fmt)

velox_add_library(velox_paimon_java PaimonJava.cpp HEADERS PaimonJava.h)

velox_link_libraries(velox_paimon_java velox_functions_utf8_utils velox_exception Folly::folly)

velox_add_library(velox_paimon_bloom_filter64 PaimonBloomFilter64.cpp HEADERS PaimonBloomFilter64.h)

velox_add_library(
  velox_paimon_table_handle
  PaimonMergeEngine.cpp
  PaimonTableHandle.cpp
  HEADERS
  PaimonMergeEngine.h
  PaimonTableHandle.h
)

velox_link_libraries(
  velox_paimon_table_handle
  velox_paimon_split
  velox_paimon_table_options
  velox_paimon_special_fields
  velox_file_connector
  velox_core
  velox_type
)

velox_add_library(
  velox_paimon_binary_row
  PaimonBinaryRow.cpp
  HEADERS
  PaimonBinaryRow.h
  PaimonConstants.h
)

velox_link_libraries(
  velox_paimon_binary_row
  velox_paimon_split
  velox_common_compression
  velox_type
  velox_common_base
  velox_vector
  velox_exception
)

velox_add_library(velox_paimon_commit_message PaimonCommitMessage.cpp HEADERS PaimonCommitMessage.h)

velox_link_libraries(
  velox_paimon_commit_message
  velox_paimon_binary_row
  velox_paimon_java
  velox_paimon_split
  velox_exception
)

velox_add_library(velox_paimon_chars PaimonChars.cpp HEADERS PaimonChars.h)
velox_link_libraries(velox_paimon_chars velox_vector velox_exception)
velox_add_library(
  velox_paimon_compaction
  compact/CompactManager.cpp
  compact/CompactRewriter.cpp
  compact/CompactStrategy.cpp
  compact/CompactTask.cpp
  compact/CompactionResult.cpp
  compact/IntervalPartition.cpp
  compact/KeyComparator.cpp
  compact/Levels.cpp
  HEADERS
  compact/CompactManager.h
  compact/CompactRewriter.h
  compact/CompactStrategy.h
  compact/CompactTask.h
  compact/CompactionResult.h
  compact/IntervalPartition.h
  compact/KeyComparator.h
  compact/Levels.h
)

velox_link_libraries(
  velox_paimon_compaction
  velox_paimon_binary_row
  velox_paimon_commit_message
  velox_type
  velox_exception
)

velox_add_library(
  velox_paimon_bucket_function
  PaimonBucketFunction.cpp
  HEADERS
  PaimonBucketFunction.h
)

velox_link_libraries(
  velox_paimon_bucket_function
  velox_paimon_chars
  velox_paimon_binary_row
  velox_paimon_table_options
  velox_hive_hash
  velox_core
  velox_vector
  velox_exception
)

velox_add_library(
  velox_paimon_partition_computer
  PaimonPartitionComputer.cpp
  PaimonPartitionPath.cpp
  HEADERS
  PaimonPartitionComputer.h
  PaimonPartitionPath.h
)

velox_link_libraries(
  velox_paimon_partition_computer
  velox_paimon_binary_row
  velox_functions_string
  velox_vector
  velox_type
  velox_exception
  fmt::fmt
)

velox_add_library(velox_paimon_special_fields PaimonSpecialFields.cpp HEADERS PaimonSpecialFields.h)

velox_link_libraries(
  velox_paimon_special_fields
  velox_dwio_common
  velox_type
  velox_exception
  Folly::folly
)

velox_add_library(
  velox_paimon_insert_table_handle
  PaimonInsertTableHandle.cpp
  HEADERS
  PaimonInsertTableHandle.h
)

velox_link_libraries(
  velox_paimon_insert_table_handle
  velox_paimon_binary_row
  velox_paimon_bucket_function
  velox_paimon_java
  velox_paimon_special_fields
  velox_paimon_split
  velox_paimon_table_handle
  velox_paimon_table_options
  velox_common_compression
  velox_connector
  velox_dwio_common
  velox_exception
)

velox_add_library(
  velox_paimon_merge_function
  PaimonFieldAggregator.cpp
  PaimonHashMap.cpp
  PaimonHllSketch.cpp
  PaimonMergeFunction.cpp
  PaimonPartialUpdateMergeFunction.cpp
  PaimonRoaringBitmap.cpp
  PaimonThetaSketch.cpp
  aggregate/AggregatorErrors.cpp
  aggregate/BitmapAggregators.cpp
  aggregate/CollectionAggregators.cpp
  aggregate/PaimonValues.cpp
  aggregate/PickAggregators.cpp
  aggregate/SketchAggregators.cpp
  aggregate/ValueAggregators.cpp
  HEADERS
  PaimonFieldAggregator.h
  PaimonHashMap.h
  PaimonHllSketch.h
  PaimonMergeFunction.h
  PaimonPartialUpdateMergeFunction.h
  PaimonRoaringBitmap.h
  PaimonThetaSketch.h
  aggregate/AggregatorErrors.h
  aggregate/BitmapAggregators.h
  aggregate/CollectionAggregators.h
  aggregate/PaimonValues.h
  aggregate/PickAggregators.h
  aggregate/SketchAggregators.h
  aggregate/ValueAggregators.h
)

velox_link_libraries(
  velox_paimon_merge_function
  velox_paimon_binary_row
  velox_paimon_split
  velox_paimon_table_handle
  velox_hive_hash
  velox_murmur3_hash32_base
  velox_functions_utf8_utils
  velox_memory
  velox_vector
  Boost::headers
)

velox_add_library(
  velox_paimon_file_index
  PaimonBitmapIndex.cpp
  PaimonBloomFilterIndex.cpp
  PaimonBsiIndex.cpp
  PaimonColumnIndex.cpp
  PaimonRangeBitmapIndex.cpp
  PaimonRowKeys.cpp
  HEADERS
  PaimonBitmapIndex.h
  PaimonBloomFilterIndex.h
  PaimonBsiIndex.h
  PaimonColumnIndex.h
  PaimonRangeBitmapIndex.h
  PaimonRowKeys.h
)

velox_link_libraries(
  velox_paimon_file_index
  velox_paimon_bloom_filter64
  velox_paimon_insert_table_handle
  velox_paimon_java
  velox_paimon_merge_function
  velox_common_base
  velox_memory
  velox_vector
  velox_exception
  Folly::folly
)

velox_add_library(
  velox_paimon_connector
  PaimonCast.cpp
  PaimonColumnsCaster.cpp
  PaimonConnector.cpp
  PaimonDataSink.cpp
  PaimonDataSource.cpp
  PaimonDeletionVectorReader.cpp
  PaimonFieldMergeSplitReader.cpp
  PaimonFileIndexWriter.cpp
  PaimonMergeSplitReader.cpp
  PaimonMergeStream.cpp
  PaimonMergeTreeWriter.cpp
  PaimonSchemaEvolution.cpp
  PaimonSplitReader.cpp
  compact/MergeTreeReader.cpp
  HEADERS
  PaimonCast.h
  PaimonColumnsCaster.h
  PaimonConfig.h
  PaimonConnector.h
  PaimonDataSink.h
  PaimonDataSource.h
  PaimonDeletionVectorReader.h
  PaimonFieldMergeSplitReader.h
  PaimonFileIndexWriter.h
  PaimonMergeSplitReader.h
  PaimonMergeStream.h
  PaimonMergeTreeWriter.h
  PaimonSchemaEvolution.h
  PaimonSplitReader.h
  compact/MergeTreeReader.h
)

velox_link_libraries(
  velox_paimon_connector
  velox_paimon_bucket_function
  velox_paimon_chars
  velox_paimon_commit_message
  velox_paimon_compaction
  velox_paimon_file_index
  velox_paimon_insert_table_handle
  velox_paimon_java
  velox_paimon_merge_function
  velox_paimon_split
  velox_paimon_table_handle
  velox_paimon_table_options
  velox_paimon_column_handle
  velox_paimon_partition_computer
  velox_file_connector
  velox_hive_connector
  velox_dwio_common
  velox_casts
  velox_time
  velox_functions_utf8_utils
  velox_exec
  Boost::headers
)

# Writes stamp Paimon field IDs into Parquet files. OSS builds have no Nimble
# writer factory, so they write no Nimble files.
if(VELOX_ENABLE_PARQUET)
  velox_link_libraries(velox_paimon_connector velox_dwio_parquet_writer)
endif()

if(${VELOX_BUILD_TESTING})
  add_subdirectory(tests)
  add_subdirectory(compact/tests)
endif()

if(${VELOX_ENABLE_BENCHMARKS})
  add_subdirectory(benchmarks)
endif()
