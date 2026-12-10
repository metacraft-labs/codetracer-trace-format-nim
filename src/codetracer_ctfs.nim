{.push raises: [].}

## CTFS (CodeTracer File System) container format — Nim implementation.
##
## This is the main entry point. Import this module to get access to the
## full CTFS API:
##
##   import codetracer_ctfs
##
## Submodules:
##   - base40: filename encoding/decoding
##   - types: type definitions, constants, low-level helpers
##   - block_mapping: multi-level chain mapping
##   - container: create/read/write/close operations
##   - container_append: adding internal files to an already-closed container
##   - compact: the version-6 compact profile's directory body (reference
##     encoder and decoder; `ctfs-container.md` §1d)
##   - streaming: streaming mode for concurrent readers
##   - chunk_index: inline chunk header encode/decode
##   - live_page: the live coordination page (`ctfs-container.md` §6)
##   - live_reader: opening and following a container, attached or file-only
##   - keyed_store, keyed_stream, b1, page_store, h1, s3, corrmark_live,
##     thread_records, snapshot_records, monotone_run, namespace_live: keyed
##     members (`ctfs-container.md` §7a; `ctfs-keyed-families.md` §5.8) and
##     the MCR families built on them
##   - repack, salvage: dead space and the canonical repack; salvage of an
##     abandoned live coordination page

import codetracer_ctfs/base40
import codetracer_ctfs/types
import codetracer_ctfs/block_mapping
import codetracer_ctfs/container
import codetracer_ctfs/container_append
import codetracer_ctfs/compact
import codetracer_ctfs/streaming
import codetracer_ctfs/chunk_index
import codetracer_ctfs/live_page
import codetracer_ctfs/live_reader
import codetracer_ctfs/keyed_store
import codetracer_ctfs/b1
import codetracer_ctfs/page_store
import codetracer_ctfs/keyed_stream
import codetracer_ctfs/h1
import codetracer_ctfs/s3
import codetracer_ctfs/corrmark_live
import codetracer_ctfs/thread_records
import codetracer_ctfs/snapshot_records
import codetracer_ctfs/monotone_run
import codetracer_ctfs/namespace_live
import codetracer_ctfs/repack
import codetracer_ctfs/salvage
import codetracer_ctfs/fixed_record_table
import codetracer_ctfs/variable_record_table
import codetracer_ctfs/zstd_bindings
import codetracer_ctfs/frame_limit
import codetracer_ctfs/seekable_zstd
import codetracer_ctfs/chunked_compressed_table
import codetracer_ctfs/namespace_descriptor
import codetracer_ctfs/sub_block_pool
import codetracer_ctfs/btree
import codetracer_ctfs/namespace
import codetracer_ctfs/shard_writer
import codetracer_ctfs/sharded_namespace
import codetracer_ctfs/space_analyzer
import codetracer_ctfs/partial_trace_cache
import codetracer_ctfs/ram_cache
import codetracer_ctfs/cached_trace_reader
import codetracer_ctfs/query_protocol
import codetracer_ctfs/network_reader
import codetracer_ctfs/replication
import codetracer_ctfs/split_trace
import codetracer_ctfs/trace_storage_config
import codetracer_ctfs/trace_storage_reader

import codetracer_trace_types
import codetracer_trace_writer/varint
import codetracer_trace_writer/split_binary
import codetracer_trace_writer/interning_table
import codetracer_trace_writer/value_stream
import codetracer_trace_writer/call_stream
import codetracer_trace_writer/io_event_stream
import codetracer_trace_writer/new_trace_reader

export base40
export types
export block_mapping
export container
export container_append
export compact
export streaming
export chunk_index
export live_page
export live_reader
export keyed_store
export b1
export page_store
export keyed_stream
export h1
export s3
export corrmark_live
export thread_records
export snapshot_records
export monotone_run
export namespace_live
export repack
export salvage
export fixed_record_table
export variable_record_table
export zstd_bindings
export frame_limit
export seekable_zstd
export chunked_compressed_table
export namespace_descriptor
export sub_block_pool
export btree
export namespace
export shard_writer
export sharded_namespace
export space_analyzer
export partial_trace_cache
export ram_cache
export cached_trace_reader
export query_protocol
export network_reader
export replication
export split_trace
export trace_storage_config
export trace_storage_reader

export codetracer_trace_types
export varint
export split_binary
export interning_table
export value_stream
export call_stream
export io_event_stream
export new_trace_reader
