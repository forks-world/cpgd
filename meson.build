project('cpgd', 'c',
  version: '0.1.0',
  license: 'PostgreSQL',
  default_options: [
    'c_std=gnu11',
    'warning_level=2',
    'werror=true',
    'buildtype=debugoptimized',
  ],
)

threads_dep = dependency('threads')
py3 = find_program('python3')
inc = include_directories('include', 'tests')

cpgd_proto_sources = files(
  'src/cpgd_wire.c',
  'src/cpgd_client.c',
)

libcpgd_client = static_library('cpgd_client',
  cpgd_proto_sources,
  include_directories: inc,
)

cpgd_core_sources = files(
  'src/pagestore_core.c',
  'src/pagestore_fault.c',
  'src/storage_posix.c',
  'src/pagestore_layer.c',
  'src/pagestore_layer_store.c',
  'src/pagestore_manifest.c',
  'src/pagestore_memtable.c',
  'src/pagestore_pgcache.c',
  'src/pagestore_prune.c',
  'src/pagestore_compaction_prune.c',
  'src/pagestore_retention.c',
  'src/pagestore_wal_store.c',
  'src/pagestore_wal_segment.c',
  'src/pagestore_walidx_prune.c',
  'src/pagestore_walidx_snapshot.c',
  'src/pagestore_forkmeta_prune.c',
  'src/pagestore_forkmeta_snapshot.c',
  'src/pagestore_store_owner.c',
)

cpgd_archive_progress_sources = files(
  'src/pagestore_archive_progress_store.c',
  'src/pagestore_archive_progress_txn.c',
  'src/pagestore_archive_progress_authority.c',
)

# --- Main daemon & CLI tools -----------------------------------------------

cpgd = executable('cpgd',
  files('src/cpgd.c') + cpgd_proto_sources + cpgd_core_sources + cpgd_archive_progress_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: true,
)

cpgd_inspect = executable('cpgd_inspect',
  files('tools/cpgd_inspect.c') + cpgd_proto_sources,
  include_directories: inc,
  install: true,
)

cpgd_vacuum = executable('cpgd_vacuum',
  files('tools/cpgd_vacuum.c') + cpgd_proto_sources,
  include_directories: inc,
  install: true,
)

cpgd_import = executable('cpgd_import',
  files('tools/cpgd_import.c') + cpgd_proto_sources,
  include_directories: inc,
  install: true,
)

cpgd_format_versions = executable('cpgd_format_versions',
  files('tools/cpgd_format_versions.c', 'src/pagestore_spdk_super.c') + cpgd_core_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: true,
)

cpgd_bench = executable('cpgd_bench',
  files('tools/cpgd_bench.c') + cpgd_proto_sources,
  include_directories: inc,
  install: false,
)

# --- Crash & workload clients ----------------------------------------------

cpgd_layer_crash_client = executable('cpgd_layer_crash_client',
  files('tests/pagestore_layer_crash_client.c') + cpgd_proto_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: false,
)

cpgd_gc_crash_client = executable('cpgd_gc_crash_client',
  files('tests/pagestore_gc_crash_client.c') + cpgd_proto_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: false,
)

# --- New protocol & concurrency suite --------------------------------------

cpgd_wire_test = executable('cpgd_wire_test',
  files('tests/cpgd_wire_test.c') + cpgd_proto_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: false,
)
test('cpgd_wire', cpgd_wire_test, timeout: 30)

cpgd_protocol_test = executable('cpgd_protocol_test',
  files('tests/cpgd_protocol_test.c') + cpgd_proto_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: false,
)
test('cpgd_protocol', cpgd_protocol_test, args: [cpgd], depends: [cpgd], timeout: 60)

# --- Standalone daemon & backpressure & soak & fuzz suites -----------------

pagestore_test = executable('pagestore_test',
  files('tests/pagestore_test.c') + cpgd_proto_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: false,
)
test('pagestore_daemon_suite', pagestore_test,
  args: [cpgd, cpgd_inspect],
  depends: [cpgd, cpgd_inspect],
  timeout: 300,
)

pagestore_backpressure_daemon_test = executable('pagestore_backpressure_daemon_test',
  files('tests/pagestore_backpressure_daemon_test.c') + cpgd_proto_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: false,
)
test('pagestore_backpressure_daemon', pagestore_backpressure_daemon_test,
  args: [cpgd],
  depends: [cpgd],
  timeout: 120,
)

test('wal_vacuum', py3,
  args: [files('tests/wal_vacuum_test.py'), cpgd, cpgd_vacuum, cpgd_inspect],
  depends: [cpgd, cpgd_vacuum, cpgd_inspect],
  timeout: 120,
)

pagestore_soak_test = executable('pagestore_soak_test',
  files('tests/pagestore_soak_test.c') + cpgd_proto_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: false,
)
test('pagestore_soak', pagestore_soak_test,
  args: [cpgd],
  depends: [cpgd],
  timeout: 300,
)

pagestore_fuzz_helpers_test = executable('pagestore_fuzz_helpers_test',
  files('tests/pagestore_fuzz_helpers_test.c') + cpgd_proto_sources,
  include_directories: inc,
  install: false,
)
test('pagestore_fuzz_helpers', pagestore_fuzz_helpers_test, timeout: 30)

pagestore_fuzz_test = executable('pagestore_fuzz_test',
  files('tests/pagestore_fuzz_test.c') + cpgd_proto_sources,
  include_directories: inc,
  dependencies: [threads_dep],
  install: false,
)
test('pagestore_op_fuzz', pagestore_fuzz_test,
  args: [cpgd],
  depends: [cpgd],
  env: {'PAGESTORE_FUZZ_BUGB_WORKAROUND': '1', 'PAGESTORE_FUZZ_OPS': '2000'},
  timeout: 180,
)

# --- Core storage engine unit tests ----------------------------------------

unit_tests_core = [
  ['pagestore_tiering_test', 'tests/pagestore_tiering_test.c'],
  ['pagestore_forkmeta_cutover_test', 'tests/pagestore_forkmeta_cutover_test.c'],
  ['pagestore_forkmeta_crash_matrix_test', 'tests/pagestore_forkmeta_crash_matrix_test.c'],
  ['pagestore_gc_test', 'tests/pagestore_gc_test.c'],
  ['pagestore_control_prune_test', 'tests/pagestore_control_prune_test.c'],
  ['pagestore_artifact_lifecycle_test', 'tests/pagestore_artifact_lifecycle_test.c'],
  ['pagestore_lifecycle_prune_test', 'tests/pagestore_lifecycle_prune_test.c'],
  ['pagestore_p5_test', 'tests/pagestore_p5_test.c'],
  ['pagestore_viewcap_test', 'tests/pagestore_viewcap_test.c'],
  ['pagestore_writev_rollback_test', 'tests/pagestore_writev_rollback_test.c'],
]

foreach t : unit_tests_core
  exe = executable(t[0],
    files(t[1]) + cpgd_core_sources,
    include_directories: inc,
    dependencies: [threads_dep],
    install: false,
  )
  test(t[0], exe, timeout: 120)
endforeach

pagestore_timeline_test = executable('pagestore_timeline_test',
  files('tests/pagestore_timeline_test.c') + cpgd_core_sources,
  include_directories: inc,
  c_args: ['-DPAGESTORE_RELATION_INSPECTION_TEST', '-DPAGESTORE_RETENTION_TEST'],
  dependencies: [threads_dep],
  install: false,
)
test('pagestore_timeline_test', pagestore_timeline_test, timeout: 120)

pagestore_backpressure_test = executable('pagestore_backpressure_test',
  files('tests/pagestore_backpressure_test.c') + cpgd_core_sources,
  include_directories: inc,
  c_args: ['-DPAGESTORE_BACKPRESSURE_TEST'],
  dependencies: [threads_dep],
  install: false,
)
test('pagestore_backpressure_test', pagestore_backpressure_test, timeout: 120)

pagestore_wal_reclaim_core_test = executable('pagestore_wal_reclaim_core_test',
  files('tests/pagestore_wal_reclaim_core_test.c') + cpgd_core_sources + cpgd_archive_progress_sources,
  include_directories: inc,
  c_args: ['-DPAGESTORE_RELATION_INSPECTION_TEST'],
  dependencies: [threads_dep],
  install: false,
)
test('pagestore_wal_reclaim_core', pagestore_wal_reclaim_core_test, timeout: 120)

pagestore_async_flusher_test = executable('pagestore_async_flusher_test',
  files('tests/pagestore_async_flusher_test.c') + cpgd_core_sources,
  include_directories: inc,
  c_args: ['-DPAGESTORE_ASYNC_FLUSHER_TEST', '-DPAGESTORE_ASSERT_CHECKING'],
  dependencies: [threads_dep],
  install: false,
)
test('pagestore_async_flusher', pagestore_async_flusher_test, timeout: 120)

# Focused component unit tests
component_tests = [
  ['pagestore_layer_test', files('tests/pagestore_layer_test.c', 'src/pagestore_layer.c', 'src/pagestore_layer_store.c', 'src/pagestore_fault.c', 'src/pagestore_store_owner.c', 'src/pagestore_prune.c', 'src/pagestore_compaction_prune.c')],
  ['pagestore_layer_store_test', files('tests/pagestore_layer_store_test.c', 'src/pagestore_layer_store.c', 'src/pagestore_layer.c', 'src/pagestore_fault.c', 'src/pagestore_store_owner.c')],
  ['pagestore_pgcache_test', files('tests/pagestore_pgcache_test.c', 'src/pagestore_pgcache.c')],
  ['pagestore_manifest_test', files('tests/pagestore_manifest_test.c', 'src/pagestore_manifest.c', 'src/pagestore_layer.c', 'src/pagestore_layer_store.c', 'src/pagestore_fault.c', 'src/pagestore_store_owner.c')],
  ['pagestore_retention_test', files('tests/pagestore_retention_test.c', 'src/pagestore_retention.c', 'src/pagestore_fault.c')],
  ['pagestore_retention_crash_test', files('tests/pagestore_retention_crash_test.c', 'src/pagestore_retention.c', 'src/pagestore_fault.c')],
  ['pagestore_walidx_prune_test', files('tests/pagestore_walidx_prune_test.c', 'src/pagestore_walidx_prune.c')],
  ['pagestore_forkmeta_prune_test', files('tests/pagestore_forkmeta_prune_test.c', 'src/pagestore_forkmeta_prune.c')],
  ['pagestore_walidx_snapshot_test', files('tests/pagestore_walidx_snapshot_test.c', 'src/pagestore_walidx_snapshot.c')],
  ['pagestore_forkmeta_snapshot_test', files('tests/pagestore_forkmeta_snapshot_test.c', 'src/pagestore_forkmeta_snapshot.c')],
  ['storage_posix_wal_test', files('tests/storage_posix_wal_test.c', 'src/storage_posix.c', 'src/pagestore_store_owner.c')],
  ['storage_posix_fork_owner_test', files('tests/storage_posix_fork_owner_test.c', 'src/storage_posix.c', 'src/pagestore_store_owner.c', 'src/pagestore_manifest.c', 'src/pagestore_layer.c', 'src/pagestore_layer_store.c', 'src/pagestore_fault.c')],
  ['storage_archive_progress_test', files('tests/storage_archive_progress_test.c', 'src/storage_posix.c', 'src/pagestore_store_owner.c', 'src/pagestore_archive_progress_txn.c', 'src/pagestore_archive_progress_store.c')],
  ['pagestore_archive_progress_txn_test', files('tests/pagestore_archive_progress_txn_test.c', 'src/pagestore_archive_progress_txn.c')],
  ['pagestore_archive_progress_format_test', files('tests/pagestore_archive_progress_format_test.c')],
  ['pagestore_archive_progress_test', files('tests/pagestore_archive_progress_test.c')],
  ['pagestore_archive_policy_test', files('tests/pagestore_archive_policy_test.c')],
  ['pagestore_fault_test', files('tests/pagestore_fault_test.c', 'src/pagestore_fault.c')],
  ['pagestore_spdk_super_test', files('tests/pagestore_spdk_super_test.c', 'src/pagestore_spdk_super.c')],
  ['pagestore_wal_segment_test', files('tests/pagestore_wal_segment_test.c', 'src/pagestore_wal_segment.c')],
  ['pagestore_wal_store_test', files('tests/pagestore_wal_store_test.c', 'src/pagestore_wal_store.c', 'src/pagestore_wal_segment.c', 'src/pagestore_fault.c')],
  ['pagestore_prune_test', files('tests/pagestore_prune_test.c', 'src/pagestore_prune.c')],
  ['pagestore_prune_capped_test', files('tests/pagestore_prune_capped_test.c', 'src/pagestore_prune.c')],
  ['pagestore_forkmeta_prune_capped_test', files('tests/pagestore_forkmeta_prune_capped_test.c', 'src/pagestore_forkmeta_prune.c')],
  ['pagestore_materializer_marker_test', files('tests/pagestore_materializer_marker_test.c')],
]

foreach t : component_tests
  exe = executable(t[0], t[1],
    include_directories: inc,
    dependencies: [threads_dep],
    install: false,
  )
  test(t[0], exe, timeout: 60)
endforeach

storage_posix_fd_cache_test = executable('storage_posix_fd_cache_test',
  files('tests/storage_posix_fd_cache_test.c', 'src/storage_posix.c', 'src/pagestore_store_owner.c'),
  include_directories: inc,
  c_args: ['-DPAGESTORE_POSIX_FD_TEST'],
  dependencies: [threads_dep],
  install: false,
)
test('storage_posix_fd_cache_test', storage_posix_fd_cache_test, timeout: 60)

# --- H1 crash scenarios & format fixtures ----------------------------------

test('store_owner_recovery', py3,
  args: [files('harness/tests/test_store_owner_recovery.py'),
         '--daemon-binary', cpgd,
         '--inspect-binary', cpgd_inspect],
  depends: [cpgd, cpgd_inspect],
  timeout: 120,
)

test('harness_daemon_fault_recovery', py3,
  args: [files('harness/pagestore_harness.py'),
         '--capabilities', files('harness/capabilities.json'),
         '--daemon-fault-recovery', files('harness/scenarios/daemon_fault_recovery.jsonl'),
         '--daemon-binary', cpgd,
         '--inspect-binary', cpgd_inspect],
  depends: [cpgd, cpgd_inspect],
  timeout: 90,
)

foreach layer_scenario : [
  'image_layer_after_create',
  'image_layer_after_write',
  'image_layer_after_seal',
  'image_layer_after_manifest_add',
]
  test('harness_' + layer_scenario, py3,
    args: [files('harness/pagestore_harness.py'),
           '--capabilities', files('harness/capabilities.json'),
           '--daemon-fault-recovery', files('harness/scenarios/' + layer_scenario + '.jsonl'),
           '--daemon-binary', cpgd,
           '--layer-client-binary', cpgd_layer_crash_client,
           '--inspect-binary', cpgd_inspect],
    depends: [cpgd, cpgd_layer_crash_client, cpgd_inspect],
    timeout: 90,
  )
endforeach

foreach gc_scenario : [
  'page_prune_after_frontier',
  'page_compaction_after_publish',
  'page_gc_after_mark_delete',
  'wal_index_after_frontier',
  'wal_reclaim_before_unlink',
  'wal_reclaim_after_unlink',
  'wal_reclaim_before_dir_fsync',
  'timeline_delete_after_deleting',
  'timeline_delete_after_wal_cleanup',
  'timeline_delete_mid_segment_tombstone',
  'timeline_delete_after_segment_tombstone',
  'timeline_delete_after_deleted',
  'timeline_delete_before_deleting',
  'manifest_compact_after_tmp_sync',
  'manifest_compact_after_rename',
  'forkmeta_after_prepare',
  'forkmeta_after_manifest_commit',
  'forkmeta_after_source_rewrite',
  'forkmeta_after_snapshot_gc',
]
  test('harness_' + gc_scenario, py3,
    args: [files('harness/pagestore_harness.py'),
           '--capabilities', files('harness/capabilities.json'),
           '--daemon-fault-recovery', files('harness/scenarios/' + gc_scenario + '.jsonl'),
           '--daemon-binary', cpgd,
           '--gc-client-binary', cpgd_gc_crash_client,
           '--inspect-binary', cpgd_inspect],
    depends: [cpgd, cpgd_gc_crash_client, cpgd_inspect],
    timeout: 90,
  )
endforeach

posix_fixtures = [
  'fixtures/posix-mvp-baseline',
  'fixtures/posix-forkmeta-crc',
  'fixtures/posix-wal-payload-identity',
  'fixtures/posix-backend-objects',
  'fixtures/posix-artifact-lifecycle',
  'fixtures/posix-timeline-delete-holes',
  'fixtures/posix-timeline-delete-holes-seqcap',
  'fixtures/posix-timeline-delete-holes-forkmeta-v4',
  'fixtures/posix-timeline-delete-holes-horizon-v2',
  'fixtures/posix-timeline-delete-holes-checkpoint-fence-v3',
  'fixtures/posix-timeline-delete-holes-checkpoint-fence-v3-pg18',
  'fixtures/posix-timeline-delete-holes-index-bases',
]

fixture_args = []
foreach fx : posix_fixtures
  fixture_args += meson.current_source_dir() / fx
endforeach

test('persisted_format_fixtures', py3,
  args: [files('harness/pagestore_fixture.py'), '--check'] + fixture_args + [
         '--daemon-binary', cpgd,
         '--client-binary', cpgd_gc_crash_client,
         '--inspect-binary', cpgd_inspect,
         '--format-tool', cpgd_format_versions],
  depends: [cpgd, cpgd_gc_crash_client, cpgd_inspect, cpgd_format_versions],
  timeout: 180,
)
