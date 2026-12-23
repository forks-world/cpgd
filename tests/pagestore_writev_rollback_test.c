/*
 * pagestore_writev_rollback_test.c
 *   Tests crash-safe tail rollback, zero-invalidation + mandatory retirement,
 *   gap-free ENOENT handling, and fail-closed poisoning when ps_writev_batch()
 *   encounters a partial/failed seg_write().
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "pagestore_core.h"
#include "pagestore_storage.h"
#include "pagestore_test_temp.h"

#define TEST_PAGE_SIZE 8192u

static int	checks = 0;
static int	failures = 0;

static void
check(int cond, const char *msg)
{
	checks++;
	if (!cond)
	{
		failures++;
		fprintf(stderr, "FAIL: %s (errno=%d)\n", msg, errno);
	}
}

static PsKey
make_rel_key(uint32_t rel)
{
	PsKey		k;

	memset(&k, 0, sizeof(k));
	k.klass = PS_KLASS_RELATION;
	k.spcOid = 1663;
	k.dbOid = 16384;
	k.relNumber = rel;
	k.forkNum = 0;
	return k;
}

static void
fill_page(unsigned char *pg, uint64_t lsn, unsigned char fill)
{
	uint32_t	hi = (uint32_t) (lsn >> 32);
	uint32_t	lo = (uint32_t) (lsn & 0xFFFFFFFFu);

	memset(pg, fill, TEST_PAGE_SIZE);
	memcpy(pg, &hi, 4);
	memcpy(pg + 4, &lo, 4);
}

static uint32_t
get_nblocks(const PsKey *key)
{
	PsChannel	ch;

	memset(&ch, 0, sizeof(ch));
	ch.opcode = PS_OP_NBLOCKS;
	ch.timeline = 0;
	ch.key = *key;
	ch.req_lsn = UINT64_MAX;
	ch.status = PS_STATUS_OK;
	ps_lifecycle_read_lock();
	ps_admission_read_lock();
	ps_lock_shard_rd(ps_shard_of(key));
	if (!ps_handle_meta(&ch) || ch.status != PS_STATUS_OK)
	{
		ps_unlock_shard(ps_shard_of(key));
		ps_admission_read_unlock();
		ps_lifecycle_read_unlock();
		return UINT32_MAX;
	}
	ps_unlock_shard(ps_shard_of(key));
	ps_admission_read_unlock();
	ps_lifecycle_read_unlock();
	return ch.result;
}

static int
read_block(const PsKey *key, uint32_t blk, unsigned char *out, uint64_t *ver_out)
{
	int			rc;
	uint64_t	ver = 0;

	ps_lifecycle_read_lock();
	ps_admission_read_lock();
	ps_lock_shard_rd(ps_shard_of(key));
	rc = read_resolve(0, key, blk, UINT64_MAX, 0, out, &ver);
	ps_unlock_shard(ps_shard_of(key));
	ps_admission_read_unlock();
	ps_lifecycle_read_unlock();
	if (ver_out)
		*ver_out = ver;
	return rc;
}

static int
write_one_page(const PsKey *key, uint32_t blk, const unsigned char *pg,
			   PsArtifactRefuseReason *reason_out)
{
	uint64_t	seq = 0;
	int			rc;

	ps_lifecycle_read_lock();
	ps_admission_read_lock();
	ps_lock_shard_wr(ps_shard_of(key));
	rc = ps_artifact_write(0, key, blk, pg, 0, 0, &seq, reason_out);
	ps_unlock_shard(ps_shard_of(key));
	ps_admission_read_unlock();
	ps_lifecycle_read_unlock();
	return rc;
}

static int
write_batch(const PsKey *key, uint32_t start_blk, const unsigned char *pages,
			uint32_t nblocks, uint32_t *failed_idx_out,
			PsArtifactRefuseReason *reason_out)
{
	uint64_t	seq = 0;
	int			rc;

	ps_lifecycle_read_lock();
	ps_admission_read_lock();
	ps_lock_shard_wr(ps_shard_of(key));
	rc = ps_writev_batch(0, key, start_blk, pages, nblocks, &seq,
						 failed_idx_out, reason_out);
	ps_unlock_shard(ps_shard_of(key));
	ps_admission_read_unlock();
	ps_lifecycle_read_unlock();
	return rc;
}

/* Fault injection state for wrapped PsStorage */
typedef enum FaultWriteMode
{
	FAULT_WRITE_PASS = 0,
	FAULT_WRITE_SHORT_2_OF_3_ONCE,
	FAULT_WRITE_SHORT_2_OF_3_THEN_FAIL_ALL,
	FAULT_WRITE_FAIL_NO_CREATE_ONCE,
} FaultWriteMode;

static FaultWriteMode g_write_mode = FAULT_WRITE_PASS;
static int	g_fail_truncate_errno = 0;
static int	g_zero_write_seen = 0;
static int	g_sync_calls = 0;

static int
fault_seg_write(uint32_t shard, int seg, uint64_t off, const void *buf, uint32_t len)
{
	if (g_write_mode == FAULT_WRITE_SHORT_2_OF_3_ONCE ||
		g_write_mode == FAULT_WRITE_SHORT_2_OF_3_THEN_FAIL_ALL)
	{
		uint32_t	prefix_len = (len / 3u) * 2u;
		int			rc;

		if (g_write_mode == FAULT_WRITE_SHORT_2_OF_3_ONCE)
			g_write_mode = FAULT_WRITE_PASS;
		else
			g_write_mode = FAULT_WRITE_FAIL_NO_CREATE_ONCE;
		rc = PsStoragePosix.seg_write(shard, seg, off, buf, prefix_len);
		if (rc != 0)
			return -1;
		errno = ENOSPC;
		return -1;
	}
	if (g_write_mode == FAULT_WRITE_FAIL_NO_CREATE_ONCE)
	{
		g_write_mode = FAULT_WRITE_PASS;
		errno = ENOSPC;
		return -1;
	}
	/* Detect zero-invalidation writes from Path C. */
	{
		const unsigned char *p = (const unsigned char *) buf;
		int			all_zero = len > 0;

		for (uint32_t j = 0; j < len; j++)
		{
			if (p[j] != 0)
			{
				all_zero = 0;
				break;
			}
		}
		if (all_zero)
			g_zero_write_seen++;
	}
	return PsStoragePosix.seg_write(shard, seg, off, buf, len);
}

static int
fault_seg_write_fail_all(uint32_t shard, int seg, uint64_t off,
						 const void *buf, uint32_t len)
{
	if (g_write_mode == FAULT_WRITE_SHORT_2_OF_3_THEN_FAIL_ALL)
	{
		uint32_t	prefix_len = (len / 3u) * 2u;

		g_write_mode = FAULT_WRITE_PASS;
		if (PsStoragePosix.seg_write(shard, seg, off, buf, prefix_len) != 0)
			return -1;
		errno = ENOSPC;
		return -1;
	}
	errno = EIO;
	return -1;
}

static int
fault_seg_truncate(uint32_t shard, int seg, uint64_t len)
{
	if (g_fail_truncate_errno != 0)
	{
		errno = g_fail_truncate_errno;
		return -1;
	}
	return PsStoragePosix.seg_truncate(shard, seg, len);
}

static int
fault_sync(void)
{
	g_sync_calls++;
	return PsStoragePosix.sync();
}

static void
open_store(const char *dir, uint64_t seg_sz, int layers, const PsStorage *st)
{
	page_size = TEST_PAGE_SIZE;
	segment_size = seg_sz;
	flush_pages = 64;
	compact_layers = 8;
	segment_gc_enabled = 0;
	cache_pages = 0;
	use_layers = layers;
	ps_nshards = 1;
	ps_storage = st;
	check(ps_core_open(dir) == 0, "ps_core_open succeeds");
}

static void
reopen_store(const char *dir, uint64_t seg_sz, int layers)
{
	ps_core_close();
	open_store(dir, seg_sz, layers, &PsStoragePosix);
}

/*
 * Scenario 1: Exact Codex repro (Path A, target_off == 0 fresh segment).
 * Persist 2 of 3 records then fail -> truncate to 0 -> append 1 page for
 * another relation -> verify before AND after reopen.
 */
static void
test_codex_repro_fresh_segment(void)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-writev-repro-XXXXXX";
	PsStorage	st = PsStoragePosix;
	PsKey		rel_a = make_rel_key(100);
	PsKey		rel_b = make_rel_key(200);
	unsigned char batch[3 * TEST_PAGE_SIZE];
	unsigned char pg_b[TEST_PAGE_SIZE];
	unsigned char out[TEST_PAGE_SIZE];
	uint64_t	ver = 0;
	uint32_t	failed_idx = 99;
	PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;

	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "S1: make temp dir");
	st.seg_write = fault_seg_write;
	open_store(dir, 1024u * 1024u, 0, &st);

	fill_page(batch + 0 * TEST_PAGE_SIZE, 100, 0xA0);
	fill_page(batch + 1 * TEST_PAGE_SIZE, 101, 0xA1);
	fill_page(batch + 2 * TEST_PAGE_SIZE, 102, 0xA2);
	fill_page(pg_b, 200, 0xB0);

	g_write_mode = FAULT_WRITE_SHORT_2_OF_3_ONCE;
	check(write_batch(&rel_a, 0, batch, 3, &failed_idx, &reason) != 0 &&
		  failed_idx == 0 && reason == PS_ARTIFACT_REFUSE_STORE_RECORD,
		  "S1: 3-page short batch fails with STORE_RECORD at idx 0");

	check(PsStoragePosix.seg_size(0, 0) == 0,
		  "S1: seg 0 physically truncated to 0 bytes (preserved on disk)");
	check(get_nblocks(&rel_a) == 0, "S1: rel_a nblocks == 0 before reopen");
	check(read_block(&rel_a, 0, out, &ver) == 0 &&
		  read_block(&rel_a, 1, out, &ver) == 0 &&
		  read_block(&rel_a, 2, out, &ver) == 0,
		  "S1: failed batch blocks 0..2 absent before reopen");

	check(write_one_page(&rel_b, 0, pg_b, &reason) == 0,
		  "S1: subsequent 1-page write for rel_b succeeds");
	check(PsStoragePosix.seg_size(0, 0) > 0 &&
		  PsStoragePosix.seg_size(0, 1) < 0,
		  "S1: subsequent write reuses seg 0 with no segment-ID gap");

	reopen_store(dir, 1024u * 1024u, 0);

	check(get_nblocks(&rel_a) == 0, "S1: rel_a nblocks == 0 after reopen");
	check(read_block(&rel_a, 0, out, &ver) == 0 &&
		  read_block(&rel_a, 1, out, &ver) == 0 &&
		  read_block(&rel_a, 2, out, &ver) == 0,
		  "S1: failed batch blocks 0..2 absent after reopen");
	check(get_nblocks(&rel_b) == 1 &&
		  read_block(&rel_b, 0, out, &ver) == 1 &&
		  ver == 200 && out[16] == 0xB0,
		  "S1: rel_b block 0 preserved after reopen");

	ps_core_close();
	ps_test_remove_tree(dir);
}

/*
 * Scenario 2: Short write at target_off > 0 after an earlier committed write
 * in the same segment (Path A).
 */
static void
test_short_write_mid_segment(void)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-writev-mid-XXXXXX";
	PsStorage	st = PsStoragePosix;
	PsKey		rel_base = make_rel_key(10);
	PsKey		rel_a = make_rel_key(110);
	PsKey		rel_b = make_rel_key(210);
	unsigned char pg_base[TEST_PAGE_SIZE];
	unsigned char batch[3 * TEST_PAGE_SIZE];
	unsigned char pg_b[TEST_PAGE_SIZE];
	unsigned char out[TEST_PAGE_SIZE];
	int64_t		base_sz;
	uint64_t	ver = 0;
	uint32_t	failed_idx = 99;
	PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;

	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "S2: make temp dir");
	st.seg_write = fault_seg_write;
	open_store(dir, 1024u * 1024u, 0, &st);

	fill_page(pg_base, 50, 0x55);
	fill_page(batch + 0 * TEST_PAGE_SIZE, 100, 0xA0);
	fill_page(batch + 1 * TEST_PAGE_SIZE, 101, 0xA1);
	fill_page(batch + 2 * TEST_PAGE_SIZE, 102, 0xA2);
	fill_page(pg_b, 200, 0xB0);

	check(write_one_page(&rel_base, 0, pg_base, &reason) == 0,
		  "S2: earlier committed page succeeds");
	base_sz = PsStoragePosix.seg_size(0, 0);
	check(base_sz > (int64_t) TEST_PAGE_SIZE, "S2: seg 0 has committed record");

	g_write_mode = FAULT_WRITE_SHORT_2_OF_3_ONCE;
	check(write_batch(&rel_a, 0, batch, 3, &failed_idx, &reason) != 0 &&
		  failed_idx == 0 && reason == PS_ARTIFACT_REFUSE_STORE_RECORD,
		  "S2: mid-segment short batch fails with STORE_RECORD");
	check(PsStoragePosix.seg_size(0, 0) == base_sz,
		  "S2: seg 0 truncated back to exact pre-batch target_off");

	check(write_one_page(&rel_b, 0, pg_b, &reason) == 0,
		  "S2: subsequent 1-page write succeeds");
	check(PsStoragePosix.seg_size(0, 0) == base_sz * 2,
		  "S2: subsequent write appends cleanly at target_off");

	reopen_store(dir, 1024u * 1024u, 0);

	check(get_nblocks(&rel_base) == 1 &&
		  read_block(&rel_base, 0, out, &ver) == 1 &&
		  ver == 50 && out[16] == 0x55,
		  "S2: earlier committed write preserved after reopen");
	check(get_nblocks(&rel_a) == 0 &&
		  read_block(&rel_a, 0, out, &ver) == 0 &&
		  read_block(&rel_a, 1, out, &ver) == 0,
		  "S2: failed batch absent after reopen");
	check(get_nblocks(&rel_b) == 1 &&
		  read_block(&rel_b, 0, out, &ver) == 1 &&
		  ver == 200 && out[16] == 0xB0,
		  "S2: subsequent write preserved after reopen");

	ps_core_close();
	ps_test_remove_tree(dir);
}

/*
 * Scenario 3: Short write on a rolled-over fresh segment (seg 1, target_off == 0)
 * followed by a later write -> no segment-ID gap, no leaked records on reopen.
 */
static void
test_short_write_rollover_fresh_segment(void)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-writev-roll-XXXXXX";
	PsStorage	st = PsStoragePosix;
	PsKey		rel_base = make_rel_key(20);
	PsKey		rel_a = make_rel_key(120);
	PsKey		rel_b = make_rel_key(220);
	unsigned char pg[TEST_PAGE_SIZE];
	unsigned char batch[3 * TEST_PAGE_SIZE];
	unsigned char out[TEST_PAGE_SIZE];
	uint64_t	ver = 0;
	uint32_t	failed_idx = 99;
	PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;
	/* Fit 3 records per segment (~24744 bytes < 30000 < 4 * 8248 = 32992). */
	const uint64_t small_seg = 30000u;

	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "S3: make temp dir");
	st.seg_write = fault_seg_write;
	open_store(dir, small_seg, 0, &st);

	for (uint32_t b = 0; b < 3; b++)
	{
		fill_page(pg, 10 + b, (unsigned char) (0x30 + b));
		check(write_one_page(&rel_base, b, pg, &reason) == 0,
			  "S3: fill seg 0");
	}
	check(PsStoragePosix.seg_size(0, 0) > 0 && PsStoragePosix.seg_size(0, 1) < 0,
		  "S3: seg 0 full, seg 1 not yet created");

	fill_page(batch + 0 * TEST_PAGE_SIZE, 100, 0xA0);
	fill_page(batch + 1 * TEST_PAGE_SIZE, 101, 0xA1);
	fill_page(batch + 2 * TEST_PAGE_SIZE, 102, 0xA2);
	g_write_mode = FAULT_WRITE_SHORT_2_OF_3_ONCE;
	check(write_batch(&rel_a, 0, batch, 3, &failed_idx, &reason) != 0 &&
		  failed_idx == 0 && reason == PS_ARTIFACT_REFUSE_STORE_RECORD,
		  "S3: rollover short batch into seg 1 fails");
	check(PsStoragePosix.seg_size(0, 1) == 0,
		  "S3: rolled-over seg 1 truncated to 0 bytes (preserved on disk)");

	fill_page(pg, 200, 0xB1);
	check(write_one_page(&rel_b, 0, pg, &reason) == 0,
		  "S3: subsequent write succeeds");
	check(PsStoragePosix.seg_size(0, 1) > 0 && PsStoragePosix.seg_size(0, 2) < 0,
		  "S3: subsequent write reuses seg 1 with no gap");

	reopen_store(dir, small_seg, 0);

	check(get_nblocks(&rel_base) == 3, "S3: rel_base preserved after reopen");
	check(get_nblocks(&rel_a) == 0 &&
		  read_block(&rel_a, 0, out, &ver) == 0 &&
		  read_block(&rel_a, 1, out, &ver) == 0,
		  "S3: failed rollover batch absent after reopen");
	check(get_nblocks(&rel_b) == 1 &&
		  read_block(&rel_b, 0, out, &ver) == 1 &&
		  ver == 200 && out[16] == 0xB1,
		  "S3: rel_b preserved after reopen");

	ps_core_close();
	ps_test_remove_tree(dir);
}

/*
 * Scenario 4 & 5: Path C fallback when seg_truncate == NULL or fails (EIO).
 * Verify zero-invalidation + sync + mandatory segment retirement prevents
 * later shorter write from re-exposing record 1 on reopen (both with an
 * immediate write to seg 1, AND with reopen-before-next-write, AND with
 * use_layers == 1 memtable flush on a retired segment!).
 */
static void
test_fallback_zero_invalidation(int null_truncate, int layers, int write_before_reopen)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-writev-fb-XXXXXX";
	PsStorage	st = PsStoragePosix;
	PsKey		rel_base = make_rel_key(30);
	PsKey		rel_a = make_rel_key(130);
	PsKey		rel_b = make_rel_key(230);
	unsigned char pg_base[TEST_PAGE_SIZE];
	unsigned char batch[3 * TEST_PAGE_SIZE];
	unsigned char pg_b[TEST_PAGE_SIZE];
	unsigned char out[TEST_PAGE_SIZE];
	uint64_t	ver = 0;
	uint32_t	failed_idx = 99;
	PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;

	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "S4/5: make temp dir");
	st.seg_write = fault_seg_write;
	st.sync = fault_sync;
	if (null_truncate)
	{
		st.seg_truncate = NULL;
		g_fail_truncate_errno = 0;
	}
	else
	{
		st.seg_truncate = fault_seg_truncate;
		g_fail_truncate_errno = EIO;
	}
	g_zero_write_seen = 0;
	g_sync_calls = 0;

	open_store(dir, 1024u * 1024u, layers, &st);

	fill_page(pg_base, 60, 0x66);
	fill_page(batch + 0 * TEST_PAGE_SIZE, 100, 0xA0);
	fill_page(batch + 1 * TEST_PAGE_SIZE, 101, 0xA1);
	fill_page(batch + 2 * TEST_PAGE_SIZE, 102, 0xA2);
	fill_page(pg_b, 200, 0xB2);

	check(write_one_page(&rel_base, 0, pg_base, &reason) == 0,
		  "S4/5: base page write succeeds");

	g_write_mode = FAULT_WRITE_SHORT_2_OF_3_ONCE;
	check(write_batch(&rel_a, 0, batch, 3, &failed_idx, &reason) != 0 &&
		  failed_idx == 0 && reason == PS_ARTIFACT_REFUSE_STORE_RECORD,
		  "S4/5: short batch fails with STORE_RECORD");
	check(g_zero_write_seen >= 1 && g_sync_calls >= 1,
		  "S4/5: Path C zero-invalidated tail and synced durably");

	if (write_before_reopen)
	{
		check(write_one_page(&rel_b, 0, pg_b, &reason) == 0,
			  "S4/5: subsequent 1-page write succeeds");
		check(PsStoragePosix.seg_size(0, 1) > 0,
			  "S4/5: mandatory retirement moved subsequent write to seg 1");
	}

	g_fail_truncate_errno = 0;
	reopen_store(dir, 1024u * 1024u, layers);

	check(get_nblocks(&rel_base) == 1 &&
		  read_block(&rel_base, 0, out, &ver) == 1 &&
		  ver == 60 && out[16] == 0x66,
		  "S4/5: base page preserved after reopen");
	check(get_nblocks(&rel_a) == 0 &&
		  read_block(&rel_a, 0, out, &ver) == 0 &&
		  read_block(&rel_a, 1, out, &ver) == 0,
		  "S4/5: failed batch absent after first reopen");

	if (!write_before_reopen)
	{
		/* Append 1 page after reopen and reopen a second time to verify
		 * that reusing seg 0 (if layers == 0) still cannot expose record 1. */
		check(write_one_page(&rel_b, 0, pg_b, &reason) == 0,
			  "S4/5: post-reopen 1-page write succeeds");
		reopen_store(dir, 1024u * 1024u, layers);
		check(get_nblocks(&rel_a) == 0 &&
			  read_block(&rel_a, 0, out, &ver) == 0 &&
			  read_block(&rel_a, 1, out, &ver) == 0,
			  "S4/5: failed batch still absent after post-reopen write + second reopen");
	}

	check(get_nblocks(&rel_b) == 1 &&
		  read_block(&rel_b, 0, out, &ver) == 1 &&
		  ver == 200 && out[16] == 0xB2,
		  "S4/5: rel_b preserved after reopen");

	ps_core_close();
	ps_test_remove_tree(dir);
}

/*
 * Scenario 6: Path B -- seg_write fails without creating target_seg
 * (target_off == 0, ENOENT) -> cursor restored, next write produces no gap.
 */
static void
test_no_create_enoent_no_gap(int null_truncate)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-writev-enoent-XXXXXX";
	PsStorage	st = PsStoragePosix;
	PsKey		rel_base = make_rel_key(40);
	PsKey		rel_a = make_rel_key(140);
	PsKey		rel_b = make_rel_key(240);
	unsigned char pg[TEST_PAGE_SIZE];
	unsigned char batch[3 * TEST_PAGE_SIZE];
	unsigned char out[TEST_PAGE_SIZE];
	uint64_t	ver = 0;
	uint32_t	failed_idx = 99;
	PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;
	const uint64_t small_seg = 30000u;

	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "S6: make temp dir");
	st.seg_write = fault_seg_write;
	if (null_truncate)
		st.seg_truncate = NULL;
	open_store(dir, small_seg, 0, &st);

	for (uint32_t b = 0; b < 3; b++)
	{
		fill_page(pg, 10 + b, (unsigned char) (0x40 + b));
		check(write_one_page(&rel_base, b, pg, &reason) == 0,
			  "S6: fill seg 0");
	}

	fill_page(batch + 0 * TEST_PAGE_SIZE, 100, 0xA0);
	fill_page(batch + 1 * TEST_PAGE_SIZE, 101, 0xA1);
	fill_page(batch + 2 * TEST_PAGE_SIZE, 102, 0xA2);

	g_write_mode = FAULT_WRITE_FAIL_NO_CREATE_ONCE;
	check(write_batch(&rel_a, 0, batch, 3, &failed_idx, &reason) != 0 &&
		  failed_idx == 0 && reason == PS_ARTIFACT_REFUSE_STORE_RECORD,
		  "S6: non-creating rollover write fails with STORE_RECORD");
	errno = 0;
	check(PsStoragePosix.seg_size(0, 1) < 0 && errno == ENOENT,
		  "S6: seg 1 was never created");

	fill_page(pg, 200, 0xB3);
	check(write_one_page(&rel_b, 0, pg, &reason) == 0,
		  "S6: next write succeeds");
	check(PsStoragePosix.seg_size(0, 1) > 0 && PsStoragePosix.seg_size(0, 2) < 0,
		  "S6: next write creates seg 1 with no segment-ID gap");

	reopen_store(dir, small_seg, 0);

	check(get_nblocks(&rel_base) == 3, "S6: seg 0 pages preserved after reopen");
	check(get_nblocks(&rel_a) == 0, "S6: failed batch absent after reopen");
	check(get_nblocks(&rel_b) == 1 &&
		  read_block(&rel_b, 0, out, &ver) == 1 &&
		  ver == 200 && out[16] == 0xB3,
		  "S6: rel_b in seg 1 recovered after reopen (no gap)");

	ps_core_close();
	ps_test_remove_tree(dir);
}

/*
 * Scenario 7: Path D -- unrecoverable rollback failure (both seg_truncate and
 * zero-header write fail, OR target_off > 0 && ENOENT) -> shard fails closed
 * on all subsequent writes (both ps_writev_batch and single-page append)
 * until reopen.
 */
static void
test_unrecoverable_rollback_fails_closed(int missing_active_seg)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-writev-poison-XXXXXX";
	PsStorage	st = PsStoragePosix;
	PsKey		rel_base = make_rel_key(50);
	PsKey		rel_a = make_rel_key(150);
	PsKey		rel_b = make_rel_key(250);
	unsigned char pg_base[TEST_PAGE_SIZE];
	unsigned char batch[3 * TEST_PAGE_SIZE];
	unsigned char pg_b[TEST_PAGE_SIZE];
	unsigned char out[TEST_PAGE_SIZE];
	uint64_t	ver = 0;
	uint32_t	failed_idx = 99;
	PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;

	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "S7: make temp dir");
	open_store(dir, 1024u * 1024u, 1, &PsStoragePosix);

	fill_page(pg_base, 70, 0x77);
	fill_page(batch + 0 * TEST_PAGE_SIZE, 100, 0xA0);
	fill_page(batch + 1 * TEST_PAGE_SIZE, 101, 0xA1);
	fill_page(batch + 2 * TEST_PAGE_SIZE, 102, 0xA2);
	fill_page(pg_b, 200, 0xB4);

	check(write_one_page(&rel_base, 0, pg_base, &reason) == 0,
		  "S7: base page committed before fault");

	/* Inject unrecoverable rollback failure. */
	st.seg_truncate = fault_seg_truncate;
	if (missing_active_seg)
	{
		st.seg_write = fault_seg_write;
		g_write_mode = FAULT_WRITE_SHORT_2_OF_3_ONCE;
		g_fail_truncate_errno = ENOENT;	/* target_off > 0 && ENOENT -> Path D */
	}
	else
	{
		st.seg_write = fault_seg_write_fail_all;
		g_write_mode = FAULT_WRITE_SHORT_2_OF_3_THEN_FAIL_ALL;
		g_fail_truncate_errno = EIO;
	}
	ps_storage = &st;

	check(write_batch(&rel_a, 0, batch, 3, &failed_idx, &reason) != 0 &&
		  failed_idx == 0 && reason == PS_ARTIFACT_REFUSE_STORE_RECORD,
		  "S7: failed batch with unrecoverable rollback returns STORE_RECORD");

	/* Restore healthy storage; shard must remain poisoned until reopen! */
	g_fail_truncate_errno = 0;
	ps_storage = &PsStoragePosix;

	reason = PS_ARTIFACT_REFUSE_NONE;
	check(write_one_page(&rel_b, 0, pg_b, &reason) != 0 &&
		  reason == PS_ARTIFACT_REFUSE_STORE_RECORD,
		  "S7: single-page write fails closed while shard is poisoned");
	reason = PS_ARTIFACT_REFUSE_NONE;
	check(write_batch(&rel_b, 0, batch, 3, &failed_idx, &reason) != 0 &&
		  reason == PS_ARTIFACT_REFUSE_STORE_RECORD,
		  "S7: batch write fails closed while shard is poisoned");
	check(get_nblocks(&rel_b) == 0, "S7: poisoned writes admitted nothing");

	/* Reopen clears poison and restores writability. */
	reopen_store(dir, 1024u * 1024u, 1);

	check(get_nblocks(&rel_base) == 1 &&
		  read_block(&rel_base, 0, out, &ver) == 1 &&
		  ver == 70 && out[16] == 0x77,
		  "S7: base page survives reopen");
	check(write_one_page(&rel_b, 0, pg_b, &reason) == 0 &&
		  get_nblocks(&rel_b) == 1 &&
		  read_block(&rel_b, 0, out, &ver) == 1 &&
		  ver == 200 && out[16] == 0xB4,
		  "S7: reopen clears shard poison and allows subsequent writes");

	ps_core_close();
	ps_test_remove_tree(dir);
}

int
main(void)
{
	test_codex_repro_fresh_segment();
	test_short_write_mid_segment();
	test_short_write_rollover_fresh_segment();
	/* Path C: seg_truncate == NULL, with and without write before reopen,
	 * and with use_layers == 1 (memtable flush of retired segment). */
	test_fallback_zero_invalidation(1, 0, 1);
	test_fallback_zero_invalidation(1, 0, 0);
	test_fallback_zero_invalidation(1, 1, 0);
	/* Path C: failing seg_truncate (EIO). */
	test_fallback_zero_invalidation(0, 0, 1);
	test_fallback_zero_invalidation(0, 1, 0);
	/* Path B: ENOENT on fresh segment with and without seg_truncate. */
	test_no_create_enoent_no_gap(0);
	test_no_create_enoent_no_gap(1);
	/* Path D: unrecoverable rollback failure (truncate+zero fail, and active ENOENT). */
	test_unrecoverable_rollback_fails_closed(0);
	test_unrecoverable_rollback_fails_closed(1);

	fprintf(stderr, "pagestore_writev_rollback_test: %d checks, %d failures\n",
			checks, failures);
	return failures != 0 ? 1 : 0;
}
