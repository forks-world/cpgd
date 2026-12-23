/*
 * pagestore_async_flusher_test.c
 *   Deterministic regression tests for async memtable flusher correctness:
 *     1. P1 #1: Maintenance drain + shard_wr handoff exclusion race and
 *        watermark monotonicity + reopen recovery.
 *     2. P1 #1 adjacent guards: maybe_flush_memtable_locked() never falls
 *        through to sync flush_memtable() while imm_active == 1; and
 *        ps_test_resize_empty_memtable() destroys stale spare_memtable so the
 *        new threshold sticks across async handoffs.
 *     3. P1 #2: Deterministic 3-way deadlock avoidance on lifecycle turnstile
 *        for ps_flusher_drain_shard(), ps_flusher_drain_and_lock_shard(),
 *        ps_flusher_drain_all(), and ps_shard_wait_memtable_budget() under
 *        bounded alarm timeout.
 *     4. P1 #2: Multi-shard + chain-swap lifecycle reservation accounting.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "pagestore_core.h"
#include "pagestore_memtable.h"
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

static void
sleep_ms(unsigned ms)
{
	struct timespec ts;

	ts.tv_sec = ms / 1000u;
	ts.tv_nsec = (long) (ms % 1000u) * 1000000L;
	nanosleep(&ts, NULL);
}

typedef struct Gate
{
	pthread_mutex_t mu;
	pthread_cond_t cv;
	int			armed;
	int			entered;
	int			released;
	int			match_any;
	uint32_t	target_shard;
	uint32_t	hit_count;
} Gate;

static void
gate_init(Gate *g)
{
	memset(g, 0, sizeof(*g));
	pthread_mutex_init(&g->mu, NULL);
	pthread_cond_init(&g->cv, NULL);
}

static void
gate_destroy(Gate *g)
{
	pthread_cond_destroy(&g->cv);
	pthread_mutex_destroy(&g->mu);
}

static void
gate_arm(Gate *g, int match_any, uint32_t shard)
{
	pthread_mutex_lock(&g->mu);
	g->armed = 1;
	g->entered = 0;
	g->released = 0;
	g->match_any = match_any;
	g->target_shard = shard;
	pthread_mutex_unlock(&g->mu);
}

static void
gate_hit(uint32_t shard, void *arg)
{
	Gate	   *g = (Gate *) arg;

	pthread_mutex_lock(&g->mu);
	if (g->armed && (g->match_any || g->target_shard == shard))
	{
		g->hit_count++;
		g->entered = 1;
		pthread_cond_broadcast(&g->cv);
		while (!g->released)
			pthread_cond_wait(&g->cv, &g->mu);
		g->armed = 0;
	}
	pthread_mutex_unlock(&g->mu);
}

static void
gate_wait_entered(Gate *g)
{
	pthread_mutex_lock(&g->mu);
	while (!g->entered)
		pthread_cond_wait(&g->cv, &g->mu);
	pthread_mutex_unlock(&g->mu);
}

static void
gate_release(Gate *g)
{
	pthread_mutex_lock(&g->mu);
	g->released = 1;
	pthread_cond_broadcast(&g->cv);
	pthread_mutex_unlock(&g->mu);
}

static uint32_t
gate_hits(Gate *g)
{
	uint32_t	n;

	pthread_mutex_lock(&g->mu);
	n = g->hit_count;
	pthread_mutex_unlock(&g->mu);
	return n;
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

static PsKey
find_key_for_shard(uint32_t target_shard, uint32_t start_rel)
{
	for (uint32_t rel = start_rel; rel < start_rel + 100000u; rel++)
	{
		PsKey		k = make_rel_key(rel);

		if (ps_shard_of(&k) == target_shard)
			return k;
	}
	abort();
}

static void
fill_page(unsigned char *pg, uint64_t lsn, unsigned char tag, uint32_t blk)
{
	uint32_t	hi = (uint32_t) (lsn >> 32);
	uint32_t	lo = (uint32_t) (lsn & 0xFFFFFFFFu);

	memset(pg, tag, TEST_PAGE_SIZE);
	memcpy(pg, &hi, 4);
	memcpy(pg + 4, &lo, 4);
	memcpy(pg + 16, &blk, sizeof(blk));
}

static int
write_one_page(const PsKey *key, uint32_t blk, uint64_t lsn, unsigned char tag)
{
	unsigned char pg[TEST_PAGE_SIZE];
	uint64_t	seq = 0;
	int			rc;
	uint32_t	sh = ps_shard_of(key);

	fill_page(pg, lsn, tag, blk);
	ps_lifecycle_read_lock();
	ps_admission_read_lock();
	ps_lock_shard_wr(sh);
	rc = ps_artifact_write(0, key, blk, pg, 0, 0, &seq, NULL);
	ps_unlock_shard(sh);
	ps_admission_read_unlock();
	ps_lifecycle_read_unlock();
	return rc;
}

static int
write_pages_batch(const PsKey *key, uint32_t start_blk, uint32_t count,
				  uint64_t base_lsn, unsigned char tag)
{
	unsigned char *buf = malloc((size_t) count * TEST_PAGE_SIZE);
	uint64_t	seq = 0;
	int			rc;
	uint32_t	sh = ps_shard_of(key);

	if (buf == NULL)
		return -1;
	for (uint32_t i = 0; i < count; i++)
		fill_page(buf + (size_t) i * TEST_PAGE_SIZE,
				  base_lsn + i + 1, tag, start_blk + i);
	ps_lifecycle_read_lock();
	ps_admission_read_lock();
	ps_lock_shard_wr(sh);
	rc = ps_writev_batch(0, key, start_blk, buf, count, &seq, NULL, NULL);
	ps_unlock_shard(sh);
	ps_admission_read_unlock();
	ps_lifecycle_read_unlock();
	free(buf);
	return rc;
}

static int
verify_page(const PsKey *key, uint32_t blk, uint64_t expected_lsn,
			unsigned char expected_tag)
{
	unsigned char got[TEST_PAGE_SIZE];
	unsigned char want[TEST_PAGE_SIZE];
	uint64_t	ver = 0;
	int			rc;
	uint32_t	sh = ps_shard_of(key);

	fill_page(want, expected_lsn, expected_tag, blk);
	ps_lifecycle_read_lock();
	ps_admission_read_lock();
	ps_lock_shard_rd(sh);
	rc = read_resolve(0, key, blk, UINT64_MAX, 0, got, &ver);
	ps_unlock_shard(sh);
	ps_admission_read_unlock();
	ps_lifecycle_read_unlock();
	return rc == 1 && ver == expected_lsn &&
		memcmp(got, want, TEST_PAGE_SIZE) == 0;
}

static void
open_async_store(const char *dir, uint32_t nshards, int flush_thresh)
{
	page_size = TEST_PAGE_SIZE;
	segment_size = 8u * 1024u * 1024u;
	flush_pages = flush_thresh;
	compact_layers = 64;
	segment_gc_enabled = 0;
	cache_pages = 0;
	use_layers = 1;
	async_memtable_flush = 1;
	ps_nshards = nshards;
	ps_storage = &PsStoragePosix;
	check(ps_core_open(dir) == 0, "ps_core_open succeeds (async flusher on)");
}

static int
wm_less_or_eq(uint32_t seg1, uint64_t off1, uint32_t seg2, uint64_t off2)
{
	return seg1 < seg2 || (seg1 == seg2 && off1 <= off2);
}

static int
wm_strictly_less(uint32_t seg1, uint64_t off1, uint32_t seg2, uint64_t off2)
{
	return seg1 < seg2 || (seg1 == seg2 && off1 < off2);
}

typedef struct MaintThreadCtx
{
	int			rc;
	int			done;
} MaintThreadCtx;

static void *
maint_thread_fn(void *arg)
{
	MaintThreadCtx *ctx = (MaintThreadCtx *) arg;

	ctx->rc = ps_core_maintenance();
	__atomic_store_n(&ctx->done, 1, __ATOMIC_RELEASE);
	return NULL;
}

typedef struct LifecycleWriterCtx
{
	int			rc;
	int			acquired;
	int			done;
} LifecycleWriterCtx;

static void *
lifecycle_writer_fn(void *arg)
{
	LifecycleWriterCtx *ctx = (LifecycleWriterCtx *) arg;

	ctx->rc = ps_lifecycle_write_lock();
	if (ctx->rc == 0)
	{
		__atomic_store_n(&ctx->acquired, 1, __ATOMIC_RELEASE);
		ps_lifecycle_write_unlock();
	}
	__atomic_store_n(&ctx->done, 1, __ATOMIC_RELEASE);
	return NULL;
}

typedef enum DrainKind
{
	DRAIN_SHARD = 0,
	DRAIN_AND_LOCK_SHARD,
	DRAIN_ALL,
	WAIT_MEMTABLE_BUDGET
} DrainKind;

typedef struct WaiterThreadCtx
{
	DrainKind	kind;
	uint32_t	shard;
	int			entered;
	int			done;
	int			lock_rc;
} WaiterThreadCtx;

static void *
waiter_thread_fn(void *arg)
{
	WaiterThreadCtx *ctx = (WaiterThreadCtx *) arg;

	ps_lifecycle_read_lock();
	__atomic_store_n(&ctx->entered, 1, __ATOMIC_RELEASE);
	switch (ctx->kind)
	{
		case DRAIN_SHARD:
			ps_test_flusher_drain_shard(ctx->shard);
			break;
		case DRAIN_AND_LOCK_SHARD:
			ctx->lock_rc = ps_test_flusher_drain_and_lock_shard(ctx->shard);
			if (ctx->lock_rc == 1)
				ps_unlock_shard(ctx->shard);
			break;
		case DRAIN_ALL:
			ps_test_flusher_drain_all();
			break;
		case WAIT_MEMTABLE_BUDGET:
			ps_shard_wait_memtable_budget(ctx->shard);
			break;
	}
	ps_lifecycle_read_unlock();
	__atomic_store_n(&ctx->done, 1, __ATOMIC_RELEASE);
	return NULL;
}

/*
 * Test 1 (P1 #1): Maintenance drain + shard_wr handoff exclusion race,
 * watermark monotonicity, and reopen recovery.
 */
static void
test_p1_maintenance_drain_race_and_recovery(void)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-async-p1-XXXXXX";
	PsKey		key;
	Gate		phase_a_gate;
	Gate		drain_window_gate;
	MaintThreadCtx mctx;
	pthread_t	mth;
	uint32_t	w1_seg = 0,
				w2_seg = 0,
				w3_seg = 0;
	uint64_t	w1_off = 0,
				w2_off = 0,
				w3_off = 0;
	int			all_ok = 1;

	gate_init(&phase_a_gate);
	gate_init(&drain_window_gate);
	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "T1 mkdtemp");
	open_async_store(dir, 1, 64);
	key = make_rel_key(101);

	gate_arm(&phase_a_gate, 0, 0);
	gate_arm(&drain_window_gate, 0, 0);
	ps_test_flusher_set_hooks(gate_hit, &phase_a_gate,
							  NULL, NULL,
							  gate_hit, &drain_window_gate);

	/* Freeze 64 pages into imm_memtable (W1) and stall flusher before Phase A. */
	for (uint32_t b = 0; b < 64; b++)
		if (write_one_page(&key, b, 1000u + b, 0xA1) != 0)
			all_ok = 0;
	check(all_ok, "T1 write 64 frozen pages");
	gate_wait_entered(&phase_a_gate);
	check(ps_test_shard_imm_active(0) == 1, "T1 imm_active == 1 while stalled");
	check(ps_test_shard_flush_watermark(0, &w1_seg, &w1_off) == 0,
		  "T1 watermark not committed before imm flush completes");

	/* Stage 4 active pages in replacement memtable (cursor W2 > W1). */
	all_ok = 1;
	for (uint32_t b = 64; b < 68; b++)
		if (write_one_page(&key, b, 1000u + b, 0xB2) != 0)
			all_ok = 0;
	check(all_ok, "T1 stage 4 active pages while imm in flight");
	check(ps_test_shard_memtable_count(0) == 4, "T1 active memtable has 4 pages");

	/* Request maintenance page flush and verify it blocks until imm finishes. */
	ps_test_request_page_flush(0);
	memset(&mctx, 0, sizeof(mctx));
	check(pthread_create(&mth, NULL, maint_thread_fn, &mctx) == 0,
		  "T1 spawn maintenance thread");
	while (ps_test_shard_imm_drain_waiters(0) == 0)
		sleep_ms(1);
	sleep_ms(20);
	check(__atomic_load_n(&mctx.done, __ATOMIC_ACQUIRE) == 0,
		  "T1 maintenance stays blocked while imm_memtable is in flight");
	check(ps_test_shard_memtable_count(0) == 4,
		  "T1 maintenance did NOT flush active memtable ahead of imm_memtable");
	check(ps_test_shard_flush_watermark(0, &w1_seg, &w1_off) == 0,
		  "T1 watermark still uncommitted while imm_memtable stalled");

	/* Release flusher -> commits W1, sets imm_active=0 -> maintenance wakes
	 * and pauses inside drain_before_shard_lock (imm_drain_waiters == 1). */
	gate_release(&phase_a_gate);
	gate_wait_entered(&drain_window_gate);
	check(ps_test_shard_imm_active(0) == 0,
		  "T1 imm_active == 0 when maintenance enters drain->lock_shard window");
	check(ps_test_shard_imm_drain_waiters(0) == 1,
		  "T1 imm_drain_waiters == 1 across drain->lock_shard window");
	check(ps_test_shard_flush_watermark(0, &w1_seg, &w1_off) == 1,
		  "T1 W1 watermark committed after imm flush");
	check(ps_test_shard_layer_count(0) == 1,
		  "T1 exactly 1 layer after imm flush");

	/* Race: writer fills active memtable (60 more pages -> 64 total) WHILE
	 * maintenance is in the drain->lock_shard window.  Because
	 * imm_drain_waiters > 0, writer must NOT hand off async (imm_active stays
	 * 0) and instead falls through safely to synchronous flush_memtable(). */
	all_ok = 1;
	for (uint32_t b = 68; b < 128; b++)
		if (write_one_page(&key, b, 1000u + b, 0xC3) != 0)
			all_ok = 0;
	check(all_ok, "T1 writer fills memtable during drain->lock_shard window");
	check(ps_test_shard_imm_active(0) == 0,
		  "T1 writer excluded from async handoff while imm_drain_waiters > 0");
	check(ps_test_shard_memtable_count(0) == 0,
		  "T1 writer flushed synchronously while imm_drain_waiters > 0");
	check(ps_test_shard_layer_count(0) == 2,
		  "T1 sync flush during drain window created layer #2");
	check(ps_test_shard_flush_watermark(0, &w2_seg, &w2_off) == 1 &&
		  wm_strictly_less(w1_seg, w1_off, w2_seg, w2_off),
		  "T1 watermark advanced monotonically W1 < W2");

	/* Stage 4 more pages for maintenance itself to flush upon acquiring shard_wr. */
	all_ok = 1;
	for (uint32_t b = 128; b < 132; b++)
		if (write_one_page(&key, b, 1000u + b, 0xD4) != 0)
			all_ok = 0;
	check(all_ok, "T1 stage 4 pages for maintenance flush");

	/* Release maintenance -> acquires shard_wr with imm_active == 0, flushes 4 pages. */
	gate_release(&drain_window_gate);
	pthread_join(mth, NULL);
	check(mctx.rc == 1, "T1 maintenance completed and flushed active memtable");
	check(ps_test_shard_imm_drain_waiters(0) == 0,
		  "T1 imm_drain_waiters returned to 0");
	check(ps_test_shard_memtable_count(0) == 0,
		  "T1 active memtable empty after maintenance flush");
	check(ps_test_shard_layer_count(0) == 3,
		  "T1 maintenance flush created layer #3");
	check(ps_test_shard_flush_watermark(0, &w3_seg, &w3_off) == 1 &&
		  wm_strictly_less(w2_seg, w2_off, w3_seg, w3_off),
		  "T1 watermark advanced monotonically W2 < W3");

	ps_test_flusher_set_hooks(NULL, NULL, NULL, NULL, NULL, NULL);

	/* Clean reopen: verify all 132 pages (64 frozen + 68 active) survive intact. */
	ps_core_close();
	open_async_store(dir, 1, 64);
	{
		uint32_t	reopen_seg = 0;
		uint64_t	reopen_off = 0;

		check(ps_test_shard_flush_watermark(0, &reopen_seg, &reopen_off) == 1 &&
			  wm_less_or_eq(w3_seg, w3_off, reopen_seg, reopen_off),
			  "T1 reopened watermark >= W3 (never moved backwards)");
	}
	all_ok = 1;
	for (uint32_t b = 0; b < 64; b++)
		if (!verify_page(&key, b, 1000u + b, 0xA1))
			all_ok = 0;
	for (uint32_t b = 64; b < 68; b++)
		if (!verify_page(&key, b, 1000u + b, 0xB2))
			all_ok = 0;
	for (uint32_t b = 68; b < 128; b++)
		if (!verify_page(&key, b, 1000u + b, 0xC3))
			all_ok = 0;
	for (uint32_t b = 128; b < 132; b++)
		if (!verify_page(&key, b, 1000u + b, 0xD4))
			all_ok = 0;
	check(all_ok, "T1 all 132 pages verified byte-for-byte after reopen");

	ps_core_close();
	gate_destroy(&drain_window_gate);
	gate_destroy(&phase_a_gate);
	ps_test_remove_tree(dir);
}

/*
 * Test 2 (P1 #1 adjacent guards):
 *   2a. maybe_flush_memtable_locked() NEVER falls through to sync flush_memtable()
 *       while imm_active == 1 (even when active memtable is full AND
 *       imm_drain_waiters > 0).
 *   2b. ps_test_resize_empty_memtable() destroys stale spare_memtable so the
 *       new threshold sticks across async handoffs.
 */
static void
test_p1_adjacent_guards(void)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-async-guards-XXXXXX";
	PsKey		key;
	Gate		phase_a_gate;
	MaintThreadCtx mctx;
	pthread_t	mth;
	uint32_t	wm_seg = 0;
	uint64_t	wm_off = 0;
	int			all_ok = 1;

	gate_init(&phase_a_gate);
	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "T2 mkdtemp");
	open_async_store(dir, 1, 64);
	key = make_rel_key(202);

	/* 2a: Freeze 64 pages in imm_memtable and stall flusher before Phase A. */
	gate_arm(&phase_a_gate, 0, 0);
	ps_test_flusher_set_hooks(gate_hit, &phase_a_gate, NULL, NULL, NULL, NULL);
	for (uint32_t b = 0; b < 64; b++)
		if (write_one_page(&key, b, 2000u + b, 0x2A) != 0)
			all_ok = 0;
	check(all_ok, "T2a write 64 pages to freeze imm_memtable");
	gate_wait_entered(&phase_a_gate);
	check(ps_test_shard_imm_active(0) == 1, "T2a imm_active == 1");

	/* Queue a drain waiter (imm_drain_waiters == 1) while imm_active == 1. */
	ps_test_request_page_flush(0);
	memset(&mctx, 0, sizeof(mctx));
	check(pthread_create(&mth, NULL, maint_thread_fn, &mctx) == 0,
		  "T2a spawn maintenance drain waiter");
	while (ps_test_shard_imm_drain_waiters(0) == 0)
		sleep_ms(1);

	/* Fill active memtable past threshold (65 pages) while BOTH imm_active == 1
	 * AND imm_drain_waiters == 1: maybe_flush_memtable_locked() MUST return
	 * without running synchronous flush_memtable(). */
	all_ok = 1;
	for (uint32_t b = 64; b < 129; b++)
		if (write_one_page(&key, b, 2000u + b, 0x2B) != 0)
			all_ok = 0;
	check(all_ok, "T2a write 65 pages while imm_active==1 && imm_drain_waiters==1");
	check(ps_test_shard_memtable_count(0) == 65,
		  "T2a active memtable NOT synchronously flushed while imm_active==1");
	check(ps_test_shard_layer_count(0) == 0,
		  "T2a zero layers committed while imm_memtable stalled");
	check(ps_test_shard_flush_watermark(0, &wm_seg, &wm_off) == 0,
		  "T2a watermark NOT advanced while imm_memtable stalled");

	/* Release flusher and let maintenance finish cleanly. */
	gate_release(&phase_a_gate);
	pthread_join(mth, NULL);
	check(mctx.rc == 1, "T2a maintenance finished after imm_memtable drained");
	check(ps_test_shard_imm_active(0) == 0, "T2a imm_active == 0 after drain");
	check(ps_test_shard_memtable_count(0) == 0, "T2a active memtable empty");
	ps_test_flusher_set_hooks(NULL, NULL, NULL, NULL, NULL, NULL);

	/* Verify all 129 pages survive reopen. */
	ps_core_close();
	open_async_store(dir, 1, 64);
	all_ok = 1;
	for (uint32_t b = 0; b < 64; b++)
		if (!verify_page(&key, b, 2000u + b, 0x2A))
			all_ok = 0;
	for (uint32_t b = 64; b < 129; b++)
		if (!verify_page(&key, b, 2000u + b, 0x2B))
			all_ok = 0;
	check(all_ok, "T2a all 129 pages preserved across reopen");

	/* 2b: Populate spare_memtable with threshold 64, then resize to 8 and
	 * verify stale spare_memtable is destroyed and threshold 8 sticks across
	 * multiple async handoffs. */
	all_ok = 1;
	for (uint32_t b = 129; b < 193; b++)
		if (write_one_page(&key, b, 3000u + b, 0x2C) != 0)
			all_ok = 0;
	check(all_ok, "T2b trigger initial async flush at threshold 64");
	ps_test_flusher_drain_shard(0);
	check(ps_test_shard_has_spare_memtable(0) == 1 &&
		  ps_test_shard_spare_memtable_threshold(0) == 64,
		  "T2b spare_memtable populated with threshold 64 before resize");
	check(ps_test_shard_memtable_count(0) == 0, "T2b active memtable empty");

	check(ps_test_resize_empty_memtable(0, 8) == 0,
		  "T2b ps_test_resize_empty_memtable(0, 8) succeeds");
	check(ps_test_shard_has_spare_memtable(0) == 0,
		  "T2b stale spare_memtable destroyed on resize");
	check(ps_test_shard_memtable_threshold(0) == 8,
		  "T2b active memtable threshold is 8 after resize");

	{
		uint32_t	layers_before = ps_test_shard_layer_count(0);

		/* Async handoff #1 at threshold 8. */
		all_ok = 1;
		for (uint32_t b = 200; b < 208; b++)
			if (write_one_page(&key, b, 4000u + b, 0x2D) != 0)
				all_ok = 0;
		check(all_ok, "T2b write 8 pages (handoff #1)");
		ps_test_flusher_drain_shard(0);
		check(ps_test_shard_layer_count(0) == layers_before + 1,
			  "T2b 8 pages triggered async flush #1");
		check(ps_test_shard_memtable_threshold(0) == 8,
			  "T2b active memtable threshold stayed 8 after handoff #1");
		check(ps_test_shard_has_spare_memtable(0) == 1 &&
			  ps_test_shard_spare_memtable_threshold(0) == 8,
			  "T2b recycled spare_memtable also has threshold 8");

		/* Async handoff #2 at threshold 8 (swaps in spare_memtable). */
		all_ok = 1;
		for (uint32_t b = 208; b < 216; b++)
			if (write_one_page(&key, b, 4000u + b, 0x2E) != 0)
				all_ok = 0;
		check(all_ok, "T2b write 8 pages (handoff #2)");
		ps_test_flusher_drain_shard(0);
		check(ps_test_shard_layer_count(0) == layers_before + 2,
			  "T2b 8 pages triggered async flush #2");
		check(ps_test_shard_memtable_threshold(0) == 8 &&
			  ps_test_shard_memtable_count(0) == 0,
			  "T2b threshold 8 stuck across both async handoffs");
	}

	ps_core_close();
	gate_destroy(&phase_a_gate);
	ps_test_remove_tree(dir);
}

/*
 * Test 3 (P1 #2): Deterministic 3-way deadlock avoidance for:
 *   (a1) ps_flusher_drain_shard() under lifecycle-rd + queued lifecycle-wr
 *   (a2) ps_flusher_drain_and_lock_shard() under lifecycle-rd + queued lifecycle-wr
 *   (b)  ps_flusher_drain_all() under lifecycle-rd + queued lifecycle-wr
 *   (c)  ps_shard_wait_memtable_budget() under lifecycle-rd + queued lifecycle-wr
 */
static void
run_deadlock_case(DrainKind kind, const char *label)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-async-dl-XXXXXX";
	PsKey		key;
	Gate		phase_a_gate;
	WaiterThreadCtx wctx;
	LifecycleWriterCtx lctx;
	pthread_t	wth,
				lth;
	int			all_ok = 1;
	char		msg[160];

	gate_init(&phase_a_gate);
	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "T3 mkdtemp");
	open_async_store(dir, 1, 64);
	key = make_rel_key(300u + (uint32_t) kind);

	gate_arm(&phase_a_gate, 0, 0);
	ps_test_flusher_set_hooks(gate_hit, &phase_a_gate, NULL, NULL, NULL, NULL);

	/* Freeze 64 pages into imm_memtable and stall flusher right before Phase A
	 * (where the buggy ps_lifecycle_read_lock() previously sat). */
	check(write_pages_batch(&key, 0, 64, 5000u, 0x31) == 0,
		  "T3 freeze 64 pages in imm_memtable");
	gate_wait_entered(&phase_a_gate);
	check(ps_test_shard_imm_active(0) == 1, "T3 imm_active == 1");
	check(ps_test_lifecycle_active_readers() == 1,
		  "T3 flusher holds exact 1 reserved lifecycle reader");

	if (kind == WAIT_MEMTABLE_BUDGET)
	{
		/* Stage 4096 pages into active memtable so ps_shard_wait_memtable_budget()
		 * hits the >= max(flush_pages*16, 4096) threshold and sleeps on
		 * flusher_done_cond. */
		for (uint32_t batch = 0; batch < 64; batch++)
			if (write_pages_batch(&key, 64u + batch * 64u, 64,
								  6000u + batch * 64u, 0x32) != 0)
				all_ok = 0;
		check(all_ok, "T3(c) stage 4096 pages to hit memtable budget limit");
		check(ps_test_shard_memtable_count(0) >= 4096,
			  "T3(c) active memtable reached 4096-page budget limit");
		check(ps_test_lifecycle_active_readers() == 1,
			  "T3(c) staging while imm_active==1 did NOT add extra reservations");
	}

	/* Spawn Waiter thread holding lifecycle-rd and blocking on flusher_done_cond. */
	memset(&wctx, 0, sizeof(wctx));
	wctx.kind = kind;
	wctx.shard = 0;
	check(pthread_create(&wth, NULL, waiter_thread_fn, &wctx) == 0,
		  "T3 spawn waiter thread");
	while (!__atomic_load_n(&wctx.entered, __ATOMIC_ACQUIRE))
		sleep_ms(1);
	if (kind == DRAIN_SHARD || kind == DRAIN_ALL)
	{
		while (ps_test_flusher_drain_waiters() == 0)
			sleep_ms(1);
	}
	else if (kind == DRAIN_AND_LOCK_SHARD)
	{
		while (ps_test_shard_imm_drain_waiters(0) == 0)
			sleep_ms(1);
	}
	else
	{
		/* Budget waiter sleeps on flusher_done_cond without drain counter;
		 * give it a moment to enter pthread_cond_wait. */
		sleep_ms(15);
	}
	check(__atomic_load_n(&wctx.done, __ATOMIC_ACQUIRE) == 0,
		  "T3 waiter is blocked waiting on flusher");
	check(ps_test_lifecycle_active_readers() == 2,
		  "T3 lifecycle_active_readers == 2 (flusher reservation + waiter)");

	/* Spawn Lifecycle Writer thread that queues on lifecycle_turnstile. */
	memset(&lctx, 0, sizeof(lctx));
	check(pthread_create(&lth, NULL, lifecycle_writer_fn, &lctx) == 0,
		  "T3 spawn lifecycle writer thread");
	while (ps_test_lifecycle_waiting_writers() == 0)
		sleep_ms(1);
	check(__atomic_load_n(&lctx.acquired, __ATOMIC_ACQUIRE) == 0,
		  "T3 lifecycle writer blocked on turnstile behind active readers");

	/* Release flusher: must complete WITHOUT deadlocking on lifecycle_turnstile! */
	gate_release(&phase_a_gate);
	pthread_join(wth, NULL);
	pthread_join(lth, NULL);

	snprintf(msg, sizeof(msg), "T3 (%s) waiter and lifecycle writer completed",
			 label);
	check(__atomic_load_n(&wctx.done, __ATOMIC_ACQUIRE) == 1 &&
		  __atomic_load_n(&lctx.done, __ATOMIC_ACQUIRE) == 1 &&
		  lctx.rc == 0 &&
		  __atomic_load_n(&lctx.acquired, __ATOMIC_ACQUIRE) == 1,
		  msg);
	if (kind == DRAIN_AND_LOCK_SHARD)
		check(wctx.lock_rc == 1, "T3(a2) drain_and_lock_shard returned 1");
	check(ps_test_lifecycle_active_readers() == 0 &&
		  ps_test_lifecycle_waiting_writers() == 0,
		  "T3 lifecycle counters returned to 0");

	ps_test_flusher_set_hooks(NULL, NULL, NULL, NULL, NULL, NULL);
	ps_core_close();
	gate_destroy(&phase_a_gate);
	ps_test_remove_tree(dir);
}

static void
test_p1_deadlock_avoidance(void)
{
	/* Bounded timeout: any regression to the 3-way deadlock kills the test
	 * promptly via SIGALRM instead of hanging meson test. */
	alarm(30);
	run_deadlock_case(DRAIN_SHARD, "ps_flusher_drain_shard");
	run_deadlock_case(DRAIN_AND_LOCK_SHARD, "ps_flusher_drain_and_lock_shard");
	run_deadlock_case(DRAIN_ALL, "ps_flusher_drain_all");
	run_deadlock_case(WAIT_MEMTABLE_BUDGET, "ps_shard_wait_memtable_budget");
	alarm(0);
}

/*
 * Test 4 (P1 #2): Multi-shard + chain-swap lifecycle reservation accounting.
 * Freeze shard 0 and shard 1 simultaneously; refill shard 1 to full before its
 * first flush enters Phase B2 so it chain-swaps; queue ps_lifecycle_write_lock()
 * and assert it waits until ALL active and chain-swapped flushes finish, then
 * completes with exact lifecycle reservation balance.
 */
static void
test_p2_multishard_chainswap_reservation_accounting(void)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-async-chain-XXXXXX";
	PsKey		k0,
				k1;
	Gate		phase_a_gate;
	Gate		phase_b2_gate;
	LifecycleWriterCtx lctx;
	pthread_t	lth;
	int			all_ok = 1;

	alarm(30);
	gate_init(&phase_a_gate);
	gate_init(&phase_b2_gate);
	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "T4 mkdtemp");
	open_async_store(dir, 2, 64);
	k0 = find_key_for_shard(0, 400);
	k1 = find_key_for_shard(1, 500);

	/* Stall flusher on shard 0 pre-Phase-A AND on shard 1 pre-Phase-B2. */
	gate_arm(&phase_a_gate, 0, 0);
	gate_arm(&phase_b2_gate, 0, 1);
	ps_test_flusher_set_hooks(gate_hit, &phase_a_gate,
							  gate_hit, &phase_b2_gate,
							  NULL, NULL);

	/* Freeze shard 0 (64 pages) and shard 1 (64 pages) simultaneously. */
	check(write_pages_batch(&k0, 0, 64, 10000u, 0x40) == 0,
		  "T4 freeze shard 0 (64 pages)");
	gate_wait_entered(&phase_a_gate);
	check(write_pages_batch(&k1, 0, 64, 20000u, 0x41) == 0,
		  "T4 freeze shard 1 (64 pages)");

	check(ps_test_shard_imm_active(0) == 1 && ps_test_shard_imm_active(1) == 1,
		  "T4 both shard 0 and shard 1 have imm_active == 1");
	check(ps_test_lifecycle_active_readers() == 2,
		  "T4 lifecycle_active_readers == 2 for two active shards");

	/* Release shard 0 -> completes its flush and releases its 1 reservation,
	 * then flusher picks up shard 1 and pauses at shard 1 pre-Phase-B2. */
	gate_release(&phase_a_gate);
	gate_wait_entered(&phase_b2_gate);
	check(ps_test_shard_imm_active(0) == 0 && ps_test_shard_imm_active(1) == 1,
		  "T4 shard 0 done, shard 1 paused before Phase B2");
	check(ps_test_lifecycle_active_readers() == 1,
		  "T4 lifecycle_active_readers == 1 after shard 0 released its token");

	/* Refill shard 1 active memtable to full (64 pages) BEFORE Phase B2 runs
	 * so Phase B2 will chain-swap shard 1 (imm_active stays 1 -> 1). */
	check(write_pages_batch(&k1, 64, 64, 21000u, 0x42) == 0,
		  "T4 refill shard 1 to 64 pages before Phase B2");
	check(ps_test_shard_memtable_count(1) == 64,
		  "T4 shard 1 active memtable is full (64 pages)");
	check(ps_test_lifecycle_active_readers() == 1,
		  "T4 refill while imm_active==1 did NOT reserve an extra token");

	/* Queue lifecycle writer NOW while shard 1 is still active. */
	memset(&lctx, 0, sizeof(lctx));
	check(pthread_create(&lth, NULL, lifecycle_writer_fn, &lctx) == 0,
		  "T4 spawn lifecycle writer");
	while (ps_test_lifecycle_waiting_writers() == 0)
		sleep_ms(1);
	check(__atomic_load_n(&lctx.acquired, __ATOMIC_ACQUIRE) == 0,
		  "T4 lifecycle writer waiting behind shard 1 reservation");

	/* Arm phase_a_gate for shard 1 so we deterministically observe the
	 * chain-swapped second flush of shard 1! */
	gate_arm(&phase_a_gate, 0, 1);

	/* Release shard 1 pre-Phase-B2 -> Phase B2 chain-swaps shard 1 without
	 * releasing its lifecycle reservation! */
	gate_release(&phase_b2_gate);
	gate_wait_entered(&phase_a_gate);
	check(gate_hits(&phase_a_gate) == 2,
		  "T4 shard 1 chain-swapped into second flush");
	check(ps_test_shard_imm_active(1) == 1,
		  "T4 shard 1 imm_active stayed 1 across chain-swap");
	check(ps_test_shard_memtable_count(1) == 0,
		  "T4 shard 1 active memtable cleared on chain-swap");
	check(ps_test_lifecycle_active_readers() == 1,
		  "T4 exact reservation balance (1) preserved across chain-swap");
	check(__atomic_load_n(&lctx.acquired, __ATOMIC_ACQUIRE) == 0,
		  "T4 lifecycle writer STILL blocked until chain-swapped flush finishes");

	/* Release shard 1's chain-swapped flush -> finishes, sets imm_active = 0,
	 * releases reservation -> lifecycle writer acquires and completes! */
	gate_release(&phase_a_gate);
	pthread_join(lth, NULL);
	check(lctx.rc == 0 &&
		  __atomic_load_n(&lctx.acquired, __ATOMIC_ACQUIRE) == 1,
		  "T4 lifecycle writer acquired after chain-swapped flush finished");
	check(ps_test_shard_imm_active(0) == 0 && ps_test_shard_imm_active(1) == 0,
		  "T4 all shards idle after completion");
	check(ps_test_lifecycle_active_readers() == 0 &&
		  ps_test_lifecycle_waiting_writers() == 0,
		  "T4 exact lifecycle reservation balance (0) after all flushes");
	check(ps_test_shard_layer_count(0) == 1 && ps_test_shard_layer_count(1) == 2,
		  "T4 expected layer counts: shard 0 = 1, shard 1 = 2 (chain-swapped)");

	ps_test_flusher_set_hooks(NULL, NULL, NULL, NULL, NULL, NULL);

	/* Reopen and verify every page on both shards survived intact. */
	ps_core_close();
	open_async_store(dir, 2, 64);
	all_ok = 1;
	for (uint32_t b = 0; b < 64; b++)
		if (!verify_page(&k0, b, 10000u + b + 1, 0x40))
			all_ok = 0;
	for (uint32_t b = 0; b < 64; b++)
		if (!verify_page(&k1, b, 20000u + b + 1, 0x41))
			all_ok = 0;
	for (uint32_t b = 64; b < 128; b++)
		if (!verify_page(&k1, b, 21000u + (b - 64) + 1, 0x42))
			all_ok = 0;
	check(all_ok, "T4 all 64 shard-0 + 128 shard-1 pages verified after reopen");

	ps_core_close();
	gate_destroy(&phase_b2_gate);
	gate_destroy(&phase_a_gate);
	ps_test_remove_tree(dir);
	alarm(0);
}

static uint64_t
dummy_alloc_layer_id(void *ctx)
{
	uint64_t   *next = (uint64_t *) ctx;

	return (*next)++;
}

static int
fail_on_layer_cb(void *ctx, const PsLayerDesc *desc)
{
	(void) ctx;
	(void) desc;
	return -1;
}

/*
 * Test 5 (P2 PRRT_kwDOWe6wTs7ISoWB): ps_memtable_discard_timeline() reclaims
 * discarded slab slots in-place, frees excess trailing slabs, preserves data
 * integrity even when mt->ents was reordered by qsort() (failed flush), and
 * preserves append_seq lookup tie-breaking.
 */
static void
test_memtable_discard_slab_reclamation(void)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-mt-discard-XXXXXX";
	PsMemtable *mt;
	PsKey		key = make_rel_key(505);
	unsigned char pg[TEST_PAGE_SIZE];
	unsigned char got[TEST_PAGE_SIZE];
	unsigned char want[TEST_PAGE_SIZE];
	uint64_t	out_lsn = 0;
	uint64_t	next_lid = 1;
	int			all_ok = 1;

	/* 5a: Codex exact scenario: threshold 64, 1 live page on timeline 0,
	 * 10,000 put/discard cycles on child timelines -> slab usage stays strictly
	 * bounded at 1 slab (64 * page_size = 524,288 bytes), never ~82 MB. */
	mt = ps_memtable_create(TEST_PAGE_SIZE, 64);
	check(mt != NULL, "T5a ps_memtable_create(8192, 64)");
	fill_page(pg, 100u, 0x5A, 0);
	check(ps_memtable_put(mt, 0, &key, 0, 100u, pg, 1u, 100u, 0, 0, 0, 0) == 0,
		  "T5a put surviving timeline-0 page");

	for (uint32_t c = 0; c < 10000u; c++)
	{
		uint32_t	child_tl = 1u + (c % 4u);

		fill_page(pg, 1000u + c, (unsigned char) (0x60 + (c & 0x0F)), c + 1u);
		if (ps_memtable_put(mt, child_tl, &key, c + 1u, 1000u + c, pg,
							2u + c, 1000u + c, 0, 0, 0, 0) != 0)
		{
			all_ok = 0;
			break;
		}
		ps_memtable_discard_timeline(mt, child_tl);
	}
	check(all_ok, "T5a 10,000 put/discard cycles succeeded");
	check(ps_memtable_count(mt) == 1,
		  "T5a exactly 1 surviving entry after 10,000 cycles");
	check(ps_memtable_slab_count(mt) == 1,
		  "T5a slab count strictly bounded at 1 after 10,000 cycles");
	check(ps_memtable_slab_bytes(mt) == (size_t) 64u * TEST_PAGE_SIZE,
		  "T5a slab bytes strictly bounded at 64 * page_size (524,288 bytes)");
	fill_page(want, 100u, 0x5A, 0);
	check(ps_memtable_lookup(mt, 0, &key, 0, UINT64_MAX, 0, &out_lsn, NULL,
							 got) == 1 &&
		  out_lsn == 100u && memcmp(got, want, TEST_PAGE_SIZE) == 0,
		  "T5a surviving timeline-0 page intact after 10,000 cycles");
	ps_memtable_destroy(mt);

	/* 5b: Multi-slab burst + post-qsort out-of-order entries + trailing slab
	 * release + append_seq tie-breaking preservation. */
	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "T5b mkdtemp");
	open_async_store(dir, 1, 64);

	mt = ps_memtable_create(TEST_PAGE_SIZE, 64);
	check(mt != NULL, "T5b ps_memtable_create(8192, 64)");

	/* Interleave TL1 (discarded) with surviving TL2 (early slabs) and TL0
	 * (late slabs) across 220 pages (> 3 slabs of 64).  After qsort() by
	 * (timeline, append_seq), TL0 entries from slab 3 precede TL2 entries from
	 * slab 0 in mt->ents! */
	all_ok = 1;
	for (uint32_t i = 0; i < 220u; i++)
	{
		uint32_t	tl;
		unsigned char tag;

		if (i % 32u == 0u)
		{
			tl = 2u;			/* surviving pages scattered across slabs 0..3 */
			tag = (unsigned char) (0x20u + (i / 32u));
		}
		else if (i >= 180u && (i % 10u == 0u))
		{
			tl = 0u;			/* surviving TL0 pages in slab 2..3 */
			tag = (unsigned char) (0x80u + ((i - 180u) / 10u));
		}
		else
		{
			tl = 1u;			/* bulk child timeline to be discarded */
			tag = 0x11u;
		}
		fill_page(pg, 2000u + i, tag, i);
		if (ps_memtable_put(mt, tl, &key, i, 2000u + i, pg,
							10u + i, 2000u + i, 0, 0, 0, 0) != 0)
			all_ok = 0;
	}
	/* Also add two same-(lsn=500, admission_seq=0) entries on TL0 block 999 to
	 * verify append_seq tie-breaking survives compaction. */
	fill_page(pg, 500u, 0xE1, 999u);
	if (ps_memtable_put(mt, 0, &key, 999u, 500u, pg, 0, 500u, 0, 0, 0, 0) != 0)
		all_ok = 0;
	fill_page(pg, 500u, 0xE2, 999u);
	if (ps_memtable_put(mt, 0, &key, 999u, 500u, pg, 0, 500u, 0, 0, 0, 0) != 0)
		all_ok = 0;

	check(all_ok, "T5b staged 222 multi-slab interleaved pages");
	check(ps_memtable_slab_count(mt) == 4,
		  "T5b 222 pages allocated 4 slabs before discard");

	/* Force a failed flush so ps_memtable_flush() runs qsort() by
	 * (timeline, append_seq), putting slab-3 TL0 entries ahead of slab-0 TL2
	 * entries in mt->ents. */
	check(ps_memtable_flush(mt, dummy_alloc_layer_id, fail_on_layer_cb,
							&next_lid) == -1,
		  "T5b failed flush reordered mt->ents out of slab order");

	/* Discard TL1: must compact all surviving TL0 + TL2 pages cleanly from
	 * slabs 0..3 down into slab 0 without clobbering, and free slabs 1..3. */
	ps_memtable_discard_timeline(mt, 1u);
	check(ps_memtable_slab_count(mt) == 1,
		  "T5b trailing slabs freed (nslabs == 1 after discarding TL1)");
	check(ps_memtable_slab_bytes(mt) == (size_t) 64u * TEST_PAGE_SIZE,
		  "T5b slab bytes compacted back to 1 slab");
	check(!ps_memtable_has_timeline(mt, 1u), "T5b TL1 completely removed");

	/* Verify every single surviving TL0 and TL2 page byte-for-byte. */
	all_ok = 1;
	for (uint32_t i = 0; i < 220u; i++)
	{
		uint32_t	tl;
		unsigned char tag;

		if (i % 32u == 0u)
		{
			tl = 2u;
			tag = (unsigned char) (0x20u + (i / 32u));
		}
		else if (i >= 180u && (i % 10u == 0u))
		{
			tl = 0u;
			tag = (unsigned char) (0x80u + ((i - 180u) / 10u));
		}
		else
			continue;
		fill_page(want, 2000u + i, tag, i);
		if (ps_memtable_lookup(mt, tl, &key, i, UINT64_MAX, 0, &out_lsn, NULL,
							   got) != 1 ||
			out_lsn != 2000u + i || memcmp(got, want, TEST_PAGE_SIZE) != 0)
			all_ok = 0;
	}
	check(all_ok,
		  "T5b all surviving TL0 and TL2 pages intact after post-qsort compaction");

	/* Verify same-LSN/zero-seq tie-breaking still returns the later append (0xE2). */
	fill_page(want, 500u, 0xE2, 999u);
	check(ps_memtable_lookup(mt, 0, &key, 999u, UINT64_MAX, 0, &out_lsn, NULL,
							 got) == 1 &&
		  out_lsn == 500u && memcmp(got, want, TEST_PAGE_SIZE) == 0,
		  "T5b append_seq lookup tie-breaking preserved across compaction");

	/* Discard remaining timelines -> count drops to 0, warm slab 0 retained. */
	ps_memtable_discard_timeline(mt, 2u);
	ps_memtable_discard_timeline(mt, 0u);
	check(ps_memtable_count(mt) == 0 && ps_memtable_slab_count(mt) == 1,
		  "T5b empty memtable retains single warm slab");

	ps_memtable_destroy(mt);
	ps_core_close();
	ps_test_remove_tree(dir);
}

typedef struct RoundRobinRecorder
{
	Gate		gate;
	uint32_t	order[16];
	uint32_t	count;
} RoundRobinRecorder;

static void
rr_phase_a_hook(uint32_t shard, void *arg)
{
	RoundRobinRecorder *rec = (RoundRobinRecorder *) arg;

	pthread_mutex_lock(&rec->gate.mu);
	if (rec->count < 16u)
		rec->order[rec->count++] = shard;
	pthread_mutex_unlock(&rec->gate.mu);
	gate_hit(shard, &rec->gate);
}

/*
 * Test 6 (P2 PRRT_kwDOWe6wTs7IS5qw): Round-robin shard selection prevents
 * sustained writes / chain-swaps on shard 0 from starving shard 1.
 */
static void
test_flusher_round_robin_fairness(void)
{
	char		dir[PS_TEST_TEMP_PATH_MAX] = "pagestore-async-rr-XXXXXX";
	PsKey		k0,
				k1;
	RoundRobinRecorder rec;
	Gate		phase_b2_gate;
	int			all_ok = 1;

	alarm(30);
	memset(&rec, 0, sizeof(rec));
	gate_init(&rec.gate);
	gate_init(&phase_b2_gate);
	check(ps_test_mkdtemp(dir, sizeof(dir)) != NULL, "T6 mkdtemp");
	open_async_store(dir, 2, 64);
	k0 = find_key_for_shard(0, 600);
	k1 = find_key_for_shard(1, 700);

	/* Pause shard 0 right before Phase B2 while recording every Phase A shard. */
	gate_arm(&phase_b2_gate, 0, 0);
	ps_test_flusher_set_hooks(rr_phase_a_hook, &rec,
							  gate_hit, &phase_b2_gate,
							  NULL, NULL);

	/* Trigger shard 0 flush #1 and wait until it reaches pre-Phase-B2. */
	check(write_pages_batch(&k0, 0, 64, 30000u, 0x60) == 0,
		  "T6 freeze shard 0 batch #1 (64 pages)");
	gate_wait_entered(&phase_b2_gate);

	/* Queue shard 1 (imm_active=1) AND refill shard 0 to full so shard 0
	 * chain-swaps in Phase B2 (keeping shard 0 imm_active=1 too). */
	check(write_pages_batch(&k1, 0, 64, 40000u, 0x61) == 0,
		  "T6 queue shard 1 (64 pages)");
	check(write_pages_batch(&k0, 64, 64, 31000u, 0x62) == 0,
		  "T6 refill shard 0 batch #2 so Phase B2 chain-swaps");
	check(ps_test_shard_imm_active(0) == 1 && ps_test_shard_imm_active(1) == 1,
		  "T6 both shard 0 and shard 1 queued before Phase B2 release");

	/* Arm Phase A gate for any shard to deterministically inspect flush #2. */
	gate_arm(&rec.gate, 1, 0);
	gate_release(&phase_b2_gate);
	gate_wait_entered(&rec.gate);

	/* Flush #2 MUST service shard 1 (not starve it behind shard 0's chain-swap),
	 * while shard 0's chain-swapped imm_memtable is still queued. */
	pthread_mutex_lock(&rec.gate.mu);
	check(rec.count == 2 && rec.order[0] == 0 && rec.order[1] == 1,
		  "T6 round-robin serviced shard 1 on flush #2 despite shard 0 chain-swap");
	pthread_mutex_unlock(&rec.gate.mu);
	check(ps_test_shard_imm_active(0) == 1 && ps_test_shard_imm_active(1) == 1,
		  "T6 shard 0 chain-swap remained queued while shard 1 ran");

	/* Release and drain: flush #3 must service shard 0's chain-swapped batch. */
	gate_release(&rec.gate);
	ps_test_flusher_drain_all();
	pthread_mutex_lock(&rec.gate.mu);
	check(rec.count == 3 &&
		  rec.order[0] == 0 && rec.order[1] == 1 && rec.order[2] == 0,
		  "T6 exact flush order [0, 1, 0]");
	pthread_mutex_unlock(&rec.gate.mu);
	check(ps_test_shard_layer_count(0) == 2 && ps_test_shard_layer_count(1) == 1,
		  "T6 final layer counts shard 0 = 2, shard 1 = 1");
	/* Synchronize through lifecycle write lock: memtable_flusher_worker()
	 * broadcasts flusher_done_cond before ps_unlock_shard() and
	 * ps_lifecycle_read_release_reserved(), so ps_lifecycle_write_lock()
	 * deterministically waits for the final reservation release (and proves
	 * no reservation leaked under the active alarm). */
	check(ps_lifecycle_write_lock() == 0,
		  "T6 lifecycle write lock acquires after flusher releases reservation");
	ps_lifecycle_write_unlock();
	check(ps_test_lifecycle_active_readers() == 0 &&
		  ps_test_lifecycle_waiting_writers() == 0,
		  "T6 lifecycle_active_readers == 0 after lifecycle fence");

	ps_test_flusher_set_hooks(NULL, NULL, NULL, NULL, NULL, NULL);

	/* Verify all 128 shard-0 + 64 shard-1 pages survive reopen. */
	ps_core_close();
	open_async_store(dir, 2, 64);
	for (uint32_t b = 0; b < 64; b++)
		if (!verify_page(&k0, b, 30000u + b + 1, 0x60))
			all_ok = 0;
	for (uint32_t b = 64; b < 128; b++)
		if (!verify_page(&k0, b, 31000u + (b - 64) + 1, 0x62))
			all_ok = 0;
	for (uint32_t b = 0; b < 64; b++)
		if (!verify_page(&k1, b, 40000u + b + 1, 0x61))
			all_ok = 0;
	check(all_ok, "T6 all 128 shard-0 + 64 shard-1 pages verified after reopen");

	ps_core_close();
	gate_destroy(&phase_b2_gate);
	gate_destroy(&rec.gate);
	ps_test_remove_tree(dir);
	alarm(0);
}

int
main(void)
{
	test_p1_maintenance_drain_race_and_recovery();
	test_p1_adjacent_guards();
	test_p1_deadlock_avoidance();
	test_p2_multishard_chainswap_reservation_accounting();
	test_memtable_discard_slab_reclamation();
	test_flusher_round_robin_fairness();

	printf("pagestore_async_flusher_test: %d checks, %d failures\n",
		   checks, failures);
	return failures == 0 ? 0 : 1;
}
