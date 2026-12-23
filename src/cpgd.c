/*-------------------------------------------------------------------------
 *
 * cpgd.c
 *	  Open-source freestanding C page-store daemon (cpgd) with multiplexed
 *	  UDS/TCP framed protocol frontend.
 *
 * The storage engine (indexes, COW, timelines, WAL, recovery, retention,
 * pruning, compaction, archive progress) lives in pagestore_core.c.
 * This frontend replaces the legacy 128-channel POSIX shared-memory mailbox
 * with an unbounded-concurrency UDS/TCP framed socket server speaking the
 * public cpgd wire protocol (proto/cpgd.proto, proto/WIRE_PROTOCOL.md).
 *
 * Zero PostgreSQL headers, zero POSIX shared memory; libc + pthreads only.
 *
 * Usage:
 *   cpgd --endpoint ADDR --store DIR
 *        [--page-size N] [--segment-size N] [--nshards N] [--storage posix]
 *        [backpressure / test seam flags...]
 *
 * ADDR accepts unix:///path/to.sock, /path/to.sock, tcp://host:port, or
 * a legacy short name /name (mapped to a private per-user UDS socket).
 * --listen, --socket, and --shm are accepted as aliases for --endpoint.
 *
 *-------------------------------------------------------------------------
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#include "cpgd_wire.h"
#include "pagestore_ipc.h"
#include "pagestore_core.h"
#include "pagestore_pgcache.h"
#include "pagestore_fault.h"
#include "pagestore_archive_progress_store.h"
#include "pagestore_archive_progress_format.h"
#include "pagestore_archive_progress_authority.h"

/* ---------------- Global daemon state (in-process, no SHM) ---------------- */

static volatile sig_atomic_t stop_requested = 0;
static volatile sig_atomic_t daemon_ready = 0;
static PsShmHeader daemon_state;
static PsShmHeader *daemon_hdr = &daemon_state;

static PsArchiveProgressRegistry archive_progress_registry;
static int archive_progress_registry_ready = 0;

static const char *maintenance_pause_file = NULL;
static const char *test_admission_pause_file = NULL;
static const char *test_admission_ready_file = NULL;
static const char *shutdown_cancel_pause_file = NULL;
static int shutdown_cancel_ready_fd = -1;
static pthread_mutex_t shutdown_cancel_mutex = PTHREAD_MUTEX_INITIALIZER;
static int shutdown_cancel_notified = 0;

static time_t archive_progress_error_logged[PS_INSPECTION_MAX_TIMELINES];
static pthread_mutex_t archive_progress_log_mutex = PTHREAD_MUTEX_INITIALIZER;

/* Connection-scoped checkpoint admission fence state */
static pthread_mutex_t fence_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t fence_cond = PTHREAD_COND_INITIALIZER;
static uint64_t fence_owner_conn_id = 0;

/* Backpressure deferral wakeup condition (woken immediately on maintenance progress) */
static pthread_mutex_t bp_wait_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t bp_wait_cond = PTHREAD_COND_INITIALIZER;

static void
cond_timedwait_ms(pthread_cond_t *cv, pthread_mutex_t *mu, long ms)
{
	struct timespec ts;

	clock_gettime(CLOCK_REALTIME, &ts);
	ts.tv_nsec += ms * 1000000L;
	while (ts.tv_nsec >= 1000000000L)
	{
		ts.tv_sec += 1;
		ts.tv_nsec -= 1000000000L;
	}
	(void) pthread_cond_timedwait(cv, mu, &ts);
}

/* WAL vacuum wakeup & completion condition */
static pthread_mutex_t vacuum_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t vacuum_cond = PTHREAD_COND_INITIALIZER;

/* Active connection tracking for clean shutdown join */
typedef struct CpgdConnNode
{
	int			fd;
	uint64_t	conn_id;
	struct CpgdConnNode *prev;
	struct CpgdConnNode *next;
} CpgdConnNode;

static pthread_mutex_t conns_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t conns_cond = PTHREAD_COND_INITIALIZER;
static CpgdConnNode *conns_head = NULL;
static uint32_t active_conns = 0;
static uint64_t next_conn_id = 1;

typedef struct BackpressureWaitSlot
{
	uint32_t	cause_mask;
	uint64_t	last_probe_ns;
	uint64_t	page_wait_ns;
	uint64_t	wal_wait_ns;
	uint64_t	walidx_wait_ns;
	uint64_t	forkmeta_wait_ns;
	int			active;
} BackpressureWaitSlot;

static uint64_t
monotonic_ns(void)
{
	struct timespec ts;

	if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
		return 0;
	return (uint64_t) ts.tv_sec * UINT64_C(1000000000) + (uint64_t) ts.tv_nsec;
}

static uint64_t
new_daemon_instance(void)
{
	uint64_t	ns = monotonic_ns();
	uint64_t	pid = (uint64_t) getpid();
	uint64_t	val = (ns << 16) ^ (pid * UINT64_C(0x9E3779B97F4A7C15));

	return val != 0 ? val : 1;
}

static void
on_signal(int sig)
{
	(void) sig;
	stop_requested = 1;
}

static void
accrue_backpressure_interval(BackpressureWaitSlot *slot, uint64_t now)
{
	uint64_t	delta;

	if (!slot->active || now <= slot->last_probe_ns)
		return;
	delta = now - slot->last_probe_ns;
	if (slot->cause_mask & PS_BACKPRESSURE_PAGE)
		slot->page_wait_ns = ps_saturating_add_u64(slot->page_wait_ns, delta);
	if (slot->cause_mask & PS_BACKPRESSURE_WAL)
		slot->wal_wait_ns = ps_saturating_add_u64(slot->wal_wait_ns, delta);
	if (slot->cause_mask & PS_BACKPRESSURE_WALIDX)
		slot->walidx_wait_ns = ps_saturating_add_u64(slot->walidx_wait_ns, delta);
	if (slot->cause_mask & PS_BACKPRESSURE_FORKMETA)
		slot->forkmeta_wait_ns = ps_saturating_add_u64(slot->forkmeta_wait_ns, delta);
}

static void
record_backpressure_probe(BackpressureWaitSlot *slot, uint32_t cause_mask)
{
	uint64_t	now = monotonic_ns();

	if (slot->active)
		accrue_backpressure_interval(slot, now);
	else
		slot->active = 1;
	slot->cause_mask = cause_mask;
	slot->last_probe_ns = now;
}

static void
finish_backpressure_wait(BackpressureWaitSlot *slot)
{
	uint64_t	now;

	if (!slot->active)
		return;
	now = monotonic_ns();
	accrue_backpressure_interval(slot, now);
	ps_backpressure_record_wait4(slot->page_wait_ns, slot->wal_wait_ns,
								 slot->walidx_wait_ns, slot->forkmeta_wait_ns);
	memset(slot, 0, sizeof(*slot));
}

static void
archive_progress_log_rejection(uint32_t timeline, PsOpcode opcode)
{
	unsigned char encoded[PS_ARCHIVE_PROGRESS_FORMAT_BYTES];
	time_t		now = time(NULL);
	int			status = -1;

	pthread_mutex_lock(&archive_progress_log_mutex);
	if (timeline < PS_INSPECTION_MAX_TIMELINES &&
		archive_progress_error_logged[timeline] != 0 &&
		now >= archive_progress_error_logged[timeline] &&
		now - archive_progress_error_logged[timeline] < 30)
	{
		pthread_mutex_unlock(&archive_progress_log_mutex);
		return;
	}
	if (timeline < PS_INSPECTION_MAX_TIMELINES)
		archive_progress_error_logged[timeline] = now;
	pthread_mutex_unlock(&archive_progress_log_mutex);

	if (ps_storage && ps_storage->archive_progress_read)
		status = ps_storage->archive_progress_read(timeline, encoded, sizeof(encoded));
	if (status == 0 && ps_ap_get32(encoded + 4) != PS_ARCHIVE_PROGRESS_FORMAT_VERSION)
		fprintf(stderr,
				"cpgd: archive progress opcode %u rejected for timeline %u: durable format v%u is unsupported (expected v%u); no automatic migration\n",
				opcode, timeline, ps_ap_get32(encoded + 4),
				PS_ARCHIVE_PROGRESS_FORMAT_VERSION);
	else
		fprintf(stderr,
				"cpgd: archive progress opcode %u rejected for timeline %u (stale identity, unsupported/corrupt state, unavailable marker authority, or invalid request); fail closed\n",
				opcode, timeline);
}

static void
log_artifact_refusal(const char *op, const PsChannel *ch, uint32_t tl,
					 const PsKey *key, uint32_t block, uint64_t lsn,
					 PsArtifactRefuseReason reason)
{
	uint64_t	last_page_lsn = 0,
				last_commit_lsn = 0;
	char		block_buf[32] = "";
	const char *outcome =
		ch->parent_timeline == PS_ARTIFACT_REQ_SUPERSEDABLE &&
		reason == PS_ARTIFACT_REFUSE_UNFENCED ? "superseded" : "refused";

	ps_artifact_diag(tl, key, &last_page_lsn, &last_commit_lsn);
	if (block != UINT32_MAX)
		snprintf(block_buf, sizeof(block_buf), " block=%u", block);
	fprintf(stderr,
			"cpgd: artifact %s %s: reason=%s timeline=%u "
			"key=(klass=%u,spc=%u,db=%u,rel=%u,fork=%d)%s lsn=%llu "
			"last_page_lsn=%llu last_commit=%llu\n",
			op, outcome, pagestore_artifact_refuse_reason_name(reason), tl,
			key->klass, key->spcOid, key->dbOid, key->relNumber, key->forkNum,
			block_buf,
			(unsigned long long) lsn,
			(unsigned long long) last_page_lsn,
			(unsigned long long) last_commit_lsn);
}

/* ---------------- Core Request Execution (same invariants as before) ---------------- */

static void
handle_request(PsChannel *ch)
{
	uint32_t	tl = ch->timeline;

	ch->status = PS_STATUS_OK;
	ch->result = 0;

	if (!ps_request_payload_fits(ch))
	{
		ch->status = PS_STATUS_ERROR;
		return;
	}
	if (ch->opcode == PS_OP_ARCHIVE_PROGRESS_SNAPSHOT)
	{
		PsArchiveProgress snapshot;

		if (!archive_progress_registry_ready ||
			!ps_timeline_request_allowed(tl, ch->incarnation) ||
			ps_archive_progress_registry_snapshot(&archive_progress_registry, tl, &snapshot) != 0 ||
			ps_archive_progress_encode(&snapshot, ch->data, PS_ARCHIVE_PROGRESS_FORMAT_BYTES) != 0)
		{
			ch->status = PS_STATUS_ERROR;
			archive_progress_log_rejection(tl, (PsOpcode) ch->opcode);
		}
		else
		{
			ch->datalen = PS_ARCHIVE_PROGRESS_FORMAT_BYTES;
			ch->result = snapshot.attempt != 0;
		}
		return;
	}
	if (ch->opcode == PS_OP_ARCHIVE_PROGRESS_AUTHORIZED_SNAPSHOT)
	{
		PsArchiveProgress snapshot;

		if (!archive_progress_registry_ready ||
			!ps_timeline_request_allowed(tl, ch->incarnation) ||
			ps_archive_progress_registry_authorized_snapshot(&archive_progress_registry,
				tl, ch->incarnation, &snapshot) != 0 ||
			ps_archive_progress_encode(&snapshot, ch->data,
				PS_ARCHIVE_PROGRESS_FORMAT_BYTES) != 0)
		{
			ch->status = PS_STATUS_ERROR;
			archive_progress_log_rejection(tl, (PsOpcode) ch->opcode);
		}
		else
		{
			ch->datalen = PS_ARCHIVE_PROGRESS_FORMAT_BYTES;
			ch->result = snapshot.attempt != 0;
		}
		return;
	}
	if (ch->opcode == PS_OP_ARCHIVE_PROGRESS_START ||
		ch->opcode == PS_OP_ARCHIVE_PROGRESS_SAFE ||
		ch->opcode == PS_OP_ARCHIVE_PROGRESS_PREPARE ||
		ch->opcode == PS_OP_ARCHIVE_PROGRESS_FREEZE ||
		ch->opcode == PS_OP_ARCHIVE_PROGRESS_ACTIVATE)
	{
		PsArchiveProgress progress;
		int			replayed = 0;
		int			rc = -1;

		if (!archive_progress_registry_ready ||
			!ps_timeline_request_allowed(tl, ch->incarnation))
			goto progress_reply;
		if (ch->opcode == PS_OP_ARCHIVE_PROGRESS_START &&
			ch->datalen == sizeof(PsArchiveProgressStartRequest))
		{
			PsArchiveProgressStartRequest request;

			memcpy(&request, ch->data, sizeof(request));
			if (request.incarnation == ch->incarnation)
				rc = ps_archive_progress_registry_start_ex(&archive_progress_registry,
					tl, request.expected_attempt, request.nonce_hi, request.nonce_lo,
					request.marker, request.incarnation, 0, 0,
					&progress, &replayed);
		}
		else if (ch->opcode == PS_OP_ARCHIVE_PROGRESS_SAFE &&
				 ch->datalen == sizeof(PsArchiveProgressSafeRequest))
		{
			PsArchiveProgressSafeRequest request;

			memcpy(&request, ch->data, sizeof(request));
			if (request.incarnation == ch->incarnation)
				rc = ps_archive_progress_registry_safe(&archive_progress_registry,
					tl, request.incarnation, request.attempt, request.marker,
					request.safe_lsn, &progress);
		}
		else if (ch->opcode == PS_OP_ARCHIVE_PROGRESS_FREEZE &&
				 ch->datalen == sizeof(PsArchiveProgressFreezeRequest))
		{
			PsArchiveProgressFreezeRequest request;

			memcpy(&request, ch->data, sizeof(request));
			if (request.incarnation == ch->incarnation)
				rc = ps_archive_progress_registry_freeze_budget(
					&archive_progress_registry, tl, request.incarnation,
					request.attempt, request.marker, request.original_limit,
					request.max_extra, &progress);
		}
		else if (ch->opcode == PS_OP_ARCHIVE_PROGRESS_PREPARE &&
				 ch->datalen == sizeof(PsArchiveProgressPrepareRequest))
		{
			PsArchiveProgressPrepareRequest request;

			memcpy(&request, ch->data, sizeof(request));
			if (request.incarnation == ch->incarnation && request.reserved == 0 &&
				request.candidate_wal_tli != 0)
				rc = ps_archive_progress_registry_prepare(&archive_progress_registry,
					tl, request.incarnation, request.attempt, request.marker,
					request.candidate_wal_tli, request.target,
					request.target_end, &progress);
		}
		else if (ch->opcode == PS_OP_ARCHIVE_PROGRESS_ACTIVATE &&
				 ch->datalen == sizeof(PsArchiveProgressPrepareRequest))
		{
			PsArchiveProgressPrepareRequest request;

			memcpy(&request, ch->data, sizeof(request));
			if (request.incarnation == ch->incarnation && request.reserved == 0 &&
				request.candidate_wal_tli != 0)
				rc = ps_archive_progress_registry_activate(
					&archive_progress_registry, tl, request.incarnation,
					request.attempt, request.marker,
					request.candidate_wal_tli, request.target,
					request.target_end, &progress);
		}
		if (rc == 0 && ps_archive_progress_encode(&progress, ch->data,
											 PS_ARCHIVE_PROGRESS_FORMAT_BYTES) == 0)
		{
			ch->datalen = PS_ARCHIVE_PROGRESS_FORMAT_BYTES;
			ch->result = replayed ? PS_ARCHIVE_PROGRESS_START_REPLAYED : 0;
		}
		else
		{
			ch->status = PS_STATUS_ERROR;
			archive_progress_log_rejection(tl, (PsOpcode) ch->opcode);
		}
progress_reply:
		if (rc != 0)
			ch->status = PS_STATUS_ERROR;
		return;
	}
	if (ch->key.klass == PS_KLASS_ARTIFACT ||
		((ch->key.klass == PS_KLASS_SLRU || ch->key.klass == PS_KLASS_READER_SNAPSHOT) &&
		 ch->opcode == PS_OP_WRITEV && ch->nblocks != 1))
	{
		ch->status = PS_STATUS_ERROR;
		return;
	}
	if ((ch->opcode == PS_OP_EXTEND || ch->opcode == PS_OP_WRITEV ||
		 ch->opcode == PS_OP_READV || ch->opcode == PS_OP_READV_FSM ||
		 ch->opcode == PS_OP_READ_AT || ch->opcode == PS_OP_WAL_BASE_READ ||
		 ch->opcode == PS_OP_WAL_BASE_STATE) &&
		!ps_timeline_request_allowed(tl, ch->incarnation))
	{
		ch->status = PS_STATUS_ERROR;
		return;
	}

	if (ps_handle_meta(ch))
		return;

	switch ((PsOpcode) ch->opcode)
	{
		case PS_OP_ARTIFACT_BEGIN:
			{
				PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;

				if (ch->is_redo != PS_ARTIFACT_BEGIN_CAPPED_READ)
					reason = PS_ARTIFACT_REFUSE_INVALID;
				if (reason != PS_ARTIFACT_REFUSE_NONE ||
					ps_artifact_begin(tl, &ch->key, ch->req_lsn, &ch->req_seq, &reason) != 0)
				{
					ch->status = PS_STATUS_ERROR;
					ch->result = (uint32_t) reason;
					log_artifact_refusal("BEGIN", ch, tl, &ch->key, UINT32_MAX, ch->req_lsn, reason);
				}
			}
			break;

		case PS_OP_ARTIFACT_COMMIT:
			{
				PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;

				if (ps_artifact_commit(tl, &ch->key, ch->req_lsn, ch->req_seq, ch->nblocks, &reason) != 0)
				{
					ch->status = PS_STATUS_ERROR;
					ch->result = (uint32_t) reason;
					log_artifact_refusal("COMMIT", ch, tl, &ch->key, UINT32_MAX, ch->req_lsn, reason);
				}
			}
			break;

		case PS_OP_ARTIFACT_DROP:
			{
				PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;

				if (ps_artifact_drop(tl, &ch->key, ch->req_lsn, &reason) != 0)
				{
					ch->status = PS_STATUS_ERROR;
					ch->result = (uint32_t) reason;
					log_artifact_refusal("DROP", ch, tl, &ch->key, UINT32_MAX, ch->req_lsn, reason);
				}
			}
			break;

		case PS_OP_EXTEND:
			{
				PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;
				int			artifact_klass = ch->key.klass == PS_KLASS_SLRU ||
					ch->key.klass == PS_KLASS_READER_SNAPSHOT;
				int			recovery = ch->is_redo == PS_WRITE_REPLAY_FLOOR;

				if ((recovery ?
					 ps_artifact_write_recovery(tl, &ch->key, ch->blocknum, ch->data,
											  ch->req_lsn, ch->req_seq,
											  &ch->req_seq, &reason) :
					 ps_artifact_write(tl, &ch->key, ch->blocknum, ch->data,
									 ch->req_lsn, ch->req_seq, &ch->req_seq,
									 &reason)) != 0)
				{
					ch->status = PS_STATUS_ERROR;
					if (!artifact_klass && reason == PS_ARTIFACT_REFUSE_RECOVERY_WAL_PROOF)
					{
						ch->result = (uint32_t) reason;
						ch->old_nblocks = 0;
					}
					if (artifact_klass)
					{
						ch->result = (uint32_t) reason;
						log_artifact_refusal("WRITE", ch, tl, &ch->key, ch->blocknum,
											 ch->req_lsn, reason);
					}
				}
			}
			break;

		case PS_OP_WRITEV:
			{
				PsArtifactRefuseReason reason = PS_ARTIFACT_REFUSE_NONE;
				int			artifact_klass = ch->key.klass == PS_KLASS_SLRU ||
					ch->key.klass == PS_KLASS_READER_SNAPSHOT;
				int			recovery = ch->is_redo == PS_WRITE_REPLAY_FLOOR;

				if (ch->nblocks > 1 && ch->key.klass == PS_KLASS_RELATION &&
					!recovery)
				{
					uint32_t	failed_idx = 0;

					if (ps_writev_batch(tl, &ch->key, ch->blocknum, ch->data,
										ch->nblocks, &ch->req_seq,
										&failed_idx, &reason) != 0)
					{
						ch->status = PS_STATUS_ERROR;
						if (reason == PS_ARTIFACT_REFUSE_RECOVERY_WAL_PROOF)
						{
							ch->result = (uint32_t) reason;
							ch->old_nblocks = failed_idx;
						}
						fprintf(stderr, "cpgd: relation write refused timeline=%u rel=%u fork=%u block=%u reason=%d recovery=%d\n",
								tl, ch->key.relNumber, ch->key.forkNum,
								ch->blocknum + failed_idx, reason, recovery);
					}
					break;
				}

				for (uint32_t i = 0; i < ch->nblocks; i++)
				{
					if ((recovery ?
						 ps_artifact_write_recovery(tl, &ch->key, ch->blocknum + i,
												 ch->data + (size_t) i * page_size,
												 ch->req_lsn, ch->req_seq,
												 &ch->req_seq, &reason) :
						 ps_artifact_write(tl, &ch->key, ch->blocknum + i,
										 ch->data + (size_t) i * page_size,
										 ch->req_lsn, ch->req_seq, &ch->req_seq,
										 &reason)) != 0)
					{
						ch->status = PS_STATUS_ERROR;
						if (!artifact_klass && reason == PS_ARTIFACT_REFUSE_RECOVERY_WAL_PROOF)
						{
							ch->result = (uint32_t) reason;
							ch->old_nblocks = i;
						}
						if (!artifact_klass)
							fprintf(stderr, "cpgd: relation write refused timeline=%u rel=%u fork=%u block=%u reason=%d recovery=%d\n",
									tl, ch->key.relNumber, ch->key.forkNum,
									ch->blocknum + i, reason, recovery);
						if (artifact_klass)
						{
							ch->result = (uint32_t) reason;
							log_artifact_refusal("WRITE", ch, tl, &ch->key, ch->blocknum + i,
												 ch->req_lsn, reason);
						}
						break;
					}
				}
			}
			break;

		case PS_OP_READV_FSM:
		case PS_OP_READV:
			{
				uint64_t	rl = ch->req_lsn ? ch->req_lsn : UINT64_MAX;

				if (ch->opcode == PS_OP_READV && ch->nblocks > 1 &&
					ch->key.klass == PS_KLASS_RELATION &&
					!(ch->is_redo == PS_READ_BRANCH_REDO && ch->req_seq == 0))
				{
					if (read_resolve_batch(tl, &ch->key, ch->blocknum,
										   ch->nblocks, rl, ch->req_seq,
										   ch->data) < 0)
						ch->status = PS_STATUS_ERROR;
					break;
				}

				for (uint32_t i = 0; i < ch->nblocks; i++)
				{
					unsigned char *dst = ch->data + (size_t) i * page_size;
					uint64_t	resolved = 0;
					int			read_result;

					if (ch->opcode == PS_OP_READV_FSM)
					{
						if (ch->key.klass != PS_KLASS_RELATION ||
							ch->key.forkNum != 1 || ch->req_lsn != 0 || ch->req_seq != 0)
						{
							ch->status = PS_STATUS_ERROR;
							break;
						}
						read_result = read_resolve_fsm(tl, &ch->key,
													 ch->blocknum + i, dst, &resolved);
					}
					else if (ch->is_redo == PS_READ_BRANCH_REDO && ch->req_seq == 0)
						read_result = read_resolve_branch_redo(tl, &ch->key,
															 ch->blocknum + i, rl, dst, &resolved);
					else
						read_result = read_resolve(tl, &ch->key, ch->blocknum + i, rl,
												  ch->req_seq, dst, &resolved);
					if (read_result < 0)
					{
						ch->status = PS_STATUS_ERROR;
						break;
					}
					if (read_result == 0)
						memset(dst, 0, page_size);
					else if (ch->req_seq != 0 && resolved == 0)
					{
						ch->status = PS_STATUS_ERROR;
						break;
					}
				}
			}
			break;

		case PS_OP_WAL_BASE_STATE:
			{
				PsWalBaseState state;
				unsigned char *page = ch->data + sizeof(state);
				int			rc = read_resolve_wal_state(tl, &ch->key, ch->blocknum,
					ch->req_lsn, ch->req_seq, page, &state);

				if (rc < 0)
				{
					ch->status = PS_STATUS_ERROR;
					ch->result = rc == -2 ? PS_WAL_BASE_VIEW_UNREGISTERED : 0;
					ch->datalen = 0;
				}
				else
				{
					if (rc == 0)
						memset(page, 0, page_size);
					memcpy(ch->data, &state, sizeof(state));
					ch->result = state.found;
					ch->datalen = (uint32_t) (sizeof(state) + page_size);
				}
			}
			break;

		case PS_OP_WAL_BASE_READ:
		case PS_OP_READ_AT:
			{
				uint64_t	read_lsn = ch->req_lsn;
				uint64_t	resolved = 0;
				uint64_t	resolved_seq = 0;
				int			read_result;

				if (ch->opcode == PS_OP_WAL_BASE_READ)
					read_result = read_resolve_wal_base(tl, &ch->key, ch->blocknum,
													   read_lsn, ch->req_seq,
													   ch->data, &resolved, &resolved_seq);
				else
					read_result = read_resolve_version(tl, &ch->key, ch->blocknum,
													  read_lsn, ch->req_seq,
													  ch->data, &resolved, &resolved_seq);
				if (read_result == -2)
				{
					memset(ch->data, 0, page_size);
					if (ch->opcode == PS_OP_WAL_BASE_READ)
					{
						ch->status = PS_STATUS_ERROR;
						ch->result = PS_WAL_BASE_VIEW_UNREGISTERED;
					}
					else
						ch->result = 0;
				}
				else if (read_result < 0)
					ch->status = PS_STATUS_ERROR;
				else if (read_result > 0)
				{
					if (read_lsn != UINT64_MAX && resolved == 0)
					{
						memset(ch->data, 0, page_size);
						ch->status = PS_STATUS_ERROR;
					}
					else
					{
						ch->result = 1;
						ch->req_lsn = resolved;
						ch->req_seq = resolved_seq;
					}
				}
				else
					memset(ch->data, 0, page_size);
			}
			break;

		default:
			ch->status = PS_STATUS_ERROR;
			break;
	}
}

static int
request_is_write(PsOpcode opcode)
{
	switch (opcode)
	{
		case PS_OP_CREATE:
		case PS_OP_UNLINK:
		case PS_OP_TRUNCATE:
		case PS_OP_ZEROEXTEND:
		case PS_OP_CREATE_BRANCH:
		case PS_OP_BEGIN_DELETE:
		case PS_OP_EXTEND:
		case PS_OP_ARTIFACT_BEGIN:
		case PS_OP_ARTIFACT_COMMIT:
		case PS_OP_ARTIFACT_DROP:
		case PS_OP_WRITEV:
		case PS_OP_WAL_APPEND:
		case PS_OP_WAL_INDEX_ADD:
		case PS_OP_WAL_INDEX_ADD_BATCH:
		case PS_OP_IMMEDSYNC:
		case PS_OP_ARCHIVE_PROGRESS_SNAPSHOT:
		case PS_OP_ARCHIVE_PROGRESS_AUTHORIZED_SNAPSHOT:
		case PS_OP_ARCHIVE_PROGRESS_START:
		case PS_OP_ARCHIVE_PROGRESS_SAFE:
		case PS_OP_ARCHIVE_PROGRESS_PREPARE:
		case PS_OP_ARCHIVE_PROGRESS_FREEZE:
		case PS_OP_ARCHIVE_PROGRESS_ACTIVATE:
			return 1;
		case PS_OP_EXISTS:
		case PS_OP_BLOCK_DEATH:
		case PS_OP_NBLOCKS:
		case PS_OP_READV_FSM:
		case PS_OP_READV:
		case PS_OP_WAL_BASE_STATE:
		case PS_OP_WAL_BASE_READ:
		case PS_OP_READ_AT:
		case PS_OP_REQUIRE_BRANCH:
		case PS_OP_WAL_SIZE:
		case PS_OP_WAL_READ:
		case PS_OP_WAL_TIME_LOOKUP:
		case PS_OP_WAL_TIME_ADD:
		case PS_OP_WAL_TIME_TRACK:
		case PS_OP_WAL_TIME_SOURCE:
		case PS_OP_WAL_TIME_FLUSH:
		case PS_OP_WAL_TIME_STATUS:
		case PS_OP_WAL_INDEX_GET:
		case PS_OP_WAL_RETAIN_FLOOR:
		case PS_OP_RETENTION_PIN_GET:
		case PS_OP_RETENTION_PIN_LOOKUP:
		case PS_OP_RETENTION_PIN_RESERVE:
		case PS_OP_RETENTION_PIN_SET:
		case PS_OP_RETENTION_PIN_DROP:
		case PS_OP_RETENTION_FLOOR:
		case PS_OP_ADMISSION_BARRIER:
		case PS_OP_TIMELINE_STATE:
		case PS_OP_TIMELINE_INFO:
			return 0;
		default:
			return 1;
	}
}

static int
request_is_mutation(const PsChannel *ch)
{
	switch ((PsOpcode) ch->opcode)
	{
		case PS_OP_CREATE:
		case PS_OP_UNLINK:
		case PS_OP_TRUNCATE:
		case PS_OP_ZEROEXTEND:
		case PS_OP_CREATE_BRANCH:
		case PS_OP_BEGIN_DELETE:
		case PS_OP_EXTEND:
		case PS_OP_ARTIFACT_BEGIN:
		case PS_OP_ARTIFACT_COMMIT:
		case PS_OP_ARTIFACT_DROP:
		case PS_OP_WRITEV:
		case PS_OP_WAL_APPEND:
		case PS_OP_WAL_INDEX_ADD:
		case PS_OP_WAL_INDEX_ADD_BATCH:
		case PS_OP_IMMEDSYNC:
		case PS_OP_RETENTION_PIN_RESERVE:
		case PS_OP_RETENTION_PIN_SET:
		case PS_OP_RETENTION_PIN_DROP:
			return 1;
		case PS_OP_WAL_INDEX_PROGRESS:
			return ch->req_lsn != 0 || ch->req_seq != 0;
		default:
			return 0;
	}
}

static uint32_t
request_backpressure_mask(const PsChannel *ch)
{
	uint32_t	mask;

	/* Publication and retirement close the intervals that can hold history.
	 * Throttling these control records behind that debt can prevent catch-up. */
	if (ch->opcode == PS_OP_ARTIFACT_BEGIN ||
		ch->opcode == PS_OP_ARTIFACT_COMMIT ||
		ch->opcode == PS_OP_ARTIFACT_DROP)
		return 0;

	if (!request_is_mutation(ch))
		return 0;
	mask = PS_BACKPRESSURE_PAGE | PS_BACKPRESSURE_WAL | PS_BACKPRESSURE_WALIDX;
	switch ((PsOpcode) ch->opcode)
	{
		case PS_OP_CREATE:
		case PS_OP_UNLINK:
		case PS_OP_TRUNCATE:
		case PS_OP_ZEROEXTEND:
		case PS_OP_EXTEND:
		case PS_OP_WRITEV:
			mask |= PS_BACKPRESSURE_FORKMETA;
			break;
		default:
			break;
	}
	return mask;
}

static void
run_request_admitted(PsChannel *ch)
{
	PsOpcode	op = (PsOpcode) ch->opcode;

	/*
	 * Pin and archive-progress operations own their internal mutexes and fsync
	 * logs; validate the timeline under map_rd and release map_rd BEFORE
	 * entering handle_request() (which acquires admission/prune/map locks).
	 */
	if (op == PS_OP_ARCHIVE_PROGRESS_SNAPSHOT ||
		op == PS_OP_ARCHIVE_PROGRESS_AUTHORIZED_SNAPSHOT ||
		op == PS_OP_ARCHIVE_PROGRESS_START ||
		op == PS_OP_ARCHIVE_PROGRESS_SAFE ||
		op == PS_OP_ARCHIVE_PROGRESS_PREPARE ||
		op == PS_OP_ARCHIVE_PROGRESS_FREEZE ||
		op == PS_OP_ARCHIVE_PROGRESS_ACTIVATE ||
		op == PS_OP_RETENTION_PIN_LOOKUP ||
		op == PS_OP_RETENTION_PIN_RESERVE ||
		op == PS_OP_RETENTION_PIN_SET ||
		op == PS_OP_RETENTION_PIN_DROP)
	{
		int			timeline_ok;

		ps_lock_map_rd();
		timeline_ok = ps_timeline_defined(ch->timeline);
		ps_unlock_map();
		if (timeline_ok)
			handle_request(ch);
		else
			ch->status = PS_STATUS_ERROR;
		ps_core_inspection_request_complete(op, ch->status);
		return;
	}

	if (op == PS_OP_CREATE_BRANCH)
	{
		for (uint32_t s = 0; s < ps_nshards; s++)
			ps_lock_shard_wr(s);
		ps_lock_map_wr();
		handle_request(ch);
		ps_unlock_map();
		for (uint32_t s = ps_nshards; s-- > 0;)
			ps_unlock_shard(s);
		ps_core_inspection_request_complete(op, ch->status);
		return;
	}

	if (op == PS_OP_CHECK_BRANCH || op == PS_OP_REQUIRE_BRANCH)
	{
		ps_lock_map_wr();
		handle_request(ch);
		ps_unlock_map();
		return;
	}

	if (op == PS_OP_IMMEDSYNC)
	{
		if (ps_storage->sync_needs_write_lock)
		{
			for (uint32_t s = 0; s < ps_nshards; s++)
				ps_lock_shard_wr(s);
			handle_request(ch);
			for (uint32_t s = ps_nshards; s-- > 0;)
				ps_unlock_shard(s);
		}
		else
			handle_request(ch);
		return;
	}

	{
		uint32_t	shard;

		if (op == PS_OP_WAL_APPEND || op == PS_OP_WAL_SIZE || op == PS_OP_WAL_READ ||
			op == PS_OP_WAL_INDEX_PROGRESS || op == PS_OP_WAL_TIME_LOOKUP ||
			op == PS_OP_WAL_TIME_ADD || op == PS_OP_WAL_TIME_TRACK ||
			op == PS_OP_WAL_TIME_SOURCE || op == PS_OP_WAL_TIME_FLUSH ||
			op == PS_OP_WAL_TIME_STATUS)
			shard = 0;
		else if (op == PS_OP_WAL_RETAIN_FLOOR || op == PS_OP_RETENTION_FLOOR)
		{
			PsKey		ctlkey;

			memset(&ctlkey, 0, sizeof(ctlkey));
			ctlkey.klass = PS_KLASS_CONTROL;
			shard = ps_shard_of(&ctlkey);
		}
		else
			shard = ps_shard_of(&ch->key);

		if (request_is_write(op))
		{
			ps_shard_wait_memtable_budget(shard);
			ps_lock_shard_wr(shard);
			handle_request(ch);
			ps_unlock_shard(shard);
			ps_core_inspection_request_complete(op, ch->status);
		}
		else
		{
			ps_lock_shard_rd(shard);
			if (op == PS_OP_READV || op == PS_OP_READV_FSM || op == PS_OP_READ_AT ||
				op == PS_OP_WAL_BASE_READ || op == PS_OP_WAL_BASE_STATE ||
				op == PS_OP_WAL_RETAIN_FLOOR || op == PS_OP_RETENTION_FLOOR)
				handle_request(ch);
			else
			{
				ps_lock_map_rd();
				handle_request(ch);
				ps_unlock_map();
			}
			ps_unlock_shard(shard);
		}
	}
}

static uint64_t
relation_request_lsn(const PsChannel *ch)
{
	PsOpcode	op = (PsOpcode) ch->opcode;

	if (ch->key.klass != PS_KLASS_RELATION)
		return UINT64_MAX;
	if (op == PS_OP_EXTEND || op == PS_OP_WRITEV)
	{
		uint32_t	npages = op == PS_OP_EXTEND ? 1 : ch->nblocks;
		uint64_t	lowest = UINT64_MAX;

		if (op == PS_OP_WRITEV && !ps_request_payload_fits(ch))
			return UINT64_MAX;

		for (uint32_t i = 0; i < npages; i++)
		{
			uint32_t	hi,
						lo;
			uint64_t	lsn;

			memcpy(&hi, ch->data + (size_t) i * page_size, sizeof(hi));
			memcpy(&lo, ch->data + (size_t) i * page_size + sizeof(hi), sizeof(lo));
			lsn = ((uint64_t) hi << 32) | lo;
			if (lsn < lowest)
				lowest = lsn;
		}
		return lowest;
	}
	if (op == PS_OP_CREATE || op == PS_OP_UNLINK || op == PS_OP_TRUNCATE ||
		op == PS_OP_ZEROEXTEND)
		return ch->req_lsn;
	return UINT64_MAX;
}

static int
client_disconnected(int fd)
{
	struct pollfd pfd;

	pfd.fd = fd;
	pfd.events = POLLHUP | POLLERR;
	pfd.revents = 0;
	if (poll(&pfd, 1, 0) > 0 && (pfd.revents & (POLLHUP | POLLERR | POLLNVAL)))
		return 1;
	return 0;
}

static void
notify_shutdown_cancel_seam(void)
{
	pthread_mutex_lock(&shutdown_cancel_mutex);
	if (!shutdown_cancel_notified)
	{
		shutdown_cancel_notified = 1;
		if (shutdown_cancel_ready_fd >= 0)
		{
			unsigned char b = 0x5a;
			ssize_t		n;

			do
			{
				n = write(shutdown_cancel_ready_fd, &b, 1);
			} while (n < 0 && errno == EINTR);
		}
	}
	pthread_mutex_unlock(&shutdown_cancel_mutex);
	while (shutdown_cancel_pause_file != NULL &&
		   access(shutdown_cancel_pause_file, F_OK) == 0)
	{
		struct timespec ts = {0, 1000000};

		nanosleep(&ts, NULL);
	}
}

/* Execute one PsChannel RPC inside a connection thread, yielding cleanly
 * during backpressure or admission waits without blocking any other client. */
static void
execute_rpc_request(int client_fd, PsChannel *ch)
{
	PsOpcode	op = (PsOpcode) ch->opcode;
	BackpressureWaitSlot bp;

	memset(&bp, 0, sizeof(bp));

	if (request_is_mutation(ch))
	{
		for (;;)
		{
			uint32_t	causes = 0;
			int			admit = ps_backpressure_try_admit_mask(&stop_requested,
				request_backpressure_mask(ch), &causes);

			if (admit > 0)
			{
				finish_backpressure_wait(&bp);
				break;
			}
			if (admit < 0 || stop_requested || client_disconnected(client_fd))
			{
				if (stop_requested && bp.active)
					notify_shutdown_cancel_seam();
				finish_backpressure_wait(&bp);
				ch->status = PS_STATUS_ERROR;
				return;
			}
			record_backpressure_probe(&bp, causes);
			pthread_mutex_lock(&bp_wait_mutex);
			if (!stop_requested)
				cond_timedwait_ms(&bp_wait_cond, &bp_wait_mutex, 2);
			pthread_mutex_unlock(&bp_wait_mutex);
		}
	}

	if (op == PS_OP_BEGIN_DELETE)
	{
		if (ps_lifecycle_write_lock_interruptible(&stop_requested) != 0)
			ch->status = PS_STATUS_ERROR;
		else if (ps_admission_write_lock() == 0)
		{
			ps_lock_map_wr();
			handle_request(ch);
			ps_unlock_map();
			ps_admission_write_unlock();
			ps_lifecycle_write_unlock();
			ps_core_inspection_request_complete(op, ch->status);
		}
		else
		{
			ch->status = PS_STATUS_ERROR;
			ps_lifecycle_write_unlock();
		}
		return;
	}

	if (op == PS_OP_ADMISSION_BARRIER)
	{
		int			reclaimed = 0;

		ps_lifecycle_read_lock();
		ch->status = PS_STATUS_OK;
		ch->result = 0;
		ch->req_seq = ch->is_redo == PS_BARRIER_REGISTER ?
			ps_admission_barrier_register_ex(ch->timeline, ch->req_lsn,
											 &reclaimed) : 0;
		if (reclaimed)
			ch->result = PS_BARRIER_RECLAIMED;
		if (ch->req_seq == 0)
			ch->status = PS_STATUS_ERROR;
		ps_lifecycle_read_unlock();
		return;
	}

	if (op == PS_OP_RETENTION_PIN_RESERVE || !request_is_write(op))
	{
		ps_lifecycle_read_lock();
		run_request_admitted(ch);
		ps_lifecycle_read_unlock();
		return;
	}

	/* Ordinary write: acquire lifecycle-rd + admission-rd, deferring cleanly
	 * if maintenance holds admission-wr or an active checkpoint fence blocks
	 * this relation's LSN. */
	for (;;)
	{
		uint64_t	epoch;

		if (stop_requested || client_disconnected(client_fd))
		{
			ch->status = PS_STATUS_ERROR;
			return;
		}
		ps_lifecycle_read_lock();
		epoch = ps_load_acquire_u64(&daemon_hdr->admission_pending_epoch);
		if (!ps_admission_try_read_lock())
		{
			ps_lifecycle_read_unlock();
			{
				struct timespec ts = {0, 200000};	/* 0.2ms */

				nanosleep(&ts, NULL);
			}
			continue;
		}
		if (epoch != ps_load_acquire_u64(&daemon_hdr->admission_pending_epoch))
		{
			ps_admission_read_unlock();
			ps_lifecycle_read_unlock();
			continue;
		}
		if (epoch != 0 && relation_request_lsn(ch) <=
			ps_load_acquire_u64(&daemon_hdr->admission_pending_lsn))
		{
			ps_admission_read_unlock();
			ps_lifecycle_read_unlock();
			pthread_mutex_lock(&fence_mutex);
			if (!stop_requested &&
				ps_load_acquire_u64(&daemon_hdr->admission_pending_epoch) == epoch)
				cond_timedwait_ms(&fence_cond, &fence_mutex, 5);
			pthread_mutex_unlock(&fence_mutex);
			continue;
		}
		run_request_admitted(ch);
		ps_admission_read_unlock();
		ps_lifecycle_read_unlock();
		return;
	}
}

/* ---------------- Control-Plane Handlers (Fence / Inspect / Vacuum) ---------------- */

static void
release_conn_fence_if_owned(uint64_t conn_id)
{
	pthread_mutex_lock(&fence_mutex);
	if (fence_owner_conn_id == conn_id &&
		ps_load_acquire_u64(&daemon_hdr->admission_pending_epoch) != 0)
	{
		ps_store_release_u64(&daemon_hdr->admission_pending_epoch, 0);
		ps_store_release_u64(&daemon_hdr->admission_pending_lsn, 0);
		ps_store_release(&daemon_hdr->admission_fence_owner, 0);
		fence_owner_conn_id = 0;
		pthread_cond_broadcast(&fence_cond);
	}
	pthread_mutex_unlock(&fence_mutex);
}

static void
build_inspect_snapshot(CpgdInspectSnapshot *snap)
{
	uint64_t	before,
				after;

	memset(snap, 0, sizeof(*snap));
	ps_core_inspection_refresh();
	ps_backpressure_refresh();

	snap->protocol_version = daemon_hdr->version;
	snap->page_size = daemon_hdr->page_size;
	snap->io_unit = daemon_hdr->io_unit;
	snap->nchannels = daemon_hdr->nchannels;
	snap->nshards = daemon_hdr->nshards;
	snap->frontend_capabilities = daemon_hdr->frontend_capabilities;
	snap->daemon_instance = daemon_hdr->daemon_instance;
	snap->admission_fence_epoch = ps_load_acquire_u64(&daemon_hdr->admission_fence_epoch);
	snap->admission_pending_epoch = ps_load_acquire_u64(&daemon_hdr->admission_pending_epoch);
	snap->admission_pending_lsn = ps_load_acquire_u64(&daemon_hdr->admission_pending_lsn);
	snap->wal_index_pending_bytes = ps_load_acquire_u64(&daemon_hdr->wal_index_pending_bytes);
	snap->wal_index_lagging_timelines = ps_load_acquire(&daemon_hdr->wal_index_lagging_timelines);

	pthread_mutex_lock(&conns_mutex);
	snap->active_connections = active_conns > 0 ? active_conns - 1 : 0;
	pthread_mutex_unlock(&conns_mutex);

	/* Seqlock read of page prune metrics */
	for (unsigned i = 0; i < 1000; i++)
	{
		before = ps_load_acquire_u64(&daemon_hdr->page_prune_metrics_seq);
		if (before & 1)
			continue;
		snap->page_prune_compactions = daemon_hdr->page_prune_compactions;
		snap->page_prune_versions_scanned = daemon_hdr->page_prune_versions_scanned;
		snap->page_prune_versions_kept = daemon_hdr->page_prune_versions_kept;
		snap->page_prune_versions_deleted = daemon_hdr->page_prune_versions_deleted;
		after = ps_load_acquire_u64(&daemon_hdr->page_prune_metrics_seq);
		if (before == after)
			break;
	}

	/* Seqlock read of backpressure metrics */
	for (unsigned i = 0; i < 1000; i++)
	{
		before = ps_load_acquire_u64(&daemon_hdr->backpressure_metrics_seq);
		if (before & 1)
			continue;
		snap->page_backpressure = daemon_hdr->page_backpressure;
		snap->wal_backpressure = daemon_hdr->wal_backpressure;
		snap->walidx_backpressure = daemon_hdr->walidx_backpressure;
		snap->forkmeta_backpressure = daemon_hdr->forkmeta_backpressure;
		after = ps_load_acquire_u64(&daemon_hdr->backpressure_metrics_seq);
		if (before == after)
			break;
	}

	/* Seqlock read of inspection & compaction metrics */
	for (unsigned i = 0; i < 1000; i++)
	{
		before = ps_load_acquire_u64(&daemon_hdr->inspection_metrics_seq);
		if (before & 1)
			continue;
		snap->inspection = daemon_hdr->inspection;
		snap->compaction = daemon_hdr->compaction;
		after = ps_load_acquire_u64(&daemon_hdr->inspection_metrics_seq);
		if (before == after)
			break;
	}

	snap->wal_vacuum = daemon_hdr->wal_vacuum;
	for (uint32_t tl = 0; tl < PS_INSPECTION_MAX_TIMELINES; tl++)
		snap->control_retirement[tl] = daemon_hdr->control_retirement[tl];
}

static void
handle_inspect_relation(const CpgdInspectRelationReq *req,
						CpgdInspectRelationResp *resp)
{
	memset(resp, 0, sizeof(*resp));
	resp->status = PS_STATUS_ERROR;

	if (req->reserved != 0 || req->key.klass != PS_KLASS_RELATION ||
		req->key.forkNum != 0)
		return;

	ps_lifecycle_read_lock();
	ps_admission_read_lock();
	for (uint32_t shard = 0; shard < ps_nshards; shard++)
		ps_lock_shard_rd(shard);
	ps_lock_map_rd();
	if (!stop_requested &&
		ps_core_inspection_relation(req->timeline, &req->key,
									req->expected_incarnation,
									req->lsn, &resp->relation) == 0)
		resp->status = PS_STATUS_OK;
	ps_unlock_map();
	for (uint32_t shard = ps_nshards; shard-- > 0;)
		ps_unlock_shard(shard);
	ps_admission_read_unlock();
	ps_lifecycle_read_unlock();
}

static void
handle_wal_vacuum(int client_fd, const CpgdWalVacuumReq *req,
				  CpgdWalVacuumResp *resp)
{
	memset(resp, 0, sizeof(*resp));
	resp->status = PS_STATUS_OK;

	if (!req->status_only)
	{
		uint64_t	ticket;
		uint64_t	wait_sec = req->wait_seconds > 0 ? req->wait_seconds : 60;
		uint64_t	deadline_ns = monotonic_ns() + wait_sec * UINT64_C(1000000000);

		if (wait_sec > 3600)
		{
			resp->status = PS_STATUS_ERROR;
			return;
		}
		pthread_mutex_lock(&vacuum_mutex);
		ticket = ps_fetch_add_u64(&daemon_hdr->wal_vacuum.requested, 1) + 1;
		pthread_cond_broadcast(&vacuum_cond);
		pthread_mutex_unlock(&vacuum_mutex);
		resp->ticket = ticket;

		while (ps_load_acquire_u64(&daemon_hdr->wal_vacuum.completed) < ticket)
		{
			if (stop_requested || client_disconnected(client_fd) ||
				monotonic_ns() >= deadline_ns)
			{
				resp->status = PS_STATUS_ERROR;
				break;
			}
			{
				struct timespec ts = {0, 2000000};	/* 2ms */

				nanosleep(&ts, NULL);
			}
		}
	}

	resp->wal_vacuum = daemon_hdr->wal_vacuum;
	for (uint32_t tl = 0; tl < PS_INSPECTION_MAX_TIMELINES; tl++)
		resp->control_retirement[tl] = daemon_hdr->control_retirement[tl];
}

/* ---------------- Per-Connection Worker Thread ---------------- */

static int
server_stop_check(void *arg)
{
	(void) arg;
	return stop_requested != 0;
}

/* Test-only capability mask file (CPGD_TEST_CAP_MASK_FILE): when set in the
 * environment, each HELLO handshake reads an optional unsigned integer bitmask
 * from that file and clears those PS_FRONTEND_CAP_* bits from the advertised
 * frontend_capabilities.  Used by integration tests to exercise capability-gate
 * refusal paths over the real wire protocol without restarting the daemon. */
static const char *test_cap_mask_file = NULL;

static uint32_t
cpgd_effective_capabilities(uint32_t base_caps)
{
	FILE	   *fp;
	char		buf[64];
	unsigned long mask = 0;

	if (test_cap_mask_file == NULL || test_cap_mask_file[0] == '\0')
		return base_caps;
	fp = fopen(test_cap_mask_file, "r");
	if (fp == NULL)
		return base_caps;
	if (fgets(buf, sizeof(buf), fp) != NULL)
		mask = strtoul(buf, NULL, 0);
	fclose(fp);
	return base_caps & ~(uint32_t) mask;
}

static void *
connection_worker(void *arg)
{
	CpgdConnNode *node = (CpgdConnNode *) arg;
	int			fd = node->fd;
	uint64_t	conn_id = node->conn_id;
	PsChannel  *ch = (PsChannel *) calloc(1, sizeof(PsChannel));
	CpgdRxBuf	rxbuf;
	int			rxbuf_ok = 0;
	int			hello_done = 0;

	if (!ch)
		goto done;
	if (cpgd_rxbuf_init(&rxbuf, CPGD_FRAME_HEADER_SIZE + sizeof(CpgdRpcMeta) + PS_IO_UNIT + 256) != 0)
		goto done;
	rxbuf_ok = 1;

	while (!stop_requested)
	{
		CpgdFrameHeader hdr;
		uint16_t	resp_flags;

		if (cpgd_rxbuf_recv_frame_header(fd, &rxbuf, &hdr, 0, server_stop_check, NULL) != 0)
			break;
		if ((hdr.flags & CPGD_FLAG_RESPONSE) != 0)
			break;
		resp_flags = CPGD_FLAG_RESPONSE | (hdr.flags & CPGD_FLAG_CRC32C);

		if (hdr.msg_type == CPGD_MSG_HELLO)
		{
			CpgdHelloReq req;
			CpgdHelloResp resp;

			if (hdr.body_len != sizeof(req) ||
				cpgd_rxbuf_recv_exact(fd, &rxbuf, &req, sizeof(req), 5000, server_stop_check, NULL) != 0)
				break;
			if ((hdr.flags & CPGD_FLAG_CRC32C) != 0 &&
				cpgd_crc32c(0, &req, sizeof(req)) != hdr.body_crc)
				break;

			uint32_t	eff_caps = cpgd_effective_capabilities(daemon_hdr->frontend_capabilities);

			memset(&resp, 0, sizeof(resp));
			resp.wire_version = CPGD_WIRE_VERSION;
			resp.protocol_version = daemon_hdr->version;
			resp.page_size = daemon_hdr->page_size;
			resp.io_unit = daemon_hdr->io_unit;
			resp.nshards = daemon_hdr->nshards;
			resp.frontend_capabilities = eff_caps;
			resp.daemon_instance = daemon_hdr->daemon_instance;

			if (!daemon_ready || req.wire_version != CPGD_WIRE_VERSION ||
				(req.expected_page_size != 0 && req.expected_page_size != daemon_hdr->page_size) ||
				(eff_caps & req.required_caps) != req.required_caps)
				resp.status = PS_STATUS_ERROR;
			else
			{
				resp.status = PS_STATUS_OK;
				hello_done = 1;
			}

			if (cpgd_send_frame(fd, resp_flags, CPGD_MSG_HELLO, hdr.req_id,
								&resp, (uint32_t) sizeof(resp), NULL, 0,
								5000, server_stop_check, NULL) != 0)
				break;
			if (resp.status != PS_STATUS_OK)
				break;
			continue;
		}

		if (!hello_done)
			break;

		switch ((CpgdMsgType) hdr.msg_type)
		{
			case CPGD_MSG_RPC:
				{
					CpgdRpcMeta req_meta;
					CpgdRpcMeta resp_meta;
					uint32_t	resp_plen;

					if (hdr.body_len < sizeof(req_meta) ||
						cpgd_rxbuf_recv_exact(fd, &rxbuf, &req_meta, sizeof(req_meta),
											  30000, server_stop_check, NULL) != 0)
						goto done;
					if (req_meta.payload_len > PS_IO_UNIT ||
						hdr.body_len != sizeof(req_meta) + req_meta.payload_len)
						goto done;
					if (req_meta.payload_len > 0 &&
						cpgd_rxbuf_recv_exact(fd, &rxbuf, ch->data, req_meta.payload_len,
											  30000, server_stop_check, NULL) != 0)
						goto done;
					if ((hdr.flags & CPGD_FLAG_CRC32C) != 0)
					{
						uint32_t	crc = cpgd_crc32c(0, &req_meta, sizeof(req_meta));

						if (req_meta.payload_len > 0)
							crc = cpgd_crc32c(crc, ch->data, req_meta.payload_len);
						if (crc != hdr.body_crc)
							goto done;
					}

					cpgd_channel_from_rpc_meta(&req_meta, ch);
					execute_rpc_request(fd, ch);

					resp_plen = cpgd_rpc_resp_payload_len(ch, page_size);
					cpgd_rpc_meta_from_channel(ch, resp_plen, &resp_meta);
					if (cpgd_send_frame(fd, resp_flags, CPGD_MSG_RPC, hdr.req_id,
										&resp_meta, (uint32_t) sizeof(resp_meta),
										resp_plen > 0 ? ch->data : NULL, resp_plen,
										30000, NULL, NULL) != 0)
						goto done;
				}
				break;

			case CPGD_MSG_FENCE_BEGIN:
				{
					CpgdFenceBeginReq req;
					CpgdFenceBeginResp resp;

					if (hdr.body_len != sizeof(req) ||
						cpgd_rxbuf_recv_exact(fd, &rxbuf, &req, sizeof(req), 5000, server_stop_check, NULL) != 0)
						goto done;
					if ((hdr.flags & CPGD_FLAG_CRC32C) != 0 &&
						cpgd_crc32c(0, &req, sizeof(req)) != hdr.body_crc)
						goto done;

					memset(&resp, 0, sizeof(resp));
					pthread_mutex_lock(&fence_mutex);
					if (fence_owner_conn_id == 0)
					{
						uint64_t	epoch = ps_fetch_add_u64(&daemon_hdr->admission_fence_epoch, 1) + 1;

						fence_owner_conn_id = conn_id;
						ps_store_release(&daemon_hdr->admission_fence_owner, (uint32_t) (conn_id & UINT32_MAX));
						ps_store_release_u64(&daemon_hdr->admission_pending_lsn, req.redo_lsn);
						ps_store_release_u64(&daemon_hdr->admission_pending_epoch, epoch);
						resp.acquired = 1;
						resp.token = epoch;
					}
					pthread_mutex_unlock(&fence_mutex);

					if (cpgd_send_frame(fd, resp_flags, CPGD_MSG_FENCE_BEGIN, hdr.req_id,
										&resp, (uint32_t) sizeof(resp), NULL, 0,
										5000, server_stop_check, NULL) != 0)
						goto done;
				}
				break;

			case CPGD_MSG_FENCE_ACTIVE:
				{
					CpgdFenceTokenReq req;
					CpgdFenceStatusResp resp;

					if (hdr.body_len != sizeof(req) ||
						cpgd_rxbuf_recv_exact(fd, &rxbuf, &req, sizeof(req), 5000, server_stop_check, NULL) != 0)
						goto done;
					if ((hdr.flags & CPGD_FLAG_CRC32C) != 0 &&
						cpgd_crc32c(0, &req, sizeof(req)) != hdr.body_crc)
						goto done;

					memset(&resp, 0, sizeof(resp));
					pthread_mutex_lock(&fence_mutex);
					resp.ok = (req.token != 0 && fence_owner_conn_id == conn_id &&
							   ps_load_acquire_u64(&daemon_hdr->admission_pending_epoch) == req.token) ? 1u : 0u;
					pthread_mutex_unlock(&fence_mutex);

					if (cpgd_send_frame(fd, resp_flags, CPGD_MSG_FENCE_ACTIVE, hdr.req_id,
										&resp, (uint32_t) sizeof(resp), NULL, 0,
										5000, server_stop_check, NULL) != 0)
						goto done;
				}
				break;

			case CPGD_MSG_FENCE_END:
				{
					CpgdFenceTokenReq req;
					CpgdFenceStatusResp resp;

					if (hdr.body_len != sizeof(req) ||
						cpgd_rxbuf_recv_exact(fd, &rxbuf, &req, sizeof(req), 5000, server_stop_check, NULL) != 0)
						goto done;
					if ((hdr.flags & CPGD_FLAG_CRC32C) != 0 &&
						cpgd_crc32c(0, &req, sizeof(req)) != hdr.body_crc)
						goto done;

					memset(&resp, 0, sizeof(resp));
					pthread_mutex_lock(&fence_mutex);
					if (req.token != 0 && fence_owner_conn_id == conn_id &&
						ps_load_acquire_u64(&daemon_hdr->admission_pending_epoch) == req.token)
					{
						ps_store_release_u64(&daemon_hdr->admission_pending_epoch, 0);
						ps_store_release_u64(&daemon_hdr->admission_pending_lsn, 0);
						ps_store_release(&daemon_hdr->admission_fence_owner, 0);
						fence_owner_conn_id = 0;
						pthread_cond_broadcast(&fence_cond);
						resp.ok = 1;
					}
					pthread_mutex_unlock(&fence_mutex);

					if (cpgd_send_frame(fd, resp_flags, CPGD_MSG_FENCE_END, hdr.req_id,
										&resp, (uint32_t) sizeof(resp), NULL, 0,
										5000, server_stop_check, NULL) != 0)
						goto done;
				}
				break;

			case CPGD_MSG_INSPECT_SNAPSHOT:
				{
					CpgdInspectSnapshot *snap;

					if (hdr.body_len != 0)
						goto done;
					snap = (CpgdInspectSnapshot *) calloc(1, sizeof(*snap));
					if (!snap)
						goto done;
					build_inspect_snapshot(snap);
					if (cpgd_send_frame(fd, resp_flags, CPGD_MSG_INSPECT_SNAPSHOT, hdr.req_id,
										snap, (uint32_t) sizeof(*snap), NULL, 0,
										10000, server_stop_check, NULL) != 0)
					{
						free(snap);
						goto done;
					}
					free(snap);
				}
				break;

			case CPGD_MSG_INSPECT_RELATION:
				{
					CpgdInspectRelationReq req;
					CpgdInspectRelationResp resp;

					if (hdr.body_len != sizeof(req) ||
						cpgd_rxbuf_recv_exact(fd, &rxbuf, &req, sizeof(req), 5000, server_stop_check, NULL) != 0)
						goto done;
					if ((hdr.flags & CPGD_FLAG_CRC32C) != 0 &&
						cpgd_crc32c(0, &req, sizeof(req)) != hdr.body_crc)
						goto done;

					handle_inspect_relation(&req, &resp);
					if (cpgd_send_frame(fd, resp_flags, CPGD_MSG_INSPECT_RELATION, hdr.req_id,
										&resp, (uint32_t) sizeof(resp), NULL, 0,
										10000, server_stop_check, NULL) != 0)
						goto done;
				}
				break;

			case CPGD_MSG_WAL_VACUUM:
				{
					CpgdWalVacuumReq req;
					CpgdWalVacuumResp *resp;

					if (hdr.body_len != sizeof(req) ||
						cpgd_rxbuf_recv_exact(fd, &rxbuf, &req, sizeof(req), 5000, server_stop_check, NULL) != 0)
						goto done;
					if ((hdr.flags & CPGD_FLAG_CRC32C) != 0 &&
						cpgd_crc32c(0, &req, sizeof(req)) != hdr.body_crc)
						goto done;

					resp = (CpgdWalVacuumResp *) calloc(1, sizeof(*resp));
					if (!resp)
						goto done;
					handle_wal_vacuum(fd, &req, resp);
					if (cpgd_send_frame(fd, resp_flags, CPGD_MSG_WAL_VACUUM, hdr.req_id,
										resp, (uint32_t) sizeof(*resp), NULL, 0,
										10000, NULL, NULL) != 0)
					{
						free(resp);
						goto done;
					}
					free(resp);
				}
				break;

			case CPGD_MSG_PING:
				if (hdr.body_len != 0)
					goto done;
				if (cpgd_send_frame(fd, resp_flags, CPGD_MSG_PING, hdr.req_id,
									NULL, 0, NULL, 0,
									5000, server_stop_check, NULL) != 0)
					goto done;
				break;

			default:
				goto done;
		}
	}

done:
	release_conn_fence_if_owned(conn_id);
	if (rxbuf_ok)
		cpgd_rxbuf_free(&rxbuf);
	free(ch);

	pthread_mutex_lock(&conns_mutex);
	if (node->prev)
		node->prev->next = node->next;
	else
		conns_head = node->next;
	if (node->next)
		node->next->prev = node->prev;
	active_conns--;
	if (active_conns == 0)
		pthread_cond_broadcast(&conns_cond);
	pthread_mutex_unlock(&conns_mutex);

	close(fd);
	free(node);
	return NULL;
}

/* ---------------- Maintenance Thread ---------------- */

static void *
maintenance_worker(void *arg)
{
	(void) arg;

	while (!stop_requested)
	{
		if (test_admission_pause_file != NULL &&
			access(test_admission_pause_file, F_OK) == 0 &&
			ps_admission_write_lock() == 0)
		{
			int			fd = open(test_admission_ready_file,
								  O_WRONLY | O_CREAT | O_TRUNC, 0600);

			if (fd >= 0)
				close(fd);
			while (!stop_requested && access(test_admission_pause_file, F_OK) == 0)
			{
				struct timespec ts = {0, 1000000};

				nanosleep(&ts, NULL);
			}
			ps_admission_write_unlock();
			continue;
		}

		if (maintenance_pause_file != NULL &&
			access(maintenance_pause_file, F_OK) == 0)
		{
			ps_core_inspection_refresh();
			ps_backpressure_refresh();
			{
				struct timespec ts = {0, 1000000};

				nanosleep(&ts, NULL);
			}
			continue;
		}

		{
			uint64_t	ticket = ps_load_acquire_u64(&daemon_hdr->wal_vacuum.requested);

			if (ticket != ps_load_acquire_u64(&daemon_hdr->wal_vacuum.completed))
			{
				int			result = ps_core_wal_vacuum();

				ps_store_release_u64(&daemon_hdr->wal_vacuum.last_result, result < 0);
				ps_store_release_u64(&daemon_hdr->wal_vacuum.completed, ticket);
			}
		}

		if (ps_core_maintenance())
		{
			pthread_mutex_lock(&bp_wait_mutex);
			pthread_cond_broadcast(&bp_wait_cond);
			pthread_mutex_unlock(&bp_wait_mutex);
		}
		else
		{
			pthread_mutex_lock(&bp_wait_mutex);
			pthread_cond_broadcast(&bp_wait_cond);
			pthread_mutex_unlock(&bp_wait_mutex);
			{
				struct timespec ts = {0, 200000};	/* 200us */

				nanosleep(&ts, NULL);
			}
		}
	}

	return NULL;
}

/* ---------------- Listener Setup ---------------- */

static int
acquire_uds_lock(const CpgdEndpoint *ep)
{
	int			lfd = open(ep->lock_path, O_CREAT | O_RDWR | O_CLOEXEC, 0600);

	if (lfd < 0)
	{
		fprintf(stderr, "cpgd: cannot open endpoint lock %s: %s\n",
				ep->lock_path, strerror(errno));
		return -1;
	}
	if (flock(lfd, LOCK_EX | LOCK_NB) != 0)
	{
		if (errno == EWOULDBLOCK || errno == EAGAIN)
			fprintf(stderr, "cpgd: another daemon owns endpoint %s\n", ep->unix_path);
		else
			fprintf(stderr, "cpgd: flock(%s): %s\n", ep->lock_path, strerror(errno));
		close(lfd);
		return -1;
	}
	return lfd;
}

static int
bind_uds_listener(const CpgdEndpoint *ep)
{
	struct sockaddr_un addr;
	int			fd;

#ifdef SOCK_CLOEXEC
	fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
#else
	fd = socket(AF_UNIX, SOCK_STREAM, 0);
	if (fd >= 0)
		(void) fcntl(fd, F_SETFD, FD_CLOEXEC);
#endif
	if (fd < 0)
	{
		perror("cpgd: socket(AF_UNIX)");
		return -1;
	}
	(void) unlink(ep->unix_path);
	memset(&addr, 0, sizeof(addr));
	addr.sun_family = AF_UNIX;
	snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", ep->unix_path);
	if (bind(fd, (struct sockaddr *) &addr, sizeof(addr)) != 0)
	{
		fprintf(stderr, "cpgd: bind(%s): %s\n", ep->unix_path, strerror(errno));
		close(fd);
		return -1;
	}
	(void) chmod(ep->unix_path, 0600);
	if (listen(fd, 1024) != 0)
	{
		perror("cpgd: listen");
		(void) unlink(ep->unix_path);
		close(fd);
		return -1;
	}
	return fd;
}

static int
bind_tcp_listener(const CpgdEndpoint *ep)
{
	struct addrinfo hints, *res = NULL, *ai;
	char		portbuf[16];
	int			gai;
	int			fd = -1;

	memset(&hints, 0, sizeof(hints));
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_flags = AI_PASSIVE;
	snprintf(portbuf, sizeof(portbuf), "%u", (unsigned) ep->port);

	gai = getaddrinfo(ep->host, portbuf, &hints, &res);
	if (gai != 0)
	{
		fprintf(stderr, "cpgd: getaddrinfo(%s:%u): %s\n",
				ep->host, (unsigned) ep->port, gai_strerror(gai));
		return -1;
	}
	for (ai = res; ai != NULL; ai = ai->ai_next)
	{
		int			one = 1;

#ifdef SOCK_CLOEXEC
		fd = socket(ai->ai_family, ai->ai_socktype | SOCK_CLOEXEC, ai->ai_protocol);
#else
		fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
		if (fd >= 0)
			(void) fcntl(fd, F_SETFD, FD_CLOEXEC);
#endif
		if (fd < 0)
			continue;
		(void) setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
		if (bind(fd, ai->ai_addr, ai->ai_addrlen) == 0 && listen(fd, 512) == 0)
			break;
		close(fd);
		fd = -1;
	}
	freeaddrinfo(res);
	if (fd < 0)
		fprintf(stderr, "cpgd: cannot bind tcp://%s:%u: %s\n",
				ep->host, (unsigned) ep->port, strerror(errno));
	return fd;
}

/* ---------------- CLI Parsing & Main ---------------- */

static int
parse_u64_option(const char *text, uint64_t *value)
{
	char	   *end = NULL;
	unsigned long long parsed;

	if (text == NULL || *text == '\0' || text[0] == '-')
		return -1;
	errno = 0;
	parsed = strtoull(text, &end, 10);
	if (errno == ERANGE || end == text || *end != '\0')
		return -1;
	*value = (uint64_t) parsed;
	return 0;
}

static int
parse_fd_option(const char *text, int *value)
{
	uint64_t	parsed;

	if (parse_u64_option(text, &parsed) != 0 || parsed > INT_MAX)
		return -1;
	*value = (int) parsed;
	return 0;
}

static void
usage(const char *prog)
{
	fprintf(stderr,
			"usage: %s --endpoint ADDR --store DIR "
			"[--page-size N] [--segment-size N] [--segment-gc 0|1] "
			"[--nshards N] [--storage posix] "
			"[--page-high-water-bytes N --page-catch-up-bytes N] "
			"[--wal-high-water-bytes N --wal-catch-up-bytes N] "
			"[--walidx-high-water-bytes N --walidx-catch-up-bytes N] "
			"[--walidx-snapshot-bytes N] "
			"[--forkmeta-high-water-bytes N --forkmeta-catch-up-bytes N] "
			"[--test-maintenance-pause-file PATH] "
			"[--test-admission-pause-file PATH READY_PATH] "
			"[--test-shutdown-cancel-pause-file PATH] "
			"[--test-shutdown-cancel-ready-fd N]\n",
			prog);
}

int
main(int argc, char **argv)
{
	const char *store_dir = NULL;
	const char *endpoint_spec = NULL;
	CpgdEndpoint ep;
	char		errbuf[256];
	uint32_t	nshards = 1;
	int			exit_status = 0;
	int			uds_lock_fd = -1;
	int			listen_fd = -1;
	int			forkmeta_high_water_cli = 0;
	int			forkmeta_catchup_cli = 0;
	struct sigaction sa;
	pthread_t	maintenance;
	int			maintenance_started = 0;

	for (int i = 1; i < argc; i++)
	{
		if ((strcmp(argv[i], "--endpoint") == 0 ||
			 strcmp(argv[i], "--listen") == 0 ||
			 strcmp(argv[i], "--socket") == 0 ||
			 strcmp(argv[i], "--shm") == 0) && i + 1 < argc)
			endpoint_spec = argv[++i];
		else if (strcmp(argv[i], "--store") == 0 && i + 1 < argc)
			store_dir = argv[++i];
		else if (strcmp(argv[i], "--page-size") == 0 && i + 1 < argc)
			page_size = (uint32_t) strtoul(argv[++i], NULL, 10);
		else if (strcmp(argv[i], "--segment-size") == 0 && i + 1 < argc)
			segment_size = strtoull(argv[++i], NULL, 10);
		else if (strcmp(argv[i], "--flush-pages") == 0 && i + 1 < argc)
			flush_pages = atoi(argv[++i]);
		else if (strcmp(argv[i], "--compact-layers") == 0 && i + 1 < argc)
			compact_layers = atoi(argv[++i]);
		else if (strcmp(argv[i], "--segment-gc") == 0 && i + 1 < argc)
			segment_gc_enabled = atoi(argv[++i]) != 0;
		else if (strcmp(argv[i], "--nshards") == 0 && i + 1 < argc)
			nshards = (uint32_t) strtoul(argv[++i], NULL, 10);
		else if (strcmp(argv[i], "--cache-pages") == 0 && i + 1 < argc)
			cache_pages = atoi(argv[++i]);
		else if (strcmp(argv[i], "--page-high-water-bytes") == 0 && i + 1 < argc)
		{
			if (parse_u64_option(argv[++i], &page_reclaim_high_water_bytes) != 0)
				return 2;
		}
		else if (strcmp(argv[i], "--page-catch-up-bytes") == 0 && i + 1 < argc)
		{
			if (parse_u64_option(argv[++i], &page_reclaim_catchup_bytes) != 0)
				return 2;
		}
		else if (strcmp(argv[i], "--wal-high-water-bytes") == 0 && i + 1 < argc)
		{
			if (parse_u64_option(argv[++i], &wal_reclaim_high_water_bytes) != 0)
				return 2;
		}
		else if (strcmp(argv[i], "--wal-catch-up-bytes") == 0 && i + 1 < argc)
		{
			if (parse_u64_option(argv[++i], &wal_reclaim_catchup_bytes) != 0)
				return 2;
		}
		else if (strcmp(argv[i], "--walidx-high-water-bytes") == 0 && i + 1 < argc)
		{
			if (parse_u64_option(argv[++i], &walidx_reclaim_high_water_bytes) != 0)
				return 2;
		}
		else if (strcmp(argv[i], "--walidx-catch-up-bytes") == 0 && i + 1 < argc)
		{
			if (parse_u64_option(argv[++i], &walidx_reclaim_catchup_bytes) != 0)
				return 2;
		}
		else if (strcmp(argv[i], "--walidx-snapshot-bytes") == 0 && i + 1 < argc)
		{
			if (parse_u64_option(argv[++i], &walidx_snapshot_trigger_option_bytes) != 0)
				return 2;
		}
		else if (strcmp(argv[i], "--forkmeta-high-water-bytes") == 0 && i + 1 < argc)
		{
			if (parse_u64_option(argv[++i], &forkmeta_reclaim_high_water_bytes) != 0)
				return 2;
			forkmeta_high_water_cli = 1;
		}
		else if (strcmp(argv[i], "--forkmeta-catch-up-bytes") == 0 && i + 1 < argc)
		{
			if (parse_u64_option(argv[++i], &forkmeta_reclaim_catchup_bytes) != 0)
				return 2;
			forkmeta_catchup_cli = 1;
		}
		else if (strcmp(argv[i], "--test-maintenance-pause-file") == 0 && i + 1 < argc)
			maintenance_pause_file = argv[++i];
		else if (strcmp(argv[i], "--test-admission-pause-file") == 0 && i + 2 < argc)
		{
			test_admission_pause_file = argv[++i];
			test_admission_ready_file = argv[++i];
		}
		else if (strcmp(argv[i], "--test-shutdown-cancel-pause-file") == 0 && i + 1 < argc)
			shutdown_cancel_pause_file = argv[++i];
		else if (strcmp(argv[i], "--test-shutdown-cancel-ready-fd") == 0 && i + 1 < argc)
		{
			if (parse_fd_option(argv[++i], &shutdown_cancel_ready_fd) != 0)
				return 2;
		}
		else if (strcmp(argv[i], "--storage") == 0 && i + 1 < argc)
		{
			const char *name = argv[++i];

			if (strcmp(name, "posix") == 0)
				ps_storage = &PsStoragePosix;
#ifdef PAGESTORE_SPDK
			else if (strcmp(name, "spdk") == 0)
				ps_storage = &PsStorageSpdk;
#endif
			else
			{
				fprintf(stderr, "cpgd: unknown --storage backend '%s'\n", name);
				return 2;
			}
		}
		else
		{
			usage(argv[0]);
			return 2;
		}
	}

	if (!forkmeta_high_water_cli)
	{
		const char *value = getenv("PAGESTORE_FORKMETA_HIGH_WATER_BYTES");

		if (value == NULL)
			value = getenv("PAGESTORE_FORKMETA_RECLAIM_HIGH_WATER_BYTES");
		if (value != NULL &&
			parse_u64_option(value, &forkmeta_reclaim_high_water_bytes) != 0)
		{
			fprintf(stderr, "cpgd: invalid forkmeta high-water environment value\n");
			return 2;
		}
	}
	if (!forkmeta_catchup_cli)
	{
		const char *value = getenv("PAGESTORE_FORKMETA_CATCH_UP_BYTES");

		if (value == NULL)
			value = getenv("PAGESTORE_FORKMETA_RECLAIM_CATCH_UP_BYTES");
		if (value != NULL &&
			parse_u64_option(value, &forkmeta_reclaim_catchup_bytes) != 0)
		{
			fprintf(stderr, "cpgd: invalid forkmeta catch-up environment value\n");
			return 2;
		}
	}

	if (!endpoint_spec || !store_dir || page_size == 0 || page_size > PS_IO_UNIT ||
		nshards == 0 || nshards > PS_MAX_CHANNELS)
	{
		usage(argv[0]);
		return 2;
	}

	if ((page_reclaim_high_water_bytes != 0 || page_reclaim_catchup_bytes != 0 ||
		 wal_reclaim_high_water_bytes != 0 || wal_reclaim_catchup_bytes != 0 ||
		 walidx_reclaim_high_water_bytes != 0 || walidx_reclaim_catchup_bytes != 0 ||
		 forkmeta_reclaim_high_water_bytes != 0 ||
		 forkmeta_reclaim_catchup_bytes != 0) &&
		(ps_storage == NULL || ps_storage->name == NULL ||
		 strcmp(ps_storage->name, "posix") != 0))
	{
		fprintf(stderr, "cpgd: backpressure requires the POSIX storage backend\n");
		return 2;
	}

	if (ps_backpressure_configure_all_with_forkmeta(page_reclaim_high_water_bytes,
								  page_reclaim_catchup_bytes,
								  wal_reclaim_high_water_bytes,
								  wal_reclaim_catchup_bytes,
								  walidx_reclaim_high_water_bytes,
								  walidx_reclaim_catchup_bytes,
								  forkmeta_reclaim_high_water_bytes,
								  forkmeta_reclaim_catchup_bytes) != 0)
	{
		if (page_reclaim_high_water_bytes != 0 && !segment_gc_enabled)
			fprintf(stderr, "cpgd: page backpressure requires --segment-gc 1 when page high-water is enabled\n");
		else
			fprintf(stderr, "cpgd: catch-up threshold must be less than the enabled high-water threshold\n");
		return 2;
	}

	if (cpgd_parse_endpoint(endpoint_spec, &ep, 1, errbuf, sizeof(errbuf)) != 0)
	{
		fprintf(stderr, "cpgd: invalid endpoint '%s': %s\n", endpoint_spec, errbuf);
		return 2;
	}

	ps_nshards = nshards;
	async_memtable_flush = (flush_pages >= 64 &&
							maintenance_pause_file == NULL &&
							test_admission_pause_file == NULL &&
							shutdown_cancel_pause_file == NULL);
	if (ps_fault_init(store_dir) != 0)
	{
		fprintf(stderr, "cpgd: invalid fault configuration\n");
		return 1;
	}
	{
		const char *val = getenv("PAGESTORE_TEST_FAIL_INSPECTION_WORKER");

		if (val != NULL && strcmp(val, "1") == 0)
		{
			fprintf(stderr, "cpgd: failed to start inspection worker (test seam)\n");
			return 1;
		}
	}

	/* Acquire exclusive endpoint ownership BEFORE touching store_dir so a
	 * duplicate daemon targeting an active endpoint never mutates the store. */
	if (ep.kind == CPGD_ENDPOINT_UNIX)
	{
		uds_lock_fd = acquire_uds_lock(&ep);
		if (uds_lock_fd < 0)
			return 1;
	}
	else
	{
		listen_fd = bind_tcp_listener(&ep);
		if (listen_fd < 0)
			return 1;
	}

	/* Open the storage core */
	memset(daemon_hdr, 0, sizeof(*daemon_hdr));
	daemon_hdr->version = PS_SHM_VERSION;
	daemon_hdr->page_size = page_size;
	daemon_hdr->io_unit = PS_IO_UNIT;
	daemon_hdr->nchannels = PS_MAX_CHANNELS;
	daemon_hdr->nshards = nshards;
	daemon_hdr->daemon_instance = new_daemon_instance();

	if (ps_core_open(store_dir) != 0)
	{
		perror("cpgd: storage open");
		if (listen_fd >= 0)
			close(listen_fd);
		if (uds_lock_fd >= 0)
			close(uds_lock_fd);
		return 1;
	}

	if (ps_storage->archive_progress_read && ps_storage->archive_progress_replace &&
		ps_archive_progress_registry_open(&archive_progress_registry, ps_storage, 1024) == 0)
	{
		if (ps_archive_progress_registry_set_marker_authority(
				&archive_progress_registry, ps_archive_progress_marker_acquire,
				ps_archive_progress_marker_release, NULL) == 0)
			archive_progress_registry_ready = 1;
		else
			ps_archive_progress_registry_close(&archive_progress_registry);
	}

	test_cap_mask_file = getenv("CPGD_TEST_CAP_MASK_FILE");

	daemon_hdr->frontend_capabilities = PS_FRONTEND_CAP_WAL_VACUUM |
		PS_FRONTEND_CAP_RELATION_INSPECTION |
		PS_FRONTEND_CAP_BRANCH_SEQ | PS_FRONTEND_CAP_REUSE_BASE |
		PS_FRONTEND_CAP_ATOMIC_PINS |
		PS_FRONTEND_CAP_FSM_RESET | PS_FRONTEND_CAP_WAL_BASE |
		PS_FRONTEND_CAP_WAL_BASE_STATE | PS_FRONTEND_CAP_BRANCH_REDO_READ;
	if (ps_storage == &PsStoragePosix)
		daemon_hdr->frontend_capabilities |= PS_FRONTEND_CAP_SHARED_WAL |
			PS_FRONTEND_CAP_RETIRE_HISTORY | PS_FRONTEND_CAP_WAL_TIME_INDEX |
			PS_FRONTEND_CAP_WAL_TIME_ARCHIVE | PS_FRONTEND_CAP_WAL_TIME_STATUS;
	if (archive_progress_registry_ready)
		daemon_hdr->frontend_capabilities |= PS_FRONTEND_CAP_ARCHIVE_PROGRESS_SNAPSHOT |
			PS_FRONTEND_CAP_ARCHIVE_PROGRESS_COORDINATION;

	ps_core_set_metrics_header(daemon_hdr);

	signal(SIGPIPE, SIG_IGN);
	memset(&sa, 0, sizeof(sa));
	sa.sa_handler = on_signal;
	sigaction(SIGINT, &sa, NULL);
	sigaction(SIGTERM, &sa, NULL);

	if (pthread_create(&maintenance, NULL, maintenance_worker, NULL) != 0)
	{
		fprintf(stderr, "cpgd: failed to start maintenance worker\n");
		exit_status = 1;
		goto shutdown;
	}
	maintenance_started = 1;

	/* Publish socket listener only after core + maintenance are initialized */
	if (ep.kind == CPGD_ENDPOINT_UNIX)
	{
		listen_fd = bind_uds_listener(&ep);
		if (listen_fd < 0)
		{
			exit_status = 1;
			stop_requested = 1;
			goto shutdown;
		}
	}

	daemon_ready = 1;
	fprintf(stderr, "cpgd: endpoint=%s store=%s storage=%s page_size=%u "
			"io_unit=%u nshards=%u forkmeta_high=%llu forkmeta_catchup=%llu ready\n",
			endpoint_spec, store_dir, ps_storage->name, page_size, PS_IO_UNIT,
			nshards,
			(unsigned long long) forkmeta_reclaim_high_water_bytes,
			(unsigned long long) forkmeta_reclaim_catchup_bytes);
	fflush(stderr);

	if (ps_fault_probe(PS_FAULT_POINT_DAEMON_AFTER_READY) != 0)
	{
		fprintf(stderr, "cpgd: fault probe daemon.after_ready failed\n");
		exit_status = 1;
		stop_requested = 1;
		goto shutdown;
	}

	/* Accept loop: unbounded concurrent connections */
	while (!stop_requested)
	{
		struct pollfd pfd;
		int			rc;
		int			cfd;
		CpgdConnNode *node;
		pthread_attr_t attr;
		pthread_t	tid;

		pfd.fd = listen_fd;
		pfd.events = POLLIN;
		pfd.revents = 0;
		rc = poll(&pfd, 1, 50);
		if (rc <= 0)
			continue;

#if defined(SOCK_CLOEXEC) && defined(SOCK_NONBLOCK)
		cfd = accept4(listen_fd, NULL, NULL, SOCK_CLOEXEC | SOCK_NONBLOCK);
#else
		cfd = accept(listen_fd, NULL, NULL);
		if (cfd >= 0)
		{
			int cfl = fcntl(cfd, F_GETFL, 0);
			(void) fcntl(cfd, F_SETFD, FD_CLOEXEC);
			if (cfl >= 0)
				(void) fcntl(cfd, F_SETFL, cfl | O_NONBLOCK);
		}
#endif
		if (cfd < 0)
		{
			if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
				continue;
			if (stop_requested)
				break;
			continue;
		}
		cpgd_tune_socket(cfd, ep.kind == CPGD_ENDPOINT_TCP);

		node = (CpgdConnNode *) calloc(1, sizeof(*node));
		if (!node)
		{
			close(cfd);
			continue;
		}
		node->fd = cfd;

		pthread_mutex_lock(&conns_mutex);
		node->conn_id = next_conn_id++;
		node->next = conns_head;
		if (conns_head)
			conns_head->prev = node;
		conns_head = node;
		active_conns++;
		pthread_mutex_unlock(&conns_mutex);

		pthread_attr_init(&attr);
		pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
		/* Connection workers invoke pagestore_core and archive-progress helpers
		 * that place PS_IO_UNIT (256 KiB) scratch buffers on the stack. */
		(void) pthread_attr_setstacksize(&attr, 2 * 1024 * 1024);
		if (pthread_create(&tid, &attr, connection_worker, node) != 0)
		{
			pthread_mutex_lock(&conns_mutex);
			if (node->prev)
				node->prev->next = node->next;
			else
				conns_head = node->next;
			if (node->next)
				node->next->prev = node->prev;
			active_conns--;
			if (active_conns == 0)
				pthread_cond_broadcast(&conns_cond);
			pthread_mutex_unlock(&conns_mutex);
			close(cfd);
			free(node);
		}
		pthread_attr_destroy(&attr);
	}

shutdown:
	daemon_ready = 0;
	stop_requested = 1;

	if (listen_fd >= 0)
	{
		close(listen_fd);
		listen_fd = -1;
	}

	/* Wake idle connections blocked in recv() while allowing backpressured
	 * writes to deliver their cancellation error reply cleanly. */
	pthread_mutex_lock(&conns_mutex);
	for (CpgdConnNode *c = conns_head; c != NULL; c = c->next)
		(void) shutdown(c->fd, SHUT_RD);
	while (active_conns > 0)
		pthread_cond_wait(&conns_cond, &conns_mutex);
	pthread_mutex_unlock(&conns_mutex);

	if (maintenance_started)
		pthread_join(maintenance, NULL);

	{
		uint64_t	rm,
					rl,
					rs,
					ch,
					cm,
					ce;

		ps_core_read_stats(&rm, &rl, &rs);
		ps_pgcache_stats(&ch, &cm, &ce);
		fprintf(stderr, "cpgd: shutting down (%u image layers; reads "
				"mem=%llu layer=%llu seg=%llu; pgcache hit=%llu miss=%llu evict=%llu)\n",
				ps_core_layer_count(),
				(unsigned long long) rm, (unsigned long long) rl,
				(unsigned long long) rs, (unsigned long long) ch,
				(unsigned long long) cm, (unsigned long long) ce);
	}

	if (archive_progress_registry_ready)
		ps_archive_progress_registry_close(&archive_progress_registry);
	ps_core_close();

	if (ep.kind == CPGD_ENDPOINT_UNIX)
		(void) unlink(ep.unix_path);
	if (uds_lock_fd >= 0)
	{
		(void) unlink(ep.lock_path);
		close(uds_lock_fd);
	}
	return exit_status;
}
