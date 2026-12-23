/*-------------------------------------------------------------------------
 *
 * cpgd_inspect.c
 *    Read-only inspection client for a running cpgd daemon over the
 *    multiplexed UDS/TCP framed protocol.
 *
 *-------------------------------------------------------------------------
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cpgd_client.h"

static void
usage(const char *prog)
{
	fprintf(stderr, "usage: %s --endpoint ADDR health|timeline ID|manifest|gc|"
			"owners|backpressure|pruning|compaction|control-retirement ID|"
			"relation TIMELINE INCARNATION SPC DB REL LSN\n",
			prog);
}

static int
parse_decimal_u64(const char *text, uint64_t *value)
{
	uint64_t	parsed = 0;

	if (text == NULL || *text == '\0')
		return -1;
	for (const unsigned char *p = (const unsigned char *) text; *p; p++)
	{
		uint32_t	digit;

		if (*p < '0' || *p > '9')
			return -1;
		digit = (uint32_t) (*p - '0');
		if (parsed > (UINT64_MAX - digit) / 10)
			return -1;
		parsed = parsed * 10 + digit;
	}
	*value = parsed;
	return 0;
}

static int
parse_decimal_u32(const char *text, uint32_t *value)
{
	uint64_t	parsed;

	if (parse_decimal_u64(text, &parsed) != 0 || parsed > UINT32_MAX)
		return -1;
	*value = (uint32_t) parsed;
	return 0;
}

static int
valid_relation_result(const PsInspectionRelationResult *result)
{
	int			has_main_fork = 0;

	if (result->exists > 1 ||
		result->fork_count > PS_INSPECTION_RELATION_MAX_FORKS ||
		result->selected_version_available != 0 || result->reserved != 0)
		return 0;
	for (uint32_t i = 0; i < result->fork_count; i++)
	{
		if (result->forks[i].fork_num < 0 ||
			result->forks[i].fork_num >= PS_INSPECTION_RELATION_MAX_FORKS ||
			(i != 0 && result->forks[i - 1].fork_num >= result->forks[i].fork_num))
			return 0;
		if (result->forks[i].fork_num == 0)
			has_main_fork = 1;
	}
	return (result->exists != 0) == has_main_fork;
}

static void
print_health(const CpgdInspectSnapshot *snap)
{
	printf("{\"protocol_version\":%u,\"page_size\":%u,\"io_unit\":%u,"
		   "\"nchannels\":%u,\"nshards\":%u,\"admission_fence_epoch\":%llu,"
		   "\"admission_pending_epoch\":%llu,\"admission_pending_lsn\":%llu}\n",
		   snap->protocol_version, snap->page_size, snap->io_unit,
		   snap->nchannels, snap->nshards,
		   (unsigned long long) snap->admission_fence_epoch,
		   (unsigned long long) snap->admission_pending_epoch,
		   (unsigned long long) snap->admission_pending_lsn);
}

static void
print_backpressure(const CpgdInspectSnapshot *snap)
{
	uint32_t	owned = snap->active_connections;
	uint32_t	claimed = owned;
	uint32_t	idle = snap->nchannels > claimed ? snap->nchannels - claimed : 0;
	const PsBackpressureMetrics *page = &snap->page_backpressure;
	const PsBackpressureMetrics *wal = &snap->wal_backpressure;
	const PsBackpressureMetrics *walidx = &snap->walidx_backpressure;
	const PsBackpressureMetrics *forkmeta = &snap->forkmeta_backpressure;

	printf("{\"idle\":%u,\"claimed\":%u,\"owned\":%u,\"abandoned\":%u,\"request\":%u,"
		   "\"done\":%u,\"shards\":%u,\"wal_index_pending_bytes\":%llu,"
		   "\"wal_index_lagging_timelines\":%u,"
		   "\"page_lag_bytes\":%llu,\"page_high_water_bytes\":%llu,"
		   "\"page_catchup_bytes\":%llu,\"page_throttled\":%u,"
		   "\"page_throttle_enters\":%llu,\"page_throttle_exits\":%llu,"
		   "\"page_foreground_wait_ns\":%llu,"
		   "\"wal_lag_bytes\":%llu,\"wal_high_water_bytes\":%llu,"
		   "\"wal_catchup_bytes\":%llu,\"wal_throttled\":%u,"
		   "\"wal_throttle_enters\":%llu,\"wal_throttle_exits\":%llu,"
		   "\"wal_foreground_wait_ns\":%llu,"
		   "\"walidx_lag_bytes\":%llu,\"walidx_high_water_bytes\":%llu,"
		   "\"walidx_catchup_bytes\":%llu,\"walidx_throttled\":%u,"
		   "\"walidx_throttle_enters\":%llu,\"walidx_throttle_exits\":%llu,"
		   "\"walidx_foreground_wait_ns\":%llu,"
		   "\"forkmeta_lag_bytes\":%llu,\"forkmeta_high_water_bytes\":%llu,"
		   "\"forkmeta_catchup_bytes\":%llu,\"forkmeta_throttled\":%u,"
		   "\"forkmeta_throttle_enters\":%llu,\"forkmeta_throttle_exits\":%llu,"
		   "\"forkmeta_foreground_wait_ns\":%llu}\n",
		   idle, claimed, owned, 0u, 0u, 0u, snap->nshards,
		   (unsigned long long) snap->wal_index_pending_bytes,
		   snap->wal_index_lagging_timelines,
		   (unsigned long long) page->lag_bytes,
		   (unsigned long long) page->high_water_bytes,
		   (unsigned long long) page->catchup_bytes, page->throttled,
		   (unsigned long long) page->throttle_enters,
		   (unsigned long long) page->throttle_exits,
		   (unsigned long long) page->foreground_wait_ns,
		   (unsigned long long) wal->lag_bytes,
		   (unsigned long long) wal->high_water_bytes,
		   (unsigned long long) wal->catchup_bytes, wal->throttled,
		   (unsigned long long) wal->throttle_enters,
		   (unsigned long long) wal->throttle_exits,
		   (unsigned long long) wal->foreground_wait_ns,
		   (unsigned long long) walidx->lag_bytes,
		   (unsigned long long) walidx->high_water_bytes,
		   (unsigned long long) walidx->catchup_bytes, walidx->throttled,
		   (unsigned long long) walidx->throttle_enters,
		   (unsigned long long) walidx->throttle_exits,
		   (unsigned long long) walidx->foreground_wait_ns,
		   (unsigned long long) forkmeta->lag_bytes,
		   (unsigned long long) forkmeta->high_water_bytes,
		   (unsigned long long) forkmeta->catchup_bytes, forkmeta->throttled,
		   (unsigned long long) forkmeta->throttle_enters,
		   (unsigned long long) forkmeta->throttle_exits,
		   (unsigned long long) forkmeta->foreground_wait_ns);
}

static void
print_control_retirement(const CpgdInspectSnapshot *snap, uint32_t timeline)
{
	static const char *const names[] = {
		[PS_CONTROL_RETIRE_NONE] = "none",
		[PS_CONTROL_RETIRE_QUEUED] = "queued",
		[PS_CONTROL_RETIRE_DEFERRED] = "deferred",
		[PS_CONTROL_RETIRE_INCOMPLETE] = "incomplete_group",
		[PS_CONTROL_RETIRE_CHECKPOINT] = "checkpoint",
		[PS_CONTROL_RETIRE_EXACT_REDO] = "exact_redo",
		[PS_CONTROL_RETIRE_PIN] = "pin",
		[PS_CONTROL_RETIRE_BRANCH] = "branch",
		[PS_CONTROL_RETIRE_ARTIFACT] = "snapshot",
		[PS_CONTROL_RETIRE_RETIRED] = "retired"
	};
	const PsControlRetirementStatus *s = &snap->control_retirement[timeline];

	printf("{\"wal_timeline\":%u,\"reason\":\"%s\",\"note_timeline\":%u,"
		   "\"note_lsn\":%llu,\"note_admission_seq\":%llu,\"redo_lsn\":%llu,"
		   "\"dependency_timeline\":%u,\"dependency_lsn\":%llu,\"owner_kind\":%u,"
		   "\"owner_id\":%llu}\n",
		   timeline,
		   s->reason < sizeof(names) / sizeof(names[0]) ? names[s->reason] : "unknown",
		   s->note_timeline,
		   (unsigned long long) s->note_lsn,
		   (unsigned long long) s->note_admission_seq,
		   (unsigned long long) s->redo_lsn,
		   s->dependency_timeline,
		   (unsigned long long) s->dependency_lsn,
		   s->owner_kind,
		   (unsigned long long) s->owner_id);
}

static void
print_pruning(const CpgdInspectSnapshot *snap)
{
	printf("{\"compactions\":%llu,\"versions_scanned\":%llu,"
		   "\"versions_kept\":%llu,\"versions_deleted\":%llu}\n",
		   (unsigned long long) snap->page_prune_compactions,
		   (unsigned long long) snap->page_prune_versions_scanned,
		   (unsigned long long) snap->page_prune_versions_kept,
		   (unsigned long long) snap->page_prune_versions_deleted);
}

static void
print_compaction(const CpgdInspectSnapshot *snap)
{
	const PsCompactionMetrics *m = &snap->compaction;

	printf("{\"daemon_instance\":%llu,\"prune_snapshot_conflicts\":%llu,\"prune_admission_changed\":%llu,"
		   "\"prune_relation_page_admission_observed\":%llu,"
		   "\"prune_relation_page_same_shard_observed\":%llu,"
		   "\"prune_relation_page_other_shard_observed\":%llu,"
		   "\"prune_retention_changed\":%llu,\"prune_timeline_changed\":%llu,"
		   "\"prune_floor_changed\":%llu,\"prune_layer_count_changed\":%llu,"
		   "\"prune_manifest_poisoned\":%llu,\"prune_state_unavailable\":%llu,"
		   "\"prune_descriptor_rejected\":%llu,\"bounded_merge_conflicts\":%llu,"
		   "\"legacy_gather_conflicts\":%llu,\"legacy_output_conflicts\":%llu,"
		   "\"locked_fallback_attempts\":%llu,"
		   "\"locked_fallback_ns\":%llu,\"locked_fallback_max_ns\":%llu,"
		   "\"locked_fallback_clock_errors\":%llu,\"locked_fallback_active_since_ns\":%llu,"
		   "\"locked_fallback_active_timeline\":%llu,\"locked_fallback_active_shard\":%llu}\n",
		   (unsigned long long) snap->daemon_instance,
		   (unsigned long long) m->prune_snapshot_conflicts,
		   (unsigned long long) m->prune_admission_changed,
		   (unsigned long long) m->prune_relation_page_admission_observed,
		   (unsigned long long) m->prune_relation_page_same_shard_observed,
		   (unsigned long long) m->prune_relation_page_other_shard_observed,
		   (unsigned long long) m->prune_retention_changed,
		   (unsigned long long) m->prune_timeline_changed,
		   (unsigned long long) m->prune_floor_changed,
		   (unsigned long long) m->prune_layer_count_changed,
		   (unsigned long long) m->prune_manifest_poisoned,
		   (unsigned long long) m->prune_state_unavailable,
		   (unsigned long long) m->prune_descriptor_rejected,
		   (unsigned long long) m->bounded_merge_conflicts,
		   (unsigned long long) m->legacy_gather_conflicts,
		   (unsigned long long) m->legacy_output_conflicts,
		   (unsigned long long) m->locked_fallback_attempts,
		   (unsigned long long) m->locked_fallback_ns,
		   (unsigned long long) m->locked_fallback_max_ns,
		   (unsigned long long) m->locked_fallback_clock_errors,
		   (unsigned long long) m->locked_fallback_active_since_ns,
		   (unsigned long long) m->locked_fallback_active_timeline,
		   (unsigned long long) m->locked_fallback_active_shard);
}

static int
print_timeline(const CpgdInspectSnapshot *snap, uint32_t timeline)
{
	const PsInspectionMetrics *m = &snap->inspection;
	const PsInspectionTimeline *entry;

	if (m->metadata_poisoned)
	{
		fprintf(stderr, "cpgd_inspect: timeline metadata is poisoned\n");
		return 1;
	}
	if (timeline >= PS_INSPECTION_MAX_TIMELINES ||
		!m->timeline_entries[timeline].defined)
	{
		fprintf(stderr, "cpgd_inspect: timeline %u does not exist\n", timeline);
		return 1;
	}
	if (m->retention_poisoned)
	{
		fprintf(stderr, "cpgd_inspect: retention metadata is poisoned\n");
		return 1;
	}
	entry = &m->timeline_entries[timeline];
	printf("{\"parent_timeline\":%lld,\"fork_lsn\":%llu,\"retained_horizon\":%llu}\n",
		   (long long) entry->parent_timeline,
		   (unsigned long long) entry->fork_lsn,
		   (unsigned long long) entry->retained_horizon);
	return 0;
}

static void
print_manifest(const CpgdInspectSnapshot *snap)
{
	const PsInspectionMetrics *m = &snap->inspection;

	printf("{\"layer_count\":%llu,\"deleting_layers\":%llu,"
		   "\"local_layers\":%llu,\"remote_durable_layers\":%llu,"
		   "\"manifest_poisoned\":%s}\n",
		   (unsigned long long) m->layer_count,
		   (unsigned long long) m->deleting_layers,
		   (unsigned long long) m->local_layers,
		   (unsigned long long) m->remote_durable_layers,
		   m->manifest_poisoned ? "true" : "false");
}

static void
print_gc(const CpgdInspectSnapshot *snap)
{
	const PsInspectionMetrics *m = &snap->inspection;

	printf("{\"page_debt_segments\":%llu,\"page_debt_unavailable\":%s,"
		   "\"deleting_layers\":%llu,"
		   "\"remote_cleanup_pending\":%llu,\"forkmeta_pending\":%s,"
		   "\"forkmeta_poisoned\":%s}\n",
		   (unsigned long long) m->page_debt_segments,
		   m->page_debt_unavailable ? "true" : "false",
		   (unsigned long long) m->gc_deleting_layers,
		   (unsigned long long) m->remote_cleanup_pending,
		   m->forkmeta_pending ? "true" : "false",
		   m->forkmeta_poisoned ? "true" : "false");
}

static void
print_owners(const CpgdInspectSnapshot *snap)
{
	const PsInspectionMetrics *m = &snap->inspection;

	printf("{\"owner_count\":%llu,\"page_history_owners\":%llu,"
		   "\"wal_owners\":%llu,\"wal_index_owners\":%llu,"
		   "\"max_generation\":%llu,\"retention_poisoned\":%s}\n",
		   (unsigned long long) m->owner_count,
		   (unsigned long long) m->page_history_owners,
		   (unsigned long long) m->wal_owners,
		   (unsigned long long) m->wal_index_owners,
		   (unsigned long long) m->max_generation,
		   m->retention_poisoned ? "true" : "false");
}

int
main(int argc, char **argv)
{
	const char *endpoint = NULL;
	const char *operation = NULL;
	int			relation_operation = 0;
	uint32_t	timeline_id = 0;
	uint64_t	expected_incarnation = 0;
	PsKey		relation_key;
	uint64_t	relation_lsn = 0;
	CpgdClient	cl;
	char		errbuf[256];
	int			rc = 0;

	memset(&relation_key, 0, sizeof(relation_key));
	cpgd_client_init(&cl);

	if (argc >= 4 &&
		(strcmp(argv[1], "--endpoint") == 0 ||
		 strcmp(argv[1], "--socket") == 0 ||
		 strcmp(argv[1], "--shm") == 0))
	{
		endpoint = argv[2];
		operation = argv[3];
		if (strcmp(operation, "relation") == 0)
		{
			uint32_t	spc_oid,
						db_oid,
						rel_number;

			if (argc != 10 ||
				parse_decimal_u32(argv[4], &timeline_id) != 0 ||
				parse_decimal_u64(argv[5], &expected_incarnation) != 0 ||
				parse_decimal_u32(argv[6], &spc_oid) != 0 ||
				parse_decimal_u32(argv[7], &db_oid) != 0 ||
				parse_decimal_u32(argv[8], &rel_number) != 0 ||
				parse_decimal_u64(argv[9], &relation_lsn) != 0 ||
				timeline_id >= PS_INSPECTION_MAX_TIMELINES ||
				expected_incarnation == 0)
				operation = NULL;
			else
			{
				relation_operation = 1;
				relation_key.spcOid = spc_oid;
				relation_key.dbOid = db_oid;
				relation_key.relNumber = rel_number;
				relation_key.forkNum = 0;
				relation_key.klass = PS_KLASS_RELATION;
			}
		}
		else if (strcmp(operation, "timeline") == 0 ||
				 strcmp(operation, "control-retirement") == 0)
		{
			if (argc != 5 || parse_decimal_u32(argv[4], &timeline_id) != 0 ||
				timeline_id >= PS_INSPECTION_MAX_TIMELINES)
				operation = NULL;
		}
		else if (argc != 4)
			operation = NULL;
	}

	if (endpoint == NULL || operation == NULL ||
		(strcmp(operation, "health") != 0 &&
		 strcmp(operation, "timeline") != 0 &&
		 strcmp(operation, "manifest") != 0 &&
		 strcmp(operation, "gc") != 0 &&
		 strcmp(operation, "owners") != 0 &&
		 strcmp(operation, "backpressure") != 0 &&
		 strcmp(operation, "pruning") != 0 &&
		 strcmp(operation, "compaction") != 0 &&
		 strcmp(operation, "control-retirement") != 0 &&
		 strcmp(operation, "relation") != 0))
	{
		usage(argv[0]);
		return 2;
	}

	if (cpgd_client_connect(&cl, endpoint, 0, 0, 5000, NULL, NULL,
							errbuf, sizeof(errbuf)) != 0)
	{
		fprintf(stderr, "cpgd_inspect: %s\n", errbuf);
		return 1;
	}

	if (relation_operation)
	{
		CpgdInspectRelationResp resp;

		if ((cl.frontend_capabilities & PS_FRONTEND_CAP_RELATION_INSPECTION) == 0)
		{
			fprintf(stderr, "cpgd_inspect: relation inspection unavailable\n");
			cpgd_client_close(&cl);
			return 1;
		}
		if (cpgd_client_inspect_relation(&cl, timeline_id, expected_incarnation,
										 &relation_key, relation_lsn, &resp,
										 5000, NULL, NULL) != 0 ||
			resp.status != PS_STATUS_OK ||
			!valid_relation_result(&resp.relation))
		{
			fprintf(stderr, "cpgd_inspect: relation inspection unavailable\n");
			cpgd_client_close(&cl);
			return 1;
		}
		printf("{\"exists\":%s,\"forks\":[",
			   resp.relation.exists ? "true" : "false");
		for (uint32_t i = 0; i < resp.relation.fork_count; i++)
		{
			if (i != 0)
				putchar(',');
			printf("{\"fork\":%d,\"nblocks\":%u}",
				   resp.relation.forks[i].fork_num, resp.relation.forks[i].nblocks);
		}
		printf("],\"selected_version\":null}\n");
	}
	else
	{
		CpgdInspectSnapshot *snap = (CpgdInspectSnapshot *) calloc(1, sizeof(*snap));

		if (!snap)
		{
			cpgd_client_close(&cl);
			return 1;
		}
		if (cpgd_client_inspect_snapshot(&cl, snap, 5000, NULL, NULL) != 0)
		{
			fprintf(stderr, "cpgd_inspect: snapshot request failed\n");
			free(snap);
			cpgd_client_close(&cl);
			return 1;
		}
		if (strcmp(operation, "health") == 0)
			print_health(snap);
		else if (strcmp(operation, "timeline") == 0)
			rc = print_timeline(snap, timeline_id);
		else if (strcmp(operation, "manifest") == 0)
			print_manifest(snap);
		else if (strcmp(operation, "gc") == 0)
			print_gc(snap);
		else if (strcmp(operation, "owners") == 0)
			print_owners(snap);
		else if (strcmp(operation, "backpressure") == 0)
			print_backpressure(snap);
		else if (strcmp(operation, "compaction") == 0)
			print_compaction(snap);
		else if (strcmp(operation, "control-retirement") == 0)
			print_control_retirement(snap, timeline_id);
		else
			print_pruning(snap);
		free(snap);
	}

	cpgd_client_close(&cl);
	return rc;
}
