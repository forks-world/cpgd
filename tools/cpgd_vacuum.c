/*-------------------------------------------------------------------------
 *
 * cpgd_vacuum.c
 *    Explicit, finite WAL vacuum requests to the cpgd daemon over the
 *    multiplexed UDS/TCP framed protocol.
 *
 *-------------------------------------------------------------------------
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cpgd_client.h"

static void
print_blockers(const PsControlRetirementStatus *arr)
{
	static const char *names[] = {
		"none", "queued", "deferred", "incomplete", "checkpoint",
		"exact_redo", "pin", "branch", "artifact", "retired"
	};
	int			first = 1;

	printf(",\"control_blockers\":[");
	for (uint32_t tl = 0; tl < PS_INSPECTION_MAX_TIMELINES; tl++)
	{
		const PsControlRetirementStatus *b = &arr[tl];

		if (b->reason == PS_CONTROL_RETIRE_NONE ||
			b->reason == PS_CONTROL_RETIRE_RETIRED)
			continue;
		printf("%s{\"wal_timeline\":%u,\"note_lsn\":%" PRIu64
			   ",\"reason\":\"%s\"}", first ? "" : ",", tl, b->note_lsn,
			   b->reason < sizeof(names) / sizeof(names[0]) ? names[b->reason] : "unknown");
		first = 0;
	}
	printf("]");
}

static void
print_status(const CpgdWalVacuumResp *resp)
{
	const PsWalVacuum *v = &resp->wal_vacuum;

	printf("{\"ticket\":%" PRIu64 ",\"requested\":%" PRIu64
		   ",\"completed\":%" PRIu64 ",\"passes\":%" PRIu64
		   ",\"manual_passes\":%" PRIu64 ",\"prefix_reclaims\":%" PRIu64
		   ",\"frontier_advance_bytes\":%" PRIu64 ",\"control_turns\":%" PRIu64
		   ",\"no_progress_passes\":%" PRIu64 ",\"last_result\":%" PRIu64,
		   resp->ticket, v->requested, v->completed, v->passes,
		   v->manual_passes, v->prefix_reclaims, v->frontier_advance_bytes,
		   v->control_turns, v->no_progress_passes, v->last_result);
	print_blockers(resp->control_retirement);
	printf("}\n");
}

int
main(int argc, char **argv)
{
	const char *endpoint = NULL;
	int			status_only = 0;
	unsigned long wait_seconds = 60;
	CpgdClient	cl;
	CpgdWalVacuumResp *resp;
	char		errbuf[256];
	int			timeout_ms;

	if (argc == 3 || argc == 4 || argc == 5)
	{
		if (strcmp(argv[1], "--endpoint") == 0 ||
			strcmp(argv[1], "--socket") == 0 ||
			strcmp(argv[1], "--shm") == 0)
			endpoint = argv[2];
		if (argc == 4)
		{
			if (strcmp(argv[3], "--status") != 0)
				endpoint = NULL;
			status_only = 1;
		}
		if (argc == 5)
		{
			char	   *end;

			errno = 0;
			wait_seconds = strtoul(argv[4], &end, 10);
			if (strcmp(argv[3], "--wait-seconds") != 0 ||
				argv[4][0] < '0' || argv[4][0] > '9' || *end != '\0' ||
				errno != 0 || wait_seconds == 0 || wait_seconds > 3600)
				endpoint = NULL;
		}
	}
	if (endpoint == NULL)
	{
		fprintf(stderr, "usage: %s --endpoint ADDR [--status | --wait-seconds 1..3600]\n", argv[0]);
		return 2;
	}

	cpgd_client_init(&cl);
	if (cpgd_client_connect(&cl, endpoint, 0, PS_FRONTEND_CAP_WAL_VACUUM,
							5000, NULL, NULL, errbuf, sizeof(errbuf)) != 0)
	{
		fprintf(stderr, "cpgd_vacuum: %s\n", errbuf);
		return 1;
	}

	resp = (CpgdWalVacuumResp *) calloc(1, sizeof(*resp));
	if (!resp)
	{
		cpgd_client_close(&cl);
		return 1;
	}
	timeout_ms = status_only ? 5000 : (int) ((wait_seconds + 5) * 1000ul);
	if (cpgd_client_wal_vacuum(&cl, status_only, (uint32_t) wait_seconds,
							   resp, timeout_ms, NULL, NULL) != 0)
	{
		if (errno == ECONNRESET || errno == EPIPE)
			fprintf(stderr, "cpgd_vacuum: daemon exited or restarted while waiting\n");
		else
			fprintf(stderr, "cpgd_vacuum: request failed: %s\n", strerror(errno));
		free(resp);
		cpgd_client_close(&cl);
		return 1;
	}

	print_status(resp);
	{
		int			ok = (resp->status == PS_STATUS_OK &&
						  (status_only || resp->wal_vacuum.last_result == 0));

		if (!ok && !status_only && resp->status != PS_STATUS_OK)
			fprintf(stderr, "cpgd_vacuum: timed out; request remains queued\n");
		free(resp);
		cpgd_client_close(&cl);
		return ok ? 0 : 1;
	}
}
