/*-------------------------------------------------------------------------
 *
 * cpgd_bench.c
 *	  Throughput probe for the cpgd daemon over the multiplexed UDS/TCP
 *	  framed protocol.
 *
 * Usage: cpgd_bench <cpgd-path> [total-MiB] [store-base-dir]
 *
 *-------------------------------------------------------------------------
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "pagestore_test_temp.h"
#include "cpgd_client.h"

#define PAGE	8192u
#define SEGSZ	"4194304"
#define REL		42u

static double
now(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return ts.tv_sec + ts.tv_nsec / 1e9;
}

static void
read_range(const char *endpoint, const uint32_t *starts, uint32_t from, uint32_t to,
		   uint32_t npages, uint32_t combine)
{
	CpgdClient	cl;
	PsChannel  *c = (PsChannel *) calloc(1, sizeof(PsChannel));

	cpgd_client_init(&cl);
	if (!c || cpgd_client_connect(&cl, endpoint, PAGE, 0, 10000, NULL, NULL, NULL, 0) != 0)
		_exit(3);
	for (uint32_t ci = from; ci < to; ci++)
	{
		uint32_t	b = starts[ci];
		uint32_t	k = npages - b < combine ? npages - b : combine;

		memset(c, 0, offsetof(PsChannel, data));
		c->key.spcOid = 1;
		c->key.dbOid = 1;
		c->key.relNumber = REL;
		c->key.forkNum = 0;
		c->key.klass = PS_KLASS_RELATION;
		c->timeline = 0;
		c->opcode = PS_OP_READV;
		c->blocknum = b;
		c->nblocks = k;
		if (cpgd_client_rpc(&cl, c, 30000, NULL, NULL) != 0 || c->status != PS_STATUS_OK)
			_exit(4);
	}
	cpgd_client_close(&cl);
	free(c);
}

int
main(int argc, char **argv)
{
	const char *daemon_path;
	uint32_t	total_mib = 32;
	uint32_t	npages;
	uint32_t	combine = PS_IO_UNIT / PAGE;
	char		root[PS_TEST_TEMP_PATH_MAX] = "cpgd-bench-XXXXXX";
	char		store[512], endpoint[512];
	pid_t		pid;
	CpgdClient	cl;
	PsChannel  *c;
	double		t0, t1;

	if (argc < 2)
	{
		fprintf(stderr, "usage: %s <cpgd-path> [total-MiB]\n", argv[0]);
		return 2;
	}
	daemon_path = argv[1];
	if (argc >= 3)
		total_mib = (uint32_t) strtoul(argv[2], NULL, 10);
	if (total_mib == 0)
		total_mib = 32;
	npages = (total_mib * 1024u * 1024u) / PAGE;

	ps_test_mkdtemp(root, sizeof(root));
	snprintf(store, sizeof(store), "%s/store", root);
	snprintf(endpoint, sizeof(endpoint), "%s/cpgd.sock", root);

	pid = fork();
	if (pid == 0)
	{
		execl(daemon_path, daemon_path, "--endpoint", endpoint, "--store", store,
			  "--page-size", "8192", "--segment-size", SEGSZ, (char *) NULL);
		_exit(127);
	}

	cpgd_client_init(&cl);
	for (int i = 0; i < 500; i++)
	{
		if (cpgd_client_connect(&cl, endpoint, PAGE, 0, 500, NULL, NULL, NULL, 0) == 0)
			break;
		usleep(10000);
	}
	if (cl.fd < 0)
	{
		fprintf(stderr, "cpgd_bench: daemon did not start\n");
		kill(pid, SIGKILL);
		waitpid(pid, NULL, 0);
		return 1;
	}

	c = (PsChannel *) calloc(1, sizeof(PsChannel));
	c->key.spcOid = 1;
	c->key.dbOid = 1;
	c->key.relNumber = REL;
	c->key.klass = PS_KLASS_RELATION;
	c->opcode = PS_OP_CREATE;
	if (cpgd_client_rpc(&cl, c, 30000, NULL, NULL) != 0 || c->status != PS_STATUS_OK)
		return 1;

	t0 = now();
	for (uint32_t b = 0; b < npages; b += combine)
	{
		uint32_t	k = npages - b < combine ? npages - b : combine;

		c->opcode = PS_OP_WRITEV;
		c->blocknum = b;
		c->nblocks = k;
		for (uint32_t i = 0; i < k; i++)
		{
			uint64_t	lsn = 1000 + b + i;
			uint32_t	hi = (uint32_t) (lsn >> 32), lo = (uint32_t) lsn;

			memcpy(c->data + (size_t) i * PAGE, &hi, 4);
			memcpy(c->data + (size_t) i * PAGE + 4, &lo, 4);
			memset(c->data + (size_t) i * PAGE + 8, (int) ((b + i) & 0xff), PAGE - 8);
		}
		if (cpgd_client_rpc(&cl, c, 30000, NULL, NULL) != 0 || c->status != PS_STATUS_OK)
			return 1;
	}
	t1 = now();
	printf("write %u MiB: %.1f MiB/s\n", total_mib, (double) total_mib / (t1 - t0));

	{
		uint32_t	nchunks = (npages + combine - 1) / combine;
		uint32_t   *starts = malloc(nchunks * sizeof(uint32_t));

		for (uint32_t i = 0; i < nchunks; i++)
			starts[i] = i * combine;
		t0 = now();
		read_range(endpoint, starts, 0, nchunks, npages, combine);
		t1 = now();
		printf("read  %u MiB: %.1f MiB/s\n", total_mib, (double) total_mib / (t1 - t0));
		free(starts);
	}

	free(c);
	cpgd_client_close(&cl);
	kill(pid, SIGTERM);
	waitpid(pid, NULL, 0);
	ps_test_remove_tree(root);
	return 0;
}
