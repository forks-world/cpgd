/*-------------------------------------------------------------------------
 *
 * pagestore_layer_crash_client.c
 *	Deterministic IPC workload/oracle for the POSIX image-layer H1 crash slice.
 *
 * Uses the cpgd multiplexed UDS/TCP client library.
 *
 *-------------------------------------------------------------------------
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cpgd_client.h"

#define TEST_REL 4242u
#define TEST_LSN0 UINT64_C(0x1000)
#define TEST_LSN1 UINT64_C(0x2000)

static CpgdClient client;
static PsChannel *rpc_ch;
static uint32_t page_size;

static void
die(const char *message)
{
	fprintf(stderr, "pagestore_layer_crash_client: %s\n", message);
	exit(1);
}

static void
attach(const char *endpoint)
{
	char		errbuf[256];

	cpgd_client_init(&client);
	if (cpgd_client_connect(&client, endpoint, 0, 0, 10000, NULL, NULL,
							errbuf, sizeof(errbuf)) != 0)
		die(errbuf);
	if (client.nshards != 1)
		die("daemon is not ready for the single-shard H1 workload");
	page_size = client.page_size;
	if (page_size == 0 || page_size > PS_IO_UNIT)
		die("invalid daemon page size");
	rpc_ch = (PsChannel *) calloc(1, sizeof(PsChannel));
	if (!rpc_ch)
		die("out of memory");
}

static void
detach(void)
{
	free(rpc_ch);
	rpc_ch = NULL;
	cpgd_client_close(&client);
}

static PsChannel *
execute(void)
{
	if (cpgd_client_rpc(&client, rpc_ch, 60000, NULL, NULL) != 0)
		die("rpc transport failure");
	return rpc_ch;
}

static void
set_relation(PsChannel *ch)
{
	memset(&ch->key, 0, sizeof(ch->key));
	ch->key.spcOid = 1;
	ch->key.dbOid = 1;
	ch->key.relNumber = TEST_REL;
	ch->key.forkNum = 0;
	ch->key.klass = PS_KLASS_RELATION;
	ch->timeline = 0;
	ch->req_lsn = 0;
	ch->req_seq = 0;
	ch->incarnation = 0;
}

static void
fill_page(unsigned char *page, uint64_t lsn, unsigned char tag)
{
	uint32_t	high = (uint32_t) (lsn >> 32);
	uint32_t	low = (uint32_t) lsn;

	memcpy(page, &high, sizeof(high));
	memcpy(page + sizeof(high), &low, sizeof(low));
	for (uint32_t i = 8; i < page_size; i++)
		page[i] = (unsigned char) (tag ^ (i & 0xff));
}

static int
page_matches(const unsigned char *page, uint64_t lsn, unsigned char tag)
{
	uint32_t	high;
	uint32_t	low;

	memcpy(&high, page, sizeof(high));
	memcpy(&low, page + sizeof(high), sizeof(low));
	if ((((uint64_t) high << 32) | low) != lsn)
		return 0;
	for (uint32_t i = 8; i < page_size; i++)
		if (page[i] != (unsigned char) (tag ^ (i & 0xff)))
			return 0;
	return 1;
}

static void
seed(void)
{
	PsChannel  *ch = rpc_ch;
	unsigned char *pages = malloc((size_t) page_size * 2);

	if (pages == NULL)
		die("out of memory");
	fill_page(pages, TEST_LSN0, 0xa1);
	fill_page(pages + page_size, TEST_LSN1, 0xb2);
	set_relation(ch);
	ch->opcode = PS_OP_CREATE;
	if (execute()->status != PS_STATUS_OK)
		die("relation create failed");
	set_relation(ch);
	ch->opcode = PS_OP_WRITEV;
	ch->blocknum = 0;
	ch->nblocks = 2;
	memcpy(ch->data, pages, (size_t) page_size * 2);
	if (execute()->status != PS_STATUS_OK)
		die("layer-seeding write failed");
	free(pages);
}

static void
verify(void)
{
	PsChannel  *ch = rpc_ch;
	unsigned char *page = malloc(page_size);
	const uint64_t lsns[] = {TEST_LSN0, TEST_LSN1};
	const unsigned char tags[] = {0xa1, 0xb2};

	if (page == NULL)
		die("out of memory");
	for (uint32_t block = 0; block < 2; block++)
	{
		set_relation(ch);
		ch->opcode = PS_OP_READ_AT;
		ch->blocknum = block;
		ch->req_lsn = TEST_LSN1 + 1;
		if (execute()->status != PS_STATUS_OK || ch->result != 1 ||
			ch->req_lsn != lsns[block])
			die("sentinel read did not return the expected page LSN");
		memcpy(page, ch->data, page_size);
		if (!page_matches(page, lsns[block], tags[block]))
			die("sentinel page contents changed across recovery");
	}
	free(page);
}

int
main(int argc, char **argv)
{
	const char *endpoint = NULL;
	const char *mode = NULL;

	for (int i = 1; i < argc; i++)
	{
		if ((strcmp(argv[i], "--endpoint") == 0 ||
			 strcmp(argv[i], "--socket") == 0 ||
			 strcmp(argv[i], "--shm") == 0) && i + 1 < argc)
			endpoint = argv[++i];
		else if (strcmp(argv[i], "--mode") == 0 && i + 1 < argc)
			mode = argv[++i];
		else
			die("usage: --endpoint ADDR --mode seed|verify");
	}
	if (endpoint == NULL || mode == NULL ||
		(strcmp(mode, "seed") != 0 && strcmp(mode, "verify") != 0))
		die("usage: --endpoint ADDR --mode seed|verify");
	attach(endpoint);
	if (strcmp(mode, "seed") == 0)
		seed();
	else
		verify();
	detach();
	return 0;
}
