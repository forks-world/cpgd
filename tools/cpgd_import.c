/*-------------------------------------------------------------------------
 *
 * cpgd_import.c
 *	  Import an existing PostgreSQL data directory's relation files into the
 *	  cpgd page-store daemon (timeline 0) over the multiplexed UDS/TCP protocol.
 *
 * Usage: cpgd_import --endpoint ADDR --pgdata DIR [--page-size N]
 *
 *-------------------------------------------------------------------------
 */
#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "cpgd_client.h"

#define DEFAULTTABLESPACE_OID	1663
#define GLOBALTABLESPACE_OID	1664

static uint32_t seg_blocks;
static uint32_t page_size = PS_DEFAULT_PAGE_SIZE;
static CpgdClient client;
static PsChannel *rpc_ch;

static void
cl_exec(PsChannel *ch)
{
	if (cpgd_client_rpc(&client, ch, 60000, NULL, NULL) != 0)
	{
		fprintf(stderr, "cpgd_import: transport error on op %u: %s\n",
				ch->opcode, strerror(errno));
		exit(1);
	}
	if (ch->status != PS_STATUS_OK)
	{
		fprintf(stderr, "cpgd_import: daemon error on op %u\n", ch->opcode);
		exit(1);
	}
}

static void
put_create(uint32_t spc, uint32_t db, uint32_t rel, int32_t fork)
{
	memset(rpc_ch, 0, offsetof(PsChannel, data));
	rpc_ch->timeline = 0;
	rpc_ch->key.spcOid = spc;
	rpc_ch->key.dbOid = db;
	rpc_ch->key.relNumber = rel;
	rpc_ch->key.forkNum = fork;
	rpc_ch->key.klass = PS_KLASS_RELATION;
	rpc_ch->opcode = PS_OP_CREATE;
	cl_exec(rpc_ch);
}

static void
put_block(uint32_t spc, uint32_t db, uint32_t rel, int32_t fork,
		  uint32_t block, const void *page)
{
	memset(rpc_ch, 0, offsetof(PsChannel, data));
	rpc_ch->timeline = 0;
	rpc_ch->key.spcOid = spc;
	rpc_ch->key.dbOid = db;
	rpc_ch->key.relNumber = rel;
	rpc_ch->key.forkNum = fork;
	rpc_ch->key.klass = PS_KLASS_RELATION;
	rpc_ch->opcode = PS_OP_WRITEV;
	rpc_ch->blocknum = block;
	rpc_ch->nblocks = 1;
	memcpy(rpc_ch->data, page, page_size);
	cl_exec(rpc_ch);
}

static int
parse_relfile(const char *name, uint32_t *rel, int32_t *fork, uint32_t *seg)
{
	char		buf[256];
	char	   *dot,
			   *us;

	if (!isdigit((unsigned char) name[0]))
		return -1;
	if (strlen(name) >= sizeof(buf))
		return -1;
	strcpy(buf, name);

	*seg = 0;
	dot = strchr(buf, '.');
	if (dot)
	{
		*seg = (uint32_t) strtoul(dot + 1, NULL, 10);
		*dot = '\0';
	}

	*fork = 0;
	us = strchr(buf, '_');
	if (us)
	{
		if (strcmp(us, "_fsm") == 0)
			*fork = 1;
		else if (strcmp(us, "_vm") == 0)
			*fork = 2;
		else if (strcmp(us, "_init") == 0)
			*fork = 3;
		else
			return -1;
		*us = '\0';
	}

	for (char *p = buf; *p; p++)
		if (!isdigit((unsigned char) *p))
			return -1;
	*rel = (uint32_t) strtoul(buf, NULL, 10);
	return 0;
}

static void
import_dir(const char *dirpath, uint32_t spc, uint32_t db)
{
	DIR		   *d = opendir(dirpath);
	struct dirent *de;
	void	   *page = malloc(page_size);

	if (!d)
	{
		free(page);
		return;
	}

	while ((de = readdir(d)) != NULL)
	{
		char		path[8192];
		uint32_t	rel,
					seg;
		int32_t		fork;
		int			fd;
		ssize_t		n;
		uint32_t	local_blk = 0;

		if (parse_relfile(de->d_name, &rel, &fork, &seg) != 0)
			continue;

		snprintf(path, sizeof(path), "%s/%s", dirpath, de->d_name);
		fd = open(path, O_RDONLY);
		if (fd < 0)
			continue;

		put_create(spc, db, rel, fork);

		while ((n = read(fd, page, page_size)) != 0)
		{
			uint32_t	block;

			if (n < 0)
			{
				fprintf(stderr, "read %s: %s\n", path, strerror(errno));
				exit(2);
			}
			if ((uint32_t) n < page_size)
				memset((char *) page + n, 0, page_size - (size_t) n);
			block = seg * seg_blocks + local_blk;
			put_block(spc, db, rel, fork, block, page);
			local_blk++;
		}
		close(fd);
	}
	closedir(d);
	free(page);
}

int
main(int argc, char **argv)
{
	const char *endpoint = NULL;
	const char *pgdata = NULL;
	char		path[8192];
	char		errbuf[256];
	DIR		   *based;
	struct dirent *de;

	for (int i = 1; i < argc; i++)
	{
		if ((strcmp(argv[i], "--endpoint") == 0 ||
			 strcmp(argv[i], "--socket") == 0 ||
			 strcmp(argv[i], "--shm") == 0) && i + 1 < argc)
			endpoint = argv[++i];
		else if (strcmp(argv[i], "--pgdata") == 0 && i + 1 < argc)
			pgdata = argv[++i];
		else if (strcmp(argv[i], "--page-size") == 0 && i + 1 < argc)
			page_size = (uint32_t) strtoul(argv[++i], NULL, 10);
		else
		{
			fprintf(stderr, "usage: %s --endpoint ADDR --pgdata DIR [--page-size N]\n",
					argv[0]);
			return 2;
		}
	}
	if (!endpoint || !pgdata)
	{
		fprintf(stderr, "usage: %s --endpoint ADDR --pgdata DIR [--page-size N]\n",
				argv[0]);
		return 2;
	}
	seg_blocks = (uint32_t) ((1024ULL * 1024 * 1024) / page_size);

	cpgd_client_init(&client);
	if (cpgd_client_connect(&client, endpoint, page_size, 0,
							10000, NULL, NULL, errbuf, sizeof(errbuf)) != 0)
	{
		fprintf(stderr, "cpgd_import: %s\n", errbuf);
		return 2;
	}
	rpc_ch = (PsChannel *) calloc(1, sizeof(PsChannel));
	if (!rpc_ch)
	{
		cpgd_client_close(&client);
		return 2;
	}

	snprintf(path, sizeof(path), "%s/global", pgdata);
	import_dir(path, GLOBALTABLESPACE_OID, 0);

	snprintf(path, sizeof(path), "%s/base", pgdata);
	based = opendir(path);
	if (based)
	{
		while ((de = readdir(based)) != NULL)
		{
			char		dbpath[8192];
			uint32_t	db;

			if (!isdigit((unsigned char) de->d_name[0]))
				continue;
			db = (uint32_t) strtoul(de->d_name, NULL, 10);
			snprintf(dbpath, sizeof(dbpath), "%s/base/%s", pgdata, de->d_name);
			import_dir(dbpath, DEFAULTTABLESPACE_OID, db);
		}
		closedir(based);
	}

	snprintf(path, sizeof(path), "%s/pg_tblspc", pgdata);
	based = opendir(path);
	if (based)
	{
		while ((de = readdir(based)) != NULL)
		{
			if (de->d_name[0] != '.')
				fprintf(stderr, "cpgd_import: warning: skipping user tablespace %s\n",
						de->d_name);
		}
		closedir(based);
	}

	free(rpc_ch);
	cpgd_client_close(&client);
	return 0;
}
