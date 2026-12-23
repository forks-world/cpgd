/*-------------------------------------------------------------------------
 *
 * pagestore_backpressure_daemon_test.c
 *	Real cpgd integration coverage for nonblocking page/forkmeta backpressure,
 *	admission-writer non-blocking reads, and clean shutdown cancellation over
 *	the multiplexed UDS/TCP protocol.
 *
 *-------------------------------------------------------------------------
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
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

#define SHUTDOWN_CANCEL_READY_BYTE 0x5a

static char test_root[PS_TEST_TEMP_PATH_MAX] = "cpgd-backpressure-daemon-XXXXXX";
static int checks;
static int failed;

static void
check(int ok, const char *name)
{
	checks++;
	if (!ok)
	{
		fprintf(stderr, "FAIL: %s\n", name);
		failed++;
	}
}

static void
sleep_ms(long milliseconds)
{
	struct timespec ts = {milliseconds / 1000, (milliseconds % 1000) * 1000000L};

	nanosleep(&ts, NULL);
}

static void
fill_page(unsigned char *page, uint32_t page_size, unsigned char tag)
{
	uint64_t	lsn = 1000 + tag;
	uint32_t	hi = (uint32_t) (lsn >> 32);
	uint32_t	lo = (uint32_t) lsn;

	memcpy(page, &hi, sizeof(hi));
	memcpy(page + sizeof(hi), &lo, sizeof(lo));
	for (uint32_t i = 8; i < page_size; i++)
		page[i] = (unsigned char) (tag ^ (i & 0xff));
}

static int
page_has_tag(const unsigned char *page, uint32_t page_size, unsigned char tag)
{
	for (uint32_t i = 8; i < page_size; i++)
		if (page[i] != (unsigned char) (tag ^ (i & 0xff)))
			return 0;
	return 1;
}

static void
set_relation_key(PsChannel *ch, uint32_t rel)
{
	memset(ch, 0, offsetof(PsChannel, data));
	ch->key.spcOid = 1;
	ch->key.dbOid = 1;
	ch->key.relNumber = rel;
	ch->key.klass = PS_KLASS_RELATION;
}

static int
wait_for_ready(const char *endpoint)
{
	for (int i = 0; i < 500; i++)
	{
		CpgdClient	probe;

		cpgd_client_init(&probe);
		if (cpgd_client_connect(&probe, endpoint, 0, 0, 200,
								NULL, NULL, NULL, 0) == 0)
		{
			cpgd_client_close(&probe);
			return 1;
		}
		sleep_ms(10);
	}
	return 0;
}

static int
wait_for_exit(pid_t pid, int milliseconds)
{
	for (int i = 0; i < milliseconds; i++)
	{
		int			status;
		pid_t		result = waitpid(pid, &status, WNOHANG);

		if (result == pid)
			return WIFEXITED(status) && WEXITSTATUS(status) == 0;
		if (result < 0)
			return 0;
		sleep_ms(1);
	}
	return 0;
}

static int
wait_for_ready_byte(int fd, int milliseconds)
{
	struct pollfd pfd;
	unsigned char byte;

	pfd.fd = fd;
	pfd.events = POLLIN;
	for (int i = 0; i < milliseconds; i++)
	{
		int			rc = poll(&pfd, 1, 1);

		if (rc > 0 && (pfd.revents & (POLLIN | POLLHUP)))
		{
			ssize_t		n;

			do
				n = read(fd, &byte, 1);
			while (n < 0 && errno == EINTR);
			return n == 1 && byte == SHUTDOWN_CANCEL_READY_BYTE;
		}
	}
	return 0;
}

typedef struct AsyncOp
{
	CpgdClient	client;
	PsChannel  *ch;
	int			done;
	int			rc;
} AsyncOp;

static void *
run_async_op(void *arg)
{
	AsyncOp    *op = (AsyncOp *) arg;

	op->rc = cpgd_client_rpc(&op->client, op->ch, 30000, NULL, NULL);
	__atomic_store_n(&op->done, 1, __ATOMIC_RELEASE);
	return NULL;
}

static pid_t
spawn_daemon(const char *daemon_path, const char *endpoint,
			 const char *store_dir, const char *pause_file,
			 const char *shutdown_pause_file, int ready_fd, int ready_read_fd,
			 int enable_bp, int enable_forkmeta_bp)
{
	char		ready_fd_text[32];
	pid_t		pid = fork();

	if (pid == 0)
	{
		if (ready_read_fd >= 0)
			close(ready_read_fd);
		if (ready_fd >= 0)
		{
			int			flags = fcntl(ready_fd, F_GETFD);

			if (flags >= 0)
				(void) fcntl(ready_fd, F_SETFD, flags & ~FD_CLOEXEC);
			snprintf(ready_fd_text, sizeof(ready_fd_text), "%d", ready_fd);
		}
		if (enable_bp)
			execl(daemon_path, daemon_path, "--endpoint", endpoint, "--store", store_dir,
				  "--page-size", "8192", "--segment-size", "32768",
				  "--nshards", "1", "--flush-pages", "1", "--compact-layers", "100",
				  "--segment-gc", "1", "--page-high-water-bytes", "32768",
				  "--page-catch-up-bytes", "1",
				  "--test-maintenance-pause-file", pause_file,
				  shutdown_pause_file != NULL ? "--test-shutdown-cancel-pause-file" : NULL,
				  shutdown_pause_file != NULL ? shutdown_pause_file : NULL,
				  ready_fd >= 0 ? "--test-shutdown-cancel-ready-fd" : NULL,
				  ready_fd >= 0 ? ready_fd_text : NULL,
				  (char *) NULL);
		else if (enable_forkmeta_bp)
			execl(daemon_path, daemon_path, "--endpoint", endpoint, "--store", store_dir,
				  "--page-size", "8192", "--segment-size", "32768",
				  "--nshards", "1", "--flush-pages", "1", "--compact-layers", "100",
				  "--segment-gc", "1", "--forkmeta-high-water-bytes", "180",
				  "--forkmeta-catch-up-bytes", "20",
				  "--test-maintenance-pause-file", pause_file,
				  (char *) NULL);
		else
			execl(daemon_path, daemon_path, "--endpoint", endpoint, "--store", store_dir,
				  "--page-size", "8192", "--segment-size", "32768",
				  "--nshards", "1", "--flush-pages", "1", "--compact-layers", "100",
				  "--segment-gc", "1", "--test-maintenance-pause-file", pause_file,
				  (char *) NULL);
		_exit(127);
	}
	return pid;
}

static void
test_page_backpressure_and_shutdown_cancel(const char *daemon_path)
{
	char		endpoint[256], store_dir[256], pause_file[256], shutdown_pause[256];
	const uint32_t ps = 8192, rel = 4242;
	pid_t		pid = -1;
	int			ready_pipe[2] = {-1, -1};
	CpgdClient	cl;
	PsChannel  *ch = (PsChannel *) calloc(1, sizeof(PsChannel));
	CpgdInspectSnapshot *snap = (CpgdInspectSnapshot *) calloc(1, sizeof(*snap));
	AsyncOp		pending;
	pthread_t	tid;

	snprintf(endpoint, sizeof(endpoint), "%s/bp.sock", test_root);
	snprintf(store_dir, sizeof(store_dir), "%s/bp-store", test_root);
	snprintf(pause_file, sizeof(pause_file), "%s/bp-pause", test_root);
	snprintf(shutdown_pause, sizeof(shutdown_pause), "%s/bp-shutdown-pause", test_root);
	cpgd_remove_endpoint_files(endpoint);
	unlink(pause_file);
	unlink(shutdown_pause);
	ps_test_remove_tree(store_dir);

	{
		int			pfd = open(pause_file, O_CREAT | O_EXCL | O_WRONLY, 0600);

		check(pfd >= 0, "creates maintenance pause file");
		if (pfd >= 0)
			close(pfd);
	}

	/* Phase 1: seed reclaimable segments with backpressure disabled */
	pid = spawn_daemon(daemon_path, endpoint, store_dir, pause_file, NULL, -1, -1, 0, 0);
	check(pid > 0 && wait_for_ready(endpoint), "seed daemon starts and becomes ready");
	cpgd_client_init(&cl);
	check(cpgd_client_connect(&cl, endpoint, ps, 0, 5000, NULL, NULL, NULL, 0) == 0,
		  "client connects to seed daemon");
	set_relation_key(ch, rel);
	ch->opcode = PS_OP_CREATE;
	check(cpgd_client_rpc(&cl, ch, 10000, NULL, NULL) == 0 && ch->status == PS_STATUS_OK,
		  "creates relation");
	for (uint32_t b = 0; b < 5; b++)
	{
		set_relation_key(ch, rel);
		ch->opcode = PS_OP_WRITEV;
		ch->blocknum = b;
		ch->nblocks = 1;
		fill_page(ch->data, ps, (unsigned char) (10 + b));
		check(cpgd_client_rpc(&cl, ch, 10000, NULL, NULL) == 0 && ch->status == PS_STATUS_OK,
			  "flushes seed page");
	}
	cpgd_client_close(&cl);
	kill(pid, SIGTERM);
	check(wait_for_exit(pid, 5000), "seed daemon exits cleanly");
	pid = -1;
	cpgd_remove_endpoint_files(endpoint);

	/* Phase 2: recover with page backpressure enabled and maintenance paused */
	check(pipe(ready_pipe) == 0, "creates shutdown-cancel ready pipe");
	{
		int			sfd = open(shutdown_pause, O_CREAT | O_EXCL | O_WRONLY, 0600);

		if (sfd >= 0)
			close(sfd);
	}
	pid = spawn_daemon(daemon_path, endpoint, store_dir, pause_file,
					   shutdown_pause, ready_pipe[1], ready_pipe[0], 1, 0);
	close(ready_pipe[1]);
	ready_pipe[1] = -1;
	check(pid > 0 && wait_for_ready(endpoint), "throttled daemon recovers and becomes ready");
	check(cpgd_client_connect(&cl, endpoint, ps, 0, 5000, NULL, NULL, NULL, 0) == 0,
		  "reader connects to throttled daemon");
	check(cpgd_client_inspect_snapshot(&cl, snap, 5000, NULL, NULL) == 0 &&
		  snap->page_backpressure.throttled != 0 &&
		  snap->page_backpressure.lag_bytes >= 32768,
		  "daemon enters page throttle on recovered debt");

	/* Launch a deferred write on a second connection */
	memset(&pending, 0, sizeof(pending));
	cpgd_client_init(&pending.client);
	pending.ch = (PsChannel *) calloc(1, sizeof(PsChannel));
	check(cpgd_client_connect(&pending.client, endpoint, ps, 0, 5000, NULL, NULL, NULL, 0) == 0,
		  "writer connects to throttled daemon");
	set_relation_key(pending.ch, rel);
	pending.ch->opcode = PS_OP_WRITEV;
	pending.ch->blocknum = 5;
	pending.ch->nblocks = 1;
	fill_page(pending.ch->data, ps, 77);
	check(pthread_create(&tid, NULL, run_async_op, &pending) == 0,
		  "launches deferred page write");
	sleep_ms(100);
	check(__atomic_load_n(&pending.done, __ATOMIC_ACQUIRE) == 0,
		  "write remains deferred while page backpressure is active");

	/* Reads on the first connection must still complete immediately */
	set_relation_key(ch, rel);
	ch->opcode = PS_OP_READV;
	ch->blocknum = 0;
	ch->nblocks = 1;
	check(cpgd_client_rpc(&cl, ch, 5000, NULL, NULL) == 0 &&
		  ch->status == PS_STATUS_OK && page_has_tag(ch->data, ps, 10),
		  "reads complete without blocking while another connection is backpressured");

	/* SIGTERM cancels the deferred write cleanly with PS_STATUS_ERROR */
	kill(pid, SIGTERM);
	check(wait_for_ready_byte(ready_pipe[0], 5000),
		  "daemon signals shutdown-cancellation seam for deferred write");
	unlink(shutdown_pause);
	pthread_join(tid, NULL);
	check(pending.rc == 0 && pending.ch->status == PS_STATUS_ERROR,
		  "shutdown cancels deferred write cleanly with PS_STATUS_ERROR");
	cpgd_client_close(&pending.client);
	cpgd_client_close(&cl);
	check(wait_for_exit(pid, 5000), "throttled daemon exits cleanly on SIGTERM");

	close(ready_pipe[0]);
	free(pending.ch);
	free(ch);
	free(snap);
	unlink(pause_file);
	unlink(shutdown_pause);
	cpgd_remove_endpoint_files(endpoint);
	ps_test_remove_tree(store_dir);
}

static void
test_admission_writer_does_not_block_reads(const char *daemon_path)
{
	char		endpoint[256], store[256], pause_file[256], ready_file[256];
	pid_t		pid = -1;
	int			marker;
	CpgdClient	reader;
	PsChannel  *rch = (PsChannel *) calloc(1, sizeof(PsChannel));
	AsyncOp		writer;
	pthread_t	tid;

	snprintf(endpoint, sizeof(endpoint), "%s/admission.sock", test_root);
	snprintf(store, sizeof(store), "%s/admission-store", test_root);
	snprintf(pause_file, sizeof(pause_file), "%s/admission-pause", test_root);
	snprintf(ready_file, sizeof(ready_file), "%s/admission-ready", test_root);
	cpgd_remove_endpoint_files(endpoint);

	pid = fork();
	if (pid == 0)
	{
		execl(daemon_path, daemon_path, "--endpoint", endpoint, "--store", store,
			  "--test-admission-pause-file", pause_file, ready_file, (char *) NULL);
		_exit(127);
	}
	check(pid > 0 && wait_for_ready(endpoint), "admission test daemon starts");

	cpgd_client_init(&reader);
	memset(&writer, 0, sizeof(writer));
	cpgd_client_init(&writer.client);
	writer.ch = (PsChannel *) calloc(1, sizeof(PsChannel));
	check(cpgd_client_connect(&reader, endpoint, 8192, 0, 5000, NULL, NULL, NULL, 0) == 0 &&
		  cpgd_client_connect(&writer.client, endpoint, 8192, 0, 5000, NULL, NULL, NULL, 0) == 0,
		  "admission test connects reader and writer");

	marker = open(pause_file, O_CREAT | O_WRONLY, 0600);
	check(marker >= 0, "admission test creates pause file");
	if (marker >= 0)
		close(marker);
	for (int i = 0; i < 5000 && access(ready_file, F_OK) != 0; i++)
		sleep_ms(1);
	check(access(ready_file, F_OK) == 0, "maintenance holds admission writer gate");

	set_relation_key(writer.ch, 7777);
	writer.ch->opcode = PS_OP_CREATE;
	check(pthread_create(&tid, NULL, run_async_op, &writer) == 0,
		  "launches mutation while admission writer is held");
	sleep_ms(100);
	check(__atomic_load_n(&writer.done, __ATOMIC_ACQUIRE) == 0,
		  "mutation waits for admission writer");

	set_relation_key(rch, 7777);
	rch->opcode = PS_OP_EXISTS;
	check(cpgd_client_rpc(&reader, rch, 5000, NULL, NULL) == 0 &&
		  rch->status == PS_STATUS_OK,
		  "read completes while earlier mutation waits on admission");

	unlink(pause_file);
	pthread_join(tid, NULL);
	check(writer.rc == 0 && writer.ch->status == PS_STATUS_OK,
		  "deferred mutation completes after admission is released");

	cpgd_client_close(&reader);
	cpgd_client_close(&writer.client);
	free(writer.ch);
	free(rch);
	kill(pid, SIGTERM);
	check(wait_for_exit(pid, 5000), "admission test daemon exits cleanly");
	unlink(pause_file);
	unlink(ready_file);
	cpgd_remove_endpoint_files(endpoint);
	ps_test_remove_tree(store);
}

int
main(int argc, char **argv)
{
	if (argc != 2 && argc != 3)
	{
		fprintf(stderr, "usage: %s <path-to-cpgd>\n", argv[0]);
		return 2;
	}
	ps_test_mkdtemp(test_root, sizeof(test_root));
	test_page_backpressure_and_shutdown_cancel(argv[1]);
	test_admission_writer_does_not_block_reads(argv[1]);
	ps_test_remove_tree(test_root);
	fprintf(stderr, "%d checks, %d failures\n", checks, failed);
	return failed != 0;
}
