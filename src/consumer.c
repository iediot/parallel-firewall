// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"

static int g_out_fd;

static unsigned long g_dequeue_seq;
static unsigned long g_write_seq;
static pthread_mutex_t g_write_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_write_cond = PTHREAD_COND_INITIALIZER;
static so_consumer_ctx_t *g_contexts;

static inline void write_out_line(const char *buf, int len)
{
	write(g_out_fd, buf, len);
}

static inline unsigned long bump_and_get(unsigned long *v)
{
	unsigned long old = *v;
	*v = old + 1;
	return old;
}

static void *consumer_thread(void *arg)
{
	/* TODO: implement consumer thread */
	int one = 1;
	so_consumer_ctx_t *ctx = (so_consumer_ctx_t *)arg;

	char local_in[PKT_SZ];
	char local_out[256];
	ssize_t amount;
	unsigned long seq_acquired;

	for (;;) {
		pthread_mutex_lock(&g_write_mutex);
		amount = ring_buffer_dequeue(ctx->producer_rb, local_in, PKT_SZ);
		if (amount == 0) {
			pthread_mutex_unlock(&g_write_mutex);
			break;
		}
		seq_acquired = bump_and_get(&g_dequeue_seq);
		pthread_mutex_unlock(&g_write_mutex);

		struct so_packet_t *pkt = (struct so_packet_t *)local_in;
		so_action_t act = process_packet(pkt);
		unsigned long hval = packet_hash(pkt);
		unsigned long tstamp = pkt->hdr.timestamp;

		pthread_mutex_lock(&g_write_mutex);
		while (g_write_seq != seq_acquired)
			pthread_cond_wait(&g_write_cond, &g_write_mutex);

		int out_len = snprintf(
			local_out,
			sizeof(local_out),
			"%s %016lx %lu\n",
			RES_TO_STR(act),
			hval,
			tstamp);

		write_out_line(local_out, out_len);

		g_write_seq = g_write_seq + one;
		pthread_mutex_unlock(&g_write_mutex);
		pthread_cond_broadcast(&g_write_cond);
	}

	return NULL;
}

int create_consumers(pthread_t *tids,
		     int num_consumers,
		     struct so_ring_buffer_t *rb,
		     const char *out_filename)
{
	int rc;

	struct {
		unsigned long *a;
		unsigned long *b;
	} paired = { &g_dequeue_seq, &g_write_seq };

	*paired.a = 0ul;
	*paired.b = 0ul;

	{
		int fd = open(out_filename, O_WRONLY | O_CREAT | O_TRUNC, 0666);

		DIE(fd < 0, "open");
		g_out_fd = fd;
	}

	size_t ctx_bytes = num_consumers * sizeof(so_consumer_ctx_t);

	g_contexts = malloc(ctx_bytes);
	DIE(g_contexts == NULL, "malloc");

	for (int idx = 0; idx < num_consumers; idx++) {
		/* TODO: Launch consumer threads */
		memset(&g_contexts[idx], 0, sizeof(so_consumer_ctx_t));

		g_contexts[idx].producer_rb = rb;

		rc = pthread_create(&tids[idx], NULL, consumer_thread, &g_contexts[idx]);
		DIE(rc != 0, "pthread");
	}

	return num_consumers;
}
