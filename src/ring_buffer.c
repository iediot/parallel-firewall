// SPDX-License-Identifier: BSD-3-Clause

#include <stdlib.h>
#include <string.h>
#include <pthread.h>

#include "ring_buffer.h"

#define SET_ZERO(var) ((var) = 0)

static size_t rb_wrap(size_t pos, size_t cap, size_t amount)
{
	size_t v = pos + amount;

	return (v >= cap) ? (v - cap) : v;
}

static void rb_copy_in(so_ring_buffer_t *ring, size_t p, void *data, size_t n)
{
	size_t w = ring->cap - p;

	if (n <= w) {
		memmove((char *)ring->data + p, data, n);
		return;
	}
	memmove((char *)ring->data + p, data, w);
	memmove(ring->data, (char *)data + w, n - w);
}

static void rb_copy_out(so_ring_buffer_t *ring, size_t p, void *data, size_t n)
{
	size_t w = ring->cap - p;

	if (n <= w) {
		memmove(data, (char *)ring->data + p, n);
		return;
	}
	memmove(data, (char *)ring->data + p, w);
	memmove((char *)data + w, ring->data, n - w);
}

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	/* TODO: implement ring_buffer_init */
	void *ptr = malloc(cap);

	if (!ptr)
		return -1;

	struct {
		void *d;
		size_t c;
	} init = { ptr, cap };

	ring->cap = init.c;
	ring->stop = 0;
	ring->read_pos = 0;
	ring->len = 0;
	ring->write_pos = 0;
	ring->data = init.d;

	pthread_mutex_init(&ring->mutex, NULL);
	pthread_cond_init(&ring->not_empty, NULL);
	pthread_cond_init(&ring->not_full, NULL);
	return 0;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: implement ring_buffer_enqueue */
	pthread_mutex_lock(&ring->mutex);

	while (1) {
		if (ring->stop) {
			pthread_mutex_unlock(&ring->mutex);
			return -1;
		}
		if (ring->len + size <= ring->cap)
			break;
		pthread_cond_wait(&ring->not_full, &ring->mutex);
	}

	rb_copy_in(ring, ring->write_pos, data, size);
	ring->write_pos = rb_wrap(ring->write_pos, ring->cap, size);
	ring->len += size;

	pthread_mutex_unlock(&ring->mutex);
	pthread_cond_signal(&ring->not_empty);
	return size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: Implement ring_buffer_dequeue */
	pthread_mutex_lock(&ring->mutex);

	while (1) {
		if (ring->stop && ring->len < size) {
			pthread_mutex_unlock(&ring->mutex);
			return 0;
		}
		if (ring->len >= size)
			break;
		pthread_cond_wait(&ring->not_empty, &ring->mutex);
	}

	rb_copy_out(ring, ring->read_pos, data, size);
	ring->read_pos = rb_wrap(ring->read_pos, ring->cap, size);
	ring->len -= size;

	pthread_mutex_unlock(&ring->mutex);
	pthread_cond_signal(&ring->not_full);
	return size;
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */
	ring->stop = 1;
	pthread_mutex_lock(&ring->mutex);
	pthread_cond_broadcast(&ring->not_full);
	pthread_cond_broadcast(&ring->not_empty);
	pthread_mutex_unlock(&ring->mutex);
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_destroy */
	free(ring->data);
	pthread_cond_destroy(&ring->not_full);
	pthread_cond_destroy(&ring->not_empty);
	pthread_mutex_destroy(&ring->mutex);
}
