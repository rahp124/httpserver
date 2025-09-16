#include <pthread.h>
#include <stdlib.h>
#include <stdbool.h>

typedef struct queue {
    void **buffer;
    int capacity;
    int size;
    int front;
    int rear;
    pthread_mutex_t lock;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} queue_t;

queue_t *queue_new(int size) {
    if (size <= 0) {
        return NULL;
    }

    queue_t *q = (queue_t *) malloc(sizeof(queue_t));
    if (!q) {
        return NULL;
    }

    q->buffer = (void **) malloc(sizeof(void *) * size);
    if (!q->buffer) {
        free(q);
        return NULL;
    }

    q->capacity = size;
    q->size = 0;
    q->front = 0;
    q->rear = 0;

    if (pthread_mutex_init(&q->lock, NULL) != 0) {
        free(q->buffer);
        free(q);
        return NULL;
    }
    if (pthread_cond_init(&q->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&q->lock);
        free(q->buffer);
        free(q);
        return NULL;
    }
    if (pthread_cond_init(&q->not_full, NULL) != 0) {
        pthread_cond_destroy(&q->not_empty);
        pthread_mutex_destroy(&q->lock);
        free(q->buffer);
        free(q);
        return NULL;
    }

    return q;
}

void queue_delete(queue_t **q) {
    if (q == NULL || *q == NULL) {
        return;
    }

    pthread_mutex_destroy(&(*q)->lock);
    pthread_cond_destroy(&(*q)->not_empty);
    pthread_cond_destroy(&(*q)->not_full);

    free((*q)->buffer);
    free(*q);
    *q = NULL;
}

bool queue_push(queue_t *q, void *elem) {
    if (q == NULL) {
        return false;
    }

    pthread_mutex_lock(&q->lock);

    while (q->size == q->capacity) {
        pthread_cond_wait(&q->not_full, &q->lock);
    }

    q->buffer[q->rear] = elem;
    q->rear = (q->rear + 1) % q->capacity;
    q->size++;

    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);

    return true;
}

bool queue_pop(queue_t *q, void **elem) {
    if (q == NULL || elem == NULL) {
        return false;
    }

    pthread_mutex_lock(&q->lock);

    while (q->size == 0) {
        pthread_cond_wait(&q->not_empty, &q->lock);
    }

    *elem = q->buffer[q->front];
    q->front = (q->front + 1) % q->capacity;
    q->size--;

    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);

    return true;
}
