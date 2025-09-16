#include "rwlock.h"
#include <pthread.h>
#include <stdlib.h>
#include <stdbool.h>

struct rwlock {
    pthread_mutex_t lock;
    pthread_cond_t readers_cv;
    pthread_cond_t writers_cv;
    int active_readers;
    int waiting_readers;
    int active_writers;
    int waiting_writers;
    PRIORITY priority;
    int n;
    int readers_since_writer;
};

rwlock_t *rwlock_new(PRIORITY p, uint32_t n) {
    rwlock_t *rw = malloc(sizeof(rwlock_t));
    if (!rw) {
        return NULL;
    }

    if (pthread_mutex_init(&rw->lock, NULL) != 0) {
        free(rw);
        return NULL;
    }

    if (pthread_cond_init(&rw->readers_cv, NULL) != 0) {
        pthread_mutex_destroy(&rw->lock);
        free(rw);
        return NULL;
    }

    if (pthread_cond_init(&rw->writers_cv, NULL) != 0) {
        pthread_cond_destroy(&rw->readers_cv);
        pthread_mutex_destroy(&rw->lock);
        free(rw);
        return NULL;
    }

    rw->active_readers = 0;
    rw->waiting_readers = 0;
    rw->active_writers = 0;
    rw->waiting_writers = 0;
    rw->priority = p;
    rw->n = n;
    rw->readers_since_writer = 0;

    return rw;
}

void rwlock_delete(rwlock_t **l) {
    if (!l || !*l) {
        return;
    }

    pthread_mutex_destroy(&(*l)->lock);
    pthread_cond_destroy(&(*l)->readers_cv);
    pthread_cond_destroy(&(*l)->writers_cv);
    free(*l);
    *l = NULL;
}

void reader_lock(rwlock_t *rw) {
    pthread_mutex_lock(&rw->lock);

    rw->waiting_readers++;
    while (rw->active_writers > 0 || (rw->priority == WRITERS && rw->waiting_writers > 0)
           || (rw->priority == N_WAY && rw->waiting_writers > 0
               && rw->readers_since_writer >= rw->n)) {
        pthread_cond_wait(&rw->readers_cv, &rw->lock);
    }

    rw->waiting_readers--;
    rw->active_readers++;
    if (rw->active_writers == 0) {
        rw->readers_since_writer++;
    }

    pthread_mutex_unlock(&rw->lock);
}

void reader_unlock(rwlock_t *rw) {
    pthread_mutex_lock(&rw->lock);

    rw->active_readers--;

    if (rw->active_readers == 0) {
        if (rw->waiting_writers > 0) {
            pthread_cond_signal(&rw->writers_cv);
        }
    }

    pthread_mutex_unlock(&rw->lock);
}

void writer_lock(rwlock_t *rw) {
    pthread_mutex_lock(&rw->lock);

    rw->waiting_writers++;

    while (
        rw->active_readers > 0 || rw->active_writers > 0
        || (rw->priority == READERS && rw->waiting_readers > 0)
        || (rw->priority == N_WAY && rw->readers_since_writer < rw->n && rw->waiting_readers > 0)) {
        pthread_cond_wait(&rw->writers_cv, &rw->lock);
    }

    rw->waiting_writers--;
    rw->active_writers++;
    rw->readers_since_writer = 0;

    pthread_mutex_unlock(&rw->lock);
}

void writer_unlock(rwlock_t *rw) {
    pthread_mutex_lock(&rw->lock);

    rw->active_writers--;

    switch (rw->priority) {
    case READERS:
        if (rw->waiting_readers > 0) {
            pthread_cond_broadcast(&rw->readers_cv);
        } else if (rw->waiting_writers > 0) {
            pthread_cond_signal(&rw->writers_cv);
        }
        break;

    case WRITERS:
        if (rw->waiting_writers > 0) {
            pthread_cond_signal(&rw->writers_cv);
        } else {
            pthread_cond_broadcast(&rw->readers_cv);
        }
        break;

    case N_WAY:
        if (rw->readers_since_writer < rw->n && rw->waiting_readers > 0) {
            pthread_cond_broadcast(&rw->readers_cv);
        } else if (rw->waiting_writers > 0) {
            pthread_cond_signal(&rw->writers_cv);
        } else {
            pthread_cond_broadcast(&rw->readers_cv);
        }
        break;
    }

    pthread_mutex_unlock(&rw->lock);
}
