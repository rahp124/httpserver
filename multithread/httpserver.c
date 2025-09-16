#include "listener_socket.h"
#include "connection.h"
#include "response.h"
#include "request.h"
#include "queue.h"
#include "rwlock.h"

#include <err.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <getopt.h>

#include <sys/stat.h>

typedef struct {
    int thread_id;
    queue_t *request_queue;
    pthread_mutex_t *log_mutex;
} thread_args_t;

rwlock_t **uri_locks = NULL;
size_t uri_locks_size = 1024;
pthread_mutex_t log_mutex;

void *worker_thread(void *arg);
void handle_connection(int connfd, pthread_mutex_t *log_mutex);
void handle_get(conn_t *conn, pthread_mutex_t *log_mutex);
void handle_put(conn_t *conn, pthread_mutex_t *log_mutex);
void handle_unsupported(conn_t *conn, pthread_mutex_t *log_mutex);
void log_request(const char *type, const char *uri, int status_code, const char *request_id,
    pthread_mutex_t *log_mutex);
unsigned int hash_uri(const char *uri);

volatile sig_atomic_t keep_running = 1;

void handle_signal(int sig) {
    if (sig == SIGTERM || sig == SIGINT) {
        keep_running = 0;
    }
}

int main(int argc, char **argv) {
    int num_threads = 4;
    int opt;
    while ((opt = getopt(argc, argv, "t:")) != -1) {
        switch (opt) {
        case 't':
            num_threads = atoi(optarg);
            if (num_threads <= 0) {
                warnx("invalid thread count: %s", optarg);
                return EXIT_FAILURE;
            }
            break;
        default: fprintf(stderr, "usage: %s [-t threads] <port>\n", argv[0]); return EXIT_FAILURE;
        }
    }
    if (optind >= argc) {
        warnx("wrong arguments: %s port_num", argv[0]);
        fprintf(stderr, "usage: %s [-t threads] <port>\n", argv[0]);
        return EXIT_FAILURE;
    }

    char *endptr = NULL;
    size_t port = (size_t) strtoull(argv[optind], &endptr, 10);
    if (endptr && *endptr != '\0') {
        warnx("invalid port number: %s", argv[optind]);
        return EXIT_FAILURE;
    }
    if (pthread_mutex_init(&log_mutex, NULL) != 0) {
        warnx("Failed to initialize log mutex");
        return EXIT_FAILURE;
    }
    uri_locks = calloc(uri_locks_size, sizeof(rwlock_t *));
    if (!uri_locks) {
        warnx("Failed to allocate URI locks");
        return EXIT_FAILURE;
    }
    for (size_t i = 0; i < uri_locks_size; i++) {
        uri_locks[i] = rwlock_new(WRITERS, 0);
        if (!uri_locks[i]) {
            warnx("Failed to initialize URI lock %zu", i);
            for (size_t j = 0; j < i; j++) {
                rwlock_delete(&uri_locks[j]);
            }
            free(uri_locks);
            return EXIT_FAILURE;
        }
    }

    queue_t *request_queue = queue_new(num_threads * 2);
    if (!request_queue) {
        warnx("Failed to create request queue");
        for (size_t i = 0; i < uri_locks_size; i++) {
            rwlock_delete(&uri_locks[i]);
        }
        free(uri_locks);
        return EXIT_FAILURE;
    }
    pthread_t *workers = calloc(num_threads, sizeof(pthread_t));
    thread_args_t *thread_args = calloc(num_threads, sizeof(thread_args_t));

    if (!workers || !thread_args) {
        warnx("Failed to allocate memory for threads");
        for (size_t i = 0; i < uri_locks_size; i++) {
            rwlock_delete(&uri_locks[i]);
        }
        free(uri_locks);
        return EXIT_FAILURE;
    }

    for (int i = 0; i < num_threads; i++) {
        thread_args[i].thread_id = i;
        thread_args[i].request_queue = request_queue;
        thread_args[i].log_mutex = &log_mutex;

        if (pthread_create(&workers[i], NULL, worker_thread, &thread_args[i]) != 0) {
            warnx("Failed to create worker thread %d", i);
            for (size_t i = 0; i < uri_locks_size; i++) {
                rwlock_delete(&uri_locks[i]);
            }
            free(uri_locks);
            return EXIT_FAILURE;
        }
    }
    signal(SIGPIPE, SIG_IGN);
    signal(SIGTERM, handle_signal);
    signal(SIGINT, handle_signal);
    Listener_Socket_t *sock = ls_new(port);
    if (!sock) {
        warnx("cannot open socket");
        for (size_t i = 0; i < uri_locks_size; i++) {
            rwlock_delete(&uri_locks[i]);
        }
        free(uri_locks);
        return EXIT_FAILURE;
    }

    while (keep_running) {
        int connfd = ls_accept(sock);
        if (connfd < 0) {
            if (errno == EINTR) {
                continue;
            }
            warnx("failed to accept connection");
            continue;
        }
        int *conn_ptr = malloc(sizeof(int));
        if (!conn_ptr) {
            warnx("Failed to allocate memory for connection");
            close(connfd);
            continue;
        }
        *conn_ptr = connfd;
        while (!queue_push(request_queue, conn_ptr) && keep_running) {
            usleep(1000);
        }

        if (!keep_running) {
            free(conn_ptr);
            close(connfd);
            break;
        }
    }
    for (int i = 0; i < num_threads; i++) {
        int *sentinel = NULL;
        queue_push(request_queue, sentinel);
    }
    for (int i = 0; i < num_threads; i++) {
        pthread_join(workers[i], NULL);
    }
    free(workers);
    free(thread_args);
    queue_delete(&request_queue);
    for (size_t i = 0; i < uri_locks_size; i++) {
        rwlock_delete(&uri_locks[i]);
    }
    free(uri_locks);

    pthread_mutex_destroy(&log_mutex);
    ls_delete(&sock);

    return EXIT_SUCCESS;
}

void *worker_thread(void *arg) {
    thread_args_t *thread_args = (thread_args_t *) arg;
    queue_t *request_queue = thread_args->request_queue;
    pthread_mutex_t *log_mutex = thread_args->log_mutex;
    while (keep_running) {
        void *elem = NULL;
        bool success = queue_pop(request_queue, &elem);

        if (!success || elem == NULL) {
            if (elem == NULL) {
                break;
            }
            continue;
        }
        int connfd = *(int *) elem;
        free(elem);
        handle_connection(connfd, log_mutex);
        close(connfd);
    }

    return NULL;
}

void handle_connection(int connfd, pthread_mutex_t *log_mutex) {
    conn_t *conn = conn_new(connfd);
    if (!conn) {
        return;
    }
    const Response_t *res = conn_parse(conn);
    if (res != NULL) {
        const Request_t *req = conn_get_request(conn);
        char *uri = conn_get_uri(conn);
        char *request_id = conn_get_header(conn, "Request-Id");
        if (request_id == NULL) {
            request_id = "0";
        }
        if (req != NULL) {
            const char *type_str = request_get_str(req);
            if (type_str != NULL) {
                log_request(type_str, uri, response_get_code(res), request_id, log_mutex);
            } else {
                log_request("UNKNOWN", uri, response_get_code(res), request_id, log_mutex);
            }
        } else {
            log_request("UNKNOWN", uri, response_get_code(res), request_id, log_mutex);
        }
        conn_send_response(conn, res);
    } else {
        const Request_t *req = conn_get_request(conn);

        if (req == &REQUEST_GET) {
            handle_get(conn, log_mutex);
        } else if (req == &REQUEST_PUT) {
            handle_put(conn, log_mutex);
        } else {
            handle_unsupported(conn, log_mutex);
        }
    }

    conn_delete(&conn);
}

void handle_get(conn_t *conn, pthread_mutex_t *log_mutex) {
    char *uri = conn_get_uri(conn);
    char *request_id = conn_get_header(conn, "Request-Id");
    if (request_id == NULL) {
        request_id = "0";
    }
    unsigned int hash = hash_uri(uri);
    rwlock_t *uri_lock = uri_locks[hash % uri_locks_size];
    reader_lock(uri_lock);

    const Response_t *res = NULL;
    struct stat st;
    if (stat(uri, &st) < 0) {
        if (errno == ENOENT) {
            res = &RESPONSE_NOT_FOUND;
            log_request("GET", uri, 404, request_id, log_mutex);
        } else if (errno == EACCES) {
            res = &RESPONSE_FORBIDDEN;
            log_request("GET", uri, 403, request_id, log_mutex);
        } else {
            res = &RESPONSE_INTERNAL_SERVER_ERROR;
            log_request("GET", uri, 500, request_id, log_mutex);
        }
        conn_send_response(conn, res);
        reader_unlock(uri_lock);
        return;
    }

    if (S_ISDIR(st.st_mode)) {
        res = &RESPONSE_FORBIDDEN;
        log_request("GET", uri, 403, request_id, log_mutex);
        conn_send_response(conn, res);
        reader_unlock(uri_lock);
        return;
    }

    int fd = open(uri, O_RDONLY);
    if (fd < 0) {
        if (errno == EACCES) {
            res = &RESPONSE_FORBIDDEN;
            log_request("GET", uri, 403, request_id, log_mutex);
        } else if (errno == ENOENT) {
            res = &RESPONSE_NOT_FOUND;
            log_request("GET", uri, 404, request_id, log_mutex);
        } else {
            res = &RESPONSE_INTERNAL_SERVER_ERROR;
            log_request("GET", uri, 500, request_id, log_mutex);
        }
        conn_send_response(conn, res);
        reader_unlock(uri_lock);
        return;
    }

    log_request("GET", uri, 200, request_id, log_mutex);
    res = conn_send_file(conn, fd, st.st_size);
    if (res != NULL) {
        log_request("GET", uri, response_get_code(res), request_id, log_mutex);
        conn_send_response(conn, res);
    }

    close(fd);
    reader_unlock(uri_lock);
}

void handle_put(conn_t *conn, pthread_mutex_t *log_mutex) {
    char *uri = conn_get_uri(conn);
    char *request_id = conn_get_header(conn, "Request-Id");
    if (request_id == NULL) {
        request_id = "0";
    }
    char temp_template[] = "/tmp/httpserver-XXXXXX";
    int temp_fd = mkstemp(temp_template);
    if (temp_fd < 0) {
        const Response_t *res = &RESPONSE_INTERNAL_SERVER_ERROR;
        log_request("PUT", uri, response_get_code(res), request_id, log_mutex);
        conn_send_response(conn, res);
        return;
    }
    const Response_t *res = conn_recv_file(conn, temp_fd);
    if (res != NULL) {
        close(temp_fd);
        unlink(temp_template);
        log_request("PUT", uri, response_get_code(res), request_id, log_mutex);
        conn_send_response(conn, res);
        return;
    }
    if (lseek(temp_fd, 0, SEEK_SET) < 0) {
        close(temp_fd);
        unlink(temp_template);
        res = &RESPONSE_INTERNAL_SERVER_ERROR;
        log_request("PUT", uri, response_get_code(res), request_id, log_mutex);
        conn_send_response(conn, res);
        return;
    }
    unsigned int hash = hash_uri(uri);
    rwlock_t *uri_lock = uri_locks[hash % uri_locks_size];
    writer_lock(uri_lock);

    bool existed = access(uri, F_OK) == 0;

    int fd = open(uri, O_CREAT | O_WRONLY | O_TRUNC, 0600);
    if (fd < 0) {
        if (errno == EACCES || errno == EISDIR || errno == ENOENT) {
            res = &RESPONSE_FORBIDDEN;
        } else {
            res = &RESPONSE_INTERNAL_SERVER_ERROR;
        }
        close(temp_fd);
        unlink(temp_template);
        writer_unlock(uri_lock);
        log_request("PUT", uri, response_get_code(res), request_id, log_mutex);
        conn_send_response(conn, res);
        return;
    }
    char buffer[8192];
    ssize_t bytes_read;
    bool copy_success = true;

    while ((bytes_read = read(temp_fd, buffer, sizeof(buffer))) > 0) {
        ssize_t bytes_written = 0;
        while (bytes_written < bytes_read) {
            ssize_t result = write(fd, buffer + bytes_written, bytes_read - bytes_written);
            if (result < 0) {
                copy_success = false;
                break;
            }
            bytes_written += result;
        }
        if (!copy_success)
            break;
    }

    close(fd);
    close(temp_fd);
    unlink(temp_template);

    if (!copy_success || bytes_read < 0) {
        res = &RESPONSE_INTERNAL_SERVER_ERROR;
    } else if (existed) {
        res = &RESPONSE_OK;
    } else {
        res = &RESPONSE_CREATED;
    }

    log_request("PUT", uri, response_get_code(res), request_id, log_mutex);
    conn_send_response(conn, res);
    writer_unlock(uri_lock);
}

void handle_unsupported(conn_t *conn, pthread_mutex_t *log_mutex) {
    char *uri = conn_get_uri(conn);
    char *request_id = conn_get_header(conn, "Request-Id");
    if (request_id == NULL) {
        request_id = "0";
    }
    const Request_t *req = conn_get_request(conn);
    const char *method = "UNSUPPORTED";
    if (req != NULL) {
        const char *type_str = request_get_str(req);
        if (type_str != NULL) {
            method = type_str;
        }
    }
    log_request(method, uri, 501, request_id, log_mutex);
    conn_send_response(conn, &RESPONSE_NOT_IMPLEMENTED);
}

void log_request(const char *type, const char *uri, int status_code, const char *request_id,
    pthread_mutex_t *log_mutex) {
    pthread_mutex_lock(log_mutex);
    fprintf(stderr, "%s,%s,%d,%s\n", type, uri, status_code, request_id);
    fflush(stderr);
    pthread_mutex_unlock(log_mutex);
}

unsigned int hash_uri(const char *uri) {
    unsigned int hash = 5381;
    int c;
    while ((c = *uri++)) {
        hash = ((hash << 5) + hash) + c;
    }
    return hash;
}
