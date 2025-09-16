#include "client_socket.h"
#include "iowrapper.h"
#include "listener_socket.h"
#include "prequest.h"
#include "a5protocol.h"

#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <time.h>

typedef struct cache_entry {
    char *key;
    char *host;
    int port;
    char *uri;
    char *response;
    size_t response_len;
    time_t timestamp;
    time_t last_access;
    struct cache_entry *next;
    struct cache_entry *prev;
} cache_entry_t;

typedef struct {
    cache_entry_t *head;
    cache_entry_t *tail;
    int capacity;
    int count;
    const char *policy;
} proxy_cache_t;

proxy_cache_t *global_cache = NULL;
Listener_Socket_t *listener = NULL;

void serve_client(int client_fd);
char *format_server_request(const char *uri, const char *host, int port);
char *build_cache_key(const char *host, int port, const char *uri);
void cache_init(int capacity, const char *policy);
void cache_cleanup(void);
cache_entry_t *cache_get(const char *host, int port, const char *uri);
void cache_put(const char *host, int port, const char *uri, char *response, size_t response_len);
void cache_remove_lru(void);
void cache_remove_fifo(void);
void cache_update_access(cache_entry_t *entry);
char *add_cached_header(const char *response, size_t *size);
void free_cache_entry(cache_entry_t *entry);

int main(int argc, char *argv[]) {
    if (argc != 4) {
        fprintf(stderr, "Invalid Argument\n");
        return EXIT_FAILURE;
    }

    char *endptr;
    int port = strtol(argv[1], &endptr, 10);
    if (*endptr != '\0' || port < 1 || port > 65535) {
        fprintf(stderr, "Invalid Argument\n");
        return EXIT_FAILURE;
    }

    const char *mode = argv[2];
    if (strcmp(mode, "FIFO") != 0 && strcmp(mode, "LRU") != 0) {
        fprintf(stderr, "Invalid Argument\n");
        return EXIT_FAILURE;
    }

    int cache_size = strtol(argv[3], &endptr, 10);
    if (*endptr != '\0' || cache_size < 0 || cache_size > 1024) {
        fprintf(stderr, "Invalid Argument\n");
        return EXIT_FAILURE;
    }

    if (cache_size > 0) {
        cache_init(cache_size, mode);
    }

    listener = ls_new(port);
    if (!listener) {
        fprintf(stderr, "Failed to create listener socket on port %d\n", port);
        cache_cleanup();
        return EXIT_FAILURE;
    }

    while (1) {
        int client_fd = ls_accept(listener);
        if (client_fd > 0) {
            serve_client(client_fd);
        }
    }

    cache_cleanup();
    ls_delete(&listener);
    return EXIT_SUCCESS;
}

void serve_client(int client_fd) {
    Prequest_t *preq = prequest_new(client_fd);
    if (!preq) {
        close(client_fd);
        return;
    }

    char *host = prequest_get_host(preq);
    int port = prequest_get_port(preq);
    char *uri = prequest_get_uri(preq);

    cache_entry_t *entry = NULL;
    if (global_cache && global_cache->capacity > 0) {
        entry = cache_get(host, port, uri);
    }

    if (entry) {
        size_t response_size = entry->response_len;
        char *cached_response = add_cached_header(entry->response, &response_size);

        if (cached_response) {
            write_n_bytes(client_fd, cached_response, response_size);
            free(cached_response);
        } else {
            write_n_bytes(client_fd, entry->response, entry->response_len);
        }
    } else {
        int server_fd = cs_new(host, port);
        if (server_fd < 0) {
            prequest_delete(&preq);
            close(client_fd);
            return;
        }

        char *request = format_server_request(uri, host, port);
        if (!request) {
            close(server_fd);
            prequest_delete(&preq);
            close(client_fd);
            return;
        }

        write_n_bytes(server_fd, request, strlen(request));
        free(request);

        char buffer[4096];
        char *response = NULL;
        size_t total_size = 0;
        ssize_t bytes_read;

        while ((bytes_read = read_n_bytes(server_fd, buffer, sizeof(buffer))) > 0) {
            char *new_response = realloc(response, total_size + bytes_read);
            if (!new_response) {
                free(response);
                close(server_fd);
                prequest_delete(&preq);
                close(client_fd);
                return;
            }

            response = new_response;
            memcpy(response + total_size, buffer, bytes_read);
            total_size += bytes_read;
        }

        close(server_fd);

        if (response && total_size > 0) {
            write_n_bytes(client_fd, response, total_size);

            if (global_cache && global_cache->capacity > 0 && total_size <= MAX_CACHE_ENTRY) {
                cache_put(host, port, uri, response, total_size);
            } else {
                free(response);
            }
        }
    }

    prequest_delete(&preq);
    close(client_fd);
}

char *format_server_request(const char *uri, const char *host, int port) {
    const char *format_with_port = "GET /%s HTTP/1.1\r\n"
                                   "Host: %s:%d\r\n"
                                   "Connection: close\r\n\r\n";

    const char *format_default = "GET /%s HTTP/1.1\r\n"
                                 "Host: %s\r\n"
                                 "Connection: close\r\n\r\n";

    if (uri[0] == '/')
        uri++;

    size_t len;
    if (port == 80) {
        len = snprintf(NULL, 0, format_default, uri, host) + 1;
    } else {
        len = snprintf(NULL, 0, format_with_port, uri, host, port) + 1;
    }

    char *request = malloc(len);
    if (!request)
        return NULL;

    if (port == 80) {
        snprintf(request, len, format_default, uri, host);
    } else {
        snprintf(request, len, format_with_port, uri, host, port);
    }

    return request;
}

char *build_cache_key(const char *host, int port, const char *uri) {
    size_t key_len = strlen(host) + strlen(uri) + 20;
    char *key = malloc(key_len);
    if (!key)
        return NULL;

    snprintf(key, key_len, "%s:%d%s", host, port, uri);
    return key;
}

void cache_init(int capacity, const char *policy) {
    global_cache = malloc(sizeof(proxy_cache_t));
    if (!global_cache)
        return;

    global_cache->head = NULL;
    global_cache->tail = NULL;
    global_cache->capacity = capacity;
    global_cache->count = 0;
    global_cache->policy = policy;
}

void cache_cleanup(void) {
    if (!global_cache)
        return;

    cache_entry_t *current = global_cache->head;
    while (current) {
        cache_entry_t *next = current->next;
        free_cache_entry(current);
        current = next;
    }

    free(global_cache);
    global_cache = NULL;
}

cache_entry_t *cache_get(const char *host, int port, const char *uri) {
    if (!global_cache || !global_cache->head)
        return NULL;

    cache_entry_t *current = global_cache->head;

    while (current) {
        if (current->port == port && strcmp(current->host, host) == 0
            && strcmp(current->uri, uri) == 0) {

            current->last_access = time(NULL);

            if (strcmp(global_cache->policy, "LRU") == 0) {
                cache_update_access(current);
            }

            return current;
        }
        current = current->next;
    }

    return NULL;
}

void cache_put(const char *host, int port, const char *uri, char *response, size_t response_len) {
    if (!global_cache)
        return;

    cache_entry_t *existing = cache_get(host, port, uri);
    if (existing) {
        free(existing->response);
        existing->response = response;
        existing->response_len = response_len;
        existing->last_access = time(NULL);
        return;
    }

    if (global_cache->count >= global_cache->capacity) {
        if (strcmp(global_cache->policy, "FIFO") == 0) {
            cache_remove_fifo();
        } else {
            cache_remove_lru();
        }
    }

    cache_entry_t *entry = malloc(sizeof(cache_entry_t));
    if (!entry) {
        free(response);
        return;
    }

    entry->host = strdup(host);
    entry->port = port;
    entry->uri = strdup(uri);
    entry->key = build_cache_key(host, port, uri);
    entry->response = response;
    entry->response_len = response_len;
    entry->timestamp = time(NULL);
    entry->last_access = time(NULL);

    if (!entry->host || !entry->uri || !entry->key) {
        free_cache_entry(entry);
        return;
    }

    entry->next = global_cache->head;
    entry->prev = NULL;

    if (global_cache->head) {
        global_cache->head->prev = entry;
    } else {
        global_cache->tail = entry;
    }

    global_cache->head = entry;
    global_cache->count++;
}

void cache_remove_lru(void) {
    if (!global_cache || !global_cache->tail)
        return;

    cache_entry_t *to_remove = global_cache->tail;

    global_cache->tail = to_remove->prev;

    if (global_cache->tail) {
        global_cache->tail->next = NULL;
    } else {
        global_cache->head = NULL;
    }

    free_cache_entry(to_remove);
    global_cache->count--;
}

void cache_remove_fifo(void) {
    if (!global_cache || !global_cache->tail)
        return;

    cache_entry_t *to_remove = global_cache->tail;

    global_cache->tail = to_remove->prev;

    if (global_cache->tail) {
        global_cache->tail->next = NULL;
    } else {
        global_cache->head = NULL;
    }

    free_cache_entry(to_remove);
    global_cache->count--;
}

void cache_update_access(cache_entry_t *entry) {
    if (!global_cache || !entry || entry == global_cache->head)
        return;

    if (entry->prev) {
        entry->prev->next = entry->next;
    }

    if (entry->next) {
        entry->next->prev = entry->prev;
    } else {
        global_cache->tail = entry->prev;
    }

    entry->next = global_cache->head;
    entry->prev = NULL;
    global_cache->head->prev = entry;
    global_cache->head = entry;
}

char *add_cached_header(const char *response, size_t *size) {
    const char *header_end = strstr(response, "\r\n\r\n");
    if (!header_end)
        return NULL;

    size_t header_pos = header_end - response;
    size_t header_len = strlen(CACHED_HEADER) + 2;
    size_t new_size = *size + header_len;

    char *result = malloc(new_size);
    if (!result)
        return NULL;

    memcpy(result, response, header_pos);

    memcpy(result + header_pos, "\r\n", 2);
    memcpy(result + header_pos + 2, CACHED_HEADER, strlen(CACHED_HEADER));

    memcpy(result + header_pos + 2 + strlen(CACHED_HEADER), header_end, *size - header_pos);

    *size = new_size;
    return result;
}

void free_cache_entry(cache_entry_t *entry) {
    if (!entry)
        return;

    free(entry->key);
    free(entry->host);
    free(entry->uri);
    free(entry->response);
    free(entry);
}
