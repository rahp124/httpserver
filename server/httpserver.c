
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <regex.h>
#include <ctype.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <errno.h>
#include "listener_socket.h"
#include "iowrapper.h"
#include "protocol.h"

#define BUFFER_SIZE        2048
#define MAX_MATCHES        8
#define MAX_URI_LENGTH     64
#define MAX_VERSION_LENGTH 16

#define OK_STATUS                    "200 OK"
#define CREATED_STATUS               "201 Created"
#define BAD_REQUEST_STATUS           "400 Bad Request"
#define FORBIDDEN_STATUS             "403 Forbidden"
#define NOT_FOUND_STATUS             "404 Not Found"
#define INTERNAL_ERROR_STATUS        "500 Internal Server Error"
#define NOT_IMPLEMENTED_STATUS       "501 Not Implemented"
#define VERSION_NOT_SUPPORTED_STATUS "505 Version Not Supported"

typedef struct {
    char method[9];
    char uri[MAX_URI_LENGTH];
    char version[MAX_VERSION_LENGTH];
    char *body;
    size_t content_length;
    int valid;
} http_request_t;

void handle_connection(int client_sock);
http_request_t parse_request(char *buffer);
void send_response(int client_sock, const char *status, const char *body, size_t body_length);
int handle_get(int client_sock, const char *uri);
int handle_put(int client_sock, const char *uri, const char *body, size_t content_length);
int validate_request_line(const char *method, const char *uri, const char *version);
ssize_t read_line(int fd, char *buffer, size_t size);
ssize_t read_http_request(int fd, char *buffer, size_t size);
ssize_t read_exact(int fd, char *buffer, size_t size);
ssize_t write_exact(int fd, const char *buffer, size_t size);

#define VALID_REQUEST       1
#define INVALID_METHOD      2
#define UNSUPPORTED_VERSION 3
#define INVALID_URI         4
#define INVALID_REQUEST     5

int str_to_upper(char *str) {
    if (!str)
        return 0;
    for (int i = 0; str[i]; i++) {
        str[i] = toupper(str[i]);
    }
    return 1;
}

void trim_whitespace(char *str) {
    if (!str)
        return;

    int len = strlen(str);
    while (len > 0 && isspace(str[len - 1])) {
        str[--len] = '\0';
    }

    char *start = str;
    while (*start && isspace(*start)) {
        start++;
    }

    if (start != str) {
        memmove(str, start, strlen(start) + 1);
    }
}

int validate_request_line(const char *method, const char *uri, const char *version) {
    if (!method || strlen(method) > 8) {
        return INVALID_METHOD;
    }
    char upper_method[9];
    size_t i;
    for (i = 0; method[i] && i < 8; i++) {
        upper_method[i] = toupper(method[i]);
    }
    upper_method[i] = '\0';
    if (strncmp(upper_method, "GET", 3) == 0) {
        if (upper_method[3] != '\0') {
            return INVALID_REQUEST;
        }
    }
    if (strcmp(upper_method, "GET") != 0 && strcmp(upper_method, "PUT") != 0) {
        return INVALID_METHOD;
    }
    if (strcmp(version, "HTTP/1.1") != 0) {
        if (strcmp(version, "HTTP/1.10") == 0) {
            return INVALID_URI;
        }
        return UNSUPPORTED_VERSION;
    }
    if (uri[0] != '/' || strlen(uri) >= MAX_URI_LENGTH) {
        return INVALID_URI;
    }

    return VALID_REQUEST;
}

ssize_t read_http_request(int fd, char *buffer, size_t size) {
    size_t total = 0;
    size_t state = 0;
    while (total < size - 1) {
        char c;
        ssize_t bytes_read = read(fd, &c, 1);
        if (bytes_read <= 0) {
            return total > 0 ? total : bytes_read;
        }

        buffer[total++] = c;
        if (c == '\r' && state == 0)
            state = 1;
        else if (c == '\n' && state == 1)
            state = 2;
        else if (c == '\r' && state == 2)
            state = 3;
        else if (c == '\n' && state == 3)
            break;
        else
            state = 0;
    }
    buffer[total] = '\0';
    return total;
}

ssize_t read_exact(int fd, char *buffer, size_t size) {
    size_t total = 0;
    while (total < size) {
        ssize_t bytes_read = read(fd, buffer + total, size - total);
        if (bytes_read <= 0) {
            return total > 0 ? total : bytes_read;
        }
        total += bytes_read;
    }
    return total;
}

ssize_t write_exact(int fd, const char *buffer, size_t size) {
    size_t total = 0;
    while (total < size) {
        ssize_t bytes_written = write(fd, buffer + total, size - total);
        if (bytes_written <= 0) {
            return total > 0 ? total : bytes_written;
        }
        total += bytes_written;
    }
    return total;
}

int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Invalid Port\n");
        return 1;
    }
    char *endptr;
    long port = strtol(argv[1], &endptr, 10);
    if (*endptr != '\0' || port < 1 || port > 65535) {
        fprintf(stderr, "Invalid Port\n");
        return 1;
    }
    Listener_Socket_t *sock = ls_new(port);
    if (sock == NULL) {
        fprintf(stderr, "Invalid Port\n");
        return 1;
    }
    while (1) {
        int client_sock = ls_accept(sock);
        if (client_sock < 0) {
            continue;
        }

        handle_connection(client_sock);
        close(client_sock);
    }

    ls_delete(&sock);
    return 0;
}

void handle_connection(int client_sock) {
    char buffer[BUFFER_SIZE];

    ssize_t bytes_read = read_http_request(client_sock, buffer, BUFFER_SIZE);
    if (bytes_read <= 0) {
        send_response(client_sock, BAD_REQUEST_STATUS, "Bad Request\n", 12);
        return;
    }

    http_request_t request = parse_request(buffer);

    int validation_result = validate_request_line(request.method, request.uri, request.version);
    if (validation_result != VALID_REQUEST) {
        switch (validation_result) {
        case INVALID_METHOD:
            send_response(client_sock, NOT_IMPLEMENTED_STATUS, "Not Implemented\n", 16);
            break;
        case UNSUPPORTED_VERSION:
            send_response(client_sock, VERSION_NOT_SUPPORTED_STATUS, "Version Not Supported\n", 22);
            break;
        case INVALID_URI:
        default: send_response(client_sock, BAD_REQUEST_STATUS, "Bad Request\n", 12); break;
        }
        return;
    }
    if (strcmp(request.method, "GET") == 0 && request.content_length > 0) {
        send_response(client_sock, BAD_REQUEST_STATUS, "Bad Request\n", 12);
        return;
    }

    if (strncmp(request.method, "GET", 3) == 0) {
        handle_get(client_sock, request.uri);
    } else if (strcmp(request.method, "PUT") == 0) {
        if (request.content_length == 0) {
            send_response(client_sock, BAD_REQUEST_STATUS, "Bad Request\n", 12);
            return;
        }

        char *body = malloc(request.content_length + 1);
        if (!body) {
            send_response(client_sock, INTERNAL_ERROR_STATUS, "Internal Server Error\n", 22);
            return;
        }

        ssize_t body_bytes = read_exact(client_sock, body, request.content_length);
        if (body_bytes != (ssize_t) request.content_length) {
            free(body);
            send_response(client_sock, BAD_REQUEST_STATUS, "Bad Request\n", 12);
            return;
        }

        body[request.content_length] = '\0';
        int result = handle_put(client_sock, request.uri, body, request.content_length);
        free(body);

        if (result != 0) {
            return;
        }
    } else {
        send_response(client_sock, NOT_IMPLEMENTED_STATUS, "Not Implemented\n", 16);
    }
}

http_request_t parse_request(char *buffer) {
    http_request_t request = { 0 };
    request.valid = 0;

    if (!buffer || !*buffer) {
        return request;
    }

    char *line_end = strstr(buffer, "\r\n");
    if (!line_end) {
        return request;
    }

    char request_line[BUFFER_SIZE];
    size_t line_length = line_end - buffer;
    if (line_length >= BUFFER_SIZE - 1) {
        return request;
    }

    strncpy(request_line, buffer, line_length);
    request_line[line_length] = '\0';

    if (sscanf(request_line, "%8[^ ] %63[^ ] %15[^ \r\n]", request.method, request.uri,
            request.version)
        != 3) {
        return request;
    }

    trim_whitespace(request.method);
    trim_whitespace(request.uri);
    trim_whitespace(request.version);
    str_to_upper(request.method);

    char *header_start = line_end + 2;
    char *header_line = strtok(header_start, "\r\n");

    while (header_line) {
        if (!strchr(header_line, ':')) {
            fprintf(stderr, "Invalid header: %s\n", header_line);
            return request;
        }

        char key[129], value[129];
        if (sscanf(header_line, "%128[^:]: %128[^\r\n]", key, value) != 2) {
            fprintf(stderr, "Malformed header: %s\n", header_line);
            return request;
        }

        trim_whitespace(key);
        trim_whitespace(value);

        if (strcasecmp(key, "Content-Length") == 0) {
            if (sscanf(value, "%zu", &request.content_length) != 1) {
                return request;
            }
        }

        header_line = strtok(NULL, "\r\n");
    }

    if (validate_request_line(request.method, request.uri, request.version) == VALID_REQUEST) {
        request.valid = 1;
    }

    return request;
}

void send_response(int client_sock, const char *status, const char *body, size_t body_length) {
    char response[BUFFER_SIZE];
    int response_length = snprintf(response, BUFFER_SIZE,
        "HTTP/1.1 %s\r\nContent-Length: %zu\r\n\r\n%s", status, body_length, body);

    write_exact(client_sock, response, response_length);
}

int handle_get(int client_sock, const char *uri) {
    const char *filename = uri + 1;
    if (strstr(filename, "..") != NULL) {
        send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
        return -1;
    }
    struct stat st;
    if (stat(filename, &st) < 0) {
        if (errno == EACCES) {
            send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
        } else {
            send_response(client_sock, NOT_FOUND_STATUS, "Not Found\n", 10);
        }
        return -1;
    }
    if (!S_ISREG(st.st_mode) || access(filename, R_OK) != 0) {
        send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
        return -1;
    }
    int fd = open(filename, O_RDONLY);
    if (fd < 0) {
        send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
        return -1;
    }
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode)) {
        close(fd);
        send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
        return -1;
    }
    char header[BUFFER_SIZE];
    int header_length = snprintf(
        header, BUFFER_SIZE, "HTTP/1.1 200 OK\r\nContent-Length: %ld\r\n\r\n", (long) st.st_size);

    if (write_exact(client_sock, header, header_length) != header_length) {
        close(fd);
        return -1;
    }
    char buffer[BUFFER_SIZE];
    ssize_t bytes_read;
    size_t total_bytes = 0;

    while ((bytes_read = read(fd, buffer, BUFFER_SIZE)) > 0) {
        if (write_exact(client_sock, buffer, bytes_read) != bytes_read) {
            close(fd);
            return -1;
        }
        total_bytes += bytes_read;
    }

    close(fd);

    if (total_bytes != (size_t) st.st_size || bytes_read < 0) {
        send_response(client_sock, INTERNAL_ERROR_STATUS, "Internal Server Error\n", 20);
        return -1;
    }

    return 0;
}

int handle_put(int client_sock, const char *uri, const char *body, size_t content_length) {
    const char *filename = uri + 1;
    if (strstr(filename, "..") != NULL) {
        send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
        return -1;
    }

    if (content_length == 0) {
        send_response(client_sock, BAD_REQUEST_STATUS, "Bad Request\n", 12);
        return -1;
    }
    char *parent_dir = strdup(filename);
    if (parent_dir != NULL) {
        char *last_slash = strrchr(parent_dir, '/');
        if (last_slash) {
            *last_slash = '\0';
            if (access(parent_dir, W_OK) != 0) {
                free(parent_dir);
                send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
                return -1;
            }
        }
        free(parent_dir);
    }
    int exists = access(filename, F_OK) == 0;
    if (exists) {
        if (access(filename, W_OK) != 0) {
            send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
            return -1;
        }
        struct stat st;
        if (stat(filename, &st) == 0 && !S_ISREG(st.st_mode)) {
            send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
            return -1;
        }
    }
    int fd = open(filename, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        send_response(client_sock, FORBIDDEN_STATUS, "Forbidden\n", 10);
        return -1;
    }
    ssize_t bytes_written = write_exact(fd, body, content_length);
    close(fd);
    if (bytes_written != (ssize_t) content_length) {
        unlink(filename);
        send_response(client_sock, INTERNAL_ERROR_STATUS, "Internal Server Error\n", 20);
        return -1;
    }
    if (exists) {
        send_response(client_sock, OK_STATUS, "OK\n", 3);
    } else {
        send_response(client_sock, CREATED_STATUS, "Created\n", 8);
    }

    return 0;
}
