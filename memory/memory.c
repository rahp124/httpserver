#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>

#define BUFFER_SIZE 4096

void read_line(int fd, char *buffer, size_t size) {
    size_t index = 0;
    char ch;

    while (index < size - 1) {
        if (read(fd, &ch, 1) != 1) {
            break;
        }
        if (ch == '\n') {
            break;
        }
        buffer[index++] = ch;
    }

    if (index == 0 || index >= size - 1) {
        fprintf(stderr, "Invalid Command\n");
        exit(1);
    }

    buffer[index] = '\0';
}

void process_get(const char *file_name) {
    struct stat file_stat;

    if (stat(file_name, &file_stat) == -1 || S_ISDIR(file_stat.st_mode)) {
        fprintf(stderr, "Invalid Command\n");
        exit(1);
    }

    int fd = open(file_name, O_RDONLY);
    if (fd < 0) {
        fprintf(stderr, "Invalid Command\n");
        exit(1);
    }

    char buffer[BUFFER_SIZE];
    ssize_t bytes_read;

    while ((bytes_read = read(fd, buffer, sizeof(buffer))) > 0) {
        if (write(STDOUT_FILENO, buffer, bytes_read) != bytes_read) {
            fprintf(stderr, "Invalid Command\n");
            close(fd);
            exit(1);
        }
    }

    if (bytes_read < 0) {
        fprintf(stderr, "Invalid Command\n");
        close(fd);
        exit(1);
    }

    close(fd);
}

void process_set(const char *file_name) {
    char length_buffer[BUFFER_SIZE];
    read_line(STDIN_FILENO, length_buffer, sizeof(length_buffer));

    size_t content_length = strtoul(length_buffer, NULL, 10);
    if (content_length == 0 && length_buffer[0] != '0') {
        fprintf(stderr, "Invalid Command\n");
        exit(1);
    }

    char *content = malloc(content_length);
    if (!content) {
        fprintf(stderr, "Memory allocation error\n");
        exit(1);
    }

    size_t total_read = 0;
    while (total_read < content_length) {
        ssize_t bytes_read = read(STDIN_FILENO, content + total_read, content_length - total_read);
        if (bytes_read <= 0) {
            fprintf(stderr, "Error reading content\n");
            free(content);
            exit(1);
        }
        total_read += bytes_read;
    }

    int fd = open(file_name, O_WRONLY | O_CREAT | O_TRUNC, S_IRUSR | S_IWUSR);
    if (fd < 0) {
        fprintf(stderr, "Invalid Command\n");
        free(content);
        exit(1);
    }

    if (write(fd, content, content_length) != (ssize_t) content_length) {
        fprintf(stderr, "Invalid Command\n");
        close(fd);
        free(content);
        exit(1);
    }

    free(content);
    close(fd);
    printf("OK\n");
}

int main(void) {
    char command[BUFFER_SIZE];
    char file_name[BUFFER_SIZE];

    read_line(STDIN_FILENO, command, sizeof(command));
    read_line(STDIN_FILENO, file_name, sizeof(file_name));

    if (strcmp(command, "get") == 0) {
        char extra_char;
        if (read(STDIN_FILENO, &extra_char, 1) > 0) {
            fprintf(stderr, "Invalid Command\n");
            exit(1);
        }
        process_get(file_name);
    } else if (strcmp(command, "set") == 0) {
        process_set(file_name);
    } else {
        fprintf(stderr, "Invalid Command\n");
        exit(1);
    }

    return 0;
}
