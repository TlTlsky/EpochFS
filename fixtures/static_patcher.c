#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static void print_usage(FILE *stream, const char *prog) {
    fprintf(
        stream,
        "Usage: %s <path> <payload> [--append] [--chunks <N>] [--fsync]\n"
        "\n"
        "Options:\n"
        "  --append       Open with O_APPEND instead of O_TRUNC\n"
        "  --chunks <N>   Write payload across N write() calls (N >= 1, default: 1)\n"
        "  --fsync        Call fsync(fd) before close()\n"
        "  -h, --help     Show this help message\n",
        prog
    );
}

static bool parse_positive_long(const char *s, long *out) {
    if (s == NULL || *s == '\0') {
        return false;
    }
    errno = 0;
    char *end = NULL;
    long val = strtol(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || val <= 0) {
        return false;
    }
    *out = val;
    return true;
}

static bool write_full(int fd, const char *buf, size_t len) {
    size_t offset = 0;
    while (offset < len) {
        ssize_t n = write(fd, buf + offset, len - offset);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (n == 0) {
            errno = EIO;
            return false;
        }
        offset += (size_t)n;
    }
    return true;
}

int main(int argc, char **argv) {
    const char *prog = (argc > 0 && argv[0] != NULL) ? argv[0] : "static_patcher";
    const char *path = NULL;
    const char *payload = NULL;
    bool append = false;
    bool do_fsync = false;
    long chunks = 1;
    bool end_of_flags = false;

    for (int i = 1; i < argc; i++) {
        const char *arg = argv[i];
        if (!end_of_flags && strcmp(arg, "--") == 0) {
            end_of_flags = true;
            continue;
        }
        if (!end_of_flags && (strcmp(arg, "-h") == 0 || strcmp(arg, "--help") == 0)) {
            print_usage(stdout, prog);
            return 0;
        }
        if (!end_of_flags && strcmp(arg, "--append") == 0) {
            append = true;
            continue;
        }
        if (!end_of_flags && strcmp(arg, "--fsync") == 0) {
            do_fsync = true;
            continue;
        }
        if (!end_of_flags && strcmp(arg, "--chunks") == 0) {
            if (i + 1 >= argc || !parse_positive_long(argv[i + 1], &chunks)) {
                fprintf(stderr, "error: --chunks requires a positive integer\n");
                print_usage(stderr, prog);
                return 2;
            }
            i++;
            continue;
        }
        if (!end_of_flags && strncmp(arg, "--chunks=", 9) == 0) {
            if (!parse_positive_long(arg + 9, &chunks)) {
                fprintf(stderr, "error: --chunks requires a positive integer\n");
                print_usage(stderr, prog);
                return 2;
            }
            continue;
        }
        if (!end_of_flags && arg[0] == '-' && arg[1] != '\0') {
            fprintf(stderr, "error: unknown option '%s'\n", arg);
            print_usage(stderr, prog);
            return 2;
        }
        if (path == NULL) {
            path = arg;
        } else if (payload == NULL) {
            payload = arg;
        } else {
            fprintf(stderr, "error: unexpected extra argument '%s'\n", arg);
            print_usage(stderr, prog);
            return 2;
        }
    }

    if (path == NULL || payload == NULL) {
        print_usage(stderr, prog);
        return 2;
    }

    int flags = O_WRONLY | O_CREAT | (append ? O_APPEND : O_TRUNC);
    int fd = open(path, flags, 0644);
    if (fd < 0) {
        perror("open");
        return 1;
    }

    size_t payload_len = strlen(payload);
    size_t n_chunks = (size_t)chunks;

    if (payload_len == 0) {
        for (size_t i = 0; i < n_chunks; i++) {
            ssize_t n = write(fd, "", 0);
            if (n < 0) {
                perror("write");
                close(fd);
                return 1;
            }
        }
    } else if (payload_len >= n_chunks) {
        size_t base = payload_len / n_chunks;
        size_t rem = payload_len % n_chunks;
        size_t offset = 0;
        for (size_t i = 0; i < n_chunks; i++) {
            size_t part_len = base + (i < rem ? 1 : 0);
            if (!write_full(fd, payload + offset, part_len)) {
                perror("write");
                close(fd);
                return 1;
            }
            offset += part_len;
        }
    } else {
        for (size_t i = 0; i < n_chunks; i++) {
            if (!write_full(fd, payload, payload_len)) {
                perror("write");
                close(fd);
                return 1;
            }
        }
    }

    if (do_fsync && fsync(fd) != 0) {
        perror("fsync");
        close(fd);
        return 1;
    }

    if (close(fd) != 0) {
        perror("close");
        return 1;
    }

    return 0;
}
