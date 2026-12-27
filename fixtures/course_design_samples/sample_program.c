/*
 * EpochFS 课程设计标准样本程序（C 版，验收用例 TC-CD-1）
 *
 * 用途：
 *   在普通 ext4 目录与 EpochFS 挂载目录（含带空格/中文路径）中分别编译运行，
 *   对比两侧标准输出与编译产物是否一致；同时模拟编辑器的两种保存方式：
 *     - inplace : 原地覆写（open O_WRONLY|O_CREAT|O_TRUNC -> write -> close）
 *     - atomic  : 先写临时文件 <output>.tmp.<pid> 并 fsync，再 rename 替换目标文件
 *   EpochFS 历史中对已存在文件执行 inplace 记为 Write（首次新建记为 Create），
 *   atomic 记为临时文件 Create + 目标文件 Rename。
 *
 * 编译：
 *   gcc -std=c11 -O2 -Wall -Wextra -o sample_program sample_program.c
 * 运行：
 *   ./sample_program --mode inplace --output out.txt
 *   ./sample_program --mode atomic  --output out.txt
 *
 * 标准输出与 sample_program.rs 完全一致（不包含文件路径、PID 等环境相关信息）：
 *   EpochFS TC-CD-1 sample program
 *   mode=<inplace|atomic>
 *   bytes=<payload length>
 *   fnv1a64=0x<16 位小写十六进制>
 */

#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define DEFAULT_TEXT "EpochFS-CourseDesign-Sample-v1\n"
#define DEFAULT_OUTPUT "sample_output.txt"

static const char *program_name = "sample_program";

static void print_usage(FILE *stream) {
    fprintf(stream,
            "Usage: %s [--mode <inplace|atomic>] [--output <path>] [--text <text>]\n"
            "\n"
            "Options:\n"
            "  -m, --mode <mode>     Save mode: inplace (default) or atomic (temp file + rename)\n"
            "  -o, --output <path>   Output file (default: " DEFAULT_OUTPUT ")\n"
            "  -t, --text <text>     Payload text (default: EpochFS-CourseDesign-Sample-v1 followed by a newline)\n"
            "  -h, --help            Show this help message\n"
            "\n"
            "Long options also accept the --option=value form.\n",
            program_name);
}

static uint64_t fnv1a64(const unsigned char *data, size_t len) {
    uint64_t hash = UINT64_C(14695981039346656037);
    for (size_t i = 0; i < len; i++) {
        hash ^= (uint64_t)data[i];
        hash *= UINT64_C(1099511628211);
    }
    return hash;
}

static bool write_all(int fd, const unsigned char *buf, size_t len) {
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

static int save_inplace(const char *path, const unsigned char *buf, size_t len) {
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        perror("open");
        return -1;
    }
    if (!write_all(fd, buf, len)) {
        perror("write");
        close(fd);
        return -1;
    }
    if (close(fd) != 0) {
        perror("close");
        return -1;
    }
    return 0;
}

static int save_atomic(const char *path, const unsigned char *buf, size_t len) {
    size_t tmp_len = strlen(path) + 64;
    char *tmp = (char *)malloc(tmp_len);
    if (tmp == NULL) {
        fprintf(stderr, "error: out of memory\n");
        return -1;
    }
    int used = snprintf(tmp, tmp_len, "%s.tmp.%ld", path, (long)getpid());
    if (used < 0 || (size_t)used >= tmp_len) {
        fprintf(stderr, "error: output path too long\n");
        free(tmp);
        return -1;
    }

    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        perror("open");
        free(tmp);
        return -1;
    }
    if (!write_all(fd, buf, len)) {
        perror("write");
        close(fd);
        unlink(tmp);
        free(tmp);
        return -1;
    }
    if (fsync(fd) != 0) {
        perror("fsync");
        close(fd);
        unlink(tmp);
        free(tmp);
        return -1;
    }
    if (close(fd) != 0) {
        perror("close");
        unlink(tmp);
        free(tmp);
        return -1;
    }
    if (rename(tmp, path) != 0) {
        perror("rename");
        unlink(tmp);
        free(tmp);
        return -1;
    }
    free(tmp);
    return 0;
}

int main(int argc, char **argv) {
    const char *mode = "inplace";
    const char *output = DEFAULT_OUTPUT;
    const char *text = DEFAULT_TEXT;

    for (int i = 1; i < argc; i++) {
        const char *arg = argv[i];
        if (strcmp(arg, "-h") == 0 || strcmp(arg, "--help") == 0) {
            print_usage(stdout);
            return 0;
        }
        if (strcmp(arg, "-m") == 0 || strcmp(arg, "--mode") == 0 ||
            strncmp(arg, "--mode=", 7) == 0) {
            const char *value = NULL;
            if (strncmp(arg, "--mode=", 7) == 0) {
                value = arg + 7;
            } else if (i + 1 < argc) {
                value = argv[++i];
            }
            if (value == NULL) {
                fprintf(stderr, "error: --mode requires a value\n");
                print_usage(stderr);
                return 2;
            }
            mode = value;
            continue;
        }
        if (strcmp(arg, "-o") == 0 || strcmp(arg, "--output") == 0 ||
            strncmp(arg, "--output=", 9) == 0) {
            const char *value = NULL;
            if (strncmp(arg, "--output=", 9) == 0) {
                value = arg + 9;
            } else if (i + 1 < argc) {
                value = argv[++i];
            }
            if (value == NULL || *value == '\0') {
                fprintf(stderr, "error: --output requires a non-empty value\n");
                print_usage(stderr);
                return 2;
            }
            output = value;
            continue;
        }
        if (strcmp(arg, "-t") == 0 || strcmp(arg, "--text") == 0 ||
            strncmp(arg, "--text=", 7) == 0) {
            const char *value = NULL;
            if (strncmp(arg, "--text=", 7) == 0) {
                value = arg + 7;
            } else if (i + 1 < argc) {
                value = argv[++i];
            }
            if (value == NULL) {
                fprintf(stderr, "error: --text requires a value\n");
                print_usage(stderr);
                return 2;
            }
            text = value;
            continue;
        }
        if (arg[0] == '-' && arg[1] != '\0') {
            fprintf(stderr, "error: unknown option '%s'\n", arg);
            print_usage(stderr);
            return 2;
        }
        fprintf(stderr, "error: unexpected argument '%s'\n", arg);
        print_usage(stderr);
        return 2;
    }

    bool atomic = false;
    if (strcmp(mode, "inplace") == 0) {
        atomic = false;
    } else if (strcmp(mode, "atomic") == 0) {
        atomic = true;
    } else {
        fprintf(stderr, "error: unknown mode '%s' (expected inplace or atomic)\n", mode);
        return 2;
    }

    const unsigned char *payload = (const unsigned char *)text;
    size_t payload_len = strlen(text);

    int rc = atomic ? save_atomic(output, payload, payload_len)
                    : save_inplace(output, payload, payload_len);
    if (rc != 0) {
        return 1;
    }

    printf("EpochFS TC-CD-1 sample program\n");
    printf("mode=%s\n", mode);
    printf("bytes=%zu\n", payload_len);
    printf("fnv1a64=0x%016" PRIx64 "\n", fnv1a64(payload, payload_len));
    return 0;
}
