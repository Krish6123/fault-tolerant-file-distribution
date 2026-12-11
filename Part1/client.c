/*
 * client.c - Client for the topic-based file distribution service.
 *
 * Usage: ./client <server_ip> <server_port> <topic> <output_dir>
 *   Connects, issues "GET <topic>", and writes every received file under
 *   output_dir/topic/.
 */
#include "common.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

static double timespec_diff_sec(struct timespec start, struct timespec end) {
    return (end.tv_sec - start.tv_sec) +
           (end.tv_nsec - start.tv_nsec) / 1e9;
}

/* mkdir -p equivalent for a simple two-level path (output_dir/topic). */
static int mkdir_p(const char *path) {
    char tmp[MAX_PATH_LEN];
    snprintf(tmp, sizeof(tmp), "%s", path);
    size_t len = strlen(tmp);
    if (len == 0) return -1;
    if (tmp[len - 1] == '/') tmp[len - 1] = '\0';

    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
            *p = '/';
        }
    }
    if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
    return 0;
}

int main(int argc, char *argv[]) {
    if (argc != 5) {
        fprintf(stderr, "Usage: %s <server_ip> <server_port> <topic> <output_dir>\n",
                argv[0]);
        return 1;
    }
    const char *server_ip = argv[1];
    int server_port = atoi(argv[2]);
    const char *topic = argv[3];
    const char *output_dir = argv[4];

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return 1; }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)server_port);
    if (inet_pton(AF_INET, server_ip, &addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server IP: %s\n", server_ip);
        return 1;
    }

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("connect");
        return 1;
    }

    char request[300];
    int rlen = snprintf(request, sizeof(request), "GET %s\n", topic);
    if (send_all(fd, request, (size_t)rlen) != 0) {
        perror("send");
        return 1;
    }

    bufio_t bio;
    bufio_init(&bio, fd);

    char line[MAX_LINE_LEN];
    if (bufio_read_line(&bio, line, sizeof(line)) < 0) {
        fprintf(stderr, "Server closed connection unexpectedly\n");
        return 1;
    }

    if (strncmp(line, "ERR", 3) == 0) {
        fprintf(stderr, "Server error: %s\n", line);
        return 1;
    }

    long nfiles = 0;
    if (sscanf(line, "OK %ld", &nfiles) != 1) {
        fprintf(stderr, "Unexpected response: %s\n", line);
        return 1;
    }

    char topic_dir[MAX_PATH_LEN];
    snprintf(topic_dir, sizeof(topic_dir), "%s/%s", output_dir, topic);
    if (mkdir_p(topic_dir) != 0) {
        perror("mkdir_p");
        return 1;
    }

    printf("Requesting topic \"%s\": server reports %ld file(s)\n", topic, nfiles);

    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    struct timespec w0, w1;                      /* wall-clock stamps, to aggregate across client machines */
    clock_gettime(CLOCK_REALTIME, &w0);

    long total_bytes = 0;
    long files_ok = 0;
    char iobuf[BUFIO_SIZE];

    for (long i = 0; i < nfiles; i++) {
        if (bufio_read_line(&bio, line, sizeof(line)) < 0) {
            fprintf(stderr, "Connection lost while expecting file %ld/%ld header\n",
                    i + 1, nfiles);
            break;
        }
        char fname[512];
        long long fsize = 0;
        if (sscanf(line, "FILE %511s %lld", fname, &fsize) != 2) {
            fprintf(stderr, "Malformed file header: %s\n", line);
            break;
        }

        char out_path[MAX_PATH_LEN + 512];
        snprintf(out_path, sizeof(out_path), "%s/%s", topic_dir, fname);
        int out_fd = open(out_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (out_fd < 0) {
            perror("open output file");
            break;
        }

        long long remaining = fsize;
        int write_error = 0;
        while (remaining > 0) {
            size_t chunk = remaining < (long long)sizeof(iobuf)
                               ? (size_t)remaining
                               : sizeof(iobuf);
            if (bufio_read_exact(&bio, iobuf, chunk) != 0) {
                fprintf(stderr, "Connection lost mid-file: %s\n", fname);
                write_error = 1;
                break;
            }
            ssize_t w = write(out_fd, iobuf, chunk);
            if (w < 0 || (size_t)w != chunk) {
                perror("write");
                write_error = 1;
                break;
            }
            remaining -= (long long)chunk;
        }
        close(out_fd);
        if (write_error) break;

        total_bytes += fsize;
        files_ok++;
    }

    /* Drain the trailing END marker if the transfer completed cleanly. */
    if (files_ok == nfiles) {
        bufio_read_line(&bio, line, sizeof(line));
    }

    clock_gettime(CLOCK_MONOTONIC, &t1);
    clock_gettime(CLOCK_REALTIME, &w1);
    close(fd);

    double elapsed = timespec_diff_sec(t0, t1);
    double rate_mbps = elapsed > 0 ? (total_bytes / elapsed) / (1024.0 * 1024.0) : 0.0;

    printf("Received %ld/%ld file(s), %ld bytes, in %.3f s (%.3f MB/s)\n",
           files_ok, nfiles, total_bytes, elapsed, rate_mbps);
    printf("STATS,topic=%s,files=%ld,bytes=%ld,seconds=%.6f,MBps=%.3f,start_epoch=%.6f,end_epoch=%.6f\n",
           topic, files_ok, total_bytes, elapsed, rate_mbps,
           (double)w0.tv_sec + w0.tv_nsec / 1e9, (double)w1.tv_sec + w1.tv_nsec / 1e9);

    return (files_ok == nfiles) ? 0 : 1;
}
