/*
 * server.c - Topic-based file distribution server (Part I).
 *
 * Builds a single "server" executable satisfying the assignment's fixed
 * two-argument invocation, with threading mode selected by an optional
 * trailing flag/argument so that invocation still works unmodified:
 *
 *   ./server <port> <topics_root_dir>                    (multi-threaded, default)
 *   ./server <port> <topics_root_dir> --single-threaded  (sequential mode)
 *   ./server <port> <topics_root_dir> <max_concurrent>   (multi-threaded, custom thread cap)
 *
 * Multi-threaded mode: one worker thread per client connection, bounded by
 * a counting semaphore of size max_concurrent (default 20) so excess
 * clients simply wait in the kernel's listen backlog instead of spawning
 * unbounded threads.
 *
 * Single-threaded mode: the accept() loop itself serves each client to
 * completion before accepting the next - the Part I baseline used for the
 * single vs multi-threaded throughput comparison.
 */
#include "common.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define DEFAULT_MAX_CONCURRENT 20

static sem_t slot_sem; /* only used in multi-threaded mode */

typedef struct {
    int client_fd;
    char topics_root[MAX_PATH_LEN];
} client_args_t;

static double timespec_diff_sec(struct timespec start, struct timespec end) {
    return (end.tv_sec - start.tv_sec) +
           (end.tv_nsec - start.tv_nsec) / 1e9;
}

/* Shared request-handling logic for both modes: reads one "GET <topic>"
 * line, serves the topic, logs STATS. `tag` is just a log-line prefix
 * ("single" or a thread id string) so output from either mode is easy to
 * tell apart when both are run for the Part I comparison. */
static void handle_client(int client_fd, const char *topics_root, const char *tag) {
    bufio_t bio;
    bufio_init(&bio, client_fd);

    char line[MAX_LINE_LEN];
    if (bufio_read_line(&bio, line, sizeof(line)) < 0) {
        fprintf(stderr, "[server:%s] client disconnected before request\n", tag);
        return;
    }

    char cmd[16], topic[256];
    if (sscanf(line, "%15s %255s", cmd, topic) != 2 ||
        strcasecmp(cmd, "GET") != 0) {
        static const char msg[] = "ERR BAD_REQUEST\n";
        send_all(client_fd, msg, sizeof(msg) - 1);
        fprintf(stderr, "[server:%s] malformed request: \"%s\"\n", tag, line);
        return;
    }

    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    long bytes = serve_topic_request(client_fd, topics_root, topic);
    clock_gettime(CLOCK_MONOTONIC, &t1);

    double elapsed = timespec_diff_sec(t0, t1);
    if (bytes < 0) {
        fprintf(stderr, "[server:%s] topic \"%s\" not found or send error\n", tag, topic);
    } else {
        double rate_mbps = elapsed > 0 ? (bytes / elapsed) / (1024.0 * 1024.0) : 0.0;
        printf("STATS,mode=%s,topic=%s,bytes=%ld,seconds=%.6f,MBps=%.3f\n",
               tag, topic, bytes, elapsed, rate_mbps);
        fflush(stdout);
    }
}

static void *thread_main(void *arg_) {
    client_args_t *arg = (client_args_t *)arg_;
    int one = 1;
    setsockopt(arg->client_fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    char tag[32];
    snprintf(tag, sizeof(tag), "multi:%lu", (unsigned long)pthread_self());
    handle_client(arg->client_fd, arg->topics_root, tag);

    close(arg->client_fd);
    free(arg);
    sem_post(&slot_sem); /* release our concurrency slot */
    return NULL;
}

static int make_listen_socket(int port) {
    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) { perror("socket"); exit(1); }

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons((uint16_t)port);

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        exit(1);
    }
    if (listen(listen_fd, LISTEN_BACKLOG) < 0) {
        perror("listen");
        exit(1);
    }
    return listen_fd;
}

static void run_single_threaded(int listen_fd, const char *topics_root) {
    printf("[server] mode=single-threaded listening, topics_root=%s\n", topics_root);
    fflush(stdout);

    for (;;) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }
        int one = 1;
        setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &client_addr.sin_addr, ip, sizeof(ip));
        printf("[server:single] connection from %s:%d\n", ip, ntohs(client_addr.sin_port));
        fflush(stdout);

        /* Sequential: fully handle this client before accepting the next. */
        handle_client(client_fd, topics_root, "single");
        close(client_fd);
    }
}

static void run_multi_threaded(int listen_fd, const char *topics_root, int max_concurrent) {
    if (sem_init(&slot_sem, 0, (unsigned int)max_concurrent) != 0) {
        perror("sem_init");
        exit(1);
    }
    printf("[server] mode=multi-threaded listening, topics_root=%s, max_concurrent=%d\n",
           topics_root, max_concurrent);
    fflush(stdout);

    for (;;) {
        /* Block here once max_concurrent threads are active; extra
         * incoming connections simply queue in the kernel backlog. */
        sem_wait(&slot_sem);

        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd < 0) {
            if (errno == EINTR) { sem_post(&slot_sem); continue; }
            perror("accept");
            sem_post(&slot_sem);
            continue;
        }

        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &client_addr.sin_addr, ip, sizeof(ip));
        printf("[server:multi] connection from %s:%d\n", ip, ntohs(client_addr.sin_port));
        fflush(stdout);

        client_args_t *arg = malloc(sizeof(client_args_t));
        arg->client_fd = client_fd;
        snprintf(arg->topics_root, sizeof(arg->topics_root), "%s", topics_root);

        pthread_t tid;
        if (pthread_create(&tid, NULL, thread_main, arg) != 0) {
            perror("pthread_create");
            close(client_fd);
            free(arg);
            sem_post(&slot_sem);
            continue;
        }
        pthread_detach(tid);
    }
}

int main(int argc, char *argv[]) {
    if (argc < 3 || argc > 4) {
        fprintf(stderr,
                "Usage: %s <port> <topics_root_dir> [--single-threaded | max_concurrent_threads]\n",
                argv[0]);
        return 1;
    }
    int port = atoi(argv[1]);
    const char *topics_root = argv[2];

    int single_threaded = 0;
    int max_concurrent = DEFAULT_MAX_CONCURRENT;
    if (argc == 4) {
        if (strcmp(argv[3], "--single-threaded") == 0) {
            single_threaded = 1;
        } else {
            int n = atoi(argv[3]);
            if (n >= 1) max_concurrent = n;
        }
    }

    int listen_fd = make_listen_socket(port);

    if (single_threaded) {
        run_single_threaded(listen_fd, topics_root);
    } else {
        run_multi_threaded(listen_fd, topics_root, max_concurrent);
    }

    close(listen_fd);
    return 0;
}
