#ifndef COMMON_H
#define COMMON_H

#include <stddef.h>
#include <sys/types.h>
#include "fault.h"

#define CHUNK_SIZE      65536
#define BUFIO_SIZE      65536
#define MAX_LINE_LEN    2048
#define MAX_PATH_LEN    4096
#define LISTEN_BACKLOG  128
#define DEFAULT_MAX_CONCURRENT 20

/* ---- buffered socket reader (header lines + raw payload on one stream) ---- */
typedef struct {
    int fd;
    unsigned char buf[BUFIO_SIZE];
    size_t start, end;
    unsigned long long recv_bytes;      /* every byte ever read from the socket */
} bufio_t;

void    bufio_init(bufio_t *b, int fd);
ssize_t bufio_read_line(bufio_t *b, char *out, size_t out_size);   /* -1 on EOF/error */
ssize_t bufio_read_some(bufio_t *b, void *out, size_t max);        /* >0 bytes, 0 EOF, -1 error */
int     send_all(int fd, const void *buf, size_t n);

/* ---- small utilities ---- */
double now_sec(void);
int    mkdir_p(const char *path);
int    connect_to(const char *ip, int port);        /* fd or -1 */
int    make_listen_socket(int port);

/* ---- multi-threaded accept loop: one thread per client, semaphore-bounded ---- */
typedef void (*client_handler_t)(int fd, void *ctx, unsigned long conn_id);
void run_threaded_server(int listen_fd, int max_concurrent, client_handler_t h, void *ctx);

/* ---- topics / files ---- */
int  resolve_topic_dir(const char *root, const char *topic, char *out_path, size_t out_size);

typedef struct { char **names; int count; } filelist_t;
int  filelist_load(const char *topic_path, filelist_t *fl, int sorted);  /* sorted=1: scandir+alphasort */
void filelist_free(filelist_t *fl);
long long topic_total_bytes(const char *topic_path, const filelist_t *fl);

/* ---- server-side transfer primitives ---- */
typedef struct { unsigned long long payload, wire; } xfer_stats_t;

int send_line(int cfd, xfer_stats_t *st, const char *fmt, ...);

/* Sends one file (or the tail of it, from `offset`) in 64 KB chunks.  A fault is
 * injected by `fi` right before a chunk would be written.
 * resumed=0: header "FILE <name> <size>\n"; resumed=1: "RESUMED <name> <size-offset>\n".
 * Returns 0 ok, 1 fault injected, -1 socket/IO error, -2 file missing or offset
 * invalid (nothing has been sent in that case).                                 */
int send_file(int cfd, const char *topic_path, const char *topic, const char *name,
              long long offset, int resumed, fault_t *fi, xfer_stats_t *st);

/* Case 2 / Enhanced: serve an ordered list of files.
 * resume_pos < 0  : "OK <count>\n", all files, "END\n"
 * resume_pos >= 0 : tail of names[resume_pos] from resume_off, then the rest, "END\n"
 * Returns 0 ok, 1 fault injected, -1 error, 3 invalid checkpoint (ERR already sent). */
int serve_sequence(int cfd, const char *topic_path, const char *topic, char **names, int count,
                   int resume_pos, long long resume_off, fault_t *fi, xfer_stats_t *st);

#endif
