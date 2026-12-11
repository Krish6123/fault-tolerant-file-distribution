#ifndef COMMON_H
#define COMMON_H

#include <stddef.h>
#include <sys/types.h>

#define BUFIO_SIZE      65536
#define MAX_LINE_LEN    2048
#define MAX_PATH_LEN    4096
#define LISTEN_BACKLOG  128

/* ---------- Buffered socket reader ----------
 * Wraps recv() with an internal buffer so we can mix line-based header
 * reads (e.g. "FILE <name> <size>\n") with exact-length binary payload
 * reads (the file bytes that immediately follow the header) on the same
 * TCP stream without losing or re-reading bytes.
 */
typedef struct {
    int fd;
    unsigned char buf[BUFIO_SIZE];
    size_t start, end; /* valid unread data is buf[start, end) */
} bufio_t;

void    bufio_init(bufio_t *b, int fd);
/* Reads one line (up to '\n'), strips trailing \r\n, NUL-terminates into
 * out. Returns line length (>=0), or -1 on error / peer closed with no
 * more data. */
ssize_t bufio_read_line(bufio_t *b, char *out, size_t out_size);
/* Reads exactly n bytes (using any buffered leftovers first). Returns 0
 * on success, -1 on error / premature EOF. */
int     bufio_read_exact(bufio_t *b, void *out, size_t n);

/* Reliable send() wrapper - loops until all n bytes are sent. Returns 0
 * on success, -1 on error. */
int send_all(int fd, const void *buf, size_t n);

/* Case-insensitive match of a directory name against a requested topic. */
int topic_name_matches(const char *dirname, const char *requested);

/* Searches `root` for a sub-directory whose name matches `topic`
 * case-insensitively. On success writes the full path into out_path and
 * returns 0; returns -1 if no such topic directory exists. */
int resolve_topic_dir(const char *root, const char *topic, char *out_path,
                       size_t out_size);

/* Serves one GET <topic> request that has already been parsed:
 * - looks up the topic directory under topics_root
 * - sends "ERR TOPIC_NOT_FOUND <topic>\n" and returns -1 if not found
 * - otherwise sends "OK <nfiles>\n", then for every regular file in the
 *   topic directory: "FILE <name> <size>\n" followed by <size> raw bytes,
 *   and finally "END\n"
 * Returns the number of file-content bytes sent on success, -1 on error.
 */
long serve_topic_request(int client_fd, const char *topics_root,
                          const char *requested_topic);

#endif /* COMMON_H */
