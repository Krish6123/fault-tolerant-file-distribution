#ifndef SESSION_H
#define SESSION_H

#include "common.h"

/* Client-side checkpoint: the file being received and how many of its bytes are on disk. */
typedef struct { int valid; char name[256]; long long offset; } checkpoint_t;

void ck_clear(checkpoint_t *ck);
int  ck_save(const char *path, const char *topic, const checkpoint_t *ck);   /* .session mirror */
int  ck_load(const char *path, const char *topic, checkpoint_t *ck);         /* 0 = loaded */
void ck_remove(const char *path);

/* One resumable download "slot".  Case 2 uses a single slot (conn=0, nconn=1, enhanced=0);
 * the Enhanced client runs one slot per parallel connection (enhanced=1).               */
typedef struct {
    /* configuration */
    const char *ip; int port;
    const char *topic; const char *topic_dir;
    int enhanced, conn, nconn;
    char mirror_path[MAX_PATH_LEN];      /* "" disables the on-disk mirror */
    int max_attempts;
    /* state + results */
    checkpoint_t ck;
    int attempts, faults, status;        /* status: 0 ok, 1 gave up, -1 fatal */
    unsigned long long wire, payload, useful;
} session_t;

void session_init(session_t *s, const char *ip, int port, const char *topic, const char *topic_dir,
                  const char *outdir, int enhanced, int conn, int nconn, int max_attempts);
int  session_run(session_t *s);          /* downloads until END; resumes after every drop */

#endif
