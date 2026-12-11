#include "fault.h"

#include <stdlib.h>
#include <time.h>
#include <unistd.h>

void fault_init(fault_t *f, double p, unsigned long salt) {
    const char *env = getenv("FAULT_SEED");
    unsigned int base = env ? (unsigned int)strtoul(env, NULL, 10)
                            : (unsigned int)time(NULL) ^ ((unsigned int)getpid() << 16);
    f->p = p;
    f->seed = base ^ (unsigned int)(salt * 2654435761UL);
}

int fault_should_fail(fault_t *f) {
    if (f == NULL || f->p <= 0.0) return 0;
    double r = rand_r(&f->seed) / ((double)RAND_MAX + 1.0);
    return r < f->p;
}
