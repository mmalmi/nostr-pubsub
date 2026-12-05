#ifndef NOSTR_VERIFY_FREESTANDING_STDLIB_H
#define NOSTR_VERIFY_FREESTANDING_STDLIB_H

#include <stddef.h>

static inline _Noreturn void abort(void) {
    __builtin_trap();
}

static inline void *malloc(size_t size) {
    (void)size;
    return NULL;
}

static inline void free(void *ptr) {
    (void)ptr;
}

#endif
