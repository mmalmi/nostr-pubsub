#ifndef NOSTR_VERIFY_FREESTANDING_STRING_H
#define NOSTR_VERIFY_FREESTANDING_STRING_H

#include <stddef.h>

static inline void *memcpy(void *restrict dst, const void *restrict src, size_t n) {
    return __builtin_memcpy(dst, src, n);
}

static inline void *memset(void *dst, int c, size_t n) {
    return __builtin_memset(dst, c, n);
}

static inline int memcmp(const void *s1, const void *s2, size_t n) {
    const unsigned char *a = (const unsigned char *)s1;
    const unsigned char *b = (const unsigned char *)s2;
    for (size_t i = 0; i < n; i++) {
        if (a[i] != b[i]) {
            return (int)a[i] - (int)b[i];
        }
    }
    return 0;
}

#endif
