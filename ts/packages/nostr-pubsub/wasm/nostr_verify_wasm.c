#include <stddef.h>
#include <stdint.h>

#define SECP256K1_BUILD 1
#define USE_EXTERNAL_DEFAULT_CALLBACKS 1
#define ENABLE_MODULE_EXTRAKEYS 1
#define ENABLE_MODULE_SCHNORRSIG 1

#include "util.h"
#include "int128_impl.h"
#include "field_impl.h"
#include "scalar_impl.h"
#include "group_impl.h"
#include "hash_impl.h"
#include "scratch_impl.h"
#include "precomputed_ecmult.c"
#include "ecmult_impl.h"

void secp256k1_default_illegal_callback_fn(const char *str, void *data) {
    (void)str;
    (void)data;
    __builtin_trap();
}

void secp256k1_default_error_callback_fn(const char *str, void *data) {
    (void)str;
    (void)data;
    __builtin_trap();
}

#define NV_MAX_BATCH_EVENTS 128u
#define NV_MSG_SLAB_BYTES (1024u * 1024u)
#define NV_MAX_EVENT_BYTES (4u * 1024u * 1024u)
#define NV_SECP_SCRATCH_BYTES (256u * 1024u)

#define NV_ALIGN16 __attribute__((aligned(16)))

static uint8_t NV_ALIGN16 g_id_buf[32];
static uint8_t NV_ALIGN16 g_pk_buf[32];
static uint8_t NV_ALIGN16 g_sig_buf[64];
static uint8_t NV_ALIGN16 g_seed_buf[32];
static uint8_t NV_ALIGN16 g_msg_buf[NV_MSG_SLAB_BYTES];

static uint8_t NV_ALIGN16 g_batch_ids[NV_MAX_BATCH_EVENTS * 32u];
static uint8_t NV_ALIGN16 g_batch_pks[NV_MAX_BATCH_EVENTS * 32u];
static uint8_t NV_ALIGN16 g_batch_sigs[NV_MAX_BATCH_EVENTS * 64u];
static uint32_t NV_ALIGN16 g_batch_msg_offs[NV_MAX_BATCH_EVENTS];
static uint32_t NV_ALIGN16 g_batch_msg_lens[NV_MAX_BATCH_EVENTS];
static uint8_t NV_ALIGN16 g_batch_results[NV_MAX_BATCH_EVENTS];

static uint8_t NV_ALIGN16 g_secp_scratch_data[NV_SECP_SCRATCH_BYTES];

static secp256k1_ge g_batch_pts[NV_MAX_BATCH_EVENTS * 2u];
static secp256k1_scalar g_batch_scs[NV_MAX_BATCH_EVENTS * 2u];
static secp256k1_scalar g_batch_s[NV_MAX_BATCH_EVENTS];
static secp256k1_scalar g_batch_e[NV_MAX_BATCH_EVENTS];
static uint16_t g_batch_valid_idx[NV_MAX_BATCH_EVENTS];

static secp256k1_sha256 g_stream_sha;
static secp256k1_hash_ctx g_hash_ctx;
static int g_hash_ctx_ready = 0;
static uint32_t g_stream_bytes = 0;
static int g_stream_active = 0;

static inline const secp256k1_hash_ctx *nv_hash_ctx(void) {
    if (!g_hash_ctx_ready) {
        secp256k1_hash_ctx_init(&g_hash_ctx);
        g_hash_ctx_ready = 1;
    }
    return &g_hash_ctx;
}

typedef struct {
    uint8_t key[32];
    uint64_t counter;
} nv_prng_state;

static void nv_prng_init(nv_prng_state *st, const uint8_t seed[32]) {
    __builtin_memcpy(st->key, seed, 32);
    st->counter = 0;
}

static void nv_prng_next_scalar_u128(nv_prng_state *st, secp256k1_scalar *out) {
    uint8_t input[40];
    uint8_t digest[32];
    uint8_t buf32[32];
    secp256k1_sha256 sha;
    const secp256k1_hash_ctx *hctx = nv_hash_ctx();

    __builtin_memcpy(input, st->key, 32);
    uint64_t c = st->counter++;
    for (int i = 0; i < 8; i++) {
        input[32 + i] = (uint8_t)(c >> (8 * i));
    }

    secp256k1_sha256_initialize(&sha);
    secp256k1_sha256_write(hctx, &sha, input, sizeof(input));
    secp256k1_sha256_finalize(hctx, &sha, digest);

    /* Uniform non-zero 128-bit randomizer (< n). */
    __builtin_memset(buf32, 0, 16);
    __builtin_memcpy(buf32 + 16, digest, 16);
    uint8_t nz = 0;
    for (int i = 16; i < 32; i++) {
        nz |= buf32[i];
    }
    if (nz == 0) {
        buf32[31] = 1;
    }
    secp256k1_scalar_set_b32(out, buf32, NULL);
}

static void nv_schnorr_challenge(
    secp256k1_scalar *e,
    const uint8_t r32[32],
    const uint8_t pk32[32],
    const uint8_t msg32[32]
) {
    /* Precomputed SHA256("BIP0340/challenge") || SHA256("BIP0340/challenge") midstate. */
    static const uint32_t midstate[8] = {
        0x9cecba11ul, 0x23925381ul, 0x11679112ul, 0xd1627e0ful,
        0x97c87550ul, 0x003cc765ul, 0x90f61164ul, 0x33e9b66aul
    };
    uint8_t buf[32];
    secp256k1_sha256 sha;
    const secp256k1_hash_ctx *hctx = nv_hash_ctx();

    secp256k1_sha256_initialize_midstate(&sha, 64, midstate);
    secp256k1_sha256_write(hctx, &sha, r32, 32);
    secp256k1_sha256_write(hctx, &sha, pk32, 32);
    secp256k1_sha256_write(hctx, &sha, msg32, 32);
    secp256k1_sha256_finalize(hctx, &sha, buf);
    secp256k1_scalar_set_b32(e, buf, NULL);
}

static int nv_lift_x(secp256k1_ge *pt, const uint8_t x32[32]) {
    secp256k1_fe x;
    if (!secp256k1_fe_set_b32_limit(&x, x32)) {
        return 0;
    }
    return secp256k1_ge_set_xo_var(pt, &x, 0);
}

static int nv_verify_schnorr32(
    const uint8_t msg32[32],
    const uint8_t pk32[32],
    const uint8_t sig64[64]
) {
    secp256k1_fe rx;
    secp256k1_scalar s;
    secp256k1_scalar e;
    secp256k1_ge pk;
    secp256k1_gej pkj;
    secp256k1_gej rj;
    secp256k1_ge r;
    int overflow;

    if (!secp256k1_fe_set_b32_limit(&rx, &sig64[0])) {
        return 0;
    }
    secp256k1_scalar_set_b32(&s, &sig64[32], &overflow);
    if (overflow) {
        return 0;
    }
    if (!nv_lift_x(&pk, pk32)) {
        return 0;
    }

    nv_schnorr_challenge(&e, &sig64[0], pk32, msg32);
    secp256k1_scalar_negate(&e, &e);
    secp256k1_gej_set_ge(&pkj, &pk);
    secp256k1_ecmult(&rj, &pkj, &e, &s);

    secp256k1_ge_set_gej_var(&r, &rj);
    if (secp256k1_ge_is_infinity(&r)) {
        return 0;
    }
    secp256k1_fe_normalize_var(&r.y);
    return !secp256k1_fe_is_odd(&r.y) && secp256k1_fe_equal(&rx, &r.x);
}

static int nv_eq32(const uint8_t *a, const uint8_t *b) {
    uint8_t diff = 0;
    for (int i = 0; i < 32; i++) {
        diff |= a[i] ^ b[i];
    }
    return diff == 0;
}

typedef struct {
    const secp256k1_scalar *scs;
    const secp256k1_ge *pts;
} nv_batch_cb_data;

static int nv_batch_cb(secp256k1_scalar *sc, secp256k1_ge *pt, size_t idx, void *data) {
    const nv_batch_cb_data *d = (const nv_batch_cb_data *)data;
    *sc = d->scs[idx];
    *pt = d->pts[idx];
    return 1;
}

static void nv_init_scratch(secp256k1_scratch *scratch) {
    __builtin_memset(scratch, 0, sizeof(*scratch));
    __builtin_memcpy(scratch->magic, "scratch", 8);
    scratch->data = g_secp_scratch_data;
    scratch->alloc_size = 0;
    scratch->max_size = NV_SECP_SCRATCH_BYTES;
}

static int nv_verify_batch_slice_msm(
    secp256k1_scratch *scratch,
    nv_prng_state *prng,
    uint32_t start,
    uint32_t len
) {
    secp256k1_scalar g_sc;
    secp256k1_gej r;
    nv_batch_cb_data cbdata;

    uint16_t idx0 = g_batch_valid_idx[start];
    g_sc = g_batch_s[idx0];
    g_batch_scs[0] = secp256k1_scalar_one;
    g_batch_scs[1] = g_batch_e[idx0];

    for (uint32_t i = 1; i < len; i++) {
        uint16_t orig = g_batch_valid_idx[start + i];
        secp256k1_scalar a;
        secp256k1_scalar term;

        nv_prng_next_scalar_u128(prng, &a);
        secp256k1_scalar_mul(&term, &a, &g_batch_s[orig]);
        secp256k1_scalar_add(&g_sc, &g_sc, &term);

        g_batch_scs[2u * i] = a;
        secp256k1_scalar_mul(&g_batch_scs[2u * i + 1u], &a, &g_batch_e[orig]);
    }
    secp256k1_scalar_negate(&g_sc, &g_sc);

    cbdata.scs = g_batch_scs;
    cbdata.pts = &g_batch_pts[2u * start];
    if (!secp256k1_ecmult_multi_var(
        &default_error_callback,
        scratch,
        &r,
        &g_sc,
        nv_batch_cb,
        &cbdata,
        2u * len
    )) {
        return 0;
    }
    return secp256k1_gej_is_infinity(&r);
}

static void nv_verify_slice_recursive(
    secp256k1_scratch *scratch,
    nv_prng_state *prng,
    uint32_t start,
    uint32_t len
) {
    if (len == 0) {
        return;
    }
    if (len <= 3) {
        for (uint32_t i = 0; i < len; i++) {
            uint16_t orig = g_batch_valid_idx[start + i];
            g_batch_results[orig] = (uint8_t)nv_verify_schnorr32(
                &g_batch_ids[orig * 32u],
                &g_batch_pks[orig * 32u],
                &g_batch_sigs[orig * 64u]
            );
        }
        return;
    }

    if (nv_verify_batch_slice_msm(scratch, prng, start, len)) {
        for (uint32_t i = 0; i < len; i++) {
            g_batch_results[g_batch_valid_idx[start + i]] = 1;
        }
        return;
    }

    uint32_t mid = len >> 1;
    nv_verify_slice_recursive(scratch, prng, start, mid);
    nv_verify_slice_recursive(scratch, prng, start + mid, len - mid);
}

__attribute__((export_name("nv_get_max_batch_events")))
uint32_t nv_get_max_batch_events(void) { return NV_MAX_BATCH_EVENTS; }

__attribute__((export_name("nv_get_msg_slab_bytes")))
uint32_t nv_get_msg_slab_bytes(void) { return NV_MSG_SLAB_BYTES; }

__attribute__((export_name("nv_get_max_event_bytes")))
uint32_t nv_get_max_event_bytes(void) { return NV_MAX_EVENT_BYTES; }

__attribute__((export_name("nv_ptr_id_buf")))
uint32_t nv_ptr_id_buf(void) { return (uint32_t)(uintptr_t)g_id_buf; }

__attribute__((export_name("nv_ptr_pk_buf")))
uint32_t nv_ptr_pk_buf(void) { return (uint32_t)(uintptr_t)g_pk_buf; }

__attribute__((export_name("nv_ptr_sig_buf")))
uint32_t nv_ptr_sig_buf(void) { return (uint32_t)(uintptr_t)g_sig_buf; }

__attribute__((export_name("nv_ptr_seed_buf")))
uint32_t nv_ptr_seed_buf(void) { return (uint32_t)(uintptr_t)g_seed_buf; }

__attribute__((export_name("nv_ptr_msg_buf")))
uint32_t nv_ptr_msg_buf(void) { return (uint32_t)(uintptr_t)g_msg_buf; }

__attribute__((export_name("nv_ptr_batch_ids")))
uint32_t nv_ptr_batch_ids(void) { return (uint32_t)(uintptr_t)g_batch_ids; }

__attribute__((export_name("nv_ptr_batch_pks")))
uint32_t nv_ptr_batch_pks(void) { return (uint32_t)(uintptr_t)g_batch_pks; }

__attribute__((export_name("nv_ptr_batch_sigs")))
uint32_t nv_ptr_batch_sigs(void) { return (uint32_t)(uintptr_t)g_batch_sigs; }

__attribute__((export_name("nv_ptr_batch_msg_offs")))
uint32_t nv_ptr_batch_msg_offs(void) { return (uint32_t)(uintptr_t)g_batch_msg_offs; }

__attribute__((export_name("nv_ptr_batch_msg_lens")))
uint32_t nv_ptr_batch_msg_lens(void) { return (uint32_t)(uintptr_t)g_batch_msg_lens; }

__attribute__((export_name("nv_ptr_batch_results")))
uint32_t nv_ptr_batch_results(void) { return (uint32_t)(uintptr_t)g_batch_results; }

__attribute__((export_name("nv_verify_single")))
int32_t nv_verify_single(uint32_t msg_len) {
    uint8_t digest[32];
    secp256k1_sha256 sha;
    const secp256k1_hash_ctx *hctx = nv_hash_ctx();

    if (msg_len > NV_MSG_SLAB_BYTES) {
        return 0;
    }
    secp256k1_sha256_initialize(&sha);
    secp256k1_sha256_write(hctx, &sha, g_msg_buf, msg_len);
    secp256k1_sha256_finalize(hctx, &sha, digest);
    if (!nv_eq32(digest, g_id_buf)) {
        return 0;
    }
    return nv_verify_schnorr32(g_id_buf, g_pk_buf, g_sig_buf);
}

__attribute__((export_name("nv_sha256_init")))
void nv_sha256_init(void) {
    secp256k1_sha256_initialize(&g_stream_sha);
    g_stream_bytes = 0;
    g_stream_active = 1;
}

__attribute__((export_name("nv_sha256_update")))
int32_t nv_sha256_update(uint32_t chunk_len) {
    if (!g_stream_active || chunk_len > NV_MSG_SLAB_BYTES) {
        g_stream_active = 0;
        return 0;
    }
    if (chunk_len > NV_MAX_EVENT_BYTES - g_stream_bytes) {
        g_stream_active = 0;
        return 0;
    }
    secp256k1_sha256_write(nv_hash_ctx(), &g_stream_sha, g_msg_buf, chunk_len);
    g_stream_bytes += chunk_len;
    return 1;
}

__attribute__((export_name("nv_sha256_verify_single")))
int32_t nv_sha256_verify_single(void) {
    uint8_t digest[32];
    if (!g_stream_active) {
        return 0;
    }
    g_stream_active = 0;
    secp256k1_sha256_finalize(nv_hash_ctx(), &g_stream_sha, digest);
    if (!nv_eq32(digest, g_id_buf)) {
        return 0;
    }
    return nv_verify_schnorr32(g_id_buf, g_pk_buf, g_sig_buf);
}

__attribute__((export_name("nv_verify_batch")))
int32_t nv_verify_batch(uint32_t count) {
    if (count == 0) {
        return 1;
    }
    if (count > NV_MAX_BATCH_EVENTS) {
        return 0;
    }

    const secp256k1_hash_ctx *hctx = nv_hash_ctx();
    uint32_t valid_count = 0;
    for (uint32_t i = 0; i < count; i++) {
        g_batch_results[i] = 0;

        uint32_t off = g_batch_msg_offs[i];
        uint32_t len = g_batch_msg_lens[i];
        if (off > NV_MSG_SLAB_BYTES || len > NV_MSG_SLAB_BYTES - off) {
            continue;
        }

        const uint8_t *id = &g_batch_ids[i * 32u];
        const uint8_t *pk = &g_batch_pks[i * 32u];
        const uint8_t *sig = &g_batch_sigs[i * 64u];

        uint8_t digest[32];
        secp256k1_sha256 sha;
        secp256k1_sha256_initialize(&sha);
        secp256k1_sha256_write(hctx, &sha, g_msg_buf + off, len);
        secp256k1_sha256_finalize(hctx, &sha, digest);
        if (!nv_eq32(digest, id)) {
            continue;
        }

        secp256k1_fe rx;
        secp256k1_ge r_pt;
        secp256k1_ge p_pt;
        int overflow = 0;
        if (!secp256k1_fe_set_b32_limit(&rx, &sig[0]) ||
            !secp256k1_ge_set_xo_var(&r_pt, &rx, 0)) {
            continue;
        }
        secp256k1_scalar_set_b32(&g_batch_s[i], &sig[32], &overflow);
        if (overflow) {
            continue;
        }
        if (!nv_lift_x(&p_pt, pk)) {
            continue;
        }

        nv_schnorr_challenge(&g_batch_e[i], &sig[0], pk, id);

        g_batch_pts[2u * valid_count] = r_pt;
        g_batch_pts[2u * valid_count + 1u] = p_pt;
        g_batch_valid_idx[valid_count] = (uint16_t)i;
        valid_count++;
    }

    if (valid_count == 0) {
        return 1;
    }
    if (valid_count == 1) {
        uint16_t orig = g_batch_valid_idx[0];
        g_batch_results[orig] = (uint8_t)nv_verify_schnorr32(
            &g_batch_ids[orig * 32u],
            &g_batch_pks[orig * 32u],
            &g_batch_sigs[orig * 64u]
        );
        return 1;
    }

    secp256k1_scratch scratch;
    nv_prng_state prng;
    nv_init_scratch(&scratch);
    nv_prng_init(&prng, g_seed_buf);
    nv_verify_slice_recursive(&scratch, &prng, 0, valid_count);
    return 1;
}
