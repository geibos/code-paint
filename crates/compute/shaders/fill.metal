// One 32-thread SIMD group per input. Each thread owns four fixed positions
// in every block and exchanges words with its peers only via shuffles.
inline ulong permute_lane(ulong v, uint lane) {
    return as_type<ulong>(simd_shuffle(as_type<uint2>(v), ushort(lane)));
}

inline ulong plus_mul(ulong x, ulong y) {
    return x + y + ((ulong(uint(x)) * ulong(uint(y))) << 1);
}

struct Quad { ulong a, b, c, d; };

inline Quad gb(Quad v) {
    v.a = plus_mul(v.a, v.b); v.d = rr(v.d ^ v.a, 32);
    v.c = plus_mul(v.c, v.d); v.b = rr(v.b ^ v.c, 24);
    v.a = plus_mul(v.a, v.b); v.d = rr(v.d ^ v.a, 16);
    v.c = plus_mul(v.c, v.d); v.b = rr(v.b ^ v.c, 63);
    return v;
}

inline Quad perm(Quad v, uint lane) {
    uint p = (lane & 28) | ((lane + 1) & 3);
    uint q = lane ^ 2;
    uint r = (lane & 28) | ((lane + 3) & 3);
    v = gb(v);
    v.b = permute_lane(v.b, p); v.c = permute_lane(v.c, q); v.d = permute_lane(v.d, r);
    v = gb(v);
    v.b = permute_lane(v.b, r); v.c = permute_lane(v.c, q); v.d = permute_lane(v.d, p);
    return v;
}

inline Quad exchange(Quad v, uint lane) {
    if (lane & 8) v = Quad{v.b, v.a, v.d, v.c};
    if (lane & 16) v = Quad{v.c, v.d, v.a, v.b};
    return v;
}

inline Quad transpose_block(Quad v, uint lane) {
    v = exchange(v, lane);
    uint i = (lane & 25) | ((lane & 2) << 1) | ((lane & 4) >> 1);
    v = Quad{permute_lane(v.a, i), permute_lane(v.b, i ^ 8),
             permute_lane(v.c, i ^ 16), permute_lane(v.d, i ^ 24)};
    return exchange(v, lane);
}

inline Quad apply_g(Quad x, uint lane) {
    Quad v = transpose_block(perm(x, lane), lane);
    v = transpose_block(perm(v, lane), lane);
    return Quad{v.a ^ x.a, v.b ^ x.b, v.c ^ x.c, v.d ^ x.d};
}

inline void store_block(device ulong *p, Quad v) {
    p[0] = v.a; p[4] = v.b; p[8] = v.c; p[12] = v.d;
}

inline Quad load_block(device const ulong *p) {
    return Quad{p[0], p[4], p[8], p[12]};
}

kernel void populate(device ulong *mem [[buffer(0)]],
                     constant uint &kib [[buffer(1)]],
                     uint gid [[threadgroup_position_in_grid]],
                     uint lane [[thread_index_in_simdgroup]]) {
    uint slot = (lane / 4) * 16 + (lane & 3);
    device ulong *p = mem + gid * kib * 128 + slot;
    Quad v = load_block(p + 128);
    uint slice_length = kib / 4;
    for (uint slice = 0; slice < 4; slice++) {
        // Argon2id uses independent addresses in slices 0 and 1. Each slice
        // restarts its counter at 1, even when it uses fewer than 128 words.
        for (uint start = 0; start < slice_length; start += 128) {
            uint base = slice * slice_length + start;
            Quad address = {0, 0, 0, 0};
            if (slice < 2) {
                // Words 0..6: pass, lane, slice, memory, passes, type, counter.
                address.a = slot == 2 ? slice : slot == 3 ? kib : 0;
                address.b = slot == 0 ? 1 : slot == 1 ? 2 : slot == 2 ? 1 + start / 128 : 0;
                address = apply_g(apply_g(address, lane), lane);
            }
            uint count = min(128u, slice_length - start);
            for (uint j = base == 0 ? 2 : 0; j < count; j++) {
                uint idx = base + j;
                uint value;
                if (slice < 2) {
                    ulong word = (j & 8) ? ((j & 4) ? address.d : address.c)
                                         : ((j & 4) ? address.b : address.a);
                    value = simd_shuffle(uint(word), ushort((j / 16) * 4 + (j & 3)));
                } else {
                    value = simd_shuffle(uint(v.a), ushort(0));
                }
                // Single pass, single Argon2 lane: reference blocks 0..idx-2.
                uint ref = idx - 2 - mulhi(idx - 1, mulhi(value, value));
                Quad prev = load_block(p + 128 * ref);
                v = apply_g(Quad{v.a ^ prev.a, v.b ^ prev.b, v.c ^ prev.c, v.d ^ prev.d}, lane);
                store_block(p + 128 * idx, v);
            }
        }
    }
}
