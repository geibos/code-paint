#include <metal_stdlib>
using namespace metal;

// BLAKE2b and H' for the fixed-size Canvas message and digest (RFC 9106 §3).
constant ulong IV[8] = {
    0x6a09e667f3bcc908ul, 0xbb67ae8584caa73bul, 0x3c6ef372fe94f82bul, 0xa54ff53a5f1d36f1ul,
    0x510e527fade682d1ul, 0x9b05688c2b3e6c1ful, 0x1f83d9abfb41bd6bul, 0x5be0cd19137e2179ul
};
constant uchar S[10][16] = {
    {0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15},
    {14,10,4,8,9,15,13,6,1,12,0,2,11,7,5,3},
    {11,8,12,0,5,2,15,13,10,14,3,6,7,1,9,4},
    {7,9,3,1,13,12,11,14,2,6,5,10,4,0,15,8},
    {9,0,5,7,2,4,10,15,14,1,11,12,6,8,3,13},
    {2,12,6,10,0,11,8,3,4,13,7,5,15,14,1,9},
    {12,5,1,15,14,13,4,10,0,7,6,3,9,2,8,11},
    {13,11,7,14,12,1,3,9,5,0,15,4,8,6,2,10},
    {6,15,14,9,11,3,0,8,12,2,13,7,1,4,10,5},
    {10,2,8,4,7,6,1,5,15,11,9,14,3,12,13,0}
};

inline ulong rr(ulong x, uint n) { return (x >> n) | (x << (64 - n)); }

inline void mix(thread ulong &a, thread ulong &b, thread ulong &c, thread ulong &d,
                ulong x, ulong y) {
    a += b + x; d = rr(d ^ a, 32); c += d; b = rr(b ^ c, 24);
    a += b + y; d = rr(d ^ a, 16); c += d; b = rr(b ^ c, 63);
}

inline void compress(thread ulong *h, thread ulong *m, uint len, bool last) {
    ulong v[16];
    for (uint i = 0; i < 8; i++) { v[i] = h[i]; v[i + 8] = IV[i]; }
    v[12] ^= len;
    if (last) v[14] = ~v[14];
    for (uint i = 0; i < 12; i++) {
        constant uchar *s = S[i % 10];
        mix(v[0], v[4], v[8],  v[12], m[s[0]],  m[s[1]]);
        mix(v[1], v[5], v[9],  v[13], m[s[2]],  m[s[3]]);
        mix(v[2], v[6], v[10], v[14], m[s[4]],  m[s[5]]);
        mix(v[3], v[7], v[11], v[15], m[s[6]],  m[s[7]]);
        mix(v[0], v[5], v[10], v[15], m[s[8]],  m[s[9]]);
        mix(v[1], v[6], v[11], v[12], m[s[10]], m[s[11]]);
        mix(v[2], v[7], v[8],  v[13], m[s[12]], m[s[13]]);
        mix(v[3], v[4], v[9],  v[14], m[s[14]], m[s[15]]);
    }
    for (uint i = 0; i < 8; i++) h[i] ^= v[i] ^ v[i + 8];
}

inline void init_hash(thread ulong *h, uint bytes) {
    for (uint i = 0; i < 8; i++) h[i] = IV[i];
    h[0] ^= 0x01010000u | bytes;
}

kernel void first(device ulong *mem [[buffer(0)]],
                  constant uint &kib [[buffer(1)]],
                  device const uchar *inputs [[buffer(2)]],
                  constant uchar *epoch [[buffer(3)]],
                  uint tid [[thread_position_in_grid]]) {
    // A pair of threads generates the first two 1 KiB blocks of each input.
    uint index = tid / 2, block = tid & 1;
    device ulong *dest = mem + (index * kib + block) * 128;
    ulong m[16] = {0};
    // H0: LE32(p, tag length, memory, t, version, type), then length-prefixed
    // input, salt, empty secret and empty associated data. Neither byte array
    // is word-aligned; read exactly 15 + 16 bytes, even on the last input.
    m[0] = (32ul << 32) | 1ul;
    m[1] = (1ul << 32) | kib;
    m[2] = (2ul << 32) | 19ul;
    m[3] = 15;
    m[5] = 16ul << 24;
    for (uint i = 0; i < 15; i++) {
        uint offset = 28 + i;
        m[offset / 8] |= ulong(inputs[index * 15 + i]) << (8 * (offset % 8));
    }
    for (uint i = 0; i < 16; i++) {
        uint offset = 47 + i;
        m[offset / 8] |= ulong(epoch[i]) << (8 * (offset % 8));
    }
    ulong h[8];
    init_hash(h, 64);
    compress(h, m, 71, true);

    // H' over H0 || LE32(block) || LE32(lane = 0), with a 1024-byte tag.
    m[0] = 1024ul | (h[0] << 32);
    for (uint i = 1; i < 8; i++) m[i] = (h[i - 1] >> 32) | (h[i] << 32);
    m[8] = (h[7] >> 32) | (ulong(block) << 32);
    for (uint k = 0; k < 31; k++) {
        init_hash(h, 64);
        compress(h, m, k == 0 ? 76 : 64, true);
        for (uint j = 0; j < 4; j++) dest[4 * k + j] = h[j];
        for (uint j = 0; j < 8; j++) m[j] = h[j];
        m[8] = 0;
    }
    for (uint j = 4; j < 8; j++) dest[120 + j] = h[j];
}

kernel void last_hash(device const ulong *mem [[buffer(0)]],
                      constant uint &kib [[buffer(1)]],
                      device ulong *result [[buffer(2)]],
                      uint tid [[thread_position_in_grid]]) {
    device const ulong *src = mem + ((tid + 1) * kib - 1) * 128;
    ulong h[8];
    init_hash(h, 32);
    ulong carry = 32;
    for (uint k = 0; k < 8; k++) {
        ulong m[16];
        for (uint j = 0; j < 16; j++) {
            ulong word = src[16 * k + j];
            m[j] = carry | (word << 32);
            carry = word >> 32;
        }
        compress(h, m, (k + 1) * 128, false);
    }
    ulong end_block[16] = {0};
    end_block[0] = carry;
    compress(h, end_block, 1028, true);
    for (uint j = 0; j < 4; j++) result[4 * tid + j] = h[j];
}
