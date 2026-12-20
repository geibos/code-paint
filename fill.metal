inline ulong permute_lane(ulong v, uint lane){return as_type<ulong>(simd_shuffle(as_type<uint2>(v),ushort(lane)));}
inline ulong plus_mul(ulong x,ulong y){return x+y+((ulong(uint(x))*ulong(uint(y)))<<1);}
struct Quad {ulong a,b,c,d;};
inline Quad gb(Quad v){
    v.a=plus_mul(v.a,v.b);v.d=rr(v.d^v.a,32);
    v.c=plus_mul(v.c,v.d);v.b=rr(v.b^v.c,24);
    v.a=plus_mul(v.a,v.b);v.d=rr(v.d^v.a,16);
    v.c=plus_mul(v.c,v.d);v.b=rr(v.b^v.c,63);
    return v;
}
inline Quad perm(Quad v,uint l){
    uint p=(l&28)|((l+1)&3),q=l^2,r=(l&28)|((l+3)&3);
    v=gb(v);
    v.b=permute_lane(v.b,p); v.c=permute_lane(v.c,q); v.d=permute_lane(v.d,r);
    v=gb(v);
    v.b=permute_lane(v.b,r); v.c=permute_lane(v.c,q); v.d=permute_lane(v.d,p);
    return v;
}
inline Quad exchange(Quad v,uint l){
    if(l&8)v=Quad{v.b,v.a,v.d,v.c};
    if(l&16)v=Quad{v.c,v.d,v.a,v.b};
    return v;
}
inline Quad transpose_block(Quad v,uint l){
    v=exchange(v,l);
    uint i=(l&25)|((l&2)<<1)|((l&4)>>1);
    v=Quad{permute_lane(v.a,i),permute_lane(v.b,i^8),permute_lane(v.c,i^16),permute_lane(v.d,i^24)};
    return exchange(v,l);
}
inline Quad apply_g(Quad x,uint l){
    Quad v=transpose_block(perm(transpose_block(perm(x,l),l),l),l);
    return Quad{v.a^x.a,v.b^x.b,v.c^x.c,v.d^x.d};
}
inline void store_block(device ulong *p,Quad v){p[0]=v.a;p[4]=v.b;p[8]=v.c;p[12]=v.d;}
inline Quad load_block(device ulong *p){return Quad{p[0],p[4],p[8],p[12]};}
kernel void populate(device ulong *mem [[buffer(0)]],uint gid [[threadgroup_position_in_grid]],uint l [[thread_index_in_simdgroup]]){
    uint slot=(l/4)*16+(l&3);
    device ulong *p=mem+gid*131072+slot;
    Quad v=load_block(p+128);
    for(uint segment=0; segment<8; segment++){
        Quad address={0,0,0,0};
        if(segment<4){
            address.a=slot==2?segment/2:slot==3?1024:0;
            address.b=slot==0?1:slot==1?2:slot==2?1+(segment&1):0;
            address=apply_g(apply_g(address,l),l);
        }
        for(uint j=segment==0?2:0;j<128;j++){
            uint idx=segment*128+j;
            uint value;
            if(segment<4){
                ulong w=(j&8)?((j&4)?address.d:address.c):((j&4)?address.b:address.a);
                value=simd_shuffle(uint(w),ushort((j/16)*4+(j&3)));
            }else value=simd_shuffle(uint(v.a),ushort(0));
            uint ref=idx-2-mulhi(idx-1,mulhi(value,value));
            Quad prev=load_block(p+128*ref);
            v=apply_g(Quad{v.a^prev.a,v.b^prev.b,v.c^prev.c,v.d^prev.d},l);
            store_block(p+idx*128,v);
        }
    }
}
