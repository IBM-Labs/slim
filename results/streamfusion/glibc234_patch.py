#!/usr/bin/env python3
"""usage: glibc234_patch.py IN.so OUT.so"""
import struct, sys
REMAP = {b'GLIBC_2.35': b'GLIBC_2.2.5', b'GLIBCXX_3.4.30': b'GLIBCXX_3.4.11'}
def elf_hash(n):
    h = 0
    for c in n:
        h = (h << 4) + c; g = h & 0xf0000000
        if g: h ^= g >> 24
        h &= ~g
    return h & 0xffffffff
b = bytearray(open(sys.argv[1], 'rb').read())
assert b[:4] == b'\x7fELF' and b[4] == 2 and b[5] == 1
shoff, = struct.unpack_from('<Q', b, 0x28); shentsize, shnum, shstrndx = struct.unpack_from('<HHH', b, 0x3a)
secs = [struct.unpack_from('<IIQQQQIIQQ', b, shoff + i * shentsize) for i in range(shnum)]
def name(off, stroff):
    e = b.index(b'\0', stroff + off); return bytes(b[stroff + off:e])
shstr = secs[shstrndx][4]
S = {name(s[0], shstr): s for s in secs}
vr = S[b'.gnu.version_r']; dynstr = secs[vr[6]][4]
def stroff_of(s):
    ds = bytes(b[dynstr:dynstr + secs[vr[6]][5]]); i = ds.find(b'\0' + s + b'\0'); assert i >= 0, s; return i + 1
off = vr[4]; changed = []
while True:
    vn_version, vn_cnt, vn_file, vn_aux, vn_next = struct.unpack_from('<HHIII', b, off)
    a = off + vn_aux
    for _ in range(vn_cnt):
        h, fl, other, nm, nxt = struct.unpack_from('<IHHII', b, a)
        s = name(nm, dynstr)
        if s in REMAP:
            t = REMAP[s]; struct.pack_into('<IHHII', b, a, elf_hash(t), fl, other, stroff_of(t), nxt)
            changed.append(f'{name(vn_file, dynstr).decode()}: {s.decode()} -> {t.decode()} (index {other})')
        a += nxt
    if not vn_next: break
    off += vn_next
open(sys.argv[2], 'wb').write(b); print('\n'.join(changed))
