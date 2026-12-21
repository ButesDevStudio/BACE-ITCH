"""Darwin file-local cache controls for immutable private benchmark files.

evict(path) checks all file pages on two fresh MAP_SHARED mappings. warm(path)
reads every byte with ordinary cached reads and checks all pages. Both raise
if the OS did not reach the requested state. Never run on a live writer.
No machine-wide purge, privileges, file writes or permanent cache settings.

A zero count describes the unified file cache at the instant of observation.
It does not prove subsequent disk I/O or SSD/media latency. Keep a separate
proc_pid_rusage delta around the actual query and exclude probe time from it.
"""
import ctypes as C
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import stat
import sys
import tempfile
import time
from contextlib import contextmanager

if sys.platform != 'darwin':
    raise RuntimeError('These constants and semantics require Darwin')

PAGE = os.sysconf('SC_PAGE_SIZE')
PROT_READ, MAP_SHARED = 1, 1
MS_SYNC, MS_INVALIDATE = 0x10, 2
F_NOCACHE = 48
INCORE, PAGED_OUT = 1, 0x20
WINDOW = 32 * 1024**2
lib = C.CDLL(None, use_errno=True)
proc = C.CDLL('/usr/lib/libproc.dylib', use_errno=True)
lib.mmap.argtypes = [C.c_void_p,C.c_size_t,C.c_int,C.c_int,C.c_int,C.c_int64]
lib.mmap.restype = C.c_void_p
lib.mincore.argtypes = [C.c_void_p,C.c_size_t,C.c_void_p]
lib.msync.argtypes = [C.c_void_p,C.c_size_t,C.c_int]
lib.munmap.argtypes = [C.c_void_p,C.c_size_t]
proc.proc_pid_rusage.argtypes = [C.c_int,C.c_int,C.c_void_p]


def check(rc):
    if rc != 0:
        err = C.get_errno()
        raise OSError(err,os.strerror(err))


def disk_counter(pid=None):
    # Darwin rusage_info_v2, UUID + 16 uint64s + disk bytes read/written.
    buf = (C.c_uint64*20)()
    check(proc.proc_pid_rusage(os.getpid() if pid is None else pid,2,C.byref(buf)))
    return int(buf[18])


@contextmanager
def _mapping(fd,offset,n):
    ptr = lib.mmap(None,n,PROT_READ,MAP_SHARED,fd,offset)
    if ptr is None or ptr == C.c_void_p(-1).value:
        check(-1)
    try:
        yield ptr
    finally:
        check(lib.munmap(ptr,n))


def _identity(st):
    return st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns


@contextmanager
def _file(path):
    fd=os.open(path,os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info=os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size<=0:
            raise ValueError('Expected a nonempty regular benchmark file')
        yield fd,info.st_size
        if (_identity(info)!=_identity(os.fstat(fd)) or
                _identity(info)!=_identity(os.stat(path,follow_symlinks=False))):
            raise RuntimeError('Benchmark file changed during cache preparation')
    finally:
        os.close(fd)


# Count each presence bit independently. bytes.translate and count avoid
# dispatching two Python loops per page for every mapping of a large archive.
_INCORE_MAP=bytes(int(bool(c&INCORE)) for c in range(256))
_PAGED_MAP=bytes(int(bool(c&PAGED_OUT)) for c in range(256))


def _counts(data):
    return (data.translate(_INCORE_MAP).count(1),
            data.translate(_PAGED_MAP).count(1))


def _mincore(ptr,n):
    count=(n+PAGE-1)//PAGE
    flags=(C.c_ubyte*count)()
    check(lib.mincore(ptr,n,flags))
    return _counts(bytes(flags))


def _count(fd,size,invalidate=False):
    # mincore is only meaningful on this file's own shared mapping. Never
    # use an anonymous copy, ACCESS_COPY or a manually faulted probe page.
    resident=paged_out=0
    for offset in range(0,size,WINDOW):
        n=min(WINDOW,size-offset)
        with _mapping(fd,offset,n) as ptr:
            if invalidate:
                check(lib.msync(ptr,n,MS_SYNC|MS_INVALIDATE))
            a,b=_mincore(ptr,n)
            resident+=a
            paged_out+=b
    return resident,paged_out


def _read(fd,size):
    buf=bytearray(min(4*1024**2,size))
    os.lseek(fd,0,os.SEEK_SET)
    total=0
    while total<size:
        n=os.readv(fd,[buf])
        if n==0:
            raise EOFError('Unexpected end of cache probe')
        total+=n
    if total!=size:
        raise RuntimeError('Archive length changed')


def _fill_holes(fd,size):
    # Sequential reads of multi-GB archives sometimes leave gaps on Darwin.
    # Touch only missing pages, before the timer, then require full residency
    # on three fresh mappings. No pinning or change to cold preparation.
    filled=0
    for offset in range(0,size,WINDOW):
        n=min(WINDOW,size-offset)
        with _mapping(fd,offset,n) as ptr:
            flags=(C.c_ubyte*((n+PAGE-1)//PAGE))()
            check(lib.mincore(ptr,n,flags))
            for j,flag in enumerate(bytes(flags)):
                if not flag & INCORE or flag & PAGED_OUT:
                    if not os.pread(fd,1,offset+j*PAGE):
                        raise EOFError('short warm read')
                    filled+=1
    return filled

def _prepare(path,mode):
    start=time.monotonic_ns()
    with _file(path) as (fd,size):
        pages=(size+PAGE-1)//PAGE
        before,initial_paged=_count(fd,size)
        method='MAP_SHARED mincore'
        if mode=='evict':
            # Require zero both on the invalidated view and on two views
            # that never issued msync. These are independent mappings.
            method='MS_SYNC|MS_INVALIDATE on read-only MAP_SHARED + fresh mincore x2'
            first=_count(fd,size,True)
            expected=0
        elif mode=='warm':
            method='cached sequential read + fresh MAP_SHARED mincore x2'
            _read(fd,size)
            first=_count(fd,size)
            expected=pages
        else:
            return dict(method=method,size=size,page_size=PAGE,pages=pages,
                        resident_pages=before,resident_fraction=before/pages,paged_out=initial_paged)
        second=_count(fd,size)
        final=_count(fd,size)
        if mode=='warm':
            for attempt in range(4):
                if all(m==(expected,0) for m in (first,second,final)):
                    break
                filled=_fill_holes(fd,size)
                method+=f' + {filled} pread page touches and three fresh mincore checks'
                first,second,final=(_count(fd,size) for _ in range(3))
        if any(m!=(expected,0) for m in (first,second,final)):
            raise RuntimeError(f'{mode} unverifiable. Expected ({expected},0) resident and paged-out pages, observed {first}, {second}, {final}')
    return dict(method=method,size=size,pages=pages,page_size=PAGE,before=before,
                after=final[0],resident_pages=final[0],resident_fraction=final[0]/pages,
                before_paged_out=initial_paged,paged_out=final[1],first_check=first[0],
                second_check=second[0],elapsed_ns=time.monotonic_ns()-start,verified=True)


def residency(path):
    return _prepare(path,'observe')


def warm(path):
    return _prepare(path,'warm')


def evict(path):
    return _prepare(path,'evict')


def _test(directory):
    # Every flag combination, both singly and in partial/full mapping groups.
    cases=[bytes([c]) for c in range(256)]
    cases.extend([b'',bytes(range(256)),bytes(range(255))*7,bytes(range(256))*8])
    for case in cases:
        expected=(sum(bool(c&INCORE) for c in case),sum(bool(c&PAGED_OUT) for c in case))
        if _counts(case)!=expected:
            raise RuntimeError('mincore bit mask count mismatch')
    # One synthetic file only. A partial last page helps expose rounding errors.
    with tempfile.NamedTemporaryFile(dir=directory,delete=True) as f:
        for _ in range(30):
            f.write(os.urandom(1024**2))
        f.write(os.urandom(317))
        f.flush()
        os.fsync(f.fileno())
        size=f.tell()
        result={'parity_cases':len(cases),'os':platform.platform(),'probe_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
        def read(cold):
            with _file(f.name) as (fd,length):
                if cold:
                    fcntl.fcntl(fd,F_NOCACHE,1)
                initial=disk_counter()
                _read(fd,length)
                delta=disk_counter()-initial
            return dict(disk_bytes=delta,**residency(f.name))
        result['warm']=warm(f.name)
        result['nocache_on_warm']=read(True)
        result['warm_control']=warm(f.name)
        result['warm_read']=read(False)
        if result['warm_read']['disk_bytes']!=0:
            raise RuntimeError('Warm positive control incurred disk reads')
        # Retain a separate read-only mapping while evicting. The first byte
        # is deliberately faulted so the old mapping is an independent witness.
        with _mapping(f.fileno(),0,size) as alias:
            C.c_ubyte.from_address(alias).value
            result['alias_before']=_mincore(alias,size)
            result['evict']=evict(f.name)
            result['alias_after']=_mincore(alias,size)
            if result['alias_before']!=(result['warm']['pages'],0) or result['alias_after']!=(0,0):
                raise RuntimeError('Alias mapping disagrees with probe')
        result['ordinary_cold_read']=read(False)
        result['ordinary_repeat']=read(False)
        if (result['ordinary_cold_read']['disk_bytes']<size or
            result['ordinary_cold_read']['resident_fraction']!=1 or
            result['ordinary_repeat']['disk_bytes']!=0):
            raise RuntimeError('Unexpected cold or repeated-read counter')
        result['second_evict']=evict(f.name)
        result['nocache_on_cold']=read(True)
        if result['nocache_on_cold']['disk_bytes']<size:
            raise RuntimeError('Cold F_NOCACHE control failed')
        result['verified']=True
        return result


if __name__=='__main__':
    os.umask(0o077)
    print(json.dumps(_test(Path(sys.argv[1])),indent=2))
