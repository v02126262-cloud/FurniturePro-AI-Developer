"""Linux seccomp guard: deny setsid/setpgid so descendants stay in the inherited process group."""
from __future__ import annotations
import ctypes, errno, os, platform, sys
class LinuxProcessGroupGuardError(RuntimeError): pass
_ARCH = {"x86_64": (0xC000003E,109,112), "amd64": (0xC000003E,109,112), "aarch64": (0xC00000B7,154,157), "arm64": (0xC00000B7,154,157)}
class _Filter(ctypes.Structure): _fields_ = [("code",ctypes.c_ushort),("jt",ctypes.c_ubyte),("jf",ctypes.c_ubyte),("k",ctypes.c_uint)]
class _Program(ctypes.Structure): _fields_ = [("length",ctypes.c_ushort),("filters",ctypes.POINTER(_Filter))]
def install_linux_process_group_guard():
    if not sys.platform.startswith("linux"): return False
    details = _ARCH.get(platform.machine().lower())
    if details is None: raise LinuxProcessGroupGuardError("Unsupported Linux architecture for process-group seccomp guard.")
    arch, setpgid_nr, setsid_nr = details
    ins = (_Filter * 11)(_Filter(0x20,0,0,4),_Filter(0x15,1,0,arch),_Filter(0x06,0,0,0x80000000),_Filter(0x20,0,0,0),_Filter(0x35,0,1,0x40000000),_Filter(0x06,0,0,0x00050000|errno.EPERM),_Filter(0x15,0,1,setpgid_nr),_Filter(0x06,0,0,0x00050000|errno.EPERM),_Filter(0x15,0,1,setsid_nr),_Filter(0x06,0,0,0x00050000|errno.EPERM),_Filter(0x06,0,0,0x7FFF0000))
    prog = _Program(len(ins),ctypes.cast(ins,ctypes.POINTER(_Filter)))
    libc=ctypes.CDLL(None,use_errno=True); prctl=libc.prctl
    prctl.argtypes=(ctypes.c_int,ctypes.c_ulong,ctypes.c_void_p,ctypes.c_ulong,ctypes.c_ulong); prctl.restype=ctypes.c_int
    if prctl(38,1,None,0,0)!=0: raise LinuxProcessGroupGuardError("Could not set no_new_privs.") from OSError(ctypes.get_errno(),os.strerror(ctypes.get_errno()))
    if prctl(22,2,ctypes.byref(prog),0,0)!=0: raise LinuxProcessGroupGuardError("Could not install seccomp filter.") from OSError(ctypes.get_errno(),os.strerror(ctypes.get_errno()))
    return True
if __name__ == "__main__":
    if len(sys.argv)<3 or sys.argv[1]!="--": raise SystemExit("usage: posix_exec_guard.py -- executable [args...]")
    try:
        install_linux_process_group_guard(); os.execvpe(sys.argv[2],sys.argv[2:],os.environ)
    except BaseException as exc:
        print("guarded exec failed: "+str(exc),file=sys.stderr,flush=True); raise SystemExit(126)
