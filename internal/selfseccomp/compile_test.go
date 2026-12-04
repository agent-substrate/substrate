//go:build linux

// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package selfseccomp

import (
	"encoding/binary"
	"testing"

	"golang.org/x/net/bpf"
	"golang.org/x/sys/unix"
)

// seccompDataWithArg0 encodes struct seccomp_data fields read by the filter:
// nr (0..3), arch (4..7), args[0] low (16..19), and args[0] high (20..23).
// Each 32-bit word is big-endian because x/net/bpf's VM decodes LoadAbsolute
// in network byte order rather than host byte order.
func seccompDataWithArg0(nr int32, arch, argLow, argHigh uint32) []byte {
	b := make([]byte, 24)
	binary.BigEndian.PutUint32(b[0:4], uint32(nr))
	binary.BigEndian.PutUint32(b[4:8], arch)
	binary.BigEndian.PutUint32(b[16:20], argLow)
	binary.BigEndian.PutUint32(b[20:24], argHigh)
	return b
}

func seccompData(nr int32, arch uint32) []byte {
	return seccompDataWithArg0(nr, arch, 0, 0)
}

func runFilter(t *testing.T, vm *bpf.VM, in []byte) uint32 {
	t.Helper()
	ret, err := vm.Run(in)
	if err != nil {
		t.Fatalf("vm.Run: %v", err)
	}
	return uint32(ret)
}

func TestCompileAllowsExactlyTheProfileList(t *testing.T) {
	for _, tt := range []struct {
		goarch string
		arch   uint32
	}{
		{"amd64", unix.AUDIT_ARCH_X86_64},
		{"arm64", unix.AUDIT_ARCH_AARCH64},
	} {
		t.Run(tt.goarch, func(t *testing.T) {
			insts, err := compileInstructions(tt.goarch)
			if err != nil {
				t.Fatalf("compileInstructions(%s): %v", tt.goarch, err)
			}
			if len(insts) > unix.BPF_MAXINSNS {
				t.Fatalf("instruction count %d exceeds BPF_MAXINSNS (%d)", len(insts), unix.BPF_MAXINSNS)
			}
			vm, err := bpf.NewVM(insts)
			if err != nil {
				t.Fatalf("bpf.NewVM: %v", err)
			}

			allowed := map[uint32]bool{}
			for _, n := range allowedSyscallsByArch[tt.goarch] {
				allowed[n] = true
			}
			if len(allowed) == 0 {
				t.Fatalf("no allowed syscalls for %s", tt.goarch)
			}

			// The sweep below passes args[0]=0, so conditional syscalls whose
			// rules allow 0 (socket, personality) also return ALLOW.
			allowedAtZeroArg := map[uint32]bool{}
			for _, c := range conditionalSyscallsByArch[tt.goarch] {
				for _, r := range c.Rules {
					if (r.Op == opLessThan && 0 < r.Value) || (r.Op == opEqual && r.Value == 0) {
						allowedAtZeroArg[c.Nr] = true
						break
					}
				}
			}

			var maxN uint32
			for n := range allowed {
				if n > maxN {
					maxN = n
				}
			}
			for n := range allowedAtZeroArg {
				if n > maxN {
					maxN = n
				}
			}

			maxKnown := maxKnownSyscallByArch[tt.goarch]
			if maxN > maxKnown {
				t.Fatalf("highest allowed syscall %d is above maxKnownSyscall %d", maxN, maxKnown)
			}
			for n := uint32(0); n <= maxKnown+50; n++ {
				want := uint32(retDeny)
				switch {
				case n > maxKnown:
					want = retNoSys
				case allowed[n] || allowedAtZeroArg[n]:
					want = retAllow
				}
				if got := runFilter(t, vm, seccompData(int32(n), tt.arch)); got != want {
					t.Errorf("nr=%d: got %#x, want %#x", n, got, want)
				}
			}

			// Syscall numbers above the highest known one get ENOSYS, so a
			// newer runtime takes its fallback path.
			for _, n := range []int32{int32(maxKnown) + 1, 1000, 4000} {
				if got := runFilter(t, vm, seccompData(n, tt.arch)); got != retNoSys {
					t.Errorf("nr=%d: got %#x, want ENOSYS (%#x)", n, got, retNoSys)
				}
			}
			// On amd64, x32 syscalls (and -1, which has the x32 bit set) are
			// denied with EPERM before the ENOSYS check.
			if tt.goarch == "amd64" {
				for _, n := range []int32{x32SyscallBit, x32SyscallBit | 1, -1} {
					if got := runFilter(t, vm, seccompData(n, tt.arch)); got != retDeny {
						t.Errorf("nr=%#x: got %#x, want EPERM (%#x)", uint32(n), got, retDeny)
					}
				}
			}

			wrongArch := uint32(unix.AUDIT_ARCH_AARCH64)
			if tt.goarch == "arm64" {
				wrongArch = uint32(unix.AUDIT_ARCH_X86_64)
			}
			if got := runFilter(t, vm, seccompData(0, wrongArch)); got != unix.SECCOMP_RET_KILL_PROCESS {
				t.Errorf("wrong arch: got %#x, want SECCOMP_RET_KILL_PROCESS", got)
			}
		})
	}
}

func TestCompileConditionalSyscalls(t *testing.T) {
	const (
		afUnix  = 1
		afInet  = 2
		afInet6 = 10
		afAlg   = 38
		afVsock = 40
	)
	for _, tt := range []struct {
		goarch string
		arch   uint32
	}{
		{"amd64", unix.AUDIT_ARCH_X86_64},
		{"arm64", unix.AUDIT_ARCH_AARCH64},
	} {
		t.Run(tt.goarch, func(t *testing.T) {
			insts, err := compileInstructions(tt.goarch)
			if err != nil {
				t.Fatalf("compileInstructions(%s): %v", tt.goarch, err)
			}
			vm, err := bpf.NewVM(insts)
			if err != nil {
				t.Fatalf("bpf.NewVM: %v", err)
			}

			conds := conditionalSyscallsByArch[tt.goarch]
			if len(conds) != 3 {
				t.Fatalf("conditionalSyscallsByArch[%s] has %d entries, want 3 (bpf, socket, personality)", tt.goarch, len(conds))
			}

			var bpfNr, socketNr, personalityNr uint32
			for _, c := range conds {
				switch c.Name {
				case "bpf":
					bpfNr = c.Nr
				case "socket":
					socketNr = c.Nr
				case "personality":
					personalityNr = c.Nr
				default:
					t.Fatalf("unexpected conditional syscall %q", c.Name)
				}
			}

			for _, d := range []struct {
				domain uint32
				want   uint32
			}{
				{afUnix, retAllow},
				{afInet, retAllow},
				{afInet6, retAllow},
				{37, retAllow}, // highest domain allowed by < 38
				{afAlg, retDeny},
				{39, retAllow}, // AF_NFC
				{afVsock, retDeny},
				{41, retAllow}, // AF_KCM
				{45, retAllow}, // AF_MCTP
				{46, retDeny},
			} {
				if got := runFilter(t, vm, seccompDataWithArg0(int32(socketNr), tt.arch, d.domain, 0)); got != d.want {
					t.Errorf("socket(%d): got %#x, want %#x", d.domain, got, d.want)
				}
			}
			if got := runFilter(t, vm, seccompDataWithArg0(int32(socketNr), tt.arch, afInet, 1)); got != retDeny {
				t.Errorf("socket(AF_INET | 1<<32): got %#x, want EPERM (%#x)", got, retDeny)
			}

			for _, d := range []struct {
				flags uint32
				want  uint32
			}{
				{0x0, retAllow},        // PER_LINUX
				{0x8, retAllow},        // PER_LINUX32
				{0x20000, retAllow},    // UNAME26
				{0x20008, retAllow},    // UNAME26|PER_LINUX32
				{0xffffffff, retAllow}, // query current personality
				{0x1, retDeny},
				{0x0040000, retDeny}, // ADDR_NO_RANDOMIZE
				{0x0400000, retDeny}, // READ_IMPLIES_EXEC
			} {
				if got := runFilter(t, vm, seccompDataWithArg0(int32(personalityNr), tt.arch, d.flags, 0)); got != d.want {
					t.Errorf("personality(%#x): got %#x, want %#x", d.flags, got, d.want)
				}
			}
			if got := runFilter(t, vm, seccompDataWithArg0(int32(personalityNr), tt.arch, 0x8, 1)); got != retDeny {
				t.Errorf("personality(PER_LINUX32 | 1<<32): got %#x, want EPERM (%#x)", got, retDeny)
			}

			// bpf: only the commands runsc uses for its cgroup v2 device filter.
			for _, d := range []struct {
				cmd  uint32
				want uint32
			}{
				{unix.BPF_PROG_LOAD, retAllow},
				{unix.BPF_PROG_ATTACH, retAllow},
				{unix.BPF_PROG_GET_FD_BY_ID, retAllow},
				{unix.BPF_OBJ_GET_INFO_BY_FD, retAllow},
				{unix.BPF_MAP_CREATE, retDeny},
				{unix.BPF_MAP_LOOKUP_ELEM, retDeny},
				{unix.BPF_MAP_UPDATE_ELEM, retDeny},
				{unix.BPF_OBJ_PIN, retDeny},
				{unix.BPF_OBJ_GET, retDeny},
				{unix.BPF_PROG_DETACH, retDeny},
				{unix.BPF_PROG_TEST_RUN, retDeny},
				{unix.BPF_MAP_GET_FD_BY_ID, retDeny},
				{unix.BPF_PROG_QUERY, retDeny},
				{unix.BPF_RAW_TRACEPOINT_OPEN, retDeny},
				{unix.BPF_BTF_LOAD, retDeny},
				{unix.BPF_LINK_CREATE, retDeny},
				{unix.BPF_ENABLE_STATS, retDeny},
				{0xffffffff, retDeny},
			} {
				if got := runFilter(t, vm, seccompDataWithArg0(int32(bpfNr), tt.arch, d.cmd, 0)); got != d.want {
					t.Errorf("bpf(%d): got %#x, want %#x", d.cmd, got, d.want)
				}
			}
			if got := runFilter(t, vm, seccompDataWithArg0(int32(bpfNr), tt.arch, unix.BPF_PROG_LOAD, 1)); got != retDeny {
				t.Errorf("bpf(BPF_PROG_LOAD | 1<<32): got %#x, want EPERM (%#x)", got, retDeny)
			}
		})
	}
}

// TestPinRingSyscalls checks the syscalls runsc uses for its pin ring: setup
// and register are allowed, enter is denied.
func TestPinRingSyscalls(t *testing.T) {
	for _, tt := range []struct {
		goarch string
		arch   uint32
	}{
		{"amd64", unix.AUDIT_ARCH_X86_64},
		{"arm64", unix.AUDIT_ARCH_AARCH64},
	} {
		t.Run(tt.goarch, func(t *testing.T) {
			insts, err := compileInstructions(tt.goarch)
			if err != nil {
				t.Fatal(err)
			}
			vm, err := bpf.NewVM(insts)
			if err != nil {
				t.Fatal(err)
			}
			// io_uring syscall numbers are the same on amd64 and arm64.
			for _, c := range []struct {
				name string
				nr   int32
				want uint32
			}{
				{"io_uring_setup", unix.SYS_IO_URING_SETUP, retAllow},
				{"io_uring_register", unix.SYS_IO_URING_REGISTER, retAllow},
				{"io_uring_enter", unix.SYS_IO_URING_ENTER, retDeny},
			} {
				if got := runFilter(t, vm, seccompData(c.nr, tt.arch)); got != c.want {
					t.Errorf("%s: got %#x, want %#x", c.name, got, c.want)
				}
			}
		})
	}
}

func TestCompileUnknownArch(t *testing.T) {
	if _, err := compile("riscv64"); err == nil {
		t.Error("compile(riscv64) = nil, want error")
	}
}
