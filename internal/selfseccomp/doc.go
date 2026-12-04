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

// Package selfseccomp compiles and installs the worker's seccomp-bpf filter.
//
// Worker pods keep seccompProfile: Unconfined. RuntimeDefault denies
// pivot_root, which runsc and virtiofsd use to build their own sandboxes, and
// changing the worker pod template to a Localhost profile would roll every
// WorkerPool when ate-controller is upgraded (docs/reference/version-skew-policy.md).
// Instead, ateworker-gvisor and ateworker-microvm call InstallOnce before
// pid1.RunIfPID1, so PID 1, the worker it starts, runsc, virtiofsd and
// cloud-hypervisor all run under one filter. runsc, virtiofsd and
// cloud-hypervisor still install their own, narrower filters on top. Processes
// started with kubectl exec do not inherit the filter.
//
// The filter kills the process on an architecture mismatch, returns ENOSYS for
// syscall numbers above the highest one in the vendored golang.org/x/sys/unix,
// and returns EPERM for any other syscall it does not allow. It allows:
//
//   - The allow list of moby's default profile (github.com/moby/profiles,
//     seccomp/v0.2.4): every syscall it allows without a capability or
//     architecture condition, plus ptrace and process_vm_readv/writev.
//   - The namespace and mount syscalls the workers need: chroot, clone, clone3,
//     fsconfig, fsmount, fsopen, mount, mount_setattr, move_mount, open_tree,
//     pivot_root, setns, umount2 and unshare.
//   - io_uring_setup and io_uring_register for runsc's pin ring. io_uring_enter
//     stays denied.
//   - socket for moby's address families, which exclude AF_ALG and AF_VSOCK,
//     and personality with moby's arguments.
//   - bpf for the four commands runsc uses to set a cgroup v2 device filter:
//     BPF_PROG_LOAD, BPF_PROG_ATTACH, BPF_PROG_GET_FD_BY_ID and
//     BPF_OBJ_GET_INFO_BY_FD. gVisor nightly 2026-12-02 needs them in
//     runsc create. Other bpf commands stay denied.
//
// Compared with Unconfined, it denies module loading, kexec_load, the kernel
// keyring, bpf maps, links and detach, perf_event_open, io_uring_enter,
// userfaultfd and open_by_handle_at, among others.
//
// The worker image's filter limits which runsc, virtiofsd and cloud-hypervisor
// versions a SandboxConfig can run on it. A newer runtime that needs a syscall
// the filter denies gets EPERM. See the SandboxConfig section of
// docs/reference/version-skew-policy.md.
//
// The syscall lists are in gen/syscalls.go. After changing them, run
// go generate ./internal/selfseccomp, which writes amd64_syscallnum.go and
// arm64_syscallnum.go. go test ./internal/selfseccomp/gen fails when they are
// out of date.
package selfseccomp

// The directive sits here, in a file with no build constraint, so that
// go generate also reaches this package on macOS.
//
//go:generate go run ./gen -out .
