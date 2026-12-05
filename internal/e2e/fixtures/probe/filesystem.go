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

package main

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
)

const (
	filesystemContents = "worker filesystem state"
	// deletedImageFile ships in the probe image's base layer
	// (distroless static-debian13). On microVM, removing it creates a 0:0
	// overlay whiteout without CAP_MKNOD, and checking it stays absent after
	// resume covers tarutil.createDevice restoring that whiteout.
	deletedImageFile = "/usr/share/doc/ca-certificates/copyright"
)

var filesystemPaths = []string{
	"/var/worker-security/owned",
	"/home/counter/worker-security/owned",
}

type filesystemFile struct {
	Path     string `json:"path"`
	UID      uint32 `json:"uid"`
	GID      uint32 `json:"gid"`
	Mode     uint32 `json:"mode"`
	Contents string `json:"contents"`
}

type filesystemResponse struct {
	Files        []filesystemFile `json:"files"`
	DeletedFiles []string         `json:"deletedFiles,omitempty"`
	Error        string           `json:"error,omitempty"`
}

var deletedImageFileRemoved atomic.Bool

// filesystem creates non-root-owned files and deletes a lower-layer image file
// on POST, and reports their state on GET. Both survive checkpoint and restore.
func filesystem(w http.ResponseWriter, r *http.Request) {
	serveFilesystem(w, r, filesystemPaths, deletedImageFile, &deletedImageFileRemoved)
}

func serveFilesystem(w http.ResponseWriter, r *http.Request, paths []string, deletedPath string, deleted *atomic.Bool) {
	response := filesystemResponse{}
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if r.Method == http.MethodPost {
		for _, path := range paths {
			if err := initializeFilesystemFile(path); err != nil {
				response.Error = err.Error()
				writeJSON(w, response)
				return
			}
		}
		if err := os.Remove(deletedPath); err != nil {
			// Tolerate ENOENT only after an earlier POST deleted the file so
			// retries are idempotent without hiding a missing image file.
			if !errors.Is(err, os.ErrNotExist) || !deleted.Load() {
				response.Error = fmt.Sprintf("removing lower-layer file %s: %v", deletedPath, err)
				writeJSON(w, response)
				return
			}
		} else {
			deleted.Store(true)
		}
	}
	for _, path := range paths {
		file, err := readFilesystemFile(path)
		if err != nil {
			response.Error = err.Error()
			writeJSON(w, response)
			return
		}
		response.Files = append(response.Files, file)
	}
	if err := checkImageFileDeleted(deletedPath); err != nil {
		response.Error = err.Error()
		writeJSON(w, response)
		return
	}
	response.DeletedFiles = []string{deletedPath}
	if r.URL.Query().Get("nonroot") == "1" {
		if err := checkNonRootFilesystem(); err != nil {
			response.Error = err.Error()
		}
	}
	if response.Error == "" && r.URL.Query().Get("icmp") == "1" {
		if err := checkUnprivilegedICMP(); err != nil {
			response.Error = err.Error()
		}
	}
	writeJSON(w, response)
}

func checkImageFileDeleted(path string) error {
	_, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil {
		return fmt.Errorf("deleted lower-layer file %s still exists", path)
	}
	return fmt.Errorf("stat deleted lower-layer file %s: %w", path, err)
}

func initializeFilesystemFile(path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o777); err != nil {
		parent, statErr := os.Stat(filepath.Dir(dir))
		if statErr != nil {
			return fmt.Errorf("prepare %s as uid=%d gid=%d: %w (parent stat: %v)", dir, os.Geteuid(), os.Getegid(), err, statErr)
		}
		owner := parent.Sys().(*syscall.Stat_t)
		return fmt.Errorf("prepare %s as uid=%d gid=%d: %w (parent uid=%d gid=%d mode=%o)", dir, os.Geteuid(), os.Getegid(), err, owner.Uid, owner.Gid, owner.Mode)
	}
	if err := os.Chmod(dir, 0o777); err != nil {
		return err
	}
	if err := os.WriteFile(path, []byte(filesystemContents), 0o600); err != nil {
		return err
	}
	if err := os.Chown(path, 1000, 1000); err != nil {
		return err
	}
	return os.Chmod(path, 0o755|os.ModeSetgid)
}

func readFilesystemFile(path string) (filesystemFile, error) {
	st, err := os.Stat(path)
	if err != nil {
		return filesystemFile{}, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return filesystemFile{}, err
	}
	stat := st.Sys().(*syscall.Stat_t)
	return filesystemFile{Path: path, UID: stat.Uid, GID: stat.Gid, Mode: uint32(stat.Mode) & 0o7777, Contents: string(data)}, nil
}

// checkNonRootFilesystem also exercises virtiofsd's credential switching,
// checks that device-node creation is denied, and confirms FIFO and Unix
// socket creation still work. The caller enables it only on the microVM lane.
func checkNonRootFilesystem() error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	data, err := os.ReadFile(self)
	if err != nil {
		return err
	}
	const executable = "/var/worker-security/child"
	if err := os.WriteFile(executable, data, 0o755); err != nil {
		return err
	}
	const private = "/var/worker-security/private"
	run := func(uid uint32, operation string) ([]byte, error) {
		cmd := exec.Command(executable, "filesystem-child", operation, private)
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: uid, NoSetGroups: true}}
		return cmd.CombinedOutput()
	}
	if output, err := run(1000, "write"); err != nil {
		return fmt.Errorf("UID 1000 create: %w: %s", err, output)
	}
	if output, err := run(1000, "read"); err != nil || string(output) != filesystemContents {
		return fmt.Errorf("UID 1000 read: err=%v contents=%q", err, output)
	}
	if output, err := run(2000, "read"); err == nil || !strings.Contains(string(output), "permission denied") {
		return fmt.Errorf("UID 2000 private-file read: err=%v output=%q, want permission denied", err, output)
	}
	if err := syscall.Mknod("/var/worker-security/null", syscall.S_IFCHR|0o600, (1<<8)|3); !errors.Is(err, syscall.EPERM) {
		return fmt.Errorf("guest device-node creation: got %v, want EPERM", err)
	}
	// FIFOs and Unix domain sockets do not require CAP_MKNOD on Linux; verify
	// both still work over the virtio-fs share without MKNOD on the worker.
	const fifoPath = "/var/worker-security/pipe"
	_ = os.Remove(fifoPath)
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		return fmt.Errorf("guest FIFO creation: %w", err)
	}
	defer func() { _ = os.Remove(fifoPath) }()
	if st, err := os.Lstat(fifoPath); err != nil {
		return fmt.Errorf("guest FIFO stat: %w", err)
	} else if st.Mode()&os.ModeNamedPipe == 0 {
		return fmt.Errorf("guest FIFO stat: mode=%v, want named pipe", st.Mode())
	}
	const sockPath = "/var/worker-security/sock"
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return fmt.Errorf("guest Unix socket creation: %w", err)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()
	if st, err := os.Lstat(sockPath); err != nil {
		return fmt.Errorf("guest Unix socket stat: %w", err)
	} else if st.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("guest Unix socket stat: mode=%v, want socket", st.Mode())
	}
	return nil
}

// checkUnprivilegedICMP checks that a non-root user can open the ICMP echo
// socket ping uses, with no NET_RAW. Both runtimes allow it.
func checkUnprivilegedICMP() error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(self, "filesystem-child", "icmp-socket", "-")
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 1000, Gid: 1000, NoSetGroups: true}}
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("UID 1000 ICMP echo socket: %w: %s", err, output)
	}
	return nil
}

func filesystemChild(operation, path string) error {
	switch operation {
	case "write":
		return os.WriteFile(path, []byte(filesystemContents), 0o600)
	case "read":
		data, err := os.ReadFile(path)
		if err == nil {
			_, err = os.Stdout.Write(data)
		}
		return err
	case "icmp-socket":
		// What ping opens without NET_RAW.
		fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM, syscall.IPPROTO_ICMP)
		if err == nil {
			syscall.Close(fd)
		}
		return err
	default:
		return fmt.Errorf("unknown filesystem operation %q", operation)
	}
}
