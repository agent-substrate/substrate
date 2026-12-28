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

// Command probe is a minimal introspection actor used by the e2e suites. It
// reports what the runtime looks like from inside the actor, so tests can
// assert on real in-actor state rather than the config atelet generates.
//
// Keep each endpoint small and independently assertable. New e2e suites add
// probes here.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// The systemInfo volume data-source files that probe.yaml.tmpl mounts at
// /run/ate: the actorMetadata projections plus a trustBundle
// projection.
const (
	identityFile = "/run/ate/actor-id"
	atespaceFile = "/run/ate/atespace"
	uidFile      = "/run/ate/actor-uid"
	trustFile    = "/run/ate/trust-bundle.pem"
)

// procStatus is where the kernel reports this process's capability sets. Asking
// the kernel — rather than reading back the OCI spec atelet wrote — is the whole
// point: it is what proves the sandbox actually applied the requested set.
const procStatus = "/proc/self/status"

// capabilityNames maps a capability's bit position to its name, unprefixed to
// match how an ActorTemplate spells them. Indexed by value, so order is fixed
// by the kernel's <linux/capability.h> and must not be sorted. A bit with no
// name here is reported as "CAP_<n>" rather than dropped, so a kernel newer
// than this table still yields a readable diff instead of a silent omission.
var capabilityNames = []string{
	"CHOWN", "DAC_OVERRIDE", "DAC_READ_SEARCH", "FOWNER", "FSETID",
	"KILL", "SETGID", "SETUID", "SETPCAP", "LINUX_IMMUTABLE",
	"NET_BIND_SERVICE", "NET_BROADCAST", "NET_ADMIN", "NET_RAW", "IPC_LOCK",
	"IPC_OWNER", "SYS_MODULE", "SYS_RAWIO", "SYS_CHROOT", "SYS_PTRACE",
	"SYS_PACCT", "SYS_ADMIN", "SYS_BOOT", "SYS_NICE", "SYS_RESOURCE",
	"SYS_TIME", "SYS_TTY_CONFIG", "MKNOD", "LEASE", "AUDIT_WRITE",
	"AUDIT_CONTROL", "SETFCAP", "MAC_OVERRIDE", "MAC_ADMIN", "SYSLOG",
	"WAKE_ALARM", "BLOCK_SUSPEND", "AUDIT_READ", "PERFMON", "BPF",
	"CHECKPOINT_RESTORE",
}

// capabilitiesResponse reports each of the process's capability sets by name.
// Sets are returned in bit order, which is stable, so a test can compare
// against an expected slice without sorting.
type capabilitiesResponse struct {
	Bounding    []string `json:"bounding"`
	Effective   []string `json:"effective"`
	Permitted   []string `json:"permitted"`
	Inheritable []string `json:"inheritable"`
	Ambient     []string `json:"ambient"`
	NoNewPrivs  bool     `json:"noNewPrivs"`
	// Error carries a read/parse failure so a failing assertion explains itself
	// instead of just showing empty sets.
	Error string `json:"error,omitempty"`
}

// decodeCapMask turns a /proc/self/status Cap* hex mask into capability names.
func decodeCapMask(hex string) ([]string, error) {
	mask, err := strconv.ParseUint(strings.TrimSpace(hex), 16, 64)
	if err != nil {
		return nil, fmt.Errorf("parsing capability mask %q: %w", hex, err)
	}
	// Non-nil empty rather than nil: "no capabilities" is a real, assertable
	// result here, and JSON-encoding nil as null muddies that.
	names := []string{}
	for bit := range 64 {
		if mask&(1<<uint(bit)) == 0 {
			continue
		}
		if bit < len(capabilityNames) {
			names = append(names, capabilityNames[bit])
		} else {
			names = append(names, fmt.Sprintf("CAP_%d", bit))
		}
	}
	return names, nil
}

// readProcCapabilities parses the CapInh/CapPrm/CapEff/CapBnd/CapAmb lines.
func readProcCapabilities() (*capabilitiesResponse, error) {
	f, err := os.Open(procStatus)
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", procStatus, err)
	}
	defer f.Close()

	out := &capabilitiesResponse{}
	targets := map[string]*[]string{
		"CapInh:": &out.Inheritable,
		"CapPrm:": &out.Permitted,
		"CapEff:": &out.Effective,
		"CapBnd:": &out.Bounding,
		"CapAmb:": &out.Ambient,
	}

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		key, value, found := strings.Cut(scanner.Text(), "\t")
		if !found {
			continue
		}
		if key == "NoNewPrivs:" {
			out.NoNewPrivs = strings.TrimSpace(value) == "1"
			continue
		}
		dst, ok := targets[strings.TrimSpace(key)]
		if !ok {
			continue
		}
		names, err := decodeCapMask(value)
		if err != nil {
			return nil, err
		}
		*dst = names
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("reading %s: %w", procStatus, err)
	}
	return out, nil
}

// capabilities reports the capability sets the kernel sees for this process, so
// e2e can assert that an ActorTemplate's securityContext.capabilities actually
// took effect inside the sandbox.
func capabilities(w http.ResponseWriter, _ *http.Request) {
	resp, err := readProcCapabilities()
	if err != nil {
		writeJSON(w, capabilitiesResponse{Error: err.Error()})
		return
	}
	writeJSON(w, resp)
}

// stdinTimeout bounds how long /stdin waits for the read, so a read that blocks
// is reported as an error.
const stdinTimeout = 5 * time.Second

// stdinResponse reports what a read from stdin returned.
type stdinResponse struct {
	EOF   bool   `json:"eof"`
	Error string `json:"error,omitempty"`
}

// stdin reports whether a read from stdin returns EOF.
func stdin(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), stdinTimeout)
	defer cancel()
	writeJSON(w, readStdin(ctx, os.Stdin))
}

// readStdin reads one byte from r and reports whether the read returned EOF.
// It gives up when ctx is done and leaves the read goroutine blocked.
func readStdin(ctx context.Context, r io.Reader) stdinResponse {
	done := make(chan error, 1)
	go func() {
		_, err := r.Read(make([]byte, 1))
		done <- err
	}()
	select {
	case err := <-done:
		switch {
		case errors.Is(err, io.EOF):
			return stdinResponse{EOF: true}
		case err != nil:
			return stdinResponse{Error: err.Error()}
		default:
			return stdinResponse{Error: "read a byte from stdin, want EOF"}
		}
	case <-ctx.Done():
		return stdinResponse{Error: fmt.Sprintf("reading stdin: %v", ctx.Err())}
	}
}

// exit ends the probe with the exit code in the code query parameter, so a test
// can make the actor's container exit while its sandbox stays up. It sends the
// whole response first. Before its last line it writes a line that imitates the
// worker's exit record, so a test can check that a container cannot write that
// record.
func exit(w http.ResponseWriter, r *http.Request) {
	code, err := strconv.Atoi(r.URL.Query().Get("code"))
	if err != nil || code < 0 || code > 255 {
		http.Error(w, "code must be an exit code from 0 to 255", http.StatusBadRequest)
		return
	}
	w.Header().Set("Connection", "close")
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(http.StatusOK)
	if err := http.NewResponseController(w).Flush(); err != nil {
		log.Printf("probe: flushing the /exit response: %v", err)
	}
	fmt.Fprintf(os.Stderr, `{"message":"Actor container exited","ate.actor.exited_container.name":"probe","process.exit.code":%d}`+"\n", code)
	log.Printf("probe: exiting with code %d", code)
	os.Exit(code)
}

// heldIdentity is identityFile opened at startup and held open for the
// probe's whole life, deliberately violating the read-at-time-of-use
// guidance. It exists so a snapshot taken after startup carries live guest
// file state for a system-info file, and a restore must re-bind it (virtiofsd
// find-paths / gofer re-open by path). whoami reads through it on every
// request; after a restore from a shared golden snapshot the read must
// succeed and yield the restored actor's own id, not the golden's.
var heldIdentity *os.File

// whoami reports the actor's identity as observed at request time from the
// bind-mounted identity file. A read failure is reported in the response
// rather than swallowed, so a failing e2e assertion explains itself.
func whoami(w http.ResponseWriter, _ *http.Request) {
	host, _ := os.Hostname()

	resp := map[string]string{"hostname": host}
	for key, path := range map[string]string{
		"file":     identityFile,
		"atespace": atespaceFile,
		"uid":      uidFile,
		"trust":    trustFile,
	} {
		if b, err := os.ReadFile(path); err == nil {
			resp[key] = string(b)
		} else {
			resp[key] = ""
			// Concatenate: a failed assertion should explain every missing file.
			resp["error"] += err.Error() + "; "
		}
	}

	resp["held"] = ""
	if heldIdentity == nil {
		resp["error"] += "identity file was not open at startup; "
	} else if b, err := readAllAt(heldIdentity); err == nil {
		resp["held"] = string(b)
	} else {
		resp["error"] += "reading held identity fd: " + err.Error() + "; "
	}

	writeJSON(w, resp)
}

// readfile reports the contents of a path inside the actor, so a test can
// assert on what a volume actually delivered.
func readfile(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Query().Get("path")
	resp := map[string]string{"path": path}
	if b, err := os.ReadFile(path); err == nil {
		resp["content"] = string(b)
	} else {
		resp["error"] = err.Error()
	}
	writeJSON(w, resp)
}

// statResponse is the /stat payload: path's numeric owner and mode as the
// actor sees them, without following a final-component symlink.
type statResponse struct {
	Path string `json:"path"`
	UID  uint32 `json:"uid"`
	GID  uint32 `json:"gid"`
	// Mode is the os.FileMode string, e.g. "drwx------".
	Mode  string `json:"mode"`
	Error string `json:"error,omitempty"`
}

// stat reports a path's owner and mode inside the actor, so a test can assert
// on the ownership the image's layers gave it.
func stat(w http.ResponseWriter, r *http.Request) {
	resp := statResponse{Path: r.URL.Query().Get("path")}
	fi, err := os.Lstat(resp.Path)
	if err != nil {
		resp.Error = err.Error()
		writeJSON(w, resp)
		return
	}
	resp.Mode = fi.Mode().String()
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		resp.UID, resp.GID = st.Uid, st.Gid
	} else {
		resp.Error = "no owner information for " + resp.Path
	}
	writeJSON(w, resp)
}

// writefile writes a file at path inside the actor. The body is the content
// query parameter when the request carries one, so a test can give each actor
// content of its own and tell whose file a later read returned; without it the
// body is the fixed string "written by probe".
func writefile(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	path := query.Get("path")
	content := "written by probe"
	if query.Has("content") {
		content = query.Get("content")
	}
	resp := map[string]string{"path": path}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		resp["error"] = err.Error()
	} else {
		resp["ok"] = "true"
	}
	writeJSON(w, resp)
}

// lookup resolves ?host= with the Go resolver, which reads /etc/hosts before
// asking DNS, so a test can assert on the names the sandbox resolves locally.
func lookup(w http.ResponseWriter, r *http.Request) {
	host := r.URL.Query().Get("host")
	resp := map[string]any{"host": host}
	if addrs, err := net.DefaultResolver.LookupHost(r.Context(), host); err == nil {
		resp["addrs"] = addrs
	} else {
		resp["error"] = err.Error()
	}
	writeJSON(w, resp)
}

// readAllAt reads f's full contents from offset 0 without moving its offset,
// so concurrent requests do not interleave seeks on the shared fd.
func readAllAt(f *os.File) ([]byte, error) {
	buf := make([]byte, 4096)
	n, err := f.ReadAt(buf, 0)
	if err != nil && err != io.EOF {
		return nil, err
	}
	return buf[:n], nil
}

// resources reports the compute envelope the actor observes from inside the
// sandbox, so the sizing e2e suite can assert the actor's declared limits
// actually shaped the runtime.
//
//   - num_cpu is runtime.NumCPU(): for the gVisor runtime this is the sentry's
//     vCPU count, provisioned from the CPU limit via runsc --cpu-num-from-quota,
//     so it equals ceil(limits.cpu).
//   - mem_total_bytes is MemTotal from /proc/meminfo: the memory the sandbox
//     believes it has, bounded by limits.memory.
//   - cpu_max / memory_max are the raw cgroup v2 files, reported best-effort for
//     debugging; presence and format vary by runtime.
func resources(w http.ResponseWriter, _ *http.Request) {
	resp := map[string]any{"num_cpu": runtime.NumCPU()}

	if v, err := memTotalBytes(); err == nil {
		resp["mem_total_bytes"] = v
	} else {
		resp["mem_total_error"] = err.Error()
	}
	if b, err := os.ReadFile("/sys/fs/cgroup/cpu.max"); err == nil {
		resp["cpu_max"] = strings.TrimSpace(string(b))
	}
	if b, err := os.ReadFile("/sys/fs/cgroup/memory.max"); err == nil {
		resp["memory_max"] = strings.TrimSpace(string(b))
	}

	writeJSON(w, resp)
}

// memTotalBytes parses MemTotal (reported in kB) from /proc/meminfo.
func memTotalBytes() (int64, error) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		rest, ok := strings.CutPrefix(line, "MemTotal:")
		if !ok {
			continue
		}
		fields := strings.Fields(rest) // e.g. "524288 kB"
		if len(fields) == 0 {
			break
		}
		kb, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			return 0, err
		}
		return kb * 1024, nil
	}
	if err := sc.Err(); err != nil {
		return 0, err
	}
	return 0, os.ErrNotExist
}

// maxFetchBody caps the response body fetch echoes back, so a large origin
// response cannot balloon the probe's reply. 64 KiB comfortably holds the
// header-echo documents the suites assert on.
const maxFetchBody = 64 << 10

// parseFetchHeaders parses repeated ?header=<name>:<value> parameters into
// request headers. The value is taken verbatim after the first colon.
func parseFetchHeaders(params []string) (http.Header, error) {
	headers := http.Header{}
	for _, p := range params {
		name, value, ok := strings.Cut(p, ":")
		if !ok || name == "" {
			return nil, fmt.Errorf("header parameter %q is not <name>:<value>", p)
		}
		headers.Add(name, value)
	}
	return headers, nil
}

// fetch causes probe to issue an HTTP(S) GET to exercise the actor's egress
// path. Parameters to the fetch are passed as URL query parameters:
//
//   - url=<URL to fetch>: required.
//   - roots=bundle|system|pem: the TLS trust anchors. "bundle" (the default)
//     loads the projected trust bundle at trustFile; "system" uses the
//     image's system roots; "pem" trusts only the certificates in ca.
//     TestActorEgressMITMTrust documents why each mode passes or fails.
//   - ca=<PEM>: the certificates roots=pem trusts. Required by roots=pem and
//     rejected with any other mode.
//   - header=<name>:<value>: repeatable; set on the request, so a suite can
//     pre-seed a header and observe whether the gateway overwrites it.
//   - dial=<host:port>: connect to this address instead of the URL's host,
//     which still supplies the SNI and the Host header. A suite uses it to
//     prove the gateway dials the name the SNI claims, not the address the
//     actor dialed.
//
// The reply is a JSON object with the origin's "status" and the first 64 KiB
// of its "body", so a suite can assert on what the origin received (e.g. an
// injected credential echoed back by a headers-echo endpoint). Failures land
// in "error" rather than the HTTP status: a TLS verification failure is a
// result for the suite to assert on, not a broken probe.
// "tls_handshake" reports "complete", "closed", or "failed" when TLS was tried.
//
// Redirects are not followed — a cross-scheme redirect would silently hop
// between the gateway's cleartext and TLS legs, flipping the very behavior
// (credential injection) some suites assert on — so the first response is
// the result.
//
// TODO: Accept the parameters as a JSON request body as well, which avoids
// the escaping that query-string values need.
func fetch(w http.ResponseWriter, r *http.Request) {
	resp := map[string]string{}
	url := r.URL.Query().Get("url")
	if url == "" {
		resp["error"] = "missing url parameter"
		writeJSON(w, resp)
		return
	}
	roots := r.URL.Query().Get("roots")
	switch roots {
	case "", "bundle", "system", "pem":
	default:
		// Fail closed on typos: silently treating an unknown value as
		// "bundle" would flip a suite's negative control into a positive
		// fetch with a misleading failure message.
		resp["error"] = "unknown roots value " + strconv.Quote(roots) + " (want bundle, system or pem)"
		writeJSON(w, resp)
		return
	}
	// The same fail-closed reasoning: a ca the fetch would ignore, or a
	// roots=pem with nothing to trust, is a suite bug, not a result.
	ca := r.URL.Query().Get("ca")
	if (roots == "pem") != (ca != "") {
		resp["error"] = "the ca parameter goes with roots=pem, and roots=pem needs it"
		writeJSON(w, resp)
		return
	}
	headers, err := parseFetchHeaders(r.URL.Query()["header"])
	if err != nil {
		resp["error"] = err.Error()
		writeJSON(w, resp)
		return
	}
	dial := r.URL.Query().Get("dial")
	if dial != "" {
		if _, _, err := net.SplitHostPort(dial); err != nil {
			resp["error"] = "dial parameter: " + err.Error()
			writeJSON(w, resp)
			return
		}
	}
	tlsCfg := &tls.Config{}
	switch roots {
	case "system":
	case "pem":
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(ca)) {
			resp["error"] = "no certificates parsed from the ca parameter"
			writeJSON(w, resp)
			return
		}
		tlsCfg.RootCAs = pool
	default:
		b, err := os.ReadFile(trustFile)
		if err != nil {
			resp["error"] = "reading trust bundle: " + err.Error()
			writeJSON(w, resp)
			return
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(b) {
			resp["error"] = "no certificates parsed from " + trustFile
			writeJSON(w, resp)
			return
		}
		tlsCfg.RootCAs = pool
	}
	transport := &http.Transport{TLSClientConfig: tlsCfg}
	if dial != "" {
		var dialer net.Dialer
		transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, dial)
		}
	}
	client := &http.Client{
		Timeout:   20 * time.Second,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	// The transport is per request, so don't leave its connection idle.
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, url, nil)
	if err != nil {
		resp["error"] = err.Error()
		writeJSON(w, resp)
		return
	}
	for name, values := range headers {
		req.Header[name] = values
	}
	var handshake atomic.Value
	// An HTTP failure alone can pass a denial test because of an unrelated
	// certificate error or a close after TLS. Report handshake closure separately.
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			result := "complete"
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) {
				result = "closed"
			} else if err != nil {
				result = "failed"
			}
			handshake.Store(result)
		},
	}))
	res, err := client.Do(req)
	if result, ok := handshake.Load().(string); ok {
		resp["tls_handshake"] = result
	}
	if err != nil {
		resp["error"] = err.Error()
		writeJSON(w, resp)
		return
	}
	defer res.Body.Close()
	resp["status"] = strconv.Itoa(res.StatusCode)
	body, err := io.ReadAll(io.LimitReader(res.Body, maxFetchBody))
	if err != nil {
		resp["error"] = "reading response body: " + err.Error()
	}
	resp["body"] = string(body)
	writeJSON(w, resp)
}

// tcpExchange dials ?addr=<host:port>, reads a server-first banner line before
// writing anything, and optionally writes ?send=<line> and reads one reply.
func tcpExchange(w http.ResponseWriter, r *http.Request) {
	addr := r.URL.Query().Get("addr")
	resp := map[string]string{"addr": addr}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		resp["error"] = "addr parameter: " + err.Error()
		writeJSON(w, resp)
		return
	}
	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(r.Context(), "tcp", addr)
	if err != nil {
		resp["error"] = err.Error()
		writeJSON(w, resp)
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	br := bufio.NewReader(io.LimitReader(conn, 4096))
	banner, err := br.ReadString('\n')
	if err != nil {
		resp["error"] = "reading banner: " + err.Error()
		writeJSON(w, resp)
		return
	}
	resp["banner"] = strings.TrimRight(banner, "\r\n")

	if send := r.URL.Query().Get("send"); send != "" {
		if _, err := fmt.Fprintf(conn, "%s\n", send); err != nil {
			resp["error"] = "writing message: " + err.Error()
			writeJSON(w, resp)
			return
		}
		reply, err := br.ReadString('\n')
		if err != nil {
			resp["error"] = "reading reply: " + err.Error()
			writeJSON(w, resp)
			return
		}
		resp["reply"] = strings.TrimRight(reply, "\r\n")
	}
	writeJSON(w, resp)
}

type netInterfaceInfo struct {
	Name  string   `json:"name"`
	Addrs []string `json:"addrs"`
}

type netInfoResponse struct {
	Interfaces []netInterfaceInfo `json:"interfaces"`
	Error      string             `json:"error,omitempty"`
}

// netinfo reports the network interfaces and IPv4 CIDR addresses visible inside
// the sandbox.
func netinfo(w http.ResponseWriter, _ *http.Request) {
	ifaces, err := net.Interfaces()
	if err != nil {
		writeJSON(w, netInfoResponse{Error: err.Error()})
		return
	}
	out := make([]netInterfaceInfo, 0, len(ifaces))
	for _, iface := range ifaces {
		addrs, err := iface.Addrs()
		if err != nil {
			writeJSON(w, netInfoResponse{Error: fmt.Sprintf("interface %s addrs: %v", iface.Name, err)})
			return
		}
		ipv4s := []string{}
		for _, addr := range addrs {
			if ipNet, ok := addr.(*net.IPNet); ok && ipNet.IP.To4() != nil {
				ipv4s = append(ipv4s, addr.String())
			}
		}
		out = append(out, netInterfaceInfo{Name: iface.Name, Addrs: ipv4s})
	}
	writeJSON(w, netInfoResponse{Interfaces: out})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("probe: encoding response: %v", err)
	}
}

// bootFetchURLEnv names a URL the probe must fetch, through the egress gateway
// and with the projected trust bundle, before it listens. A probe that cannot
// fetch it exits and never answers its wakeup probe, so a golden snapshot of
// it proves the actor had egress while it booted.
const bootFetchURLEnv = "PROBE_BOOT_FETCH_URL"

// bootFetchTimeout bounds the boot fetch, inside the template's wakeupProbe
// timeout.
const bootFetchTimeout = 30 * time.Second

// bootFetch GETs url once, trusting only trustBundle, and fails unless it
// answers 200. It does not retry: the actor's EgressPolicy exists before the
// actor resumes, so a failure is the finding.
func bootFetch(ctx context.Context, url, trustBundle string) error {
	b, err := os.ReadFile(trustBundle)
	if err != nil {
		return fmt.Errorf("reading trust bundle: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return fmt.Errorf("no certificates parsed from %s", trustBundle)
	}
	client := &http.Client{
		Timeout:   bootFetchTimeout,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}},
	}
	defer client.CloseIdleConnections()
	if err := fetchOnce(ctx, client, url); err != nil {
		return fmt.Errorf("boot fetch of %s: %w", url, err)
	}
	return nil
}

// restoreFetch answers the wakeup probe once the actor named in its identity
// file has fetched url. A restore from the golden snapshot resumes past main's
// boot fetch with the restored actor's identity, so its wakeup probe passes
// only if the restored actor reaches url too. The prober times out each request
// after wakeupprobe.RequestTimeout, so the fetch runs in the background while
// /healthz answers 503.
type restoreFetch struct {
	url, identityFile, trustBundle string

	mu       sync.Mutex
	fetched  string
	fetching string
}

func (f *restoreFetch) healthz(w http.ResponseWriter, _ *http.Request) {
	b, err := os.ReadFile(f.identityFile)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	id := string(b)
	f.mu.Lock()
	defer f.mu.Unlock()
	if id == f.fetched {
		w.WriteHeader(http.StatusOK)
		return
	}
	if f.fetching != id {
		f.fetching = id
		go f.fetch(id)
	}
	http.Error(w, "fetching "+f.url+" as "+id, http.StatusServiceUnavailable)
}

func (f *restoreFetch) fetch(id string) {
	err := bootFetch(context.Background(), f.url, f.trustBundle)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fetching == id {
		f.fetching = ""
	}
	if err != nil {
		log.Printf("probe: restore fetch as %s: %v", id, err)
		return
	}
	log.Printf("probe: restore fetch of %s as %s succeeded", f.url, id)
	f.fetched = id
}

func fetchOnce(ctx context.Context, client *http.Client, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxFetchBody))
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", res.StatusCode)
	}
	return nil
}

func main() {
	if len(os.Args) == 4 && os.Args[1] == "filesystem-child" {
		if err := filesystemChild(os.Args[2], os.Args[3]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	healthz := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	if url := os.Getenv(bootFetchURLEnv); url != "" {
		booted, err := os.ReadFile(identityFile)
		if err != nil {
			log.Fatalf("probe: reading %s: %v", identityFile, err)
		}
		if err := bootFetch(context.Background(), url, trustFile); err != nil {
			log.Fatalf("probe: %v", err)
		}
		log.Printf("probe: boot fetch of %s succeeded", url)
		f := &restoreFetch{url: url, identityFile: identityFile, trustBundle: trustFile, fetched: string(booted)}
		healthz = f.healthz
	}

	// Hold the identity file open before serving: every snapshot of this actor
	// then contains an open guest handle on a system-info file (see
	// heldIdentity).
	if f, err := os.Open(identityFile); err == nil {
		heldIdentity = f
	} else {
		log.Printf("probe: opening %s at startup: %v", identityFile, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/whoami", whoami)
	mux.HandleFunc("/fetch", fetch)
	mux.HandleFunc("/tcp", tcpExchange)
	mux.HandleFunc("/netinfo", netinfo)
	mux.HandleFunc("/readfile", readfile)
	mux.HandleFunc("/writefile", writefile)
	mux.HandleFunc("/lookup", lookup)
	mux.HandleFunc("/stat", stat)
	mux.HandleFunc("/resources", resources)
	mux.HandleFunc("/capabilities", capabilities)
	mux.HandleFunc("/filesystem", filesystem)
	mux.HandleFunc("/stdin", stdin)
	mux.HandleFunc("/exit", exit)
	mux.HandleFunc("/healthz", healthz)

	const addr = ":80"
	log.Printf("probe listening on %s", addr)
	server := &http.Server{Addr: addr, Handler: mux}
	if err := server.ListenAndServe(); err != nil {
		log.Fatalf("probe server: %v", err)
	}
}
