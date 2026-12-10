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

package storage

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	ateenvv1alpha "go.ate.dev/substrate/internal/proto/ateenv/v1alpha"
	"go.ate.dev/substrate/internal/resources"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	modeScript         = "script"
	defaultIdle        = 60 * time.Second
	defaultPoll        = time.Second
	scriptStepTimeout  = 24 * time.Hour
	guestReadyAttempts = 30
	guestReadyGap      = 2 * time.Second
)

var apiPhaseNames = map[string]bool{
	"create": true, "egress-policy": true, "first-resume": true,
	"suspend": true, "resume": true, "delete": true,
}

// builtinScripts holds the standard coding workload scripts (Scenarios 3 and 4)
// so callers can select them by name via --storage-script without mounting a file.
var builtinScripts = map[string]string{
	"build": strings.Join([]string{
		`run clone git clone --quiet "$MIRROR/linux-head.git" /data/linux`,
		`cycle`,
		`run git-status-after-resume git -C /data/linux status --porcelain > /dev/null`,
		`run build make -s -C /data/linux O=/data/build defconfig && make -s -C /data/linux O=/data/build -j"$JOBS"`,
		`cycle`,
		`run git-status-after-resume git -C /data/linux status --porcelain > /dev/null`,
		`run edit-commit for f in kernel/fork.c mm/mmap.c fs/namei.c net/core/dev.c drivers/base/core.c block/blk-core.c ipc/msg.c lib/string.c init/main.c security/commoncap.c; do echo '/* bench edit */' >> "/data/linux/$f"; done && git -C /data/linux commit -q -am 'bench edit'`,
		`cycle`,
		`run git-status-after-resume git -C /data/linux status --porcelain > /dev/null`,
		`run incremental-build make -s -C /data/linux O=/data/build -j"$JOBS"`,
	}, "\n"),
	"gitrepos": strings.Join([]string{
		`run clone git clone --quiet "$MIRROR/$REPO.git" "/data/$REPO"`,
		`cycle`,
		`run git-status-after-resume git -C "/data/$REPO" status --porcelain > /dev/null`,
		`run git-status-again git -C "/data/$REPO" status --porcelain > /dev/null`,
		`run checkout git -C "/data/$REPO" checkout -q -B bench-old "$OLD_REF"`,
		`cycle`,
		`run git-status-after-resume git -C "/data/$REPO" status --porcelain > /dev/null`,
		`run git-status-again git -C "/data/$REPO" status --porcelain > /dev/null`,
		`run edit-commit cd "/data/$REPO" && git ls-files "$SRC_GLOB" | awk 'NR % 997 == 0' | head -10 | while read -r f; do echo '// bench edit' >> "$f"; done && git commit -q -am 'bench edit'`,
		`cycle`,
		`run git-grep-after-resume git -C "/data/$REPO" grep -I -c TODO > /dev/null`,
		`run git-grep-again git -C "/data/$REPO" grep -I -c TODO > /dev/null`,
		`cycle`,
		`run git-status-after-resume git -C "/data/$REPO" status --porcelain > /dev/null`,
		`run git-status-again git -C "/data/$REPO" status --porcelain > /dev/null`,
	}, "\n"),
}

var builtinRequiredEnv = map[string][]string{
	"build":    {"MIRROR", "JOBS"},
	"gitrepos": {"MIRROR", "REPO", "OLD_REF", "SRC_GLOB"},
}

type scriptStep struct {
	name    string // empty for a suspend/idle/resume cycle
	command string
}

func splitFirstField(s string) (string, string) {
	s = strings.TrimLeftFunc(s, unicode.IsSpace)
	idx := strings.IndexFunc(s, unicode.IsSpace)
	if idx < 0 {
		return s, ""
	}
	return s[:idx], strings.TrimLeftFunc(s[idx:], unicode.IsSpace)
}

func parseScript(in io.Reader) ([]scriptStep, error) {
	var steps []scriptStep
	sc := bufio.NewScanner(in)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		verb, rest := splitFirstField(line)
		switch verb {
		case "cycle":
			if rest != "" {
				return nil, fmt.Errorf("line %d: cycle takes no arguments", n)
			}
			steps = append(steps, scriptStep{})
		case "run":
			name, cmd := splitFirstField(rest)
			if name == "" || cmd == "" {
				return nil, fmt.Errorf("line %d: want \"run NAME COMMAND\"", n)
			}
			if apiPhaseNames[name] {
				return nil, fmt.Errorf("line %d: step name %q is reserved for API calls", n, name)
			}
			steps = append(steps, scriptStep{name: name, command: cmd})
		default:
			return nil, fmt.Errorf("line %d: unknown step %q", n, verb)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(steps) == 0 {
		return nil, fmt.Errorf("script has no steps")
	}
	return steps, nil
}

func loadScriptSteps(scriptName, scriptFile string) ([]scriptStep, error) {
	if strings.TrimSpace(scriptFile) != "" {
		f, err := os.Open(strings.TrimSpace(scriptFile))
		if err != nil {
			return nil, fmt.Errorf("open storage_script_file: %w", err)
		}
		defer f.Close()
		return parseScript(f)
	}
	name := strings.TrimSpace(scriptName)
	if body, ok := builtinScripts[name]; ok {
		return parseScript(strings.NewReader(body))
	}
	if name == "" {
		return nil, fmt.Errorf("script mode requires storage_script or storage_script_file")
	}
	return parseScript(strings.NewReader(name))
}

func validateBuiltinEnv(scriptName, scriptFile string, env map[string]string) error {
	if strings.TrimSpace(scriptFile) != "" {
		return nil
	}
	req, ok := builtinRequiredEnv[strings.TrimSpace(scriptName)]
	if !ok {
		return nil
	}
	var missing []string
	for _, k := range req {
		if strings.TrimSpace(env[k]) == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("storage_script %q requires storage_env keys: %s", strings.TrimSpace(scriptName), strings.Join(missing, ", "))
	}
	return nil
}

func parseEnvCSV(raw string) (map[string]string, error) {
	env := map[string]string{}
	if strings.TrimSpace(raw) == "" {
		return env, nil
	}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		k, v, ok := strings.Cut(entry, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("storage_env %q: want KEY=VALUE", entry)
		}
		env[strings.TrimSpace(k)] = v
	}
	return env, nil
}

func parseAllowHTTP(raw string) ([]*ateapi.EgressRule, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var rules []*ateapi.EgressRule
	for _, hp := range strings.Split(raw, ",") {
		hp = strings.TrimSpace(hp)
		if hp == "" {
			continue
		}
		host, p, err := net.SplitHostPort(hp)
		if err != nil {
			return nil, fmt.Errorf("storage_allow_http %q: %w", hp, err)
		}
		if strings.TrimSpace(host) == "" {
			return nil, fmt.Errorf("storage_allow_http %q: empty host", hp)
		}
		port, err := strconv.Atoi(p)
		if err != nil || port <= 0 || port > 65535 {
			return nil, fmt.Errorf("storage_allow_http %q: bad port", hp)
		}
		rules = append(rules, &ateapi.EgressRule{Http: &ateapi.HttpRule{
			Hostnames: []string{host},
			Ports:     &ateapi.Ports{Numbers: []int32{int32(port)}},
		}})
	}
	return rules, nil
}

func (r *storageRuntime) dialGuest() (ateenvv1alpha.ProcessServiceClient, io.Closer, error) {
	if r.dialProcessClient != nil {
		return r.dialProcessClient()
	}
	target, err := boomerutil.RouterGRPCTarget(r.cfg.RouterURL)
	if err != nil {
		return nil, nil, err
	}
	tlsCfg, err := boomerutil.RouterTLSConfig()
	if err != nil {
		return nil, nil, err
	}
	conn, err := grpc.NewClient(
		target,
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		grpc.WithDisableServiceConfig(),
	)
	if err != nil {
		return nil, nil, err
	}
	return ateenvv1alpha.NewProcessServiceClient(conn), conn, nil
}

func (r *storageRuntime) runScriptMode(ctx context.Context, k storageKnobs, policy retryPolicy, usePreview bool, runID string) error {
	steps, err := loadScriptSteps(k.Script, k.ScriptFile)
	if err != nil {
		return err
	}
	env, err := parseEnvCSV(k.Env)
	if err != nil {
		return err
	}
	if err := validateBuiltinEnv(k.Script, k.ScriptFile, env); err != nil {
		return err
	}
	rules, err := parseAllowHTTP(k.AllowHTTP)
	if err != nil {
		return err
	}
	guest, closer, err := r.dialGuest()
	if err != nil {
		return fmt.Errorf("dial router gRPC: %w", err)
	}
	if closer != nil {
		defer closer.Close()
	}

	names := make([]string, k.Actors)
	for i := range names {
		names[i] = fmt.Sprintf("storage-%s-%04d", runID, i)
	}

	var (
		mu       sync.Mutex
		firstErr error
	)
	runConcurrent(ctx, names, k.CreateConcurrency, func(ctx context.Context, name string) {
		if err := r.runOneScriptActor(ctx, guest, name, steps, env, rules, k, policy, usePreview); err != nil {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
		}
	})
	if firstErr == nil && ctx.Err() != nil {
		firstErr = ctx.Err()
	}
	return firstErr
}

func (r *storageRuntime) runOneScriptActor(
	ctx context.Context,
	guest ateenvv1alpha.ProcessServiceClient,
	name string,
	steps []scriptStep,
	env map[string]string,
	rules []*ateapi.EgressRule,
	k storageKnobs,
	policy retryPolicy,
	usePreview bool,
) (retErr error) {
	defer func() {
		var err error
		if ctx.Err() != nil {
			err = r.cleanupActors([]string{name}, k, policy, usePreview)
		} else {
			err = r.deleteBatch(ctx, []string{name}, k, policy, usePreview)
			if err != nil && ctx.Err() != nil {
				err = r.cleanupActors([]string{name}, k, policy, usePreview)
			}
		}
		if err != nil && retErr == nil {
			retErr = err
		}
	}()

	created, err := r.createBatch(ctx, []string{name}, k, policy, usePreview)
	if err != nil || len(created) == 0 {
		if err != nil {
			return err
		}
		return fmt.Errorf("actor %s was not created", name)
	}

	if len(rules) > 0 {
		callCtx, cancel := context.WithTimeout(r.withPreview(ctx, usePreview), k.CallTimeout.Duration())
		elapsed, err := r.tracedCall(callCtx, "CreateActorEgressPolicy", func(tctx context.Context, tr *metadata.MD) error {
			return policy.do(tctx, false, func() error {
				*tr = nil
				_, err := r.cfg.APIStub.CreateActorEgressPolicy(tctx, &ateapi.CreateActorEgressPolicyRequest{
					Actor: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: name},
					EgressPolicy: &ateapi.EgressPolicy{
						Metadata: &ateapi.ResourceMetadata{Atespace: r.cfg.Atespace, Name: resources.SingletonName},
						Rules:    rules,
					},
				}, grpc.Trailer(tr))
				return err
			})
		})
		cancel()
		if err != nil {
			r.recordFailure("grpc", "CreateActorEgressPolicy", elapsed, err.Error())
			return err
		}
		r.recordSuccess("grpc", "CreateActorEgressPolicy", elapsed, 0)
	}

	if _, err := r.resumeBatch(ctx, []string{name}, "ResumeActorFirstResume", k, policy, usePreview); err != nil {
		return err
	}

	for _, s := range steps {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if s.name == "" {
			if _, err := r.suspendBatch(ctx, []string{name}, k, policy, usePreview); err != nil {
				return err
			}
			if err := r.sleep(ctx, k.Idle.Duration()); err != nil {
				return err
			}
			if _, err := r.resumeBatch(ctx, []string{name}, "ResumeActor", k, policy, usePreview); err != nil {
				return err
			}
			continue
		}
		if err := r.runGuestStep(ctx, guest, name, s, env); err != nil {
			return err
		}
	}
	return nil
}

type mdCarrier metadata.MD

func (c mdCarrier) Get(key string) string {
	vals := metadata.MD(c).Get(key)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func (c mdCarrier) Set(key, value string) {
	metadata.MD(c).Set(key, value)
}

func (c mdCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

func (r *storageRuntime) actorGuestCtx(ctx context.Context, name string) context.Context {
	md := metadata.MD{}
	otel.GetTextMapPropagator().Inject(ctx, mdCarrier(md))
	md.Set(atenet.TargetActorHeader, r.cfg.Atespace+"/"+name)
	return metadata.NewOutgoingContext(ctx, md)
}

func (r *storageRuntime) retryGuest(ctx context.Context, fn func(context.Context) error) error {
	var err error
	for attempt := range guestReadyAttempts {
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = fn(cctx)
		cancel()
		if status.Code(err) != codes.Unavailable {
			return err
		}
		if attempt == guestReadyAttempts-1 {
			break
		}
		if sleepErr := r.sleep(ctx, guestReadyGap); sleepErr != nil {
			return sleepErr
		}
	}
	return err
}

func (r *storageRuntime) runGuestStep(
	ctx context.Context,
	guest ateenvv1alpha.ProcessServiceClient,
	name string,
	s scriptStep,
	env map[string]string,
) (stepErr error) {
	ctx, span := r.tracer().Start(ctx, s.name)
	start := time.Now()
	var elapsed time.Duration
	defer func() {
		if elapsed == 0 {
			elapsed = time.Since(start)
		}
		if stepErr != nil {
			span.RecordError(stepErr)
			span.SetStatus(otelcodes.Error, stepErr.Error())
		}
		boomerutil.LogSampledTrace(span, s.name, elapsed, boomerutil.SourceClient, stepErr)
		span.End()
	}()

	poll := r.pollInterval
	if poll <= 0 {
		poll = defaultPoll
	}

	if err := r.retryGuest(ctx, func(cctx context.Context) error {
		_, err := guest.GetProcess(r.actorGuestCtx(cctx, name), &ateenvv1alpha.GetProcessRequest{
			ProcessId: "storage-ready-check",
		})
		if status.Code(err) == codes.NotFound {
			return nil
		}
		return err
	}); err != nil {
		elapsed = time.Since(start)
		r.recordFailure("script", s.name, elapsed, err.Error())
		return fmt.Errorf("guest not reachable for %s: %w", s.name, err)
	}

	start = time.Now()
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	proc, err := guest.StartProcess(r.actorGuestCtx(cctx, name), &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sh", "-c", s.command},
		Env:     maps.Clone(env),
		Timeout: durationpb.New(scriptStepTimeout),
	})
	cancel()
	if err != nil {
		elapsed = time.Since(start)
		r.recordFailure("script", s.name, elapsed, err.Error())
		return fmt.Errorf("StartProcess %s: %w", s.name, err)
	}

	for proc.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED {
		if err := r.sleep(ctx, poll); err != nil {
			elapsed = time.Since(start)
			r.recordFailure("script", s.name, elapsed, err.Error())
			return err
		}
		id := proc.GetProcessId()
		if err := r.retryGuest(ctx, func(cctx context.Context) error {
			var getErr error
			proc, getErr = guest.GetProcess(r.actorGuestCtx(cctx, name), &ateenvv1alpha.GetProcessRequest{
				ProcessId: id,
			})
			return getErr
		}); err != nil {
			elapsed = time.Since(start)
			r.recordFailure("script", s.name, elapsed, err.Error())
			return fmt.Errorf("GetProcess %s: %w", s.name, err)
		}
	}

	elapsed = time.Since(start)
	if proc.GetStartedAt() != nil && proc.GetFinishedAt() != nil {
		if d := proc.GetFinishedAt().AsTime().Sub(proc.GetStartedAt().AsTime()); d > 0 {
			elapsed = d
		}
	}
	if code := proc.GetExitCode(); code != 0 {
		tail := r.stderrTail(ctx, guest, name, proc.GetProcessId())
		err := fmt.Errorf("step %s exited %d: %s", s.name, code, tail)
		r.recordFailure("script", s.name, elapsed, err.Error())
		return err
	}
	r.recordSuccess("script", s.name, elapsed, 0)
	return nil
}

func (r *storageRuntime) stderrTail(ctx context.Context, guest ateenvv1alpha.ProcessServiceClient, name, id string) string {
	cctx, cancel := context.WithTimeout(r.actorGuestCtx(ctx, name), 30*time.Second)
	defer cancel()
	stream, err := guest.StreamProcessOutput(cctx, &ateenvv1alpha.StreamProcessOutputRequest{
		ProcessId:    id,
		StdoutOffset: math.MaxInt64,
	})
	if err != nil {
		return fmt.Sprintf("unavailable: %v", err)
	}
	var out []byte
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Sprintf("unavailable: %v", err)
		}
		out = append(out, msg.GetStderr()...)
		if len(out) > 200 {
			out = out[len(out)-200:]
		}
	}
	return strings.TrimSpace(string(out))
}
