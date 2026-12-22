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

// Command image-provider-nydus is an image provider plugin that serves Nydus
// RAFS v6 images through containerd-nydus-grpc in FUSE mode (--fs-driver=fusedev).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
	"go.ate.dev/substrate/internal/imageprovider/plugin/snapshotter"
)

type mainConfig struct {
	mountRoots            []string
	listenSocket          string
	snapshotterSocket     string
	dockerConfigPath      string
	fuseDevPath           string
	insecureRegistry      bool
	workDir               string
	namespace             string
	snapshotterName       string
	idleTTL               time.Duration
	credentialGracePeriod time.Duration
	declineTTL            time.Duration
	listableTimeout       time.Duration
	startupTimeout        time.Duration
	drainTimeout          time.Duration
	drainCompleteFile     string
	probe                 bool
	credentialRenewal     string
	generationFile        string
	snapshotsClient       snapshotsapi.SnapshotsClient
	driverOpts            []plugin.Option
	generationTick        <-chan time.Time
}

func main() {
	var (
		listenSocket          = flag.String("listen-socket", plugin.DefaultListenSocket, "Unix socket to serve the plugin on")
		snapshotterSocket     = flag.String("snapshotter-socket", defaultSnapshotterSocket, "Unix socket of containerd-nydus-grpc")
		dockerConfigPath      = flag.String("docker-config", defaultDockerConfigPath, "Docker config.json that containerd-nydus-grpc reads registry credentials from")
		fuseDevPath           = flag.String("fuse-dev", defaultFuseDevPath, "FUSE device checked at startup")
		insecureRegistry      = flag.Bool("insecure-registry", false, "Allow plain HTTP for all registries; use only with local dev registries and never with production credentials")
		workDir               = flag.String("work-dir", "", "Directory for the per-image work dirs (default "+plugin.DefaultBaseWorkDir+"/"+providerName+")")
		namespace             = flag.String("namespace", snapshotter.DefaultNamespace, "containerd namespace sent to containerd-nydus-grpc")
		snapshotterName       = flag.String("snapshotter-name", "nydus", "Snapshotter name sent in snapshot requests")
		idleTTL               = flag.Duration("idle-ttl", plugin.DefaultIdleTTL, "How long to keep an unused image mounted")
		credentialGracePeriod = flag.Duration("credential-grace-period", plugin.DefaultCredentialGracePeriod, "How long to keep credentials no holder uses")
		declineTTL            = flag.Duration("decline-ttl", plugin.DefaultDeclineTTL, "How long to remember an image the plugin cannot serve")
		listableTimeout       = flag.Duration("listable-timeout", plugin.DefaultListableTimeout, "How long to wait for a mounted layer to become listable")
		startupTimeout        = flag.Duration("startup-timeout", plugin.DefaultStartupTimeout, "How long to wait at startup for containerd-nydus-grpc")
		drainTimeout          = flag.Duration("drain-timeout", plugin.DefaultDrainTimeout, "How long to wait after SIGTERM for image holders to end")
		drainCompleteFile     = flag.String("drain-complete-file", "", "Optional file to write once draining finishes")
		probe                 = flag.Bool("probe", false, "Check that the plugin on --listen-socket is ready and exit")
		credentialRenewal     = flag.String("credential-renewal", plugin.CredentialRenewalClient, "Who keeps registry credentials fresh: \"client\" refreshes them with SetCredentials, \"self\" renews them with the plugin's own keychain")
		generationFile        = flag.String("nydus-generation-file", defaultNydusGenerationFile, "File with the ID of the running nydus-snapshotter. The plugin clears old-generation images at startup and exits when the ID changes while serving. Empty disables both")
	)
	var mountRoots []string
	flag.Func("mount-root", "Directory a client passes as its mount_root, under which the plugin mounts its images (required, repeatable)", func(s string) error {
		mountRoots = append(mountRoots, s)
		return nil
	})
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := run(ctx, mainConfig{
		mountRoots:            mountRoots,
		listenSocket:          *listenSocket,
		snapshotterSocket:     *snapshotterSocket,
		dockerConfigPath:      *dockerConfigPath,
		fuseDevPath:           *fuseDevPath,
		insecureRegistry:      *insecureRegistry,
		workDir:               *workDir,
		namespace:             *namespace,
		snapshotterName:       *snapshotterName,
		idleTTL:               *idleTTL,
		credentialGracePeriod: *credentialGracePeriod,
		declineTTL:            *declineTTL,
		listableTimeout:       *listableTimeout,
		startupTimeout:        *startupTimeout,
		drainTimeout:          *drainTimeout,
		drainCompleteFile:     *drainCompleteFile,
		probe:                 *probe,
		credentialRenewal:     *credentialRenewal,
		generationFile:        *generationFile,
	})
	stop()
	if err != nil {
		slog.Error("Nydus plugin failed", slog.Any("err", err))
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg mainConfig) error {
	if len(cfg.mountRoots) == 0 {
		return errors.New("at least one --mount-root is required")
	}

	if cfg.probe {
		for _, root := range cfg.mountRoots {
			if err := plugin.ProbeUnixSocket(ctx, cfg.listenSocket, root); err != nil {
				return fmt.Errorf("plugin on %s not ready for %s: %w", cfg.listenSocket, root, err)
			}
		}
		return nil
	}

	renewalOpts, err := plugin.CredentialRenewalOptions(cfg.credentialRenewal)
	if err != nil {
		return fmt.Errorf("invalid --credential-renewal: %w", err)
	}
	opts := append([]plugin.Option{
		plugin.WithMountRoots(cfg.mountRoots...),
		plugin.WithIdleTTL(cfg.idleTTL),
		plugin.WithCredentialGracePeriod(cfg.credentialGracePeriod),
		plugin.WithDeclineTTL(cfg.declineTTL),
		plugin.WithListableTimeout(cfg.listableTimeout),
		plugin.WithStartupTimeout(cfg.startupTimeout),
		plugin.WithDrainTimeout(cfg.drainTimeout),
	}, renewalOpts...)
	if cfg.workDir != "" {
		opts = append(opts, plugin.WithWorkDir(cfg.workDir))
	}
	var gen string
	if cfg.generationFile != "" {
		gen, err = startGeneration(ctx, cfg.generationFile, cfg.startupTimeout)
		if err != nil {
			return fmt.Errorf("reading nydus generation: %w", err)
		}
		opts = append(opts, plugin.WithWorkDirGeneration(gen))
	}
	opts = append(opts, cfg.driverOpts...)
	d, err := newNydusDriver(config{
		SnapshotterSocket: cfg.snapshotterSocket,
		SnapshotterName:   cfg.snapshotterName,
		Namespace:         cfg.namespace,
		SnapshotsClient:   cfg.snapshotsClient,
		DockerConfigPath:  cfg.dockerConfigPath,
		FuseDevPath:       cfg.fuseDevPath,
		InsecureRegistry:  cfg.insecureRegistry,
		UseKeychain:       cfg.credentialRenewal == plugin.CredentialRenewalSelf,
		GenerationFile:    cfg.generationFile,
		Generation:        gen,
		DriverOpts:        opts,
	})
	if err != nil {
		return fmt.Errorf("starting the Nydus plugin: %w", err)
	}
	defer func() {
		if cerr := d.Close(); cerr != nil {
			slog.Error("Failed to close the Nydus plugin", slog.Any("err", cerr))
		}
	}()

	serveCtx, cancelServe := context.WithCancel(ctx)
	defer cancelServe()
	var genErr atomic.Pointer[error]
	if cfg.generationFile != "" {
		// Keep watching while draining because active FUSE mounts break if
		// nydus-snapshotter dies mid-drain, then stop watching before d.Close.
		watchCtx, cancelWatch := context.WithCancel(context.Background())
		watchDone := make(chan struct{})
		defer func() {
			cancelWatch()
			<-watchDone
		}()
		go func() {
			defer close(watchDone)
			tick := cfg.generationTick
			if tick == nil {
				ticker := time.NewTicker(generationPollInterval)
				defer ticker.Stop()
				tick = ticker.C
			}
			if err := watchGeneration(watchCtx, cfg.generationFile, gen, tick); err != nil {
				slog.Error("Stopping to restart with nydus-snapshotter", slog.Any("err", err))
				genErr.Store(&err)
				// Close the driver so any in-progress Drain returns immediately
				// against a dead nydus-snapshotter, then cancel serveCtx so
				// ServeUnixSocket stops gRPC and unlinks plugin.sock cleanly.
				if cerr := d.Close(); cerr != nil {
					slog.Error("Failed to close the Nydus plugin after generation change", slog.Any("err", cerr))
				}
				cancelServe()
			}
		}()
	}

	if err := plugin.ServeUnixSocket(serveCtx, cfg.listenSocket, cfg.drainCompleteFile, d.Driver); err != nil {
		if gerr := genErr.Load(); gerr != nil {
			return fmt.Errorf("nydus generation lost: %w", *gerr)
		}
		return fmt.Errorf("serving plugin: %w", err)
	}
	if gerr := genErr.Load(); gerr != nil {
		return fmt.Errorf("nydus generation lost: %w", *gerr)
	}
	return nil
}
