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

// Command podcertcontroller is a pod certificate controller that implements three signers.
//
//   - servicedns.podcert.ate.dev/identity: Issues certificate for Kubernetes service DNS names, backed by a
//     local CA.
//
//   - podidentity.podcert.ate.dev/identity: Issues certificates equivalent to KSA tokens, backed by a local CA.
//
//   - postgres.podcert.ate.dev/identity: Issues PostgreSQL login certificates to ate-api-server.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/spf13/pflag"
	"go.ate.dev/substrate/cmd/podcertcontroller/internal/podcertificate"
	"go.ate.dev/substrate/cmd/podcertcontroller/internal/podidentitysigner"
	"go.ate.dev/substrate/cmd/podcertcontroller/internal/postgressigner"
	"go.ate.dev/substrate/cmd/podcertcontroller/internal/rendezvous"
	"go.ate.dev/substrate/cmd/podcertcontroller/internal/servicednssigner"
	"go.ate.dev/substrate/cmd/podcertcontroller/internal/signercontroller"
	"go.ate.dev/substrate/internal/clustertrustbundle"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/version"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
	"k8s.io/utils/clock"
)

var kubeConfigDefault string

func init() {
	if home := homedir.HomeDir(); home != "" {
		kubeConfigDefault = filepath.Join(home, ".kube", "config")
	}
}

var (
	kubeconfig = pflag.String("kubeconfig", kubeConfigDefault, "absolute path to the kubeconfig file")
	inCluster  = pflag.Bool("in-cluster", false, "Is the controller running in the cluster it should connect to?")

	shardingNamespace       = pflag.String("sharding-pod-namespace", "", "(Work Sharding) The namespace the controller is running in")
	shardingPodName         = pflag.String("sharding-pod-name", "", "(Work Sharding) The pod name of the controller")
	shardingPodUID          = pflag.String("sharding-pod-uid", "", "(Work Sharding) The pod UID of the controller")
	shardingApplicationName = pflag.String("sharding-application-name", "", "(Work Sharding) The application name to disambiguate Leases")

	serviceDNSCAPoolFile = pflag.String(
		"service-dns-ca-pool",
		"",
		"File that contains the CA pool state for "+servicednssigner.Name,
	)

	podCAPoolFile = pflag.String(
		"pod-identity-ca-pool",
		"",
		"File that contains the CA pool state for "+podidentitysigner.Name,
	)

	postgresCAPoolFile = pflag.String(
		"postgres-ca-pool",
		"",
		"File that contains the CA pool state for "+postgressigner.Name,
	)

	postgresClientNamespace = pflag.String(
		"postgres-client-namespace",
		installdefaults.SystemNamespace,
		"Namespace whose configured service account may request PostgreSQL login certificates",
	)

	postgresClientServiceAccount = pflag.String(
		"postgres-client-service-account",
		"ate-api-server",
		"Service account in postgres-client-namespace that may request PostgreSQL login certificates",
	)

	postgresClients = pflag.StringArray(
		"postgres-client",
		nil,
		"Additional PostgreSQL certificate client in namespace/service-account=username[,username] form, for any login but postgres and the two logins of the service account in --postgres-client-service-account. May be repeated.",
	)

	workersPerSigner = pflag.Int(
		"workers-per-signer",
		1,
		"Number of concurrent worker goroutines per signer.",
	)

	kubeAPIQPS = pflag.Float32(
		"kube-api-qps",
		0,
		"Sustained queries per second allowed against the Kubernetes API. 0 keeps the client-go default.",
	)
	kubeAPIBurst = pflag.Int(
		"kube-api-burst",
		0,
		"Burst queries allowed against the Kubernetes API. 0 keeps the client-go default.",
	)

	showVersion  = pflag.Bool("version", false, "Print version and exit.")
	previewFlags = pflag.StringSlice("preview", nil, "Preview gates to enable.")
)

func main() {
	ctx := context.Background()

	pflag.Parse()
	if *showVersion {
		fmt.Println(version.String())
		return
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if _, err := preview.New(*previewFlags...); err != nil {
		slog.ErrorContext(ctx, "Invalid --preview", slog.Any("err", err))
		os.Exit(1)
	}
	slog.InfoContext(ctx, "podcertcontroller starting", slog.String("version", version.Version))

	additionalPostgresClients := make([]postgressigner.Client, 0, len(*postgresClients))
	for _, value := range *postgresClients {
		client, err := postgressigner.ParseClient(value)
		if err != nil {
			slog.ErrorContext(ctx, "Invalid PostgreSQL client policy", slog.String("value", value), slog.Any("err", err))
			os.Exit(1)
		}
		additionalPostgresClients = append(additionalPostgresClients, client)
	}

	var kconfig *rest.Config
	var err error
	if *inCluster {
		kconfig, err = rest.InClusterConfig()
		if err != nil {
			slog.ErrorContext(ctx, "Error creating in-cluster config", slog.Any("err", err))
			os.Exit(1)
		}
	} else {
		// use the current context in kubeconfig
		kconfig, err = clientcmd.BuildConfigFromFlags("", *kubeconfig)
		if err != nil {
			slog.ErrorContext(ctx, "Error reading kubeconfig", slog.Any("err", err))
			os.Exit(1)
		}
	}

	if *kubeAPIQPS < 0 || *kubeAPIBurst < 0 {
		slog.ErrorContext(ctx, "Invalid rate limits: --kube-api-qps and --kube-api-burst must not be negative",
			slog.Any("kube-api-qps", *kubeAPIQPS), slog.Int("kube-api-burst", *kubeAPIBurst))
		os.Exit(1)
	}
	if *kubeAPIQPS > 0 {
		kconfig.QPS = *kubeAPIQPS
	}
	if *kubeAPIBurst > 0 {
		kconfig.Burst = *kubeAPIBurst
	}

	kc, err := kubernetes.NewForConfig(kconfig)
	if err != nil {
		slog.ErrorContext(ctx, "Error creating Kubernetes client", slog.Any("err", err))
		os.Exit(1)
	}

	pcrClient, err := podcertificate.NewClient(kc)
	if err != nil {
		slog.ErrorContext(ctx, "Error discovering PodCertificateRequest API", slog.Any("err", err))
		os.Exit(1)
	}

	trustBundles, err := clustertrustbundle.NewClient(kc, nil)
	if err != nil {
		slog.ErrorContext(ctx, "Error discovering ClusterTrustBundle API", slog.Any("err", err))
		os.Exit(1)
	}

	hasher := rendezvous.New(
		kc,
		*shardingNamespace,
		*shardingApplicationName,
		*shardingPodName,
		types.UID(*shardingPodUID),
		clock.RealClock{},
	)
	go hasher.Run(ctx)

	// Create a signer for servicedns.podcert.ate.dev/identity
	serviceDNSCAPool, err := localca.NewRefreshingPool(*serviceDNSCAPoolFile)
	if err != nil {
		slog.ErrorContext(ctx, "Error loading servicedns.podcert.ate.dev/identity CA pool state", slog.Any("err", err))
		os.Exit(1)
	}
	serviceDNSSignerController := signercontroller.New(clock.RealClock{}, servicednssigner.NewImpl(kc, serviceDNSCAPool, pcrClient), hasher, pcrClient, trustBundles)

	// Create a signer for podidentity.podcert.ate.dev/identity
	podIdentityCAPool, err := localca.NewRefreshingPool(*podCAPoolFile)
	if err != nil {
		slog.ErrorContext(ctx, "Error loading podidentity.podcert.ate.dev/identity CA pool state", slog.Any("err", err))
		os.Exit(1)
	}
	podIdentitySignerController := signercontroller.New(clock.RealClock{}, podidentitysigner.NewImpl(podIdentityCAPool, pcrClient), hasher, pcrClient, trustBundles)
	postgresCAPool, err := localca.NewRefreshingPool(*postgresCAPoolFile)
	if err != nil {
		slog.ErrorContext(ctx, "Error loading PostgreSQL CA pool state", slog.Any("err", err))
		os.Exit(1)
	}
	postgresSignerController := signercontroller.New(clock.RealClock{}, postgressigner.NewImpl(*postgresClientNamespace, *postgresClientServiceAccount, postgresCAPool, pcrClient, additionalPostgresClients...), hasher, pcrClient, trustBundles)
	for name, pool := range map[string]*localca.RefreshingPool{
		"servicedns.podcert.ate.dev/identity":  serviceDNSCAPool,
		"podidentity.podcert.ate.dev/identity": podIdentityCAPool,
		"postgres.podcert.ate.dev/identity":    postgresCAPool,
	} {
		roots, err := pool.TrustAnchors()
		if err != nil {
			slog.ErrorContext(ctx, "Error reading CA pool", slog.String("signer", name), slog.Any("err", err))
			os.Exit(1)
		}
		for _, root := range roots {
			if localca.IsLegacyKey(root.PublicKey) {
				slog.WarnContext(ctx, "CA uses an insecure key type", slog.String("signer", name), slog.String("subject", root.Subject.String()), slog.String("key", localca.KeyName(root.PublicKey)))
			}
		}
	}
	go postgresSignerController.Run(ctx, *workersPerSigner)
	go pcrClient.Informer().Run(ctx.Done())
	go serviceDNSSignerController.Run(ctx, *workersPerSigner)
	go podIdentitySignerController.Run(ctx, *workersPerSigner)

	// TODO: Reload when the file changes.

	signalCh := make(chan os.Signal, 1)
	signal.Notify(signalCh, syscall.SIGINT, syscall.SIGTERM)

	<-signalCh
}
