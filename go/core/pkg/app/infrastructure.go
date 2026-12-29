package app

import (
	"context"
	"fmt"
	"time"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	corev1 "k8s.io/api/core/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	typedauth "k8s.io/client-go/kubernetes/typed/authentication/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	configv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/config/v1"
	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	authimpl "github.com/kagent-dev/kagent/go/core/internal/httpserver/auth"
	"github.com/kagent-dev/kagent/go/core/internal/runtimeauth"
	"github.com/kagent-dev/kagent/go/core/internal/substrate"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
)

// newManager constructs the shared namespace-scoped cache and metrics server.
// Callers choose leadership and register only their role's controllers or workers.
func newManager(cfg *configv1.ControllerConfig, opts Options, leaderElection bool) (manager.Manager, *rest.Config, error) {
	kubeConfig, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{},
	).ClientConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("load Kubernetes config: %w", err)
	}
	// The manager's client is what serves the Harness and AgentTemplate RPCs, so
	// it needs v1alpha3 in its scheme; the controller-runtime default carries
	// only the built-in kinds and would fail every one of those calls at runtime
	// rather than at startup.
	managerScheme := k8sruntime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(managerScheme))
	utilruntime.Must(kagentv1alpha3.AddToScheme(managerScheme))
	utilruntime.Must(atev1.AddToScheme(managerScheme))
	watchNamespaces := cfg.GetKubernetes().GetWatchNamespaces()
	managerClientOptions := client.Options{}
	managerCacheOptions := cache.Options{DefaultNamespaces: namespaceCache(watchNamespaces)}
	if len(watchNamespaces) > 0 {
		// A namespaced Role cannot list cluster-scoped Namespace objects. Read them
		// directly so SystemService can fall back to the configured names on a
		// Forbidden response without a failing Namespace informer blocking startup.
		managerClientOptions.Cache = &client.CacheOptions{DisableFor: []client.Object{&corev1.Namespace{}}}
	}
	metricsOptions := metricsserver.Options{
		BindAddress:   cfg.GetMetrics().GetBindAddress(),
		SecureServing: cfg.GetMetrics().GetSecure(),
	}
	if metricsOptions.SecureServing {
		// SecureServing alone only encrypts. The filter authenticates the scraper
		// with a TokenReview and authorizes it with a SubjectAccessReview on the
		// /metrics nonResourceURL.
		metricsOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	var gracefulShutdownTimeout *time.Duration
	if opts.AnthropicSelfHostedSandboxes != nil {
		// Finish bounded provisioning and metadata writes before releasing leadership.
		gracefulShutdownTimeout = new(150 * time.Second)
	}
	manager, err := ctrl.NewManager(kubeConfig, ctrl.Options{
		Scheme:                  managerScheme,
		Cache:                   managerCacheOptions,
		Client:                  managerClientOptions,
		Metrics:                 metricsOptions,
		LeaderElection:          leaderElection,
		LeaderElectionID:        "0e9f6799.kagent.dev",
		LeaderElectionNamespace: cfg.GetKubernetes().GetNamespace(),
		GracefulShutdownTimeout: gracefulShutdownTimeout,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("create controller manager: %w", err)
	}
	return manager, kubeConfig, nil
}

type runtimeAccess struct {
	actors        *substrate.Client
	verifier      *substrate.ActorJWTVerifier
	authenticator auth.AuthProvider
	authorizer    auth.CollectionAuthorizer
}

func newRuntimeAccess(ctx context.Context, cfg *configv1.ControllerConfig, opts Options, store *database.Client, kubeConfig *rest.Config) (*runtimeAccess, error) {
	actors, err := substrate.Dial(ctx, substrate.Config{
		EgressPolicies:        store,
		EgressPolicyCompilers: opts.EgressPolicyCompilers,
		ControlPlaneURL:       cfg.GetRuntimeDefaults().GetControlPlaneUrl(),
		GatewayURL:            cfg.GetRuntimeDefaults().GetGatewayUrl(),
		ClusterDomain:         cfg.GetRuntimeDefaults().GetClusterDomain(),
		AteAPIEndpoint:        cfg.GetSubstrate().GetApiEndpoint(),
		CAFile:                cfg.GetSubstrate().GetCaFile(),
		ClientCertFile:        cfg.GetSubstrate().GetClientCertFile(),
		CallTimeout:           30 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	actorVerifier, err := substrate.NewActorJWTVerifier(ctx, cfg.GetSubstrate().GetActorJwtIssuer(), cfg.GetSubstrate().GetCaFile(), substrate.RuntimeJWTAudience)
	if err != nil {
		actors.Close()
		return nil, fmt.Errorf("configure runtime authentication: %w", err)
	}
	authenticator, authorizer := opts.resolve()
	if machine := cfg.GetServer().GetAuth().GetServiceAccount(); machine != nil {
		reviewer, err := typedauth.NewForConfig(kubeConfig)
		if err != nil {
			actors.Close()
			return nil, fmt.Errorf("create service-account verifier: %w", err)
		}
		authenticator = authimpl.NewServiceAccountProvider(authenticator, reviewer.TokenReviews(), machine.GetAuthority())
	}
	authenticator = runtimeauth.NewProvider(authenticator, actorVerifier, store, cfg.GetSubstrate().GetActorJwtIssuer())
	authorizer = runtimeauth.NewAuthorizer(authorizer, store)
	return &runtimeAccess{actors: actors, verifier: actorVerifier, authenticator: authenticator, authorizer: authorizer}, nil
}
