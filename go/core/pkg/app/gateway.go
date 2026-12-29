package app

import (
	"context"
	"fmt"
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"

	configv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/config/v1"
	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	"github.com/kagent-dev/kagent/go/core/internal/a2agateway"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	"github.com/kagent-dev/kagent/go/core/internal/grpcserver"
	"github.com/kagent-dev/kagent/go/core/internal/service/checkpoint"
	"github.com/kagent-dev/kagent/go/core/internal/service/kubecrud"
	sessionsvc "github.com/kagent-dev/kagent/go/core/internal/service/session"
)

func runGateway(ctx context.Context, cfg *configv1.ControllerConfig, opts Options, store *database.Client) error {
	manager, kubeConfig, err := newManager(cfg, opts, false)
	if err != nil {
		return err
	}
	access, err := newRuntimeAccess(ctx, cfg, opts, store, kubeConfig)
	if err != nil {
		return err
	}
	defer access.actors.Close()
	workflow := sessionsvc.NewActorWorkflow(store, access.actors, make(chan struct{}, 1), nil,
		cfg.GetSessions().GetQuiescenceRecoveryInterval().AsDuration(), otel.GetMeterProvider())
	checkpoints := checkpoint.NewService(store, access.authorizer, access.actors, workflow)
	sessions := sessionsvc.NewService(store, access.authorizer, workflow,
		sessionsvc.WithShareMaxTTL(cfg.GetSessions().GetShareMaxTtl().AsDuration()), sessionsvc.WithShareSnapshots(checkpoints))
	agents := kubecrud.NewService(manager.GetClient(), access.authorizer, &kagentv1alpha3.Agent{}, &kagentv1alpha3.AgentList{}, "Agent")
	interactions := sessionsvc.NewInteractionService(store, agents, sessions, workflow, cfg.GetPush().GetAllowHttp(), cfg.GetSessions().GetAutomaticRecovery())
	dialer, err := a2agateway.NewRuntimeDialer(cfg.GetSubstrate(), access.authenticator)
	if err != nil {
		return err
	}
	gateway := a2agateway.New(interactions, dialer, cfg.GetGateway().GetPublicUrl())
	mux := http.NewServeMux()
	for _, path := range []string{"/health", "/healthz"} {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	}
	mux.Handle(a2agateway.HTTPPathPrefix, otelhttp.NewHandler(a2agateway.NewHTTPHandler(gateway, access.authenticator, store), a2agateway.HTTPPathPrefix))
	server, err := grpcserver.New(grpcserver.Config{
		GatewayOnly: true,
		BindAddress: cfg.GetServer().GetBindAddress(), TLSBindAddress: cfg.GetServer().GetTls().GetBindAddress(),
		TLSCertFile: cfg.GetServer().GetTls().GetCertFile(), TLSKeyFile: cfg.GetServer().GetTls().GetKeyFile(),
		Reflection: cfg.GetServer().GetGrpcReflection(), Authenticator: access.authenticator, ShareStore: store,
		A2AHandler: gateway, HTTPHandler: mux,
	})
	if err != nil {
		return fmt.Errorf("create gateway server: %w", err)
	}
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return manager.Start(ctx) })
	group.Go(func() error { workflow.RunResumeRecoveries(ctx); return nil })
	group.Go(func() error { return server.Start(ctx) })
	return group.Wait()
}
