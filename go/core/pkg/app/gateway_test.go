package app

import (
	"context"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	a2a "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	a2agrpc "github.com/a2aproject/a2a-go/v2/a2agrpc/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	configv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/config/v1"
	"github.com/kagent-dev/kagent/go/core/internal/dbtest"
	authimpl "github.com/kagent-dev/kagent/go/core/internal/httpserver/auth"
	"github.com/kagent-dev/kagent/go/core/internal/jwttest"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
	"github.com/kagent-dev/kagent/go/core/pkg/config"
)

func TestGatewayBoot(t *testing.T) {
	t.Run("Given a controller configuration with leader election, when gateway mode starts, assert that it serves A2A without management APIs or Kubernetes activity", func(t *testing.T) {
		conn := dbtest.StartT(context.WithoutCancel(t.Context()), t)
		dbtest.MigrateT(t, conn, false)
		dir := t.TempDir()
		databaseFile := filepath.Join(dir, "readwrite-url")
		require.NoError(t, os.WriteFile(databaseFile, []byte(conn), 0o600))
		var kubernetesCalls atomic.Int32
		kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			kubernetesCalls.Add(1)
			http.Error(w, "unexpected Kubernetes request", http.StatusServiceUnavailable)
		}))
		t.Cleanup(kube.Close)
		kubeconfig := filepath.Join(dir, "kubeconfig")
		contents := "apiVersion: v1\nkind: Config\nclusters:\n- name: test\n  cluster:\n    server: " + kube.URL + "\ncontexts:\n- name: test\n  context:\n    cluster: test\n    user: test\ncurrent-context: test\nusers:\n- name: test\n  user: {}\n"
		require.NoError(t, os.WriteFile(kubeconfig, []byte(contents), 0o600))
		t.Setenv("KUBECONFIG", kubeconfig)
		// Substrate's connection is real TLS/HTTP2; no lifecycle RPC is needed for a
		// missing-task read. The issuer supplies the normal runtime verifier setup.
		issuer := jwttest.New(t)
		ateGRPC := grpc.NewServer()
		t.Cleanup(ateGRPC.Stop)
		ateAPI := httptest.NewUnstartedServer(ateGRPC)
		ateAPI.EnableHTTP2 = true
		ateAPI.StartTLS()
		t.Cleanup(ateAPI.Close)
		ca, err := os.ReadFile(issuer.CAFile)
		require.NoError(t, err)
		ca = append(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ateAPI.Certificate().Raw})...)
		caFile := filepath.Join(dir, "ca.pem")
		require.NoError(t, os.WriteFile(caFile, ca, 0o600))
		reserved, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		address := reserved.Addr().String()
		require.NoError(t, reserved.Close())
		cfg := &configv1.ControllerConfig{}
		config.DefaultController(cfg)
		cfg.Database.ReadWrite = &configv1.DatabaseLoginConfig{UrlFile: databaseFile, Role: dbtest.Role}
		cfg.Database.Schema = new("public")
		cfg.Database.VectorSchema = new("public")
		cfg.Database.VectorEnabled = false
		cfg.Push.SigningPrivateKeyFile = filepath.Join(dir, "unmounted-signing-key")
		cfg.Server.BindAddress = new(address)
		cfg.Metrics.BindAddress = new("0")
		cfg.Kubernetes.LeaderElection = new(true)
		cfg.Substrate.ApiEndpoint = new(strings.TrimPrefix(ateAPI.URL, "https://"))
		cfg.Substrate.CaFile = caFile
		cfg.Substrate.ActorJwtIssuer = new(issuer.URL)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		var runErr error
		go func() { runErr = RunGateway(ctx, cfg, Options{Authenticator: gatewayBootAuthenticator{}}); close(done) }()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
				require.NoError(t, runErr)
			case <-time.After(10 * time.Second):
				t.Error("gateway did not stop")
			}
		})
		connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, connection.Close()) })
		ready := false
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			callCtx, stop := context.WithTimeout(t.Context(), 200*time.Millisecond)
			response, err := grpc_health_v1.NewHealthClient(connection).Check(callCtx, &grpc_health_v1.HealthCheckRequest{})
			stop()
			if err == nil && response.Status == grpc_health_v1.HealthCheckResponse_SERVING {
				ready = true
				break
			}
			select {
			case <-done:
				t.Fatalf("gateway stopped before readiness: %v", runErr)
			case <-time.After(50 * time.Millisecond):
			}
		}
		require.True(t, ready, "gateway must become ready")
		for _, path := range []string{"/health", "/healthz"} {
			request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+address+path, nil)
			require.NoError(t, err)
			response, err := (&http.Client{Timeout: 5 * time.Second}).Do(request)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.StatusCode, "probe %s", path)
			require.NoError(t, response.Body.Close())
		}
		transport := a2agrpc.NewGRPCTransport(connection)
		params := a2aclient.ServiceParams{a2a.SvcParamVersion: {string(a2a.Version)}, "authorization": {"Bearer valid"}}
		_, err = transport.GetTask(t.Context(), params, &a2a.GetTaskRequest{Tenant: "team-a/assistant", ID: "missing-task"})
		require.ErrorIs(t, err, a2a.ErrTaskNotFound)
		_, err = transport.GetTask(t.Context(), a2aclient.ServiceParams{a2a.SvcParamVersion: {string(a2a.Version)}}, &a2a.GetTaskRequest{Tenant: "team-a/assistant", ID: "missing-task"})
		require.ErrorIs(t, err, a2a.ErrUnauthenticated)
		_, err = apiv1.NewAgentServiceClient(connection).GetAgent(t.Context(), &apiv1.GetAgentRequest{})
		require.Equal(t, codes.Unimplemented, status.Code(err))
		require.Zero(t, kubernetesCalls.Load(), "gateway boot and stored-task lookup must not start reconcilers, informers or leader election")
		require.False(t, cfg.Database.SkipMigrations, "startup must not mutate the caller's configuration")
	})
}

type gatewayBootAuthenticator struct{ auth.AuthProvider }

func (gatewayBootAuthenticator) Authenticate(_ context.Context, headers http.Header, _ url.Values) (auth.Session, error) {
	if headers.Get("Authorization") != "Bearer valid" {
		return nil, authimpl.ErrUnauthenticated
	}
	return gatewayBootIdentity{}, nil
}

type gatewayBootIdentity struct{}

func (gatewayBootIdentity) Principal() auth.Principal { return auth.Principal{ID: "alice"} }
