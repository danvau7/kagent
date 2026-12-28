package grpcserver

import (
	"slices"
	"testing"

	a2apb "github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	runtimev1 "github.com/kagent-dev/kagent/go/api/gen/kagent/runtime/v1"
)

func TestGatewayServiceSurface(t *testing.T) {
	t.Run("Given gateway mode, when the server is constructed, assert that only A2A and health are registered", func(t *testing.T) {
		server, err := New(Config{GatewayOnly: true, A2AHandler: &a2asrv.InterceptedHandler{}})
		require.NoError(t, err)
		t.Cleanup(server.server.Stop)
		var names []string
		for name := range server.server.GetServiceInfo() {
			names = append(names, name)
		}
		slices.Sort(names)
		require.Equal(t, []string{"grpc.health.v1.Health", a2apb.A2AService_ServiceDesc.ServiceName}, names)
	})
	t.Run("Given default combined mode, when the server is constructed, assert that management and TaskStore remain registered alongside A2A", func(t *testing.T) {
		server, err := New(Config{SystemService: testSystemService()})
		require.NoError(t, err)
		t.Cleanup(server.server.Stop)
		services := server.server.GetServiceInfo()
		require.Contains(t, services, apiv1.AgentService_ServiceDesc.ServiceName)
		require.Contains(t, services, runtimev1.TaskStoreService_ServiceDesc.ServiceName)
		require.Contains(t, services, a2apb.A2AService_ServiceDesc.ServiceName)
	})
}

func TestGatewayConfigurationRejected(t *testing.T) {
	for _, scenario := range []struct {
		given  string
		config Config
		want   string
	}{
		{given: "no A2A handler", config: Config{GatewayOnly: true}, want: "A2A handler"},
		{given: "a management extension", config: Config{GatewayOnly: true, A2AHandler: &a2asrv.InterceptedHandler{}, RegisterServices: func(grpc.ServiceRegistrar) {}}, want: "management extensions"},
	} {
		t.Run("Given gateway mode with "+scenario.given+", when startup is configured, assert that the configuration is rejected", func(t *testing.T) {
			_, err := New(scenario.config)
			require.ErrorContains(t, err, scenario.want)
		})
	}
}
