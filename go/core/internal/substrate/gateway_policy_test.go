package substrate

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kagent-dev/kagent/go/core/internal/egress"
)

func TestGatewayRuntimeIdentity(t *testing.T) {
	const gateway = "http://kagent-gateway.kagent.svc:8083"
	for _, scenario := range []struct {
		given        string
		destinations []string
		domain       string
		want         []string
	}{
		{given: "an allowed gateway origin", destinations: []string{gateway}, want: []string{gateway + "\x00authorization"}},
		{given: "a gateway using Kubernetes DNS aliases", destinations: []string{gateway}, domain: "cluster.local", want: []string{gateway + "\x00authorization", "http://kagent-gateway.kagent.svc.cluster.local:8083\x00authorization"}},
		{given: "no permitted destinations", want: []string{}},
		{given: "a different scheme on the gateway origin", destinations: []string{"https://kagent-gateway.kagent.svc:8083"}, want: []string{}},
		{given: "a different port on the gateway host", destinations: []string{"http://kagent-gateway.kagent.svc:9090"}, want: []string{}},
		{given: "an unrelated permitted destination", destinations: []string{"http://other.kagent.svc:8083"}, want: []string{}},
	} {
		t.Run("Given "+scenario.given+", when actor policy is compiled, assert that runtime identity is confined to configured permitted endpoints", func(t *testing.T) {
			policy, err := compileActorEgressPolicy(t.Context(), "team", egress.Access{Destinations: scenario.destinations}, testControlPlaneURL, scenario.domain, nil, gateway)
			require.NoError(t, err)
			headers, err := policyHeaders(policy)
			require.NoError(t, err)
			keys := []string{}
			for key, header := range headers {
				if header.GetActorJwt() != nil {
					keys = append(keys, key)
				}
			}
			slices.Sort(keys)
			slices.Sort(scenario.want)
			require.Equal(t, scenario.want, keys)
		})
	}
}

func TestGatewayQualifiedOrigin(t *testing.T) {
	t.Run("Given a fully qualified gateway configuration, when an allowed short Service name is compiled, assert that both DNS forms retain runtime identity", func(t *testing.T) {
		const short = "http://kagent-gateway.kagent.svc:8083"
		const full = "http://kagent-gateway.kagent.svc.cluster.local:8083"
		policy, err := compileActorEgressPolicy(t.Context(), "team", egress.Access{Destinations: []string{short}}, testControlPlaneURL, "cluster.local", nil, full)
		require.NoError(t, err)
		headers, err := policyHeaders(policy)
		require.NoError(t, err)
		require.NotNil(t, headers[short+"\x00authorization"].GetActorJwt())
		require.NotNil(t, headers[full+"\x00authorization"].GetActorJwt())
	})
}

func TestGatewayRuntimeIdentityCannotBeRebound(t *testing.T) {
	t.Run("Given a Secret authorization binding on the gateway, when actor policy is compiled, assert that the binding cannot replace runtime identity", func(t *testing.T) {
		const gateway = "http://kagent-gateway.kagent.svc:8083"
		_, err := compileActorEgressPolicy(t.Context(), "team", egress.Access{Destinations: []string{gateway}, Credentials: []egress.Credential{{Origin: gateway, Header: "authorization", URI: "ate-secret://k8s.io/default/team/auth/token"}}}, testControlPlaneURL, "", nil, gateway)
		require.ErrorContains(t, err, "reserved")
	})
}
