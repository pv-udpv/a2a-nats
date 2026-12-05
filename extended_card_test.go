package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2asrv"

	"github.com/IchiroFan/a2a-nats/pkg/a2anats"
	"github.com/IchiroFan/a2a-nats/pkg/codec"
	"github.com/IchiroFan/a2a-nats/pkg/natsclient"
	"github.com/IchiroFan/a2a-nats/pkg/natsserver"
	"github.com/IchiroFan/a2a-nats/pkg/registry"
)

// startExtendedCardServer starts an echo agent whose handler is built with
// handlerOpts and whose NATS server is built with serverOpts.
func startExtendedCardServer(t *testing.T, agentID string, codecImpl codec.Codec, handlerOpts []a2asrv.RequestHandlerOption, serverOpts ...natsserver.ServerOption) {
	t.Helper()
	nc := connectWithRetry(t)

	agent := &testAgent{t: t, agentID: agentID, receivedMsg: make(chan struct{}, 1)}
	handler := a2asrv.NewHandler(agent, handlerOpts...)

	opts := append([]natsserver.ServerOption{
		natsserver.WithNATSConn(nc),
		natsserver.WithAgentID(agentID),
		natsserver.WithCapabilities("echo"),
		natsserver.WithVersion("1.0.0"),
		natsserver.WithCodec(codecImpl),
	}, serverOpts...)
	server, err := natsserver.NewServer(handler, opts...)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = server.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		server.Shutdown(context.Background())
	})
	time.Sleep(500 * time.Millisecond)
}

// TestExtendedAgentCard verifies GetExtendedAgentCard end to end:
//   - the registry card advertises the capability when the server opts in
//   - a2aclient.Client can fetch the extended card over NATS
//   - both JSON and protobuf codecs round-trip the card
//   - a server without an extended card returns ErrExtendedCardNotConfigured
func TestExtendedAgentCard(t *testing.T) {
	nc := connectWithRetry(t)
	ctx := context.Background()

	// Spec-complete card: the protobuf codec rejects cards missing required fields.
	extendedCard := &a2a.AgentCard{
		Name:        "test-agent-extcard",
		Version:     "1.0.0",
		Description: "extended card for authenticated callers",
		SupportedInterfaces: []*a2a.AgentInterface{{
			URL:             "nats://" + a2anats.NewSubjectBuilder("echo", "test-agent-extcard").GeneralSubject(),
			ProtocolBinding: a2anats.NATSTransportProtocol,
			ProtocolVersion: a2a.Version,
		}},
		DefaultInputModes:  []string{"text/plain"},
		DefaultOutputModes: []string{"text/plain"},
		Skills: []a2a.AgentSkill{
			{ID: "echo", Name: "Echo", Description: "public skill", Tags: []string{"echo"}},
			{ID: "admin", Name: "Admin", Description: "authenticated-only skill", Tags: []string{"admin"}},
		},
		Capabilities: a2a.AgentCapabilities{Streaming: true, ExtendedAgentCard: true},
	}
	caps := &a2a.AgentCapabilities{Streaming: true, ExtendedAgentCard: true}

	t.Run("ViaClientWithRegistryCard", func(t *testing.T) {
		agentID := "test-agent-extcard"
		repo, err := registry.NewRepository(nc, registry.WithMaxAge(30*time.Second))
		if err != nil {
			t.Fatalf("NewRepository: %v", err)
		}
		startExtendedCardServer(t, agentID, codec.NewJSONCodec(),
			[]a2asrv.RequestHandlerOption{
				a2asrv.WithCapabilityChecks(caps),
				a2asrv.WithExtendedAgentCard(extendedCard),
			},
			natsserver.WithRegistry(repo),
			natsserver.WithExtendedAgentCard(),
		)

		agents, err := repo.List(ctx)
		if err != nil {
			t.Fatalf("repo.List: %v", err)
		}
		var publicCard *a2a.AgentCard
		for _, a := range agents {
			if a.AgentID == agentID {
				publicCard = a.Card
			}
		}
		if publicCard == nil {
			t.Fatalf("agent %s not found in registry", agentID)
		}
		if !publicCard.Capabilities.ExtendedAgentCard {
			t.Fatal("registry card does not advertise ExtendedAgentCard capability")
		}

		client, err := a2aclient.NewFromCard(ctx, publicCard,
			natsclient.WithNATSTransport(natsclient.WithNATSConnection(nc)),
		)
		if err != nil {
			t.Fatalf("NewFromCard: %v", err)
		}
		defer client.Destroy()

		got, err := client.GetExtendedAgentCard(ctx, &a2a.GetExtendedAgentCardRequest{})
		if err != nil {
			t.Fatalf("GetExtendedAgentCard: %v", err)
		}
		if got.Description != extendedCard.Description || len(got.Skills) != 2 || got.Skills[1].ID != "admin" {
			t.Fatalf("unexpected extended card: %+v", got)
		}
	})

	codecs := map[string]codec.Codec{
		"JSON":     codec.NewJSONCodec(),
		"Protobuf": codec.NewA2AProtobufCodec(),
	}
	for name, c := range codecs {
		t.Run("ViaTransport"+name, func(t *testing.T) {
			agentID := "test-agent-extcard-" + name
			startExtendedCardServer(t, agentID, c,
				[]a2asrv.RequestHandlerOption{
					a2asrv.WithCapabilityChecks(caps),
					a2asrv.WithExtendedAgentCard(extendedCard),
				},
				natsserver.WithExtendedAgentCard(),
			)

			transport := natsclient.NewTransport(nc, natsclient.WithCodec(c))
			params := a2aclient.ServiceParams{
				"subject": {a2anats.NewSubjectBuilder("echo", agentID).GeneralSubject()},
			}
			got, err := transport.GetExtendedAgentCard(ctx, params, nil)
			if err != nil {
				t.Fatalf("GetExtendedAgentCard: %v", err)
			}
			if got.Name != extendedCard.Name || len(got.Skills) != 2 {
				t.Fatalf("unexpected extended card: %+v", got)
			}
		})
	}

	notConfigured := []struct {
		name        string
		handlerOpts []a2asrv.RequestHandlerOption
		want        error
	}{
		{"NotConfigured", nil, a2a.ErrExtendedCardNotConfigured},
		{"DisabledByCapabilityChecks", []a2asrv.RequestHandlerOption{
			a2asrv.WithCapabilityChecks(&a2a.AgentCapabilities{Streaming: true}),
		}, a2a.ErrUnsupportedOperation},
	}
	for _, tc := range notConfigured {
		t.Run(tc.name, func(t *testing.T) {
			agentID := "test-agent-extcard-" + tc.name
			startExtendedCardServer(t, agentID, codec.NewJSONCodec(), tc.handlerOpts)

			transport := natsclient.NewTransport(nc)
			params := a2aclient.ServiceParams{
				"subject": {a2anats.NewSubjectBuilder("echo", agentID).GeneralSubject()},
			}
			_, err := transport.GetExtendedAgentCard(ctx, params, &a2a.GetExtendedAgentCardRequest{})
			if !errors.Is(err, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, err)
			}
		})
	}
}
