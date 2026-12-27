package inbound

import (
	"context"
	stdnet "net"
	"net/netip"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/singmux"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/transport/internet/stat"
	"golang.org/x/net/http2"
	"google.golang.org/protobuf/proto"
)

type captureUnixInbound struct {
	gotCtx chan context.Context
}

func (captureUnixInbound) Network() []net.Network { return []net.Network{net.Network_UNIX} }

func (c *captureUnixInbound) Process(ctx context.Context, _ net.Network, _ stat.Connection, _ routing.Dispatcher) error {
	c.gotCtx <- ctx
	return nil
}

// An SMUX inbound behind a REALITY fallback listens on a Unix socket, so its
// H2MUX frame size must reach the Unix socket worker too: without it every
// h2mux stream of a Go client holds a 512 KiB upload buffer.
func TestDomainSocketWorkerReceivesH2MuxOptions(t *testing.T) {
	pm, err := policy.New(t.Context(), &policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sm, err := stats.NewManager(t.Context(), &stats.Config{})
	if err != nil {
		t.Fatal(err)
	}
	captured := &captureUnixInbound{gotCtx: make(chan context.Context, 1)}
	h, err := NewAlwaysOnInboundHandler(
		t.Context(),
		"smux-unix",
		&proxyman.ReceiverConfig{
			Listen:       net.NewIPOrDomain(net.DomainAddress("@xray-smux-options-test")),
			SmuxSettings: &proxyman.SmuxConfig{H2MuxMaxReadFrameSize: 16384},
		},
		nil, pm, sm, nil,
		func(context.Context, *serial.TypedMessage) (proxy.Inbound, proto.Message, error) {
			return captured, nil, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })

	if len(h.workers) != 1 || h.workers[0].gateway.Network != net.Network_UNIX {
		t.Fatalf("workers = %d (first network %v), want 1 UNIX worker", len(h.workers), h.workers[0].gateway.Network)
	}
	if want := (singmux.H2MuxOptions{MaxReadFrameSize: 16384}); h.h2mux != want {
		t.Fatalf("handler H2MUX options = %#v, want %#v", h.h2mux, want)
	}

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	addr := &stdnet.UnixAddr{Name: "@xray-smux-options-test", Net: "unix"}
	h.workers[0].handle(t.Context(), &presenceWorkerConn{Conn: c1, remote: addr, local: addr}, netip.Addr{})
	procCtx := <-captured.gotCtx

type noopDispatcher struct{ routing.Dispatcher }

	// Drive a minimal H2MUX carrier with procCtx to verify the frame size reached singmux.
	svc := singmux.NewService(noopDispatcher{})
	defer svc.Close()
	client, server := stdnet.Pipe()
	defer client.Close()
	defer server.Close()
	svcErr := make(chan error, 1)
	go func() { svcErr <- svc.NewConnection(context.WithoutCancel(procCtx), server) }()

	_ = client.SetDeadline(time.Now().Add(5 * time.Second))
	framer := http2.NewFramer(client, client)
	go func() {
		// sing-mux header: version=0 (plain), protocol=2 (h2mux), followed by HTTP/2 preface + SETTINGS.
		_, _ = client.Write([]byte{0, 2})
		_, _ = client.Write([]byte(http2.ClientPreface))
		_ = framer.WriteSettings()
	}()
	frame, err := framer.ReadFrame()
	if err != nil {
		select {
		case serr := <-svcErr:
			t.Fatalf("ReadFrame: %v (svc: %v)", err, serr)
		default:
			t.Fatal(err)
		}
	}
	sf, ok := frame.(*http2.SettingsFrame)
	if !ok {
		t.Fatalf("first server frame = %T, want *http2.SettingsFrame", frame)
	}
	got, ok := sf.Value(http2.SettingMaxFrameSize)
	if !ok || got != 16384 {
		t.Fatalf("SETTINGS_MAX_FRAME_SIZE = (%d, %v), want (16384, true)", got, ok)
	}
}
