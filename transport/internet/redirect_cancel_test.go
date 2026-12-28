package internet

import (
	"context"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/outbound"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/net/cnc"
)

type stubOutboundHandler struct {
	outbound.Handler
	dispatch func(ctx context.Context, link *buf.Link)
}

func (h *stubOutboundHandler) Tag() string                                  { return "stub" }
func (h *stubOutboundHandler) Dispatch(ctx context.Context, link *buf.Link) { h.dispatch(ctx, link) }

func TestRedirectDetachesDialContextAndCancelsOnClose(t *testing.T) {
	started := make(chan context.Context, 1)
	done := make(chan error, 1)
	h := &stubOutboundHandler{
		dispatch: func(ctx context.Context, _ *buf.Link) {
			started <- ctx
			<-ctx.Done()
			done <- ctx.Err()
		},
	}

	dialCtx, dialCancel := context.WithCancel(context.Background())
	conn := redirect(dialCtx, net.TCPDestination(net.LocalHostIP, 443), "hop-out", h)

	var dispatchCtx context.Context
	select {
	case dispatchCtx = <-started:
	case <-time.After(time.Second):
		t.Fatal("handler Dispatch did not start")
	}

	// Canceling the dial context must not tear down the established redirect connection.
	dialCancel()
	select {
	case <-dispatchCtx.Done():
		t.Fatal("dispatch context canceled when dial context ended")
	case <-time.After(20 * time.Millisecond):
	}

	// Half-closing write must keep the dispatch context alive for downlink.
	if err := conn.(*cnc.Connection).CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
	select {
	case <-dispatchCtx.Done():
		t.Fatal("dispatch context canceled on CloseWrite")
	case <-time.After(20 * time.Millisecond):
	}

	// Full Close must cancel the dispatch context so blocked dials exit promptly.
	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("dispatch ended with %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("dispatch did not exit after conn.Close()")
	}
}

func TestRedirectCancelsContextWhenDispatchReturns(t *testing.T) {
	ctxCh := make(chan context.Context, 1)
	h := &stubOutboundHandler{
		dispatch: func(ctx context.Context, _ *buf.Link) {
			ctxCh <- ctx
		},
	}

	conn := redirect(context.Background(), net.TCPDestination(net.LocalHostIP, 443), "hop-out", h)
	defer conn.Close()

	var dispatchCtx context.Context
	select {
	case dispatchCtx = <-ctxCh:
	case <-time.After(time.Second):
		t.Fatal("handler Dispatch did not start")
	}

	select {
	case <-dispatchCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("dispatch context not canceled after Dispatch returned")
	}
}
