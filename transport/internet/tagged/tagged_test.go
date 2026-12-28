package tagged_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/net/cnc"
	"github.com/xtls/xray-core/transport/internet/tagged"
	"github.com/xtls/xray-core/common/pipe"
)

type stubDispatcher struct {
	dispatch func(ctx context.Context, dest net.Destination) (*buf.Link, error)
}

func (d *stubDispatcher) Type() any     { return nil }
func (d *stubDispatcher) Start() error  { return nil }
func (d *stubDispatcher) Close() error  { return nil }
func (d *stubDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*buf.Link, error) {
	return d.dispatch(ctx, dest)
}
func (d *stubDispatcher) DispatchLink(context.Context, net.Destination, *buf.Link) error {
	return errors.New("not implemented")
}

func TestDialTaggedOutboundCancelsOnClose(t *testing.T) {
	started := make(chan context.Context, 1)
	done := make(chan error, 1)
	d := &stubDispatcher{
		dispatch: func(ctx context.Context, _ net.Destination) (*buf.Link, error) {
			ur, uw := pipe.New()
			dr, dw := pipe.New()
			go func() {
				defer dw.Close()
				started <- ctx
				<-ctx.Done()
				done <- ctx.Err()
			}()
			_ = ur
			return &buf.Link{Reader: dr, Writer: uw}, nil
		},
	}

	// Emulate net/http.Transport.getConn, which strips request cancellation via WithoutCancel.
	conn, err := tagged.DialTaggedOutbound(
		context.WithoutCancel(context.Background()),
		d,
		net.TCPDestination(net.LocalHostIP, 443),
		"hop-out-hy2",
	)
	if err != nil {
		t.Fatalf("DialTaggedOutbound: %v", err)
	}

	var dispatchCtx context.Context
	select {
	case dispatchCtx = <-started:
	case <-time.After(time.Second):
		t.Fatal("dispatch goroutine did not start")
	}

	if err := conn.(*cnc.Connection).CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
	select {
	case <-dispatchCtx.Done():
		t.Fatal("dispatch context canceled on CloseWrite")
	case <-time.After(20 * time.Millisecond):
	}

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

func TestDialTaggedOutboundCancelsOnDispatchError(t *testing.T) {
	wantErr := errors.New("dispatch failed")
	var gotCtx context.Context
	d := &stubDispatcher{
		dispatch: func(ctx context.Context, _ net.Destination) (*buf.Link, error) {
			gotCtx = ctx
			return nil, wantErr
		},
	}

	_, err := tagged.DialTaggedOutbound(context.Background(), d, net.TCPDestination(net.LocalHostIP, 443), "hop-out")
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if gotCtx == nil || gotCtx.Err() != context.Canceled {
		t.Fatalf("dispatch context err = %v, want context.Canceled", gotCtx.Err())
	}
}

func TestDialTaggedOutboundHTTPTimeoutUnblocksDispatch(t *testing.T) {
	// Reproduces burstObservatory probing a blocked hysteria lock through http.Transport:
	// http.Transport detaches req.Context() in getConn and closes the plainConn on TLSHandshakeTimeout.
	lock := make(chan struct{}, 1)
	lock <- struct{}{} // held by a slow dial

	done := make(chan error, 1)
	d := &stubDispatcher{
		dispatch: func(ctx context.Context, _ net.Destination) (*buf.Link, error) {
			ur, uw := pipe.New()
			dr, dw := pipe.New()
			go func() {
				defer dw.Close()
				select {
				case <-ctx.Done():
					done <- ctx.Err()
				case lock <- struct{}{}:
					<-lock
					done <- nil
				}
			}()
			_ = ur
			return &buf.Link{Reader: dr, Writer: uw}, nil
		},
	}

	timeout := 80 * time.Millisecond
	client := &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DisableKeepAlives:   true,
			TLSHandshakeTimeout: timeout,
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				dest, err := net.ParseDestination(network + ":" + addr)
				if err != nil {
					return nil, err
				}
				return tagged.DialTaggedOutbound(ctx, d, dest, "hop-out-hy2-de")
			},
		},
	}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://example.com/", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if resp, err := client.Do(req); err == nil {
		resp.Body.Close()
		t.Fatal("expected timeout error, got nil")
	}

	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("dispatch ended with %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("dispatch goroutine leaked after http.Client timeout")
	}
}
