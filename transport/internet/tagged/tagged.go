package tagged

import (
	"context"

	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/net/cnc"
	"github.com/xtls/xray-core/common/session"
)

type DialFunc func(ctx context.Context, dispatcher routing.Dispatcher, dest net.Destination, tag string) (net.Conn, error)

var Dialer DialFunc = DialTaggedOutbound

type cancelCloser context.CancelFunc

func (c cancelCloser) Close() error {
	c()
	return nil
}

func DialTaggedOutbound(ctx context.Context, dispatcher routing.Dispatcher, dest net.Destination, tag string) (net.Conn, error) {
	if dispatcher == nil {
		return nil, errors.New("dispatcher is required for tagged dialing")
	}
	content := new(session.Content)
	content.SkipDNSResolve = tag != ""

	ctx = session.ContextWithContent(ctx, content)
	ctx = session.SetForcedOutboundTagToContext(ctx, tag)

	dispatchCtx, cancel := context.WithCancel(ctx)
	r, err := dispatcher.Dispatch(dispatchCtx, dest)
	if err != nil {
		cancel()
		return nil, err
	}
	var readerOpt cnc.ConnectionOption
	if dest.Network == net.Network_TCP {
		readerOpt = cnc.ConnectionOutputMulti(r.Reader)
	} else {
		readerOpt = cnc.ConnectionOutputMultiUDP(r.Reader)
	}
	return cnc.NewConnection(
		cnc.ConnectionInputMulti(r.Writer),
		readerOpt,
		cnc.ConnectionOnClose(cancelCloser(cancel)),
	), nil
}
