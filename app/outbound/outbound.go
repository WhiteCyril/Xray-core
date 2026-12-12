package outbound

import (
	"context"
	"strings"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/serial"
)

// Handler is the interface for handlers that process outbound connections.
//
// xray:api:stable
type Handler interface {
	common.Runnable
	Tag() string
	Dispatch(ctx context.Context, link *buf.Link)
	SenderSettings() *serial.TypedMessage
	ProxySettings() *serial.TypedMessage
}

// Manager selects, looks up, and manages outbound handlers.
type Manager interface {
	Select(selectors []string) []string
	GetHandler(tag string) Handler
	GetDefaultHandler() Handler
	ListHandlers(context.Context) []Handler
	AddHandler(context.Context, Handler) error
	RemoveHandler(context.Context, string) error
}

// ProbeTagPrefix is reserved for temporary outbounds created by the
// ProbeOutbound API for the duration of one check. Such outbounds are never
// returned by Manager.Select, so observatories and balancers do not
// pick them up, and are hidden from the ListOutbounds API.
const ProbeTagPrefix = "xdprobe-"

// IsProbeTag reports whether tag belongs to a temporary probe outbound.
func IsProbeTag(tag string) bool {
	return strings.HasPrefix(tag, ProbeTagPrefix)
}
