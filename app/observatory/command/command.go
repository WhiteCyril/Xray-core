package command

import (
	"context"
	"sync"

	"github.com/xtls/xray-core/app/commander"
	"github.com/xtls/xray-core/app/observatory"
	"github.com/xtls/xray-core/app/outbound"
	proxymanoutbound "github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/core/configpb"
	"github.com/xtls/xray-core/core/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type service struct {
	UnimplementedObservatoryServiceServer

	ctx context.Context

	observatory observatory.Observatory
	ohm         *proxymanoutbound.Manager
	dispatcher  routing.Dispatcher
	stats       *stats.Instance
	newOutbound func(*configpb.OutboundHandlerConfig) (outbound.Handler, error)
	probeMu     sync.Mutex
}

func (s *service) GetOutboundStatus(ctx context.Context, request *GetOutboundStatusRequest) (*GetOutboundStatusResponse, error) {
	resp, err := s.observatory.GetObservation(ctx)
	if err != nil {
		return nil, err
	}
	retdata := resp.(*observatory.ObservationResult)
	// temporary outbounds of ProbeOutbound are never reported
	if retdata != nil {
		kept := retdata.Status[:0:0]
		for _, st := range retdata.Status {
			if !outbound.IsProbeTag(st.GetOutboundTag()) {
				kept = append(kept, st)
			}
		}
		retdata = &observatory.ObservationResult{Status: kept}
	}
	return &GetOutboundStatusResponse{
		Status: retdata,
	}, nil
}

// observatoryResetter is implemented by burstObservatory.
type observatoryResetter interface {
	Reset(tags, prefixes []string) []string
}

func (s *service) ResetOutboundStatus(ctx context.Context, request *ResetOutboundStatusRequest) (*ResetOutboundStatusResponse, error) {
	if len(request.Tags) == 0 && len(request.Prefixes) == 0 {
		return nil, status.Error(codes.InvalidArgument, "no tags or prefixes to reset")
	}
	r, ok := s.observatory.(observatoryResetter)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "reset is supported by burstObservatory only")
	}
	return &ResetOutboundStatusResponse{
		Tags: r.Reset(request.Tags, request.Prefixes),
	}, nil
}

func (s *service) Register(server *grpc.Server) {
	RegisterObservatoryServiceServer(server, s)
}

func NewService(ctx context.Context, _ *Config) (commander.Service, error) {
	instance := runtime.MustFromContext(ctx)
	observer := instance.Observatory
	if observer == nil {
		return nil, errors.New("observatory service requires an observatory")
	}
	return &service{ctx: ctx, observatory: observer, ohm: instance.Outbound, dispatcher: instance.Dispatcher, stats: instance.Stats, newOutbound: instance.NewOutbound}, nil
}
