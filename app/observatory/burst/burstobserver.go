package burst

import (
	"context"
	"sync"
	"time"

	"github.com/xtls/xray-core/app/observatory"
	"github.com/xtls/xray-core/app/outbound"
	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/common/signal/done"
	"google.golang.org/protobuf/proto"
)

type Observer struct {
	config *Config
	ctx    context.Context

	statusLock sync.Mutex
	hp         *HealthPing

	finished *done.Instance

	ohm outbound.Manager
}

func (o *Observer) GetObservation(ctx context.Context) (proto.Message, error) {
	return &observatory.ObservationResult{Status: o.createResult()}, nil
}

func (o *Observer) Check(tag []string) {
	o.hp.Check(tag)
}

func (o *Observer) createResult() []*observatory.OutboundStatus {
	var result []*observatory.OutboundStatus
	o.hp.access.Lock()
	defer o.hp.access.Unlock()
	for name, value := range o.hp.Results {
		stats := value.getStatistics()
		status := observatory.OutboundStatus{
			Alive:           stats.All != stats.Fail,
			Delay:           stats.Average.Milliseconds(),
			LastErrorReason: "",
			OutboundTag:     name,
			LastSeenTime:    stats.LastSeen,
			LastTryTime:     stats.LastTry,
			HealthPing: &observatory.HealthPingMeasurementResult{
				All:       int64(stats.All),
				Fail:      int64(stats.Fail),
				Deviation: int64(stats.Deviation),
				Average:   int64(stats.Average),
				Max:       int64(stats.Max),
				Min:       int64(stats.Min),
			},
		}
		result = append(result, &status)
	}
	return result
}

// ProbeDefaults returns pingConfig.destination and pingConfig.timeout with
// their defaults applied, for the ProbeOutbound API.
func (o *Observer) ProbeDefaults() (string, time.Duration) {
	return o.hp.Settings.Destination, o.hp.Settings.Timeout
}

func (o *Observer) Start() error {
	if o.config != nil && len(o.config.SubjectSelector) != 0 {
		o.finished = done.New()
		o.hp.StartScheduler(func() ([]string, error) {
			outbounds := o.ohm.Select(o.config.SubjectSelector)
			return outbounds, nil
		})
	}
	return nil
}

func (o *Observer) Close() error {
	o.hp.StopScheduler()
	if o.finished != nil {
		return o.finished.Close()
	}
	return nil
}

func New(ctx context.Context, config *Config, outboundManager outbound.Manager, dispatcher routing.Dispatcher) *Observer {
	hp := NewHealthPing(ctx, dispatcher, config.PingConfig)
	return &Observer{
		config: config,
		ctx:    ctx,
		ohm:    outboundManager,
		hp:     hp,
	}
}

// ProbeHistory exposes the bounded sample ring to local metrics consumers.
// Pairs are [Unix nanoseconds, RTT in nanoseconds], with -1 for a failure.
func (o *Observer) ProbeHistory() map[string][][2]int64 {
	o.hp.access.Lock()
	defer o.hp.access.Unlock()
	out := make(map[string][][2]int64, len(o.hp.Results))
	now := time.Now()
	for tag, h := range o.hp.Results {
		for _, r := range h.rtts {
			if r.value == rttUntested || r.time.IsZero() || now.Sub(r.time) > h.validity {
				continue
			}
			v := int64(r.value)
			if r.value == rttFailed {
				v = -1
			}
			out[tag] = append(out[tag], [2]int64{r.time.UnixNano(), v})
		}
	}
	return out
}
