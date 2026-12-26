package burst

import (
	"testing"
	"time"
)

func TestProbeTimes(t *testing.T) {
	h := NewHealthPingResult(4, time.Hour)
	h.Put(3 * time.Millisecond)
	first := time.Now().Add(-time.Minute)
	h.rtts[h.idx].time = first
	h.Put(rttFailed)
	last := h.rtts[h.idx].time
	s := h.Get()
	if s.LastSeen != first.Unix() || s.LastTry != last.Unix() || s.All != 2 || s.Fail != 1 {
		t.Fatal(s)
	}
}
