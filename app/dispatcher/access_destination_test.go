package dispatcher

import (
	"fmt"
	"github.com/xtls/xray-core/common/net"
	"testing"
)

func TestSniffedAccessDestination(t *testing.T) {
	d := net.TCPDestination(net.DomainAddress("example.com"), 443)
	for _, ip := range []string{"203.0.113.7", "2001:db8::7"} {
		orig := net.TCPDestination(net.ParseAddress(ip), 443)
		if got := fmt.Sprint(accessDestination(orig, orig, d)); got != "tcp:example.com:443 ("+ip+")" {
			t.Fatal(got)
		}
		if accessDestination(orig, orig, orig) != orig || accessDestination(d, d, d) != d {
			t.Fatal("changed existing destination")
		}
	}
}
