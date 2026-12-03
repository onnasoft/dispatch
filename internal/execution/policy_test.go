package execution

import (
	"net/netip"
	"testing"
)

func TestPolicyBlocksNonPublicAddresses(t *testing.T) {
	var p Policy
	blockedAddrs := []string{
		"127.0.0.1", "127.8.9.10", // loopback
		"::1",                                                     // loopback IPv6
		"::ffff:127.0.0.1",                                        // loopback vía IPv4 mapeada
		"10.1.2.3", "172.16.0.1", "172.31.255.255", "192.168.1.1", // privadas
		"100.64.0.1",              // espacio compartido
		"169.254.169.254",         // metadata cloud
		"fe80::1",                 // link-local IPv6
		"fc00::1", "fd12:3456::1", // privadas IPv6
		"0.0.0.0", "::", // no especificadas
		"224.0.0.1", "ff02::1", // multicast
		"64:ff9b::a00:1", // NAT64 hacia 10.0.0.1
	}
	for _, s := range blockedAddrs {
		if err := p.Check(netip.MustParseAddr(s)); err != ErrForbiddenDestination {
			t.Errorf("%s debería bloquearse, got %v", s, err)
		}
	}
	publicAddrs := []string{"8.8.8.8", "1.1.1.1", "2606:4700:4700::1111", "172.32.0.1", "100.128.0.1"}
	for _, s := range publicAddrs {
		if err := p.Check(netip.MustParseAddr(s)); err != nil {
			t.Errorf("%s debería permitirse, got %v", s, err)
		}
	}
}

func TestPolicyAllowListOverridesBlock(t *testing.T) {
	p := Policy{Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}}
	if err := p.Check(netip.MustParseAddr("127.0.0.1")); err != nil {
		t.Fatalf("127.0.0.1 está en Allow y debería permitirse: %v", err)
	}
	if err := p.Check(netip.MustParseAddr("127.0.0.2")); err == nil {
		t.Fatal("127.0.0.2 no está en Allow y debería bloquearse")
	}
}

func TestControlValidatesResolvedAddress(t *testing.T) {
	var p Policy
	if err := p.Control("tcp", "169.254.169.254:80", nil); err != ErrForbiddenDestination {
		t.Fatalf("metadata cloud por Control: %v", err)
	}
	if err := p.Control("tcp", "8.8.8.8:443", nil); err != nil {
		t.Fatalf("IP pública por Control: %v", err)
	}
	if err := p.Control("tcp", "no-es-ip-puerto", nil); err == nil {
		t.Fatal("una dirección ilegible debe rechazarse")
	}
}
