package pki

import "testing"

func TestNormalizeSerialMatchesOpenSSLForms(t *testing.T) {
	cases := map[string]string{
		"serial=0ABC":     "ABC",
		"0a:bc:01":        "ABC01",
		"  00FF  ":        "FF",
		"000":             "0",
		"serial=01:02:03": "10203",
		"abcdef":          "ABCDEF",
	}
	for in, want := range cases {
		got, err := NormalizeSerial(in)
		if err != nil || got != want {
			t.Errorf("NormalizeSerial(%q) = %q, %v; se esperaba %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "xyz", "12 34g"} {
		if _, err := NormalizeSerial(bad); err == nil {
			t.Errorf("NormalizeSerial(%q) debía fallar", bad)
		}
	}
}

// CertSerial debe coincidir con la forma que muestra openssl para el mismo certificado.
func TestCertSerialIsCanonical(t *testing.T) {
	ca, err := NewAuthority("test")
	if err != nil {
		t.Fatal(err)
	}
	_, csr, err := NewAdminRequest("ana")
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := ca.SignAdmin(csr)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := parseCert(certPEM)
	if err != nil {
		t.Fatal(err)
	}
	s := CertSerial(leaf)
	if s == "" || s[0] == '0' && len(s) > 1 {
		t.Fatalf("serial no canónico: %q", s)
	}
	again, err := NormalizeSerial(s)
	if err != nil || again != s {
		t.Fatalf("el serial canónico no es estable: %q -> %q, %v", s, again, err)
	}
}
