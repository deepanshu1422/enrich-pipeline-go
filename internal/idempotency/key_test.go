package idempotency

import "testing"

func TestRowKeyStable(t *testing.T) {
	a := Input{Email: "jane@acme.com", Name: "Jane Doe", CompanyDomain: "acme.com"}
	b := Input{Email: "jane@acme.com", Name: "jane doe", CompanyDomain: "acme.com"}
	if RowKey("k1", a) != RowKey("k1", b) {
		t.Fatal("name case must not change key")
	}
	if RowKey("k1", a) == RowKey("k2", a) {
		t.Fatal("different batch keys must produce different row keys")
	}
	c := a
	c.CompanyDomain = "acme.io"
	if RowKey("k1", a) == RowKey("k1", c) {
		t.Fatal("different input must produce different key")
	}
	// field boundary: ("ab","c") must differ from ("a","bc")
	x := Input{Email: "ab", Name: "c"}
	y := Input{Email: "a", Name: "bc"}
	if RowKey("k", x) == RowKey("k", y) {
		t.Fatal("separator must prevent boundary collisions")
	}
	if len(RowKey("k", a)) != 64 {
		t.Fatal("expected hex sha256")
	}
}

func TestRequestHashOrderSensitive(t *testing.T) {
	if RequestHash([]string{"a", "b"}) == RequestHash([]string{"b", "a"}) {
		t.Fatal("order should matter")
	}
	if RequestHash([]string{"a", "b"}) != RequestHash([]string{"a", "b"}) {
		t.Fatal("must be deterministic")
	}
}
