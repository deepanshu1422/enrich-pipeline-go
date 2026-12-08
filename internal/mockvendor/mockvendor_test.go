package mockvendor

import "testing"

func TestRecordDeterministicAndVendorSpecific(t *testing.T) {
	d := Defaults()
	a, b := NewVendor(*d["a"]), NewVendor(*d["b"])
	r1 := a.Record("Jane Doe", "acme.com")
	r2 := a.Record("Jane Doe", "acme.com")
	for k, v := range r1 {
		if r2[k] != v {
			t.Fatalf("non-deterministic field %s", k)
		}
	}
	// over many people, vendors must differ in coverage
	diff := 0
	for i := 0; i < 200; i++ {
		n := "Person " + string(rune('A'+i%26)) + string(rune('a'+i/26))
		_, pa := a.Record(n, "acme.com")["phone"]
		_, pb := b.Record(n, "acme.com")["phone"]
		if pa != pb {
			diff++
		}
	}
	if diff == 0 {
		t.Fatal("vendors should have different phone coverage")
	}
}
