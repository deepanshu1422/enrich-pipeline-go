package api

import "testing"

func TestValidateRowsDedupesAndRejects(t *testing.T) {
	in := []ContactIn{
		{Name: "Jane Doe", CompanyDomain: "https://www.acme.com/", Email: "JANE@acme.com"},
		{Name: "jane  doe", CompanyDomain: "acme.com", Email: "jane@ACME.com"}, // same person
		{Name: "", CompanyDomain: "acme.com"},
		{Name: "Bob", CompanyDomain: "not a domain"},
		{Name: "Bob", CompanyDomain: "acme.com", LinkedInURL: "https://example.com/x"},
		{Name: "Bob", CompanyDomain: "acme.com"},
	}
	rows, keys, rej := ValidateRows("k", in)
	if len(rows) != 2 {
		t.Fatalf("unique rows = %d, want 2", len(rows))
	}
	if keys[0] != keys[1] || keys[0] == "" {
		t.Fatal("rows 0 and 1 must share a key")
	}
	if len(rej) != 3 || rej[0].Index != 2 || rej[1].Index != 3 || rej[2].Index != 4 {
		t.Fatalf("rejected = %+v", rej)
	}
	if rows[0].Input.CompanyDomain != "acme.com" || rows[0].Input.Email != "jane@acme.com" {
		t.Fatalf("not normalized: %+v", rows[0].Input)
	}
}
