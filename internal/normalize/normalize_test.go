package normalize

import "testing"

func TestEmail(t *testing.T) {
	cases := map[string]string{
		"  Jane.Doe@ACME.com ":   "jane.doe@acme.com",
		"mailto:Bob@www.Acme.IO": "bob@acme.io",
		"":                       "",
	}
	for in, want := range cases {
		got, err := Email(in)
		if err != nil || got != want {
			t.Errorf("Email(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"nope", "a@b", "a@@b.com", "a b@c.com"} {
		if _, err := Email(bad); err == nil {
			t.Errorf("Email(%q) expected error", bad)
		}
	}
}

func TestDomain(t *testing.T) {
	cases := map[string]string{
		"acme.com":                           "acme.com",
		"HTTPS://www.Acme.com:443/about?x=1": "acme.com",
		"www.example.co.uk.":                 "example.co.uk",
		"sub.acme.com/":                      "sub.acme.com",
	}
	for in, want := range cases {
		got, err := Domain(in)
		if err != nil || got != want {
			t.Errorf("Domain(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "localhost", "acme..com", "ac me.com", ".com"} {
		if _, err := Domain(bad); err == nil {
			t.Errorf("Domain(%q) expected error", bad)
		}
	}
}

func TestPhone(t *testing.T) {
	cases := []struct{ in, cc, want string }{
		{"(415) 555-0134", "1", "+14155550134"},
		{"415.555.0134", "1", "+14155550134"},
		{"+1 415 555 0134", "1", "+14155550134"},
		{"1-415-555-0134", "1", "+14155550134"},
		{"0044 20 7946 0958", "1", "+442079460958"},
		{"+44 (0)20 7946 0958", "1", "+442079460958"},
		{"98765 43210", "91", "+919876543210"},
		{"415-555-0134 x22", "1", "+14155550134"},
		{"", "1", ""},
	}
	for _, c := range cases {
		got, err := Phone(c.in, c.cc)
		if err != nil || got != c.want {
			t.Errorf("Phone(%q,%q) = %q, %v; want %q", c.in, c.cc, got, err, c.want)
		}
	}
	for _, bad := range []string{"12345", "phone", "+0123456789"} {
		if _, err := Phone(bad, "1"); err == nil {
			t.Errorf("Phone(%q) expected error", bad)
		}
	}
}

func TestLinkedIn(t *testing.T) {
	got, err := LinkedInURL("linkedin.com/in/Jane-Doe-123/?utm=x")
	if err != nil || got != "https://www.linkedin.com/in/jane-doe-123" {
		t.Fatalf("got %q %v", got, err)
	}
	if _, err := LinkedInURL("https://example.com/in/x"); err == nil {
		t.Fatal("expected error for non-linkedin host")
	}
	if _, err := LinkedInURL("https://www.linkedin.com/company/acme"); err == nil {
		t.Fatal("expected error for company page")
	}
}

func TestName(t *testing.T) {
	if got := Name("  Jane \t  Doe "); got != "Jane Doe" {
		t.Fatalf("got %q", got)
	}
}
