// Package normalize canonicalizes contact fields so that equal real-world
// values compare equal (and hash equal) regardless of how a source spelled them.
package normalize

import (
	"errors"
	"net/url"
	"regexp"
	"strings"
	"unicode"
)

var emailRe = regexp.MustCompile(`^[a-z0-9._%+\-']+@[a-z0-9.\-]+\.[a-z]{2,}$`)

// ErrInvalid is returned when a value cannot be normalized.
var ErrInvalid = errors.New("invalid value")

// Email trims, strips a mailto: prefix and lowercases. Returns ErrInvalid for
// strings that are not plausibly an address.
func Email(s string) (string, error) {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(strings.TrimPrefix(s, "mailto:"), "MAILTO:")
	s = strings.ToLower(s)
	if s == "" {
		return "", nil
	}
	if !emailRe.MatchString(s) {
		return "", ErrInvalid
	}
	local, domain, _ := strings.Cut(s, "@")
	d, err := Domain(domain)
	if err != nil {
		return "", ErrInvalid
	}
	return local + "@" + d, nil
}

// Domain canonicalizes a company domain or website URL:
// "HTTPS://www.Acme.com:443/about?x=1" -> "acme.com".
func Domain(s string) (string, error) {
	s = strings.TrimSpace(strings.ToLower(s))
	if s == "" {
		return "", ErrInvalid
	}
	if !strings.Contains(s, "://") {
		s = "http://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return "", ErrInvalid
	}
	h := u.Hostname()
	h = strings.TrimSuffix(h, ".")
	h = strings.TrimPrefix(h, "www.")
	if h == "" || !strings.Contains(h, ".") || strings.HasPrefix(h, ".") || strings.Contains(h, "..") {
		return "", ErrInvalid
	}
	for _, r := range h {
		if !(r == '.' || r == '-' || unicode.IsLetter(r) || unicode.IsDigit(r)) {
			return "", ErrInvalid
		}
	}
	return h, nil
}

// Phone converts a phone number to E.164 ("+14155550134"). Numbers without a
// country code are assumed to belong to defaultCC (digits only, e.g. "1").
func Phone(s, defaultCC string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", nil
	}
	// drop extensions: "x123", "ext. 4"
	if i := strings.IndexAny(strings.ToLower(s), "xe"); i > 0 {
		s = s[:i]
	}
	plus := strings.HasPrefix(s, "+")
	if plus {
		// "+44 (0)20 ..." - the bracketed trunk zero is not dialled internationally
		s = strings.ReplaceAll(s, "(0)", "")
	}
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	d := b.String()
	switch {
	case plus:
	case strings.HasPrefix(d, "00"):
		d = d[2:]
	case defaultCC == "1" && len(d) == 11 && d[0] == '1':
	case len(d) == 10:
		d = strings.TrimLeft(defaultCC, "+") + d
	case len(d) == 11 && d[0] == '0': // national trunk prefix, e.g. 0xxxxxxxxxx
		d = strings.TrimLeft(defaultCC, "+") + d[1:]
	}
	if len(d) < 8 || len(d) > 15 || d[0] == '0' {
		return "", ErrInvalid
	}
	return "+" + d, nil
}

// Name collapses whitespace. Case is preserved for display.
func Name(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// LinkedInURL canonicalizes a profile URL to https://www.linkedin.com/in/<slug>.
func LinkedInURL(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", nil
	}
	if !strings.Contains(s, "://") {
		s = "https://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return "", ErrInvalid
	}
	host := strings.TrimPrefix(strings.ToLower(u.Hostname()), "www.")
	if host != "linkedin.com" && !strings.HasSuffix(host, ".linkedin.com") {
		return "", ErrInvalid
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) < 2 || parts[0] != "in" || parts[1] == "" {
		return "", ErrInvalid
	}
	return "https://www.linkedin.com/in/" + strings.ToLower(parts[1]), nil
}
