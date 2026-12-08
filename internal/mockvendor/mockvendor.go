// Package mockvendor simulates third-party contact-data vendors: deterministic
// fake records with vendor-specific coverage, formatting quirks and
// disagreements, plus configurable latency, 5xx, 429 and server-side quotas.
package mockvendor

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Profile is one vendor's behaviour.
type Profile struct {
	Name       string             `json:"name"`
	LatencyMS  float64            `json:"latency_ms"`      // median
	JitterMS   float64            `json:"jitter_ms"`       // exponential tail mean
	ErrorRate  float64            `json:"error_rate"`      // 5xx probability
	RateLimit  float64            `json:"rate_limit_rate"` // random 429 probability
	QuotaRPS   float64            `json:"quota_rps"`       // hard server-side quota (429 above)
	NotFound   float64            `json:"not_found"`
	Coverage   map[string]float64 `json:"coverage"`
	PhoneStyle int                `json:"phone_style"`
	WrongEmail float64            `json:"wrong_email"` // probability of returning a stale address
}

// Defaults returns the three simulated vendors (A: fast + precise,
// B: best phone coverage, C: slow, broad but noisier).
func Defaults() map[string]*Profile {
	return map[string]*Profile{
		"a": {Name: "a", LatencyMS: 35, JitterMS: 25, ErrorRate: 0.02, RateLimit: 0.01, QuotaRPS: 1500, NotFound: 0.08, PhoneStyle: 0, WrongEmail: 0.01,
			Coverage: map[string]float64{"email": 0.85, "phone": 0.45, "title": 0.8, "company": 0.95, "linkedin": 0.6}},
		"b": {Name: "b", LatencyMS: 60, JitterMS: 40, ErrorRate: 0.03, RateLimit: 0.01, QuotaRPS: 1200, NotFound: 0.1, PhoneStyle: 1, WrongEmail: 0.03,
			Coverage: map[string]float64{"email": 0.7, "phone": 0.8, "title": 0.6, "company": 0.8, "linkedin": 0.3}},
		"c": {Name: "c", LatencyMS: 90, JitterMS: 60, ErrorRate: 0.05, RateLimit: 0.02, QuotaRPS: 1000, NotFound: 0.05, PhoneStyle: 2, WrongEmail: 0.08,
			Coverage: map[string]float64{"email": 0.65, "phone": 0.65, "title": 0.75, "company": 0.9, "linkedin": 0.5}},
	}
}

// Vendor is a running simulated vendor.
type Vendor struct {
	mu      sync.RWMutex
	p       Profile
	limiter *rate.Limiter
}

// NewVendor wraps a profile.
func NewVendor(p Profile) *Vendor {
	return &Vendor{p: p, limiter: rate.NewLimiter(rate.Limit(p.QuotaRPS), int(math.Max(1, p.QuotaRPS/5)))}
}

// Profile returns a copy.
func (v *Vendor) Profile() Profile { v.mu.RLock(); defer v.mu.RUnlock(); return v.p }

// SetChaos changes error/429 rates at runtime.
func (v *Vendor) SetChaos(errRate, rateLimit float64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.p.ErrorRate, v.p.RateLimit = errRate, rateLimit
}

// Decision is what the vendor does with a request.
type Decision int

// Decisions.
const (
	OK Decision = iota
	ServerError
	TooMany
	NotFound
)

// Decide samples the outcome and latency for one request.
func (v *Vendor) Decide(seed uint64) (Decision, time.Duration) {
	p := v.Profile()
	lat := time.Duration((p.LatencyMS + rand.ExpFloat64()*p.JitterMS) * float64(time.Millisecond))
	if !v.limiter.Allow() {
		return TooMany, time.Millisecond
	}
	r := rand.Float64()
	switch {
	case r < p.ErrorRate:
		return ServerError, lat
	case r < p.ErrorRate+p.RateLimit:
		return TooMany, time.Millisecond
	}
	// "not found" is a property of the record, so it is deterministic per vendor
	if unit(seed, "nf:"+p.Name) < p.NotFound {
		return NotFound, lat
	}
	return OK, lat
}

var (
	titles     = []string{"VP of Sales", "Head of Growth", "Account Executive", "CTO", "Director of Marketing", "Revenue Operations Manager", "SDR Team Lead", "Chief Revenue Officer", "Product Manager", "Founder & CEO"}
	industries = []string{"Software", "Fintech", "Healthcare IT", "E-commerce", "Logistics", "Cybersecurity", "Marketing Tech", "EdTech"}
	cities     = []string{"New York, US", "San Francisco, US", "London, UK", "Berlin, DE", "Paris, FR", "Austin, US", "Amsterdam, NL", "Toronto, CA"}
)

// Seed hashes the lookup key.
func Seed(name, domain string) uint64 {
	h := sha256.Sum256([]byte(strings.ToLower(name) + "|" + strings.ToLower(domain)))
	return binary.BigEndian.Uint64(h[:8])
}

func unit(seed uint64, salt string) float64 {
	h := sha256.Sum256([]byte(fmt.Sprintf("%d|%s", seed, salt)))
	return float64(binary.BigEndian.Uint64(h[:8])>>11) / float64(1<<53)
}

func pick(seed uint64, salt string, xs []string) string {
	return xs[int(unit(seed, salt)*float64(len(xs)))%len(xs)]
}

// Record builds this vendor's view of a person. Ground truth is shared (all
// vendors derive from the same seed) but coverage, formatting and occasional
// stale values differ per vendor - which is what makes merging interesting.
func (v *Vendor) Record(name, domain string) map[string]string {
	p := v.Profile()
	seed := Seed(name, domain)
	parts := strings.Fields(strings.ToLower(name))
	first, last := "x", "y"
	if len(parts) > 0 {
		first = parts[0]
	}
	if len(parts) > 1 {
		last = parts[len(parts)-1]
	}
	has := func(f string) bool { return unit(seed, p.Name+":"+f) < p.Coverage[f] }
	out := map[string]string{}
	if has("email") {
		email := first + "." + last + "@" + domain
		if unit(seed, p.Name+":wrong") < p.WrongEmail {
			email = string(first[0]) + last + "@" + domain // stale pattern
		}
		if p.Name == "b" {
			email = strings.ToUpper(email[:1]) + email[1:] // sloppy casing
		}
		out["email"] = email
	}
	if has("phone") {
		n := uint64(unit(seed, "phone") * 1e7)
		area := 200 + int(unit(seed, "area")*700)
		line := fmt.Sprintf("%07d", n)
		switch p.PhoneStyle {
		case 0:
			out["phone"] = fmt.Sprintf("+1 %d %s %s", area, line[:3], line[3:])
		case 1:
			out["phone"] = fmt.Sprintf("(%d) %s-%s", area, line[:3], line[3:])
		default:
			out["phone"] = fmt.Sprintf("%d.%s.%s", area, line[:3], line[3:])
		}
	}
	if has("title") {
		out["title"] = pick(seed, "title", titles)
	}
	if has("company") {
		cseed := Seed("", domain)
		label := strings.Split(domain, ".")[0]
		out["company_name"] = strings.ToUpper(label[:1]) + label[1:]
		out["industry"] = pick(cseed, "ind", industries)
		out["employee_count"] = fmt.Sprintf("%d", 10+int(unit(cseed, "emp")*5000))
		out["location"] = pick(cseed, "city", cities)
	}
	if has("linkedin") {
		out["linkedin_url"] = "linkedin.com/in/" + first + "-" + last + fmt.Sprintf("-%d", seed%1000)
	}
	return out
}
