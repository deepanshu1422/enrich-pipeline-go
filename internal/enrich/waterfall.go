package enrich

import (
	"context"
	"errors"
)

// Provider is one vendor behind its own rate limiter / breaker / retry policy.
type Provider interface {
	Name() string
	// Enrich returns (nil, nil) when the vendor has no record (not an error).
	Enrich(ctx context.Context, in Input) (*ProviderResult, error)
}

// Input is the normalized lookup key.
type Input struct {
	Email         string `json:"email,omitempty"`
	Name          string `json:"name"`
	CompanyDomain string `json:"company_domain"`
	LinkedInURL   string `json:"linkedin_url,omitempty"`
}

// ErrAllProvidersFailed means no vendor answered at all; the job is retryable.
var ErrAllProvidersFailed = errors.New("all providers failed")

// Outcome describes what the waterfall did, for metrics and traces.
type Outcome struct {
	Contact  Contact
	Called   []string
	Failed   map[string]error
	Answered int
}

// Waterfall calls providers in priority order and stops as soon as every
// required field reaches minConf. Cheaper/more trusted vendors go first, so
// later vendors are only paid for when earlier ones leave gaps.
func Waterfall(ctx context.Context, providers []Provider, in Input, trust map[string]float64, minConf float64, defaultCC string) (Outcome, error) {
	o := Outcome{Failed: map[string]error{}}
	var results []ProviderResult
	if in.Email != "" {
		// the caller's own email is evidence too
		results = append(results, ProviderResult{Provider: "input", Fields: map[string]string{FieldEmail: in.Email}})
	}
	for _, p := range providers {
		if err := ctx.Err(); err != nil {
			return o, err
		}
		o.Called = append(o.Called, p.Name())
		r, err := p.Enrich(ctx, in)
		if err != nil {
			o.Failed[p.Name()] = err
			continue
		}
		o.Answered++
		if r != nil && len(r.Fields) > 0 {
			results = append(results, *r)
		}
		o.Contact = Merge(results, trust, defaultCC)
		if o.Contact.Complete(minConf) {
			break
		}
	}
	if o.Answered == 0 {
		return o, ErrAllProvidersFailed
	}
	o.Contact = Merge(results, trust, defaultCC)
	return o, nil
}
