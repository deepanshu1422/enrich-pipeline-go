package enrich

import (
	"context"
	"errors"
	"testing"
)

var trust = map[string]float64{"a": 0.9, "b": 0.8, "c": 0.7, "input": 0.95}

func TestMergeAgreementAcrossFormats(t *testing.T) {
	c := Merge([]ProviderResult{
		{Provider: "a", Fields: map[string]string{"phone": "(415) 555-0134", "email": "Jane@Acme.com"}},
		{Provider: "b", Fields: map[string]string{"phone": "+1 415 555 0134", "title": "VP Sales"}},
	}, trust, "1")
	p := c.Fields["phone"]
	if p.Value != "+14155550134" {
		t.Fatalf("phone = %q", p.Value)
	}
	if len(p.Sources) != 2 || p.Confidence != 0.98 { // 1-(0.1*0.2)
		t.Fatalf("phone agreement: %+v", p)
	}
	if c.Fields["email"].Value != "jane@acme.com" {
		t.Fatalf("email not normalized: %+v", c.Fields["email"])
	}
	if c.Partial {
		t.Fatal("all required fields present")
	}
}

func TestMergeConflictPrefersMajorityAndPenalizes(t *testing.T) {
	c := Merge([]ProviderResult{
		{Provider: "a", Fields: map[string]string{"email": "jane@acme.com"}},
		{Provider: "b", Fields: map[string]string{"email": "j.doe@acme.com"}},
		{Provider: "c", Fields: map[string]string{"email": "j.doe@acme.com"}},
	}, trust, "1")
	e := c.Fields["email"]
	// b+c: 1-0.2*0.3 = 0.94 beats a: 0.9; penalized by dissent 0.9/2
	if e.Value != "j.doe@acme.com" {
		t.Fatalf("winner = %q", e.Value)
	}
	if e.Confidence >= 0.94 || e.Confidence <= 0.4 {
		t.Fatalf("conflict should lower confidence, got %v", e.Confidence)
	}
}

func TestMergeDropsInvalidAndMarksPartial(t *testing.T) {
	c := Merge([]ProviderResult{
		{Provider: "a", Fields: map[string]string{"email": "not-an-email", "phone": "12"}},
	}, trust, "1")
	if _, ok := c.Fields["email"]; ok {
		t.Fatal("invalid email should be dropped")
	}
	if !c.Partial || c.Confidence != 0 {
		t.Fatalf("expected partial/zero: %+v", c)
	}
}

type fakeProv struct {
	name  string
	res   *ProviderResult
	err   error
	calls int
}

func (f *fakeProv) Name() string { return f.name }
func (f *fakeProv) Enrich(context.Context, Input) (*ProviderResult, error) {
	f.calls++
	return f.res, f.err
}

func TestWaterfallStopsWhenComplete(t *testing.T) {
	a := &fakeProv{name: "a", res: &ProviderResult{Provider: "a", Fields: map[string]string{"email": "x@acme.com", "phone": "4155550134", "title": "CTO"}}}
	b := &fakeProv{name: "b"}
	o, err := Waterfall(context.Background(), []Provider{a, b}, Input{Name: "X", CompanyDomain: "acme.com"}, trust, 0.85, "1")
	if err != nil {
		t.Fatal(err)
	}
	if b.calls != 0 {
		t.Fatal("b should not be called when a is complete")
	}
	if !o.Contact.Complete(0.85) {
		t.Fatalf("expected complete %+v", o.Contact)
	}
}

func TestWaterfallFallsBackAndFillsGaps(t *testing.T) {
	a := &fakeProv{name: "a", err: errors.New("503")}
	b := &fakeProv{name: "b", res: &ProviderResult{Provider: "b", Fields: map[string]string{"email": "x@acme.com"}}}
	c := &fakeProv{name: "c", res: &ProviderResult{Provider: "c", Fields: map[string]string{"phone": "4155550134", "title": "CTO"}}}
	o, err := Waterfall(context.Background(), []Provider{a, b, c}, Input{Name: "X", CompanyDomain: "acme.com"}, trust, 0.6, "1")
	if err != nil {
		t.Fatal(err)
	}
	if c.calls != 1 || o.Failed["a"] == nil {
		t.Fatalf("expected fallback through c: %+v", o)
	}
	if o.Contact.Partial {
		t.Fatalf("b+c should fill all fields: %+v", o.Contact)
	}
}

func TestWaterfallAllFailIsRetryable(t *testing.T) {
	a := &fakeProv{name: "a", err: errors.New("x")}
	b := &fakeProv{name: "b", err: errors.New("y")}
	_, err := Waterfall(context.Background(), []Provider{a, b}, Input{}, trust, 0.8, "1")
	if !errors.Is(err, ErrAllProvidersFailed) {
		t.Fatalf("err = %v", err)
	}
}

func TestWaterfallNotFoundIsNotFailure(t *testing.T) {
	a := &fakeProv{name: "a"} // (nil, nil) => no record
	o, err := Waterfall(context.Background(), []Provider{a}, Input{}, trust, 0.8, "1")
	if err != nil || o.Answered != 1 || !o.Contact.Partial {
		t.Fatalf("not-found should be an answered, partial result: %+v %v", o, err)
	}
}
