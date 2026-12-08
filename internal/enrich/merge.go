// Package enrich merges partial, possibly conflicting vendor records into one
// contact with a per-field confidence score.
package enrich

import (
	"sort"
	"strconv"
	"strings"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/normalize"
)

// Field names produced by vendors.
const (
	FieldEmail         = "email"
	FieldPhone         = "phone"
	FieldTitle         = "title"
	FieldCompanyName   = "company_name"
	FieldIndustry      = "industry"
	FieldEmployeeCount = "employee_count"
	FieldLocation      = "location"
	FieldLinkedIn      = "linkedin_url"
)

// RequiredFields are the fields the waterfall tries to fill before stopping.
var RequiredFields = []string{FieldEmail, FieldPhone, FieldTitle}

// AllFields are every field we score.
var AllFields = []string{FieldEmail, FieldPhone, FieldTitle, FieldCompanyName, FieldIndustry, FieldEmployeeCount, FieldLocation, FieldLinkedIn}

// ProviderResult is the raw answer from one vendor.
type ProviderResult struct {
	Provider string            `json:"provider"`
	Fields   map[string]string `json:"fields"`
}

// FieldValue is one merged field.
type FieldValue struct {
	Value      string   `json:"value"`
	Confidence float64  `json:"confidence"`
	Sources    []string `json:"sources"`
}

// Contact is the merged result.
type Contact struct {
	Fields     map[string]FieldValue `json:"fields"`
	Confidence float64               `json:"confidence"`
	Providers  []string              `json:"providers"`
	Partial    bool                  `json:"partial"`
}

// NormalizeField canonicalizes a vendor value; ok=false drops it.
func NormalizeField(field, v, defaultCC string) (string, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return "", false
	}
	switch field {
	case FieldEmail:
		n, err := normalize.Email(v)
		return n, err == nil && n != ""
	case FieldPhone:
		n, err := normalize.Phone(v, defaultCC)
		return n, err == nil && n != ""
	case FieldLinkedIn:
		n, err := normalize.LinkedInURL(v)
		return n, err == nil && n != ""
	case FieldEmployeeCount:
		n, err := strconv.Atoi(strings.ReplaceAll(v, ",", ""))
		if err != nil || n <= 0 {
			return "", false
		}
		return strconv.Itoa(n), true
	default:
		return normalize.Name(v), true
	}
}

// Merge combines vendor results field by field. Values are normalized first,
// so "(415) 555-0134" from one vendor and "+1 415 555 0134" from another count
// as agreement. Confidence for a value is a noisy-OR over the trust weights of
// the vendors that returned it: 1 - prod(1 - w_i). The value with the highest
// confidence wins; ties go to the most trusted single source. When vendors
// disagree, the winner's confidence is reduced by the strongest dissent.
func Merge(results []ProviderResult, trust map[string]float64, defaultCC string) Contact {
	type cand struct {
		value   string
		sources []string
		miss    float64 // prod(1-w)
		best    float64
	}
	out := Contact{Fields: map[string]FieldValue{}}
	seen := map[string]bool{}
	for _, r := range results {
		if !seen[r.Provider] {
			seen[r.Provider] = true
			out.Providers = append(out.Providers, r.Provider)
		}
	}
	for _, f := range AllFields {
		cands := map[string]*cand{}
		var order []string
		for _, r := range results {
			raw, ok := r.Fields[f]
			if !ok {
				continue
			}
			v, ok := NormalizeField(f, raw, defaultCC)
			if !ok {
				continue
			}
			w := trust[r.Provider]
			if w <= 0 || w >= 1 {
				w = 0.5
			}
			c, ok := cands[v]
			if !ok {
				c = &cand{value: v, miss: 1}
				cands[v] = c
				order = append(order, v)
			}
			c.sources = append(c.sources, r.Provider)
			c.miss *= 1 - w
			if w > c.best {
				c.best = w
			}
		}
		if len(cands) == 0 {
			continue
		}
		sort.SliceStable(order, func(i, j int) bool {
			a, b := cands[order[i]], cands[order[j]]
			if a.miss != b.miss {
				return a.miss < b.miss
			}
			return a.best > b.best
		})
		win := cands[order[0]]
		conf := 1 - win.miss
		if len(order) > 1 {
			dissent := 1 - cands[order[1]].miss
			conf *= 1 - dissent/2
		}
		out.Fields[f] = FieldValue{Value: win.value, Confidence: round3(conf), Sources: win.sources}
	}
	var sum float64
	for _, f := range RequiredFields {
		sum += out.Fields[f].Confidence // missing -> 0
		if _, ok := out.Fields[f]; !ok {
			out.Partial = true
		}
	}
	out.Confidence = round3(sum / float64(len(RequiredFields)))
	return out
}

// Complete reports whether every required field reached minConf.
func (c Contact) Complete(minConf float64) bool {
	for _, f := range RequiredFields {
		if c.Fields[f].Confidence < minConf {
			return false
		}
	}
	return true
}

func round3(f float64) float64 {
	return float64(int(f*1000+0.5)) / 1000
}
