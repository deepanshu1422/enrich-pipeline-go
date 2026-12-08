// Package handler is a read-only Vercel Go function that returns a canned
// enriched contact in the same shape as GET /v1/contacts/{id}.
package handler

import (
	"encoding/json"
	"net/http"
)

type field struct {
	Value      string   `json:"value"`
	Confidence float64  `json:"confidence"`
	Sources    []string `json:"sources"`
}

// Handler serves GET /api/sample.
func Handler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=3600")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id":     "01a25592-3d90-70e4-9b65-a93b67a851f4",
		"input":  map[string]string{"name": "Jane Doe", "company_domain": "acme.com"},
		"status": "synced",
		"result": map[string]any{
			"fields": map[string]field{
				"email":          {"jane.doe@acme.com", 0.54, []string{"a"}},
				"phone":          {"+17871318143", 0.98, []string{"a", "b"}},
				"title":          {"Chief Revenue Officer", 0.7, []string{"c"}},
				"company_name":   {"Acme", 0.994, []string{"a", "b", "c"}},
				"industry":       {"Marketing Tech", 0.994, []string{"a", "b", "c"}},
				"employee_count": {"4882", 0.994, []string{"a", "b", "c"}},
				"location":       {"San Francisco, US", 0.994, []string{"a", "b", "c"}},
				"linkedin_url":   {"https://www.linkedin.com/in/jane-doe-985", 0.98, []string{"a", "b"}},
			},
			"confidence": 0.74,
			"providers":  []string{"a", "b", "c"},
			"partial":    false,
		},
		"note": "canned response; the real pipeline runs locally via docker compose",
	})
}
