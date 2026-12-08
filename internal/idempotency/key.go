// Package idempotency derives stable keys for input rows and requests.
package idempotency

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Input is a contact row that has already been normalized.
type Input struct {
	Email         string
	Name          string
	CompanyDomain string
	LinkedInURL   string
}

const sep = "\x1f" // ASCII unit separator: cannot appear in normalized fields

// RowKey is sha256(batchKey | email | lower(name) | domain | linkedin).
// The same row submitted twice under the same batch Idempotency-Key always
// maps to the same key, so the unique index on contacts.idem_key turns a
// re-submit into a no-op. Name case is folded so "jane doe" == "Jane Doe".
func RowKey(batchKey string, in Input) string {
	h := sha256.New()
	h.Write([]byte(strings.Join([]string{
		batchKey,
		in.Email,
		strings.ToLower(in.Name),
		in.CompanyDomain,
		in.LinkedInURL,
	}, sep)))
	return hex.EncodeToString(h.Sum(nil))
}

// RequestHash fingerprints a whole batch (ordered row keys) so a re-used
// Idempotency-Key with a different payload can be rejected.
func RequestHash(rowKeys []string) string {
	h := sha256.New()
	for _, k := range rowKeys {
		h.Write([]byte(k))
		h.Write([]byte(sep))
	}
	return hex.EncodeToString(h.Sum(nil))
}
