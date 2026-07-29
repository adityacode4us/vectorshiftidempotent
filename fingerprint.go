package idempotency

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
)

// ComputeFingerprint calculates a SHA-256 cryptographic digest representing
// the unique identity of the request (Method + Path + Query + Body).
// It safely reads and restores r.Body so subsequent handlers can read it intact.
func ComputeFingerprint(r *http.Request) (string, error) {
	hasher := sha256.New()

	// Mix Method, Path, and RawQuery
	hasher.Write([]byte(r.Method))
	hasher.Write([]byte(":"))
	hasher.Write([]byte(r.URL.Path))
	hasher.Write([]byte("?"))
	hasher.Write([]byte(r.URL.RawQuery))
	hasher.Write([]byte("\n"))

	// Read body content if present
	if r.Body != nil {
		bodyBytes, err := io.ReadAll(r.Body)
		if err != nil {
			return "", err
		}
		// Restore r.Body for downstream consumption
		r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		hasher.Write(bodyBytes)
	}

	return hex.EncodeToString(hasher.Sum(nil)), nil
}
