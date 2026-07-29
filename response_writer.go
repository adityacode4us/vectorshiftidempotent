package idempotency

import (
	"bytes"
	"net/http"
)

// responseRecorder wraps http.ResponseWriter to capture status code, headers, and body bytes.
type responseRecorder struct {
	http.ResponseWriter
	statusCode  int
	body        bytes.Buffer
	wroteHeader bool
}

func newResponseRecorder(w http.ResponseWriter) *responseRecorder {
	return &responseRecorder{
		ResponseWriter: w,
		statusCode:     http.StatusOK, // stdlib default status code
	}
}

func (rec *responseRecorder) WriteHeader(code int) {
	if !rec.wroteHeader {
		rec.statusCode = code
		rec.wroteHeader = true
		rec.ResponseWriter.WriteHeader(code)
	}
}

func (rec *responseRecorder) Write(buf []byte) (int, error) {
	if !rec.wroteHeader {
		rec.wroteHeader = true
	}
	rec.body.Write(buf)
	return rec.ResponseWriter.Write(buf)
}

func (rec *responseRecorder) toCachedResponse() *CachedResponse {
	headerCopy := make(http.Header)
	for k, v := range rec.Header() {
		headerCopy[k] = append([]string(nil), v...)
	}
	return &CachedResponse{
		StatusCode: rec.statusCode,
		Header:     headerCopy,
		Body:       rec.body.Bytes(),
	}
}
