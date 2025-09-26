package balancer

import "net/http"

// responseRecorder captures the status code while still streaming the body.
type responseRecorder struct {
	writer     http.ResponseWriter
	statusCode int
}

func newResponseRecorder(w http.ResponseWriter) *responseRecorder {
	return &responseRecorder{writer: w, statusCode: http.StatusOK}
}

func (r *responseRecorder) Header() http.Header {
	return r.writer.Header()
}

func (r *responseRecorder) WriteHeader(code int) {
	r.statusCode = code
	r.writer.WriteHeader(code)
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	return r.writer.Write(b)
}

func (r *responseRecorder) Status() int {
	return r.statusCode
}

func (r *responseRecorder) Flush() {
	if flusher, ok := r.writer.(http.Flusher); ok {
		flusher.Flush()
	}
}
