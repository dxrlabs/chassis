package server

import (
	"errors"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"
)

// Middleware transforms an http.Handler.
type Middleware func(http.Handler) http.Handler

type wroteTracker struct {
	http.ResponseWriter
	wrote bool
}

func (w *wroteTracker) WriteHeader(code int) {
	w.wrote = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *wroteTracker) Write(b []byte) (int, error) {
	w.wrote = true
	return w.ResponseWriter.Write(b)
}

func (w *wroteTracker) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// Recoverer recovers from panics and returns JSON 500 when nothing has been sent.
// Once a response has started it cannot be corrected, so Recoverer panics with
// http.ErrAbortHandler: net/http then drops the connection, and the client does
// not mistake a partial response for a complete one.
func Recoverer(log *slog.Logger) Middleware {
	if log == nil {
		log = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			wt := &wroteTracker{ResponseWriter: w}
			defer func() {
				if rec := recover(); rec != nil {
					if err, ok := rec.(error); ok && errors.Is(err, http.ErrAbortHandler) {
						panic(rec)
					}
					log.ErrorContext(r.Context(), "panic recovered",
						"panic", rec,
						"path", r.URL.Path,
						"method", r.Method,
						"stack", string(debug.Stack()),
					)
					if wt.wrote {
						panic(http.ErrAbortHandler)
					}
					writeJSON(w, http.StatusInternalServerError, map[string]string{"error": http.StatusText(http.StatusInternalServerError)})
				}
			}()
			next.ServeHTTP(wt, r)
		})
	}
}

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(b)
	w.bytes += n
	return n, err
}

func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// RequestLogger logs method, path, status, bytes, and duration using context-aware slog.
// Health and readiness probes are logged at debug level to avoid probe log noise.
func RequestLogger(log *slog.Logger) Middleware {
	if log == nil {
		log = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(sw, r)

			attrs := []any{
				"method", r.Method,
				"path", r.URL.Path,
				"status", sw.status,
				"bytes", sw.bytes,
				"duration", time.Since(start),
				"remote", r.RemoteAddr,
			}
			if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
				log.DebugContext(r.Context(), "probe", attrs...)
				return
			}
			log.InfoContext(r.Context(), "request", attrs...)
		})
	}
}
