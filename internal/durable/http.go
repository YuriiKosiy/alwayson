package durable

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

// Handler serves the on-demand side under /api/durable/:
//
//	POST /api/durable/rca       {"Subject":"...","Namespace":"..."}  start, answer with the first hypothesis
//	GET  /api/durable/rca/{id}  where the investigation is
//	POST /api/durable/watch/{id} {"Stop":true} or {"Every":60000000000}
//	POST /api/durable/reason    run the routine pass now
func (l *Leader) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/durable/rca", func(w http.ResponseWriter, r *http.Request) {
		var req RCARequest
		// A JSON body only: a web page cannot send one cross-origin without a preflight.
		if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
			reply(w, http.StatusUnsupportedMediaType, nil, errors.New("Content-Type must be application/json"))
			return
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			reply(w, http.StatusBadRequest, nil, err)
			return
		}
		id, err := l.StartRCA(r.Context(), req)
		if err != nil {
			reply(w, statusFor(err), nil, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
		defer cancel()
		out := map[string]string{"id": id}
		if h, err := l.Hypothesis(ctx, id); err != nil {
			out["pending"] = err.Error()
		} else {
			out["hypothesis"] = h
		}
		reply(w, http.StatusAccepted, out, nil)
	})
	mux.HandleFunc("GET /api/durable/rca/{id}", func(w http.ResponseWriter, r *http.Request) {
		st, err := l.Status(r.Context(), r.PathValue("id"))
		reply(w, statusFor(err), st, err)
	})
	mux.HandleFunc("POST /api/durable/watch/{id}", func(w http.ResponseWriter, r *http.Request) {
		var m WatchControl
		if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
			reply(w, http.StatusUnsupportedMediaType, nil, errors.New("Content-Type must be application/json"))
			return
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&m); err != nil {
			reply(w, http.StatusBadRequest, nil, err)
			return
		}
		err := l.ControlWatch(r.Context(), r.PathValue("id"), m)
		reply(w, statusFor(err), map[string]string{"state": "sent"}, err)
	})
	mux.HandleFunc("POST /api/durable/reason", func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
			reply(w, http.StatusUnsupportedMediaType, nil, errors.New("Content-Type must be application/json"))
			return
		}
		err := l.Reason(r.Context())
		reply(w, statusFor(err), map[string]string{"state": "triggered"}, err)
	})
	return mux
}

func statusFor(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, ErrNotReady):
		return http.StatusServiceUnavailable
	default:
		return http.StatusBadRequest
	}
}

func reply(w http.ResponseWriter, code int, v any, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err != nil {
		v = map[string]string{"error": err.Error()}
	}
	_ = json.NewEncoder(w).Encode(v)
}
