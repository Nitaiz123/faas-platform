// Package runtime implements the HTTP gateway for the FaaS platform.
//
// The gateway exposes:
//   - POST /functions                    — deploy a function
//   - GET  /functions                    — list all functions
//   - GET  /functions/:id                — get function metadata
//   - DELETE /functions/:id              — delete a function
//   - POST /functions/:id/invoke         — invoke a function (sync)
//   - POST /functions/:name/invoke-async — invoke a function (async)
//   - GET  /metrics                      — platform metrics
//   - GET  /health                       — health check
package runtime

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/Nitaiz123/faas-platform/internal/registry"
	"github.com/Nitaiz123/faas-platform/internal/sandbox"
	"github.com/Nitaiz123/faas-platform/internal/scheduler"
	"github.com/Nitaiz123/faas-platform/pkg/types"
)

// Gateway is the HTTP API gateway.
type Gateway struct {
	registry  *registry.Registry
	scheduler *scheduler.Scheduler
	sandbox   *sandbox.Sandbox
	logger    *log.Logger
	mux       *http.ServeMux
}

// New creates a new Gateway.
func New(reg *registry.Registry, sched *scheduler.Scheduler, sb *sandbox.Sandbox, logger *log.Logger) *Gateway {
	g := &Gateway{
		registry:  reg,
		scheduler: sched,
		sandbox:   sb,
		logger:    logger,
		mux:       http.NewServeMux(),
	}
	g.registerRoutes()
	return g
}

// ServeHTTP implements http.Handler.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	g.mux.ServeHTTP(w, r)
	g.logger.Printf("%s %s %v", r.Method, r.URL.Path, time.Since(start))
}

func (g *Gateway) registerRoutes() {
	g.mux.HandleFunc("/health", g.handleHealth)
	g.mux.HandleFunc("/metrics", g.handleMetrics)
	g.mux.HandleFunc("/functions", g.handleFunctions)
	g.mux.HandleFunc("/functions/", g.handleFunctionByID)
}

// handleHealth returns a health check response.
func (g *Gateway) handleHealth(w http.ResponseWriter, r *http.Request) {
	g.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":    "ok",
		"timestamp": time.Now().UTC(),
		"version":   "1.0.0",
	})
}

// handleMetrics returns platform metrics.
func (g *Gateway) handleMetrics(w http.ResponseWriter, r *http.Request) {
	m := g.scheduler.Metrics()
	g.writeJSON(w, http.StatusOK, map[string]interface{}{
		"total_submitted":   m.TotalSubmitted.Load(),
		"total_completed":   m.TotalCompleted.Load(),
		"total_failed":      m.TotalFailed.Load(),
		"total_retried":     m.TotalRetried.Load(),
		"total_timeout":     m.TotalTimeout.Load(),
		"active_workers":    m.ActiveWorkers.Load(),
		"queue_depth":       m.QueueDepth.Load(),
		"avg_latency_ms":    m.P99LatencyMs(),
		"functions_deployed": len(g.registry.List()),
	})
}

// handleFunctions handles GET /functions and POST /functions.
func (g *Gateway) handleFunctions(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		fns := g.registry.List()
		g.writeJSON(w, http.StatusOK, fns)
	case http.MethodPost:
		var spec types.FunctionSpec
		if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
			g.writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
			return
		}
		if spec.Name == "" {
			g.writeError(w, http.StatusBadRequest, "function name is required")
			return
		}
		if spec.Runtime == "" {
			spec.Runtime = types.RuntimeGo
		}
		if spec.Limits.TimeoutSec == 0 {
			spec.Limits = types.DefaultLimits()
		}
		fn, err := g.registry.Register(spec)
		if err != nil {
			g.writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		// Mark as ready immediately (in production, this would trigger a build)
		g.registry.UpdateStatus(fn.ID, types.StatusReady, "")
		fn.Status = types.StatusReady
		g.writeJSON(w, http.StatusCreated, fn)
	default:
		g.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// handleFunctionByID handles /functions/:id and /functions/:id/invoke.
func (g *Gateway) handleFunctionByID(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/functions/")
	parts := strings.SplitN(path, "/", 2)
	id := parts[0]
	action := ""
	if len(parts) > 1 {
		action = parts[1]
	}

	switch action {
	case "invoke":
		g.handleInvoke(w, r, id, false)
	case "invoke-async":
		g.handleInvoke(w, r, id, true)
	case "":
		switch r.Method {
		case http.MethodGet:
			fn, err := g.registry.Get(id)
			if err != nil {
				// Try by name
				fn, err = g.registry.GetByName(id)
				if err != nil {
					g.writeError(w, http.StatusNotFound, err.Error())
					return
				}
			}
			g.writeJSON(w, http.StatusOK, fn)
		case http.MethodDelete:
			if err := g.registry.Delete(id); err != nil {
				g.writeError(w, http.StatusNotFound, err.Error())
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			g.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	default:
		g.writeError(w, http.StatusNotFound, fmt.Sprintf("unknown action: %s", action))
	}
}

// handleInvoke invokes a function.
func (g *Gateway) handleInvoke(w http.ResponseWriter, r *http.Request, id string, async bool) {
	if r.Method != http.MethodPost {
		g.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	fn, err := g.registry.Get(id)
	if err != nil {
		fn, err = g.registry.GetByName(id)
		if err != nil {
			g.writeError(w, http.StatusNotFound, err.Error())
			return
		}
	}

	if fn.Status != types.StatusReady {
		g.writeError(w, http.StatusServiceUnavailable, fmt.Sprintf("function is not ready (status: %s)", fn.Status))
		return
	}

	body, _ := io.ReadAll(r.Body)
	headers := make(map[string]string)
	for k, v := range r.Header {
		if len(v) > 0 {
			headers[k] = v[0]
		}
	}

	req := &types.InvocationRequest{
		FunctionID: fn.ID,
		Method:     r.Method,
		Path:       r.URL.Path,
		Headers:    headers,
		Body:       body,
		Async:      async,
	}

	result, err := g.scheduler.Submit(fn, req)
	if err != nil {
		g.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	statusCode := result.StatusCode
	if statusCode == 0 {
		if result.Status == types.InvocationSuccess {
			statusCode = http.StatusOK
		} else if result.Status == types.InvocationTimeout {
			statusCode = http.StatusGatewayTimeout
		} else if result.Status == types.InvocationPending {
			statusCode = http.StatusAccepted
		} else {
			statusCode = http.StatusInternalServerError
		}
	}

	// Set response headers from function
	for k, v := range result.Headers {
		w.Header().Set(k, v)
	}
	w.Header().Set("X-Invocation-ID", result.InvocationID)
	w.Header().Set("X-Duration-Ms", fmt.Sprintf("%.2f", float64(result.Duration.Microseconds())/1000))
	if result.ColdStart {
		w.Header().Set("X-Cold-Start", "true")
	}

	w.WriteHeader(statusCode)
	if len(result.Body) > 0 {
		w.Write(result.Body)
	} else if result.Error != "" {
		json.NewEncoder(w).Encode(map[string]string{"error": result.Error})
	}
}

func (g *Gateway) writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func (g *Gateway) writeError(w http.ResponseWriter, status int, msg string) {
	g.writeJSON(w, status, map[string]string{"error": msg})
}
