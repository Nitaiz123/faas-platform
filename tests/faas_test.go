package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
	"log"

	"github.com/Nitaiz123/faas-platform/internal/registry"
	"github.com/Nitaiz123/faas-platform/internal/runtime"
	"github.com/Nitaiz123/faas-platform/internal/sandbox"
	"github.com/Nitaiz123/faas-platform/internal/scheduler"
	"github.com/Nitaiz123/faas-platform/pkg/types"
)

func newTestPlatform(t *testing.T) (*registry.Registry, *scheduler.Scheduler, *sandbox.Sandbox, http.Handler) {
	t.Helper()
	workDir, err := os.MkdirTemp("", "faas-test-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(workDir) })

	sb := sandbox.New(workDir)
	reg := registry.New()
	cfg := scheduler.Config{Workers: 4, QueueSize: 100, MaxConcurrent: 5}
	sched := scheduler.New(sb, cfg)
	t.Cleanup(sched.Stop)

	logger := log.New(os.Stderr, "", 0)
	gw := runtime.New(reg, sched, sb, logger)
	return reg, sched, sb, gw
}

// ---- Registry Tests ----

func TestRegistryRegister(t *testing.T) {
	reg := registry.New()
	spec := types.FunctionSpec{
		Name:    "test-fn",
		Runtime: types.RuntimeGo,
		Handler: "echo",
		Limits:  types.DefaultLimits(),
	}
	fn, err := reg.Register(spec)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if fn.ID == "" {
		t.Error("expected non-empty ID")
	}
	if fn.Status != types.StatusPending {
		t.Errorf("expected StatusPending, got %s", fn.Status)
	}
	if fn.Version != 1 {
		t.Errorf("expected version 1, got %d", fn.Version)
	}
}

func TestRegistryGetByName(t *testing.T) {
	reg := registry.New()
	spec := types.FunctionSpec{Name: "my-func", Runtime: types.RuntimeGo, Handler: "echo"}
	fn, _ := reg.Register(spec)

	got, err := reg.GetByName("my-func")
	if err != nil {
		t.Fatalf("GetByName: %v", err)
	}
	if got.ID != fn.ID {
		t.Errorf("expected ID %s, got %s", fn.ID, got.ID)
	}
}

func TestRegistryUpdateStatus(t *testing.T) {
	reg := registry.New()
	fn, _ := reg.Register(types.FunctionSpec{Name: "fn", Runtime: types.RuntimeGo, Handler: "echo"})
	if err := reg.UpdateStatus(fn.ID, types.StatusReady, ""); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	got, _ := reg.Get(fn.ID)
	if got.Status != types.StatusReady {
		t.Errorf("expected StatusReady, got %s", got.Status)
	}
}

func TestRegistryDelete(t *testing.T) {
	reg := registry.New()
	fn, _ := reg.Register(types.FunctionSpec{Name: "to-delete", Runtime: types.RuntimeGo, Handler: "echo"})
	if err := reg.Delete(fn.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := reg.Get(fn.ID); err == nil {
		t.Error("expected error after delete")
	}
}

func TestRegistryList(t *testing.T) {
	reg := registry.New()
	for i := 0; i < 5; i++ {
		reg.Register(types.FunctionSpec{
			Name:    "fn-" + string(rune('a'+i)),
			Runtime: types.RuntimeGo,
			Handler: "echo",
		})
	}
	fns := reg.List()
	if len(fns) != 5 {
		t.Errorf("expected 5 functions, got %d", len(fns))
	}
}

func TestRegistryVersioning(t *testing.T) {
	reg := registry.New()
	spec := types.FunctionSpec{Name: "versioned", Runtime: types.RuntimeGo, Handler: "echo"}
	fn1, _ := reg.Register(spec)
	fn2, _ := reg.Register(spec) // re-register same name
	if fn1.ID != fn2.ID {
		t.Error("re-registering same name should update, not create new")
	}
	if fn2.Version != 2 {
		t.Errorf("expected version 2 after update, got %d", fn2.Version)
	}
}

// ---- Sandbox Tests ----

func TestSandboxEcho(t *testing.T) {
	workDir, _ := os.MkdirTemp("", "sandbox-test-*")
	defer os.RemoveAll(workDir)

	sb := sandbox.New(workDir)
	fn := &types.Function{
		ID:      "fn-echo-001",
		Version: 1,
		Spec: types.FunctionSpec{
			Name:    "echo",
			Runtime: types.RuntimeGo,
			Handler: "echo",
			Limits:  types.DefaultLimits(),
		},
		Status: types.StatusReady,
	}
	req := &types.InvocationRequest{
		FunctionID: fn.ID,
		Method:     "POST",
		Body:       []byte(`{"hello":"world"}`),
	}
	result, err := sb.Execute(context.Background(), fn, req)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Status != types.InvocationSuccess {
		t.Errorf("expected success, got %s: %s", result.Status, result.Error)
	}
	if string(result.Body) != `{"hello":"world"}` {
		t.Errorf("echo body mismatch: %s", result.Body)
	}
}

func TestSandboxHello(t *testing.T) {
	workDir, _ := os.MkdirTemp("", "sandbox-test-*")
	defer os.RemoveAll(workDir)

	sb := sandbox.New(workDir)
	fn := &types.Function{
		ID:      "fn-hello-001",
		Version: 1,
		Spec: types.FunctionSpec{
			Name:    "hello",
			Runtime: types.RuntimeGo,
			Handler: "hello",
			Limits:  types.DefaultLimits(),
		},
		Status: types.StatusReady,
	}
	result, err := sb.Execute(context.Background(), fn, &types.InvocationRequest{FunctionID: fn.ID})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Status != types.InvocationSuccess {
		t.Errorf("expected success, got %s", result.Status)
	}
	if result.StatusCode != 200 {
		t.Errorf("expected 200, got %d", result.StatusCode)
	}
}

func TestSandboxTimeout(t *testing.T) {
	workDir, _ := os.MkdirTemp("", "sandbox-test-*")
	defer os.RemoveAll(workDir)

	sb := sandbox.New(workDir)
	fn := &types.Function{
		ID:      "fn-slow-001",
		Version: 1,
		Spec: types.FunctionSpec{
			Name:    "slow",
			Runtime: types.RuntimeGo,
			Handler: "slow",
			Limits: types.ResourceLimits{
				TimeoutSec: 1,
				MemoryMB:   128,
			},
		},
		Status: types.StatusReady,
	}

	// Create a context that times out faster than the function
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	result, err := sb.Execute(ctx, fn, &types.InvocationRequest{FunctionID: fn.ID})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Status != types.InvocationTimeout {
		t.Errorf("expected timeout, got %s", result.Status)
	}
}

func TestSandboxError(t *testing.T) {
	workDir, _ := os.MkdirTemp("", "sandbox-test-*")
	defer os.RemoveAll(workDir)

	sb := sandbox.New(workDir)
	fn := &types.Function{
		ID:      "fn-error-001",
		Version: 1,
		Spec: types.FunctionSpec{
			Name:    "error",
			Runtime: types.RuntimeGo,
			Handler: "error",
			Limits:  types.DefaultLimits(),
		},
		Status: types.StatusReady,
	}
	result, err := sb.Execute(context.Background(), fn, &types.InvocationRequest{FunctionID: fn.ID})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Status != types.InvocationFailed {
		t.Errorf("expected failed, got %s", result.Status)
	}
}

// ---- Scheduler Tests ----

func TestSchedulerSubmit(t *testing.T) {
	workDir, _ := os.MkdirTemp("", "sched-test-*")
	defer os.RemoveAll(workDir)

	sb := sandbox.New(workDir)
	sched := scheduler.New(sb, scheduler.Config{Workers: 2, QueueSize: 10, MaxConcurrent: 5})
	defer sched.Stop()

	fn := &types.Function{
		ID:      "fn-sched-001",
		Version: 1,
		Spec: types.FunctionSpec{
			Name:    "hello",
			Runtime: types.RuntimeGo,
			Handler: "hello",
			Limits:  types.DefaultLimits(),
		},
		Status: types.StatusReady,
	}

	result, err := sched.Submit(fn, &types.InvocationRequest{FunctionID: fn.ID})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if result.Status != types.InvocationSuccess {
		t.Errorf("expected success, got %s: %s", result.Status, result.Error)
	}
}

func TestSchedulerConcurrency(t *testing.T) {
	workDir, _ := os.MkdirTemp("", "sched-test-*")
	defer os.RemoveAll(workDir)

	sb := sandbox.New(workDir)
	sched := scheduler.New(sb, scheduler.Config{Workers: 5, QueueSize: 100, MaxConcurrent: 5})
	defer sched.Stop()

	fn := &types.Function{
		ID:      "fn-concurrent-001",
		Version: 1,
		Spec: types.FunctionSpec{
			Name:        "echo",
			Runtime:     types.RuntimeGo,
			Handler:     "echo",
			Limits:      types.DefaultLimits(),
			MaxReplicas: 5,
		},
		Status: types.StatusReady,
	}

	// Submit 10 concurrent invocations
	results := make(chan *types.InvocationResult, 10)
	for i := 0; i < 10; i++ {
		go func(i int) {
			result, _ := sched.Submit(fn, &types.InvocationRequest{
				FunctionID: fn.ID,
				Body:       []byte(`{"i":` + string(rune('0'+i)) + `}`),
			})
			results <- result
		}(i)
	}

	success := 0
	for i := 0; i < 10; i++ {
		result := <-results
		if result != nil && result.Status == types.InvocationSuccess {
			success++
		}
	}
	if success < 8 { // allow some failures under load
		t.Errorf("expected at least 8/10 successes, got %d", success)
	}
}

func TestSchedulerMetrics(t *testing.T) {
	workDir, _ := os.MkdirTemp("", "sched-test-*")
	defer os.RemoveAll(workDir)

	sb := sandbox.New(workDir)
	sched := scheduler.New(sb, scheduler.Config{Workers: 2, QueueSize: 10, MaxConcurrent: 5})
	defer sched.Stop()

	fn := &types.Function{
		ID:      "fn-metrics-001",
		Version: 1,
		Spec:    types.FunctionSpec{Name: "echo", Runtime: types.RuntimeGo, Handler: "echo", Limits: types.DefaultLimits()},
		Status:  types.StatusReady,
	}

	for i := 0; i < 3; i++ {
		sched.Submit(fn, &types.InvocationRequest{FunctionID: fn.ID, Body: []byte(`{}`)})
	}

	m := sched.Metrics()
	if m.TotalSubmitted.Load() < 3 {
		t.Errorf("expected at least 3 submitted, got %d", m.TotalSubmitted.Load())
	}
}

// ---- HTTP Gateway Tests ----

func TestGatewayHealth(t *testing.T) {
	_, _, _, gw := newTestPlatform(t)
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	var resp map[string]interface{}
	json.NewDecoder(w.Body).Decode(&resp)
	if resp["status"] != "ok" {
		t.Errorf("expected status ok, got %v", resp["status"])
	}
}

func TestGatewayDeployFunction(t *testing.T) {
	_, _, _, gw := newTestPlatform(t)

	spec := types.FunctionSpec{
		Name:    "my-echo",
		Runtime: types.RuntimeGo,
		Handler: "echo",
		Limits:  types.DefaultLimits(),
	}
	body, _ := json.Marshal(spec)
	req := httptest.NewRequest(http.MethodPost, "/functions", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Errorf("expected 201, got %d: %s", w.Code, w.Body.String())
	}
	var fn types.Function
	json.NewDecoder(w.Body).Decode(&fn)
	if fn.ID == "" {
		t.Error("expected non-empty function ID")
	}
	if fn.Status != types.StatusReady {
		t.Errorf("expected StatusReady, got %s", fn.Status)
	}
}

func TestGatewayInvokeFunction(t *testing.T) {
	_, _, _, gw := newTestPlatform(t)

	// Deploy
	spec := types.FunctionSpec{Name: "echo-fn", Runtime: types.RuntimeGo, Handler: "echo", Limits: types.DefaultLimits()}
	body, _ := json.Marshal(spec)
	req := httptest.NewRequest(http.MethodPost, "/functions", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)
	var fn types.Function
	json.NewDecoder(w.Body).Decode(&fn)

	// Invoke
	invokeBody := []byte(`{"test":"data"}`)
	req2 := httptest.NewRequest(http.MethodPost, "/functions/"+fn.ID+"/invoke", bytes.NewReader(invokeBody))
	w2 := httptest.NewRecorder()
	gw.ServeHTTP(w2, req2)

	if w2.Code != http.StatusOK {
		t.Errorf("expected 200, got %d: %s", w2.Code, w2.Body.String())
	}
	if w2.Body.String() != `{"test":"data"}` {
		t.Errorf("expected echo body, got: %s", w2.Body.String())
	}
}

func TestGatewayListFunctions(t *testing.T) {
	_, _, _, gw := newTestPlatform(t)

	for _, name := range []string{"fn-a", "fn-b", "fn-c"} {
		spec := types.FunctionSpec{Name: name, Runtime: types.RuntimeGo, Handler: "echo", Limits: types.DefaultLimits()}
		body, _ := json.Marshal(spec)
		req := httptest.NewRequest(http.MethodPost, "/functions", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		gw.ServeHTTP(httptest.NewRecorder(), req)
	}

	req := httptest.NewRequest(http.MethodGet, "/functions", nil)
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	var fns []types.Function
	json.NewDecoder(w.Body).Decode(&fns)
	if len(fns) != 3 {
		t.Errorf("expected 3 functions, got %d", len(fns))
	}
}

func TestGatewayDeleteFunction(t *testing.T) {
	_, _, _, gw := newTestPlatform(t)

	spec := types.FunctionSpec{Name: "to-delete", Runtime: types.RuntimeGo, Handler: "echo", Limits: types.DefaultLimits()}
	body, _ := json.Marshal(spec)
	req := httptest.NewRequest(http.MethodPost, "/functions", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)
	var fn types.Function
	json.NewDecoder(w.Body).Decode(&fn)

	req2 := httptest.NewRequest(http.MethodDelete, "/functions/"+fn.ID, nil)
	w2 := httptest.NewRecorder()
	gw.ServeHTTP(w2, req2)
	if w2.Code != http.StatusNoContent {
		t.Errorf("expected 204, got %d", w2.Code)
	}
}

func TestGatewayMetrics(t *testing.T) {
	_, _, _, gw := newTestPlatform(t)
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	var m map[string]interface{}
	json.NewDecoder(w.Body).Decode(&m)
	if _, ok := m["total_submitted"]; !ok {
		t.Error("expected total_submitted in metrics")
	}
}

func TestGatewayNotFound(t *testing.T) {
	_, _, _, gw := newTestPlatform(t)
	req := httptest.NewRequest(http.MethodGet, "/functions/nonexistent-id", nil)
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)
	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", w.Code)
	}
}

func TestGatewayAsyncInvoke(t *testing.T) {
	_, _, _, gw := newTestPlatform(t)

	spec := types.FunctionSpec{Name: "async-fn", Runtime: types.RuntimeGo, Handler: "hello", Limits: types.DefaultLimits()}
	body, _ := json.Marshal(spec)
	req := httptest.NewRequest(http.MethodPost, "/functions", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)
	var fn types.Function
	json.NewDecoder(w.Body).Decode(&fn)

	req2 := httptest.NewRequest(http.MethodPost, "/functions/"+fn.ID+"/invoke-async", nil)
	w2 := httptest.NewRecorder()
	gw.ServeHTTP(w2, req2)
	if w2.Code != http.StatusAccepted {
		t.Errorf("expected 202 for async, got %d", w2.Code)
	}
}
