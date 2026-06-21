// Package types defines the core data types for the FaaS platform.
package types

import (
	"time"
)

// Runtime identifies the function execution runtime.
type Runtime string

const (
	RuntimeGo     Runtime = "go"
	RuntimePython Runtime = "python"
	RuntimeNode   Runtime = "node"
	RuntimeWasm   Runtime = "wasm"
)

// FunctionStatus is the lifecycle status of a function.
type FunctionStatus string

const (
	StatusPending  FunctionStatus = "pending"
	StatusReady    FunctionStatus = "ready"
	StatusBuilding FunctionStatus = "building"
	StatusError    FunctionStatus = "error"
	StatusDeleted  FunctionStatus = "deleted"
)

// InvocationStatus is the status of a function invocation.
type InvocationStatus string

const (
	InvocationPending   InvocationStatus = "pending"
	InvocationRunning   InvocationStatus = "running"
	InvocationSuccess   InvocationStatus = "success"
	InvocationFailed    InvocationStatus = "failed"
	InvocationTimeout   InvocationStatus = "timeout"
	InvocationColdStart InvocationStatus = "cold_start"
)

// ResourceLimits defines resource constraints for a function.
type ResourceLimits struct {
	MemoryMB   int           `json:"memory_mb"`   // Memory limit in MB
	CPUMillis  int           `json:"cpu_millis"`  // CPU limit in millicores
	TimeoutSec int           `json:"timeout_sec"` // Execution timeout in seconds
	MaxRetries int           `json:"max_retries"` // Max retry attempts
}

// DefaultLimits returns sensible default resource limits.
func DefaultLimits() ResourceLimits {
	return ResourceLimits{
		MemoryMB:   128,
		CPUMillis:  500,
		TimeoutSec: 30,
		MaxRetries: 3,
	}
}

// FunctionSpec defines a function's configuration.
type FunctionSpec struct {
	Name        string            `json:"name"`
	Runtime     Runtime           `json:"runtime"`
	Handler     string            `json:"handler"`     // e.g. "main.handler"
	Code        string            `json:"code"`        // Source code (inline)
	CodeURL     string            `json:"code_url"`    // URL to code bundle
	EnvVars     map[string]string `json:"env_vars"`
	Limits      ResourceLimits    `json:"limits"`
	MinReplicas int               `json:"min_replicas"` // 0 = scale-to-zero
	MaxReplicas int               `json:"max_replicas"`
}

// Function is a deployed function with metadata.
type Function struct {
	ID          string         `json:"id"`
	Spec        FunctionSpec   `json:"spec"`
	Status      FunctionStatus `json:"status"`
	CreatedAt   time.Time      `json:"created_at"`
	UpdatedAt   time.Time      `json:"updated_at"`
	Version     int            `json:"version"`
	Endpoint    string         `json:"endpoint"`
	ErrorMsg    string         `json:"error_msg,omitempty"`
}

// InvocationRequest is a request to invoke a function.
type InvocationRequest struct {
	FunctionID string            `json:"function_id"`
	Method     string            `json:"method"`
	Path       string            `json:"path"`
	Headers    map[string]string `json:"headers"`
	Body       []byte            `json:"body"`
	Async      bool              `json:"async"`
}

// InvocationResult is the result of a function invocation.
type InvocationResult struct {
	InvocationID string            `json:"invocation_id"`
	FunctionID   string            `json:"function_id"`
	Status       InvocationStatus  `json:"status"`
	StatusCode   int               `json:"status_code"`
	Headers      map[string]string `json:"headers"`
	Body         []byte            `json:"body"`
	StartedAt    time.Time         `json:"started_at"`
	FinishedAt   time.Time         `json:"finished_at"`
	Duration     time.Duration     `json:"duration"`
	MemoryUsedMB int               `json:"memory_used_mb"`
	ColdStart    bool              `json:"cold_start"`
	RetryCount   int               `json:"retry_count"`
	Error        string            `json:"error,omitempty"`
	Logs         []string          `json:"logs,omitempty"`
}

// WorkerStats are statistics from a worker node.
type WorkerStats struct {
	WorkerID       string    `json:"worker_id"`
	ActiveWorkers  int       `json:"active_workers"`
	QueueDepth     int       `json:"queue_depth"`
	TotalInvoked   int64     `json:"total_invoked"`
	TotalErrors    int64     `json:"total_errors"`
	AvgDurationMs  float64   `json:"avg_duration_ms"`
	P99DurationMs  float64   `json:"p99_duration_ms"`
	LastUpdated    time.Time `json:"last_updated"`
}

// ScalingDecision is a scaling action.
type ScalingDecision struct {
	FunctionID string
	CurrentReplicas int
	DesiredReplicas int
	Reason string
}
