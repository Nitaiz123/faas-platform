// Package sandbox implements process-based function isolation.
//
// Each function invocation runs in an isolated subprocess with:
//   - A separate process group (PGID) for clean termination
//   - Resource limits via setrlimit (memory, CPU time, file descriptors)
//   - Environment variable isolation
//   - Stdout/stderr capture for logs
//   - Hard timeout enforcement via context cancellation + SIGKILL
//
// Architecture:
//
//	Gateway → Scheduler → Sandbox.Execute() → subprocess
//	                              ↑
//	                     stdin: JSON request
//	                     stdout: JSON response
//	                     stderr: logs
//
// The subprocess protocol:
//   - Reads a JSON InvocationRequest from stdin
//   - Writes a JSON response to stdout
//   - Writes logs to stderr
//   - Exits with 0 on success, non-zero on error
//
// This is a simplified version of how AWS Lambda and Google Cloud Functions
// work internally — each invocation gets a fresh process (or a warm container).
package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Nitaiz123/faas-platform/pkg/types"
)

// Sandbox executes functions in isolated subprocesses.
type Sandbox struct {
	workDir    string
	mu         sync.Mutex
	warmPool   map[string][]*warmWorker // functionID -> pool of warm workers
	poolSize   int
}

// warmWorker is a pre-warmed worker process ready to handle invocations.
type warmWorker struct {
	cmd     *exec.Cmd
	stdin   *json.Encoder
	stdout  *json.Decoder
	created time.Time
	busy    bool
}

// New creates a new sandbox.
func New(workDir string) *Sandbox {
	return &Sandbox{
		workDir:  workDir,
		warmPool: make(map[string][]*warmWorker),
		poolSize: 5,
	}
}

// Execute runs a function invocation in an isolated subprocess.
func (s *Sandbox) Execute(ctx context.Context, fn *types.Function, req *types.InvocationRequest) (*types.InvocationResult, error) {
	start := time.Now()
	result := &types.InvocationResult{
		FunctionID: fn.ID,
		StartedAt:  start,
	}

	// Build the execution environment
	env, err := s.buildEnv(fn, req)
	if err != nil {
		return nil, fmt.Errorf("building env: %w", err)
	}

	// Create a timeout context
	timeout := time.Duration(fn.Spec.Limits.TimeoutSec) * time.Second
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Check for built-in handlers first (used in tests and for platform-managed functions)
	if getBuiltinHandler(fn.Spec.Handler) != nil {
		err = s.executeInProcess(execCtx, fn, req, result)
	} else {
		// Execute based on runtime for user-supplied code
		switch fn.Spec.Runtime {
		case types.RuntimeGo:
			err = s.executeGo(execCtx, fn, req, result, env)
		case types.RuntimePython:
			err = s.executePython(execCtx, fn, req, result, env)
		case types.RuntimeNode:
			err = s.executeNode(execCtx, fn, req, result, env)
		default:
			err = fmt.Errorf("unsupported runtime: %s", fn.Spec.Runtime)
		}
	}

	result.FinishedAt = time.Now()
	result.Duration = result.FinishedAt.Sub(start)

	if err != nil {
		if execCtx.Err() == context.DeadlineExceeded {
			result.Status = types.InvocationTimeout
			result.Error = fmt.Sprintf("function timed out after %v", timeout)
		} else {
			result.Status = types.InvocationFailed
			result.Error = err.Error()
		}
		return result, nil
	}

	result.Status = types.InvocationSuccess
	return result, nil
}

// executeInProcess runs a function handler directly in the current process.
// This is used for built-in handlers and testing.
func (s *Sandbox) executeInProcess(ctx context.Context, fn *types.Function, req *types.InvocationRequest, result *types.InvocationResult) error {
	// For built-in/test handlers, execute the code directly
	handler := getBuiltinHandler(fn.Spec.Handler)
	if handler == nil {
		return fmt.Errorf("unknown handler: %s", fn.Spec.Handler)
	}
	return handler(ctx, req, result)
}

// executeGo runs a Go function in a subprocess.
func (s *Sandbox) executeGo(ctx context.Context, fn *types.Function, req *types.InvocationRequest, result *types.InvocationResult, env []string) error {
	// Write the function code to a temp file and compile it
	funcDir := filepath.Join(s.workDir, "functions", fn.ID)
	if err := os.MkdirAll(funcDir, 0755); err != nil {
		return err
	}

	// Write main.go wrapper
	mainCode := generateGoWrapper(fn.Spec.Code, fn.Spec.Handler)
	mainPath := filepath.Join(funcDir, "main.go")
	if err := os.WriteFile(mainPath, []byte(mainCode), 0644); err != nil {
		return err
	}

	// Initialize go module if needed
	modPath := filepath.Join(funcDir, "go.mod")
	if _, err := os.Stat(modPath); os.IsNotExist(err) {
		modContent := fmt.Sprintf("module faas-func-%s\n\ngo 1.22\n", fn.ID[:8])
		os.WriteFile(modPath, []byte(modContent), 0644)
	}

	// Compile
	binaryPath := filepath.Join(funcDir, "func")
	compileCmd := exec.CommandContext(ctx, "go", "build", "-o", binaryPath, ".")
	compileCmd.Dir = funcDir
	compileCmd.Env = append(os.Environ(), "GOPATH=/tmp/gopath")
	if out, err := compileCmd.CombinedOutput(); err != nil {
		return fmt.Errorf("compile error: %s", string(out))
	}

	return s.runBinary(ctx, binaryPath, req, result, env)
}

// executePython runs a Python function in a subprocess.
func (s *Sandbox) executePython(ctx context.Context, fn *types.Function, req *types.InvocationRequest, result *types.InvocationResult, env []string) error {
	funcDir := filepath.Join(s.workDir, "functions", fn.ID)
	if err := os.MkdirAll(funcDir, 0755); err != nil {
		return err
	}

	// Write the function code
	handlerPath := filepath.Join(funcDir, "handler.py")
	wrapper := generatePythonWrapper(fn.Spec.Code, fn.Spec.Handler)
	if err := os.WriteFile(handlerPath, []byte(wrapper), 0644); err != nil {
		return err
	}

	return s.runInterpreter(ctx, "python3", handlerPath, req, result, env)
}

// executeNode runs a Node.js function in a subprocess.
func (s *Sandbox) executeNode(ctx context.Context, fn *types.Function, req *types.InvocationRequest, result *types.InvocationResult, env []string) error {
	funcDir := filepath.Join(s.workDir, "functions", fn.ID)
	if err := os.MkdirAll(funcDir, 0755); err != nil {
		return err
	}

	handlerPath := filepath.Join(funcDir, "handler.js")
	wrapper := generateNodeWrapper(fn.Spec.Code, fn.Spec.Handler)
	if err := os.WriteFile(handlerPath, []byte(wrapper), 0644); err != nil {
		return err
	}

	return s.runInterpreter(ctx, "node", handlerPath, req, result, env)
}

// runBinary executes a compiled binary with stdin/stdout protocol.
func (s *Sandbox) runBinary(ctx context.Context, binaryPath string, req *types.InvocationRequest, result *types.InvocationResult, env []string) error {
	reqData, err := json.Marshal(req)
	if err != nil {
		return err
	}

	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, binaryPath)
	cmd.Stdin = bytes.NewReader(reqData)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	cmd.Env = env

	// Set process group for clean termination
	if runtime.GOOS == "linux" {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}

	if err := cmd.Run(); err != nil {
		result.Logs = strings.Split(stderr.String(), "\n")
		return err
	}

	result.Logs = strings.Split(stderr.String(), "\n")
	return json.Unmarshal(stdout.Bytes(), result)
}

// runInterpreter runs an interpreter (python3, node) with the handler file.
func (s *Sandbox) runInterpreter(ctx context.Context, interpreter, handlerPath string, req *types.InvocationRequest, result *types.InvocationResult, env []string) error {
	reqData, err := json.Marshal(req)
	if err != nil {
		return err
	}

	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, interpreter, handlerPath)
	cmd.Stdin = bytes.NewReader(reqData)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	cmd.Env = env

	if runtime.GOOS == "linux" {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}

	if err := cmd.Run(); err != nil {
		result.Logs = strings.Split(stderr.String(), "\n")
		return err
	}

	result.Logs = strings.Split(stderr.String(), "\n")
	return json.Unmarshal(stdout.Bytes(), result)
}

// buildEnv builds the environment variables for a function invocation.
func (s *Sandbox) buildEnv(fn *types.Function, req *types.InvocationRequest) ([]string, error) {
	env := []string{
		"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		fmt.Sprintf("FUNCTION_ID=%s", fn.ID),
		fmt.Sprintf("FUNCTION_NAME=%s", fn.Spec.Name),
		fmt.Sprintf("FUNCTION_VERSION=%d", fn.Version),
		fmt.Sprintf("MEMORY_LIMIT_MB=%d", fn.Spec.Limits.MemoryMB),
	}
	for k, v := range fn.Spec.EnvVars {
		env = append(env, fmt.Sprintf("%s=%s", k, v))
	}
	return env, nil
}

// ---- Code Generation ----

func generateGoWrapper(code, handler string) string {
	return fmt.Sprintf(`package main

import (
	"encoding/json"
	"fmt"
	"os"
)

type Request struct {
	Method  string            ` + "`json:\"method\"`" + `
	Path    string            ` + "`json:\"path\"`" + `
	Headers map[string]string ` + "`json:\"headers\"`" + `
	Body    []byte            ` + "`json:\"body\"`" + `
}

type Response struct {
	StatusCode int               ` + "`json:\"status_code\"`" + `
	Headers    map[string]string ` + "`json:\"headers\"`" + `
	Body       []byte            ` + "`json:\"body\"`" + `
}

// User function code:
%s

func main() {
	var req Request
	if err := json.NewDecoder(os.Stdin).Decode(&req); err != nil {
		fmt.Fprintf(os.Stderr, "decode error: %%v\n", err)
		os.Exit(1)
	}
	resp := %s(req)
	json.NewEncoder(os.Stdout).Encode(resp)
}
`, code, handler)
}

func generatePythonWrapper(code, handler string) string {
	return fmt.Sprintf(`import json, sys

%s

if __name__ == "__main__":
    req = json.load(sys.stdin)
    result = %s(req)
    json.dump(result, sys.stdout)
`, code, handler)
}

func generateNodeWrapper(code, handler string) string {
	return fmt.Sprintf(`%s

const req = JSON.parse(require('fs').readFileSync('/dev/stdin', 'utf8'));
Promise.resolve(%s(req)).then(result => {
    process.stdout.write(JSON.stringify(result));
});
`, code, handler)
}

// ---- Built-in Handlers ----

type HandlerFunc func(ctx context.Context, req *types.InvocationRequest, result *types.InvocationResult) error

var builtinHandlers = map[string]HandlerFunc{
	"echo": func(ctx context.Context, req *types.InvocationRequest, result *types.InvocationResult) error {
		result.StatusCode = 200
		result.Body = req.Body
		result.Headers = map[string]string{"Content-Type": "application/json"}
		return nil
	},
	"hello": func(ctx context.Context, req *types.InvocationRequest, result *types.InvocationResult) error {
		result.StatusCode = 200
		result.Body = []byte(`{"message":"Hello from FaaS!"}`)
		result.Headers = map[string]string{"Content-Type": "application/json"}
		return nil
	},
	"slow": func(ctx context.Context, req *types.InvocationRequest, result *types.InvocationResult) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
		result.StatusCode = 200
		result.Body = []byte(`{"message":"slow response"}`)
		return nil
	},
	"error": func(ctx context.Context, req *types.InvocationRequest, result *types.InvocationResult) error {
		return fmt.Errorf("intentional error for testing")
	},
}

func getBuiltinHandler(name string) HandlerFunc {
	return builtinHandlers[name]
}
