// Package registry manages the function registry — the source of truth for
// all deployed functions and their metadata.
package registry

import (
	"fmt"
	"sync"
	"time"

	"github.com/Nitaiz123/faas-platform/pkg/types"
)

// Registry stores and manages function metadata.
type Registry struct {
	mu        sync.RWMutex
	functions map[string]*types.Function
	byName    map[string]string // name -> id
}

// New creates a new Registry.
func New() *Registry {
	return &Registry{
		functions: make(map[string]*types.Function),
		byName:    make(map[string]string),
	}
}

// Register creates or updates a function in the registry.
func (r *Registry) Register(spec types.FunctionSpec) (*types.Function, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Check if function with this name already exists
	if id, ok := r.byName[spec.Name]; ok {
		fn := r.functions[id]
		fn.Spec = spec
		fn.Version++
		fn.UpdatedAt = time.Now()
		fn.Status = types.StatusPending
		return fn, nil
	}

	id := generateID(spec.Name)
	fn := &types.Function{
		ID:        id,
		Spec:      spec,
		Status:    types.StatusPending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
		Version:   1,
		Endpoint:  fmt.Sprintf("/functions/%s/invoke", id),
	}

	r.functions[id] = fn
	r.byName[spec.Name] = id
	return fn, nil
}

// Get retrieves a function by ID.
func (r *Registry) Get(id string) (*types.Function, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	fn, ok := r.functions[id]
	if !ok {
		return nil, fmt.Errorf("function %q not found", id)
	}
	// Return a copy
	copy := *fn
	return &copy, nil
}

// GetByName retrieves a function by name.
func (r *Registry) GetByName(name string) (*types.Function, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	id, ok := r.byName[name]
	if !ok {
		return nil, fmt.Errorf("function %q not found", name)
	}
	fn := r.functions[id]
	copy := *fn
	return &copy, nil
}

// List returns all functions.
func (r *Registry) List() []*types.Function {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make([]*types.Function, 0, len(r.functions))
	for _, fn := range r.functions {
		copy := *fn
		result = append(result, &copy)
	}
	return result
}

// UpdateStatus updates a function's status.
func (r *Registry) UpdateStatus(id string, status types.FunctionStatus, errMsg string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	fn, ok := r.functions[id]
	if !ok {
		return fmt.Errorf("function %q not found", id)
	}
	fn.Status = status
	fn.ErrorMsg = errMsg
	fn.UpdatedAt = time.Now()
	return nil
}

// Delete removes a function from the registry.
func (r *Registry) Delete(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	fn, ok := r.functions[id]
	if !ok {
		return fmt.Errorf("function %q not found", id)
	}
	delete(r.byName, fn.Spec.Name)
	delete(r.functions, id)
	return nil
}

// generateID creates a deterministic ID from a function name.
func generateID(name string) string {
	return fmt.Sprintf("fn-%s-%d", sanitize(name), time.Now().UnixNano()%1000000)
}

func sanitize(s string) string {
	result := make([]byte, 0, len(s))
	for _, c := range s {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			result = append(result, byte(c))
		} else if c >= 'A' && c <= 'Z' {
			result = append(result, byte(c+32))
		} else {
			result = append(result, '-')
		}
	}
	return string(result)
}
