// Command gateway is the FaaS platform gateway server.
package main

import (
	"flag"
	"log"
	"net/http"
	"os"

	"github.com/Nitaiz123/faas-platform/internal/registry"
	"github.com/Nitaiz123/faas-platform/internal/runtime"
	"github.com/Nitaiz123/faas-platform/internal/sandbox"
	"github.com/Nitaiz123/faas-platform/internal/scheduler"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	workDir := flag.String("work-dir", "/tmp/faas-work", "working directory for function artifacts")
	workers := flag.Int("workers", 10, "number of scheduler workers")
	flag.Parse()

	logger := log.New(os.Stdout, "[faas] ", log.LstdFlags)

	sb := sandbox.New(*workDir)
	reg := registry.New()
	cfg := scheduler.DefaultConfig()
	cfg.Workers = *workers
	sched := scheduler.New(sb, cfg)
	defer sched.Stop()

	gw := runtime.New(reg, sched, sb, logger)

	logger.Printf("FaaS gateway listening on %s", *addr)
	if err := http.ListenAndServe(*addr, gw); err != nil {
		logger.Fatalf("server error: %v", err)
	}
}
