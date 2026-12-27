// Command relay-demo runs Relay's 20-step demo agent once: one
// process lifetime. Run it again with the same -run-id, -db, and
// -outbox to resume after a crash. LLM responses are recorded
// fixtures, so every invocation costs $0. With -trace-stdout, this
// lifetime's OpenTelemetry spans print to stdout as JSON; the trace
// ID is the same on every lifetime of a run, crash and resume
// included, because it is read back from the journal.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/demo"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/tracing"
)

func main() {
	dbPath := flag.String("db", "relay-demo.db", "journal database file")
	outboxPath := flag.String("outbox", "relay-demo-outbox.json", "mock email outbox file")
	runID := flag.String("run-id", "demo-run-1", "run ID; reuse it to resume")
	topic := flag.String("topic", "durable execution for LLM agents", "research topic")
	to := flag.String("to", "reader@example.com", "mock email recipient")
	crashAfterStep := flag.Int("crash-after-step", -1, "simulate process death after this step (0-19) commits; -1 disables")
	crashAfterEmail := flag.Bool("crash-after-email-effect", false, "simulate death after the email send, before its outcome is journaled")
	traceStdout := flag.Bool("trace-stdout", false, "export OpenTelemetry spans as JSON to stdout")
	flag.Parse()

	var tracerProvider trace.TracerProvider
	shutdownTracing := func() {}
	if *traceStdout {
		exporter, err := stdouttrace.New(stdouttrace.WithWriter(os.Stdout))
		if err != nil {
			fatal(err)
		}
		// Synchronous export: a step span is out before the next
		// step runs, so a crash loses at most the in-flight span,
		// not the lifetime's history. NewProvider is the provider
		// Relay spans require (always-sample, deterministic root
		// span ID generator).
		provider := tracing.NewProvider(
			sdktrace.NewSimpleSpanProcessor(exporter),
			resource.NewSchemaless(
				attribute.String("service.name", "relay-demo"),
			),
		)
		tracerProvider = provider
		shutdownTracing = func() {
			if err := provider.Shutdown(context.Background()); err != nil {
				fmt.Fprintln(os.Stderr, "relay-demo: shutdown tracing:", err)
			}
		}
	}

	store, err := journal.Open(*dbPath)
	if err != nil {
		fatal(err)
	}
	defer store.Close()
	llm, err := demo.NewRecordedLLM()
	if err != nil {
		fatal(err)
	}
	email, err := demo.OpenFileOutbox(*outboxPath)
	if err != nil {
		fatal(err)
	}

	result, err := demo.Run(store, llm, email, demo.Options{
		RunID:                 *runID,
		Topic:                 *topic,
		To:                    *to,
		CrashAfterStep:        *crashAfterStep,
		CrashAfterEmailEffect: *crashAfterEmail,
		TracerProvider:        tracerProvider,
	})
	fmt.Printf("run %s\n", result.RunID)
	if result.TraceID != "" {
		fmt.Printf("trace %s\n", result.TraceID)
	}
	fmt.Printf("executed (%d): %s\n", len(result.Executed), strings.Join(result.Executed, ", "))
	fmt.Printf("replayed (%d): %s\n", len(result.Replayed), strings.Join(result.Replayed, ", "))
	fmt.Printf("recorded LLM calls this process: %d (spend $0)\n", llm.Calls())
	fmt.Printf("mock email effects: %d, send attempts: %d\n", email.Effects(), email.Attempts())
	if result.Reconciled {
		fmt.Println("email intent reconciled by idempotency key lookup")
	}
	if errors.Is(err, demo.ErrSimulatedCrash) {
		fmt.Printf("SIMULATED CRASH: %v\n", err)
		fmt.Println("resume by running the same command without the crash flag")
		shutdownTracing()
		os.Exit(2)
	}
	if err != nil {
		shutdownTracing()
		fatal(err)
	}
	shutdownTracing()
	fmt.Printf("completed: journal %d records, email %s to %s\n",
		result.JournalLength, result.Email.MessageID, result.Email.To)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "relay-demo:", err)
	os.Exit(1)
}
