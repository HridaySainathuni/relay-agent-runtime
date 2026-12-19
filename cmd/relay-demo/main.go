// Command relay-demo runs Relay's 20-step demo agent once: one
// process lifetime. Run it again with the same -run-id, -db, and
// -outbox to resume after a crash. LLM responses are recorded
// fixtures, so every invocation costs $0.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/demo"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

func main() {
	dbPath := flag.String("db", "relay-demo.db", "journal database file")
	outboxPath := flag.String("outbox", "relay-demo-outbox.json", "mock email outbox file")
	runID := flag.String("run-id", "demo-run-1", "run ID; reuse it to resume")
	topic := flag.String("topic", "durable execution for LLM agents", "research topic")
	to := flag.String("to", "reader@example.com", "mock email recipient")
	crashAfterStep := flag.Int("crash-after-step", -1, "simulate process death after this step (0-19) commits; -1 disables")
	crashAfterEmail := flag.Bool("crash-after-email-effect", false, "simulate death after the email send, before its outcome is journaled")
	flag.Parse()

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
	})
	fmt.Printf("run %s\n", result.RunID)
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
		os.Exit(2)
	}
	if err != nil {
		fatal(err)
	}
	fmt.Printf("completed: journal %d records, email %s to %s\n",
		result.JournalLength, result.Email.MessageID, result.Email.To)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "relay-demo:", err)
	os.Exit(1)
}
