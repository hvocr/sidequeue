package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"

	"github.com/hvocr/sidequeue/pkg/queue"
)

func runCLI(ctx context.Context, store *queue.Store, args []string) {
	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: demo <enqueue|work|stats|retry ID|dead>")
		os.Exit(1)
	}

	switch args[1] {
	case "stats":
		printStats(ctx, store)

	case "retry":
		fs := flag.NewFlagSet("retry", flag.ExitOnError)
		fs.Parse(args[2:])
		if fs.NArg() != 1 {
			fmt.Fprintln(os.Stderr, "usage: demo retry <job_id>")
			os.Exit(1)
		}
		id, err := strconv.ParseInt(fs.Arg(0), 10, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid job id: %v\n", err)
			os.Exit(1)
		}
		if err := store.Retry(ctx, id); err != nil {
			fmt.Fprintf(os.Stderr, "retry failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("job %d reset to pending\n", id)

	case "dead":
		jobs, err := store.ListDead(ctx, 50)
		if err != nil {
			fmt.Fprintf(os.Stderr, "list dead: %v\n", err)
			os.Exit(1)
		}
		if len(jobs) == 0 {
			fmt.Println("no dead jobs")
			return
		}
		fmt.Printf("%-8s %-20s %-6s %s\n", "ID", "KIND", "ATT", "LAST ERROR")
		for _, j := range jobs {
			errStr := j.LastError
			if len(errStr) > 60 {
				errStr = errStr[:57] + "..."
			}
			fmt.Printf("%-8d %-20s %-6d %s\n", j.ID, j.Kind, j.Attempts, errStr)
		}

	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", args[1])
		os.Exit(1)
	}
}
