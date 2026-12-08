// quorumctl is a command-line client.
//
//	quorumctl --peers n1=127.0.0.1:7001,... put greeting hello
//	quorumctl --peers ... get greeting
//	quorumctl --peers ... cas greeting hello world
//	quorumctl --peers ... del greeting
//	quorumctl --peers ... status
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/bever209/quorum/client"
)

func main() {
	peers := flag.String("peers", os.Getenv("QUORUM_PEERS"), "comma-separated id=host:port")
	timeout := flag.Duration("timeout", 5*time.Second, "overall timeout")
	flag.Parse()
	addrs := map[string]string{}
	for _, p := range strings.Split(*peers, ",") {
		if id, addr, ok := strings.Cut(strings.TrimSpace(p), "="); ok {
			addrs[id] = addr
		}
	}
	args := flag.Args()
	if len(addrs) == 0 || len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: quorumctl --peers id=addr,... get|put|del|cas|status [args]")
		os.Exit(2)
	}
	c, err := client.New(addrs)
	if err != nil {
		fail(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	switch args[0] {
	case "get":
		need(args, 2)
		v, found, err := c.Get(ctx, args[1])
		if err != nil {
			fail(err)
		}
		if !found {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(v)
	case "put":
		need(args, 3)
		if err := c.Put(ctx, args[1], args[2]); err != nil {
			fail(err)
		}
		fmt.Println("OK")
	case "del":
		need(args, 2)
		if err := c.Delete(ctx, args[1]); err != nil {
			fail(err)
		}
		fmt.Println("OK")
	case "cas":
		need(args, 4)
		err := c.CompareAndSwap(ctx, args[1], args[2], args[2] == "-", args[3])
		if err == client.ErrCASFailed {
			fmt.Println("FAILED (current value did not match)")
			os.Exit(1)
		} else if err != nil {
			fail(err)
		}
		fmt.Println("OK")
	case "status":
		ids := make([]string, 0, len(addrs))
		for id := range addrs {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		fmt.Printf("%-6s %-10s %6s %8s %8s %8s\n", "NODE", "ROLE", "TERM", "COMMIT", "APPLIED", "SNAP")
		for _, id := range ids {
			sctx, scancel := context.WithTimeout(ctx, time.Second)
			js, err := c.Status(sctx, id)
			scancel()
			if err != nil {
				fmt.Printf("%-6s %-10s\n", id, "DOWN")
				continue
			}
			var st struct {
				Role          string `json:"role"`
				Term          uint64 `json:"term"`
				CommitIndex   uint64 `json:"commit_index"`
				AppliedIndex  uint64 `json:"applied_index"`
				SnapshotIndex uint64 `json:"snapshot_index"`
			}
			json.Unmarshal([]byte(js), &st)
			fmt.Printf("%-6s %-10s %6d %8d %8d %8d\n", id, st.Role, st.Term, st.CommitIndex, st.AppliedIndex, st.SnapshotIndex)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown command", args[0])
		os.Exit(2)
	}
}

func need(args []string, n int) {
	if len(args) < n {
		fmt.Fprintf(os.Stderr, "%s needs %d argument(s)\n", args[0], n-1)
		os.Exit(2)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
