// Command raftkv runs a Raft-replicated key-value store.
//
//	raftkv demo  [-n 5] [-addr :8080] [-speed visual|fast]
//	    In-process cluster on a simulated network + interactive visualizer.
//
//	raftkv node  -id n1 -addr :9001 -peers n2=http://localhost:9002,n3=http://localhost:9003 [-data ./data]
//	    One real cluster member talking to its peers over HTTP.
//
//	raftkv bench [-n 3,5] [-clients 1,8,32] [-duration 4s] [-disk=true]
//	    Starts a real loopback cluster (HTTP + fsync) and measures latency and throughput.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "demo":
		runDemo(os.Args[2:])
	case "node":
		runNode(os.Args[2:])
	case "bench":
		runBench(os.Args[2:])
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  raftkv demo [-n 5] [-addr :8080] [-speed visual|fast]
  raftkv node -id n1 -addr :9001 -peers n2=http://host:9002,n3=http://host:9003 [-data ./data]
  raftkv bench [-n 3,5] [-clients 1,8,32] [-duration 4s] [-disk=true]`)
	os.Exit(2)
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

var _ = flag.CommandLine
