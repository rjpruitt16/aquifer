//go:build ignore

// Compare Lean's boundary cases with the production Go decisions.
package main

import (
	"bufio"
	"fmt"
	"log"
	"os"

	"github.com/rjpruitt16/aquifer/internal/admission"
)

func main() {
	lines := bufio.NewScanner(os.Stdin)
	floors, decisions := 0, 0
	for lines.Scan() {
		line := lines.Text()
		var old, budget, held, floor, wantFloor int64
		var queue, total int64
		var active int
		var want bool
		if _, err := fmt.Sscanf(line, "floor %d %d %d %d %d", &old, &budget, &held, &floor, &wantFloor); err == nil {
			if got := admission.NextShrinkFloor(old, budget, held, floor); got != wantFloor {
				log.Fatalf("%s: got %d", line, got)
			}
			floors++
			continue
		}
		if _, err := fmt.Sscanf(line, "grace %d %d %d %d %d %t", &queue, &total, &active, &budget, &floor, &want); err != nil {
			log.Fatalf("invalid case %q: %v", line, err)
		}
		got := admission.DecideFairWithFloor(queue-1, total-1, active, budget, floor, 0)
		if got.Allowed != want {
			log.Fatalf("%s: got %+v", line, got)
		}
		decisions++
	}
	if err := lines.Err(); err != nil {
		log.Fatal(err)
	}
	if floors == 0 || decisions == 0 {
		log.Fatal("missing Lean cases")
	}
	fmt.Printf("%d floor transitions and %d admission decisions matched Lean\n", floors, decisions)
}
