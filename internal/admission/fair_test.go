// Copyright 2026 Rahmi Pruitt
// SPDX-License-Identifier: Apache-2.0

package admission

import "testing"

func TestFairAdmissionLetsSingleQueueBorrowWholeBudget(t *testing.T) {
	decision := DecideFair(99, 99, 1, 100, 0)
	if !decision.Allowed {
		t.Fatalf("single active queue should borrow the full budget: %+v", decision)
	}
	if decision.Snapshot.QueueBacklog != 100 || decision.Snapshot.UpstreamBacklog != 100 {
		t.Fatalf("expected projected counts to include the admitted request: %+v", decision.Snapshot)
	}
}

func TestFairAdmissionRejectsOnlyAfterGlobalBudgetIsFull(t *testing.T) {
	decision := DecideFair(100, 100, 1, 100, 0.99)
	if decision.Allowed || decision.Reason != "upstream_queue" {
		t.Fatalf("request beyond the global budget should be rejected: %+v", decision)
	}
}

func TestFairAdmissionProtectsSmallQueueFromNoisyNeighbor(t *testing.T) {
	const maxBacklog = 100

	noisy := DecideFair(89, 94, 2, maxBacklog, 0)
	if noisy.Allowed || noisy.Reason != "queue_fair_share" {
		t.Fatalf("expected above-share queue to be probabilistically rejected under pressure: %+v", noisy)
	}
	if noisy.Snapshot.RejectionProbability <= 0 {
		t.Fatalf("expected a positive rejection probability: %+v", noisy.Snapshot)
	}

	quiet := DecideFair(5, 94, 2, maxBacklog, 0)
	if !quiet.Allowed {
		t.Fatalf("below-share queue should remain admitted: %+v", quiet)
	}
}

func TestFairAdmissionDoesNotRejectBeforePressureThreshold(t *testing.T) {
	decision := DecideFair(60, 60, 2, 100, 0)
	if !decision.Allowed || decision.Snapshot.AdmissionPressure != 0 {
		t.Fatalf("unused capacity should remain borrowable below 70%% pressure: %+v", decision)
	}
}

func TestFairAdmissionBecomesLessAggressiveAsCompetitorsLeave(t *testing.T) {
	withCompetitors := DecideFair(79, 89, 4, 100, 0.99)
	withOneCompetitor := DecideFair(79, 89, 2, 100, 0.99)
	if withCompetitors.Snapshot.RejectionProbability <= withOneCompetitor.Snapshot.RejectionProbability {
		t.Fatalf("expected more active queues to increase pressure on the oversized queue: four=%f two=%f",
			withCompetitors.Snapshot.RejectionProbability,
			withOneCompetitor.Snapshot.RejectionProbability)
	}
}

func TestFairAdmissionAdmitsUnderShareQueuePastBudget(t *testing.T) {
	// One queue filled the budget; a small queue still enters.
	decision := DecideFair(5, 10_200, 7, 10_000, 0.99)
	if !decision.Allowed {
		t.Fatalf("queue under its fair share should enter past the budget: %+v", decision)
	}

	large := DecideFair(10_000, 10_200, 7, 10_000, 0)
	if large.Allowed || large.Reason != "upstream_queue" {
		t.Fatalf("queue above its fair share should be refused past the budget: %+v", large)
	}
}

func TestFairAdmissionCeilingRefusesEveryQueue(t *testing.T) {
	decision := DecideFair(5, 12_500, 7, 10_000, 0.99)
	if decision.Allowed || decision.Reason != "upstream_queue" {
		t.Fatalf("request past the ceiling should be refused: %+v", decision)
	}
}

func TestFairAdmissionShrunkBudgetStillAdmitsUnderShareQueue(t *testing.T) {
	// The target API cut its X-Aqueduct-Max-Backlog to 1,200 while the node
	// held 3,000 jobs (seen in the Hatchet outage benchmark). A small queue
	// under its share of 1,200 still enters, up to 1.25x what was held.
	small := DecideFairWithFloor(5, 3_000, 7, 1_200, 3_000, 0.99)
	if !small.Allowed {
		t.Fatalf("small queue should enter while the node is under its own ceiling: %+v", small)
	}
	without := DecideFair(5, 3_000, 7, 1_200, 0.99)
	if without.Allowed {
		t.Fatalf("without the floor the shrunken ceiling refuses everyone: %+v", without)
	}

	// Queues over their share of the advertised budget are still refused.
	large := DecideFairWithFloor(2_800, 3_000, 7, 1_200, 3_000, 0)
	if large.Allowed || large.Reason != "upstream_queue" {
		t.Fatalf("queue above its share should still be refused: %+v", large)
	}

	// The backlog grows at most 25% past what was held.
	full := DecideFairWithFloor(5, 3_750, 7, 1_200, 3_000, 0.99)
	if full.Allowed {
		t.Fatalf("request past 1.25x the held backlog should be refused: %+v", full)
	}
}

func TestFairAdmissionFullyRefusesQueueAtTwiceItsShare(t *testing.T) {
	// Seven queues share 10,000: F is about 1,429. At full pressure, a queue
	// at 2F or more is refused with certainty before the budget fills.
	decision := DecideFair(9_000, 9_999, 7, 10_000, 0.99)
	if decision.Allowed || decision.Snapshot.RejectionProbability != 1 {
		t.Fatalf("queue far above its share should be refused at full pressure: %+v", decision)
	}
}

func TestFairAdmissionExactBounds(t *testing.T) {
	const budget int64 = 1<<53 + 3
	const ceiling = budget + budget/4
	const largest = 1<<63 - 1
	for _, tc := range []struct {
		name                       string
		queue, total, limit, floor int64
		allow                      bool
	}{
		{"at both boundaries", budget/2 - 1, ceiling - 1, budget, 0, true},
		{"above share", budget / 2, budget, budget, 0, false},
		{"above ceiling", 0, ceiling, budget, 0, false},
		{"above adjusted ceiling", 0, ceiling, 100, budget, false},
		{"large floor", 0, largest - 1, 100, largest, true},
		{"unrepresentable total", 0, largest, 100, largest, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := DecideFairWithFloor(tc.queue, tc.total, 2, tc.limit, tc.floor, 0)
			if got.Allowed != tc.allow || got.Snapshot.UpstreamBacklog < 0 {
				t.Fatalf("want allowed=%v with nonnegative counts, got %+v", tc.allow, got)
			}
		})
	}
}
