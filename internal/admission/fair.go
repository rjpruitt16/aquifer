// Copyright 2026 Rahmi Pruitt
// SPDX-License-Identifier: Apache-2.0

package admission

import (
	"math"
	"math/rand"
	"os"
	"strconv"
)

const (
	defaultMaxPendingPerUpstream int64 = 10_000
)

// FairStart is the share of a target API's backlog budget at which fair
// admission starts turning work away.
const FairStart = 0.70

// NextShrinkFloor protects small queues when a target lowers its budget
// below the existing backlog. Zero means unlimited, so enabling a limit
// also counts as a cut. Repeated headers must not reset the floor.
func NextShrinkFloor(old, budget, held, floor int64) int64 {
	switch {
	case budget == old:
		return floor
	case budget == 0 || held <= budget:
		return 0
	case old == 0 || budget < old:
		return held
	default:
		// A partial raise cannot increase the floor.
		return min(floor, held)
	}
}

// Past the budget only small queues can enter, up to 125% of the
// larger of the budget and shrink floor. Subtract before comparing
// to avoid overflowing int64 or rounding a large count to float64.
func withinGrace(queue, total int64, active int, budget, floor int64) bool {
	base := max(budget, floor)
	return active > 1 && queue <= budget/int64(active) && total-base <= base/4
}

// QueueSnapshot is the per-target-API state used for fair admission and
// returned to callers as response headers. Counts include the request being
// evaluated, so an accepted response describes the queue after admission.
type QueueSnapshot struct {
	ActiveQueues         int     `json:"active"`
	UpstreamBacklog      int64   `json:"backlog"`
	QueueBacklog         int64   `json:"queue_backlog,omitempty"`
	MaxBacklog           int64   `json:"max_backlog,omitempty"`
	AdmissionPressure    float64 `json:"admission_pressure"`
	RejectionProbability float64 `json:"-"`
}

type FairDecision struct {
	Allowed  bool
	Reason   string
	Snapshot QueueSnapshot
}

func MaxPendingPerUpstream() int64 {
	raw := os.Getenv("AQUIFER_MAX_PENDING_PER_UPSTREAM")
	if raw == "" {
		return defaultMaxPendingPerUpstream
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 0 {
		return defaultMaxPendingPerUpstream
	}
	return value
}

func DecideFair(queuePending, totalPending int64, activeQueues int, maxBacklog int64, draw float64) FairDecision {
	return DecideFairWithFloor(queuePending, totalPending, activeQueues, maxBacklog, 0, draw)
}

// DecideFairWithFloor uses the current budget for each queue's share.
// Only the total backlog ceiling takes the floor into account.
func DecideFairWithFloor(queuePending, totalPending int64, activeQueues int, maxBacklog, ceilingFloor int64, draw float64) FairDecision {
	if activeQueues < 1 {
		activeQueues = 1
	}

	// An unrepresentable projection cannot be reserved. Report the
	// existing counts instead of returning a negative backlog.
	if queuePending == math.MaxInt64 || totalPending == math.MaxInt64 {
		return FairDecision{Reason: "upstream_queue", Snapshot: QueueSnapshot{
			ActiveQueues: activeQueues, UpstreamBacklog: totalPending,
			QueueBacklog: queuePending, MaxBacklog: maxBacklog,
			AdmissionPressure: 1, RejectionProbability: 1,
		}}
	}

	projectedQueue := queuePending + 1
	projectedTotal := totalPending + 1
	snapshot := QueueSnapshot{
		ActiveQueues:    activeQueues,
		UpstreamBacklog: projectedTotal,
		QueueBacklog:    projectedQueue,
		MaxBacklog:      maxBacklog,
	}

	if maxBacklog <= 0 {
		return FairDecision{Allowed: true, Snapshot: snapshot}
	}
	if projectedTotal > maxBacklog {
		snapshot.AdmissionPressure = 1
		if withinGrace(projectedQueue, projectedTotal, activeQueues, maxBacklog, ceilingFloor) {
			return FairDecision{Allowed: true, Snapshot: snapshot}
		}
		snapshot.RejectionProbability = 1
		return FairDecision{Allowed: false, Reason: "upstream_queue", Snapshot: snapshot}
	}
	if activeQueues == 1 {
		return FairDecision{Allowed: true, Snapshot: snapshot}
	}

	start := FairStart * float64(maxBacklog)
	pressure := Clamp((float64(projectedTotal)-start)/(float64(maxBacklog)-start), 0, 1)
	snapshot.AdmissionPressure = pressure
	if projectedQueue <= maxBacklog/int64(activeQueues) {
		return FairDecision{Allowed: true, Snapshot: snapshot}
	}
	fairShare := float64(maxBacklog) / float64(activeQueues)
	// A queue at twice its fair share or more is fully in excess, so at full
	// pressure it is refused every time, before the budget fills.
	excess := Clamp((float64(projectedQueue)-fairShare)/fairShare, 0, 1)
	probability := pressure * excess

	snapshot.RejectionProbability = probability
	if probability > 0 && Clamp(draw, 0, math.Nextafter(1, 0)) < probability {
		return FairDecision{Allowed: false, Reason: "queue_fair_share", Snapshot: snapshot}
	}
	return FairDecision{Allowed: true, Snapshot: snapshot}
}

func RandomDraw() float64 {
	return rand.Float64()
}

func Clamp(value, low, high float64) float64 {
	return math.Max(low, math.Min(value, high))
}
