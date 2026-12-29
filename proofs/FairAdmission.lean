-- Copyright 2026 Rahmi Pruitt
-- SPDX-License-Identifier: Apache-2.0

namespace FairAdmission

/-- Zero represents unlimited capacity. A repeated header leaves the floor
    alone. The reservation path separately clears it when the backlog drains. -/
def nextFloor (old budget held floor : Nat) : Nat :=
  if budget = old then floor
  else if budget = 0 ∨ held ≤ budget then 0
  else if old = 0 ∨ budget < old then held
  else min floor held

variable {old budget held floor : Nat}

theorem repeated : nextFloor old old held floor = floor := by
  simp [nextFloor]

theorem tightening (enabled : 0 < budget) (above : budget < held)
    (cut : old = 0 ∨ budget < old) : nextFloor old budget held floor = held := by
  unfold nextFloor
  repeat' split
  all_goals omega

theorem covered (changed : old ≠ budget) (fits : budget = 0 ∨ held ≤ budget) :
    nextFloor old budget held floor = 0 := by
  simp [nextFloor, Ne.symm changed, fits]

theorem partialRaise (finite : 0 < old) (raise : old < budget) (above : budget < held) :
    nextFloor old budget held floor = min floor held := by
  unfold nextFloor
  repeat' split
  all_goals omega

/-- Projected counts, with a positive budget and total above budget.
    As in Go, the floor affects only the ceiling. -/
def withinGrace (queue total active budget floor : Nat) : Bool :=
  let base := max budget floor
  decide (active > 1 ∧ queue ≤ budget / active ∧
    (total : Int) - (base : Int) ≤ ((base / 4 : Nat) : Int))

theorem exactBounds (queue total active budget floor : Nat) :
    withinGrace queue total active budget floor = true ↔
      active > 1 ∧ queue * active ≤ budget ∧ 4 * total ≤ 5 * max budget floor := by
  simp only [withinGrace, decide_eq_true_eq]
  by_cases many : 1 < active
  · rw [Nat.le_div_iff_mul_le (by omega : 0 < active)]
    omega
  · simp [many]

theorem differenceFits (total base : Nat)
    (t : total ≤ 9223372036854775807) (b : base ≤ 9223372036854775807) :
    -9223372036854775808 ≤ (total : Int) - base ∧
    (total : Int) - base ≤ 9223372036854775807 := by
  omega

end FairAdmission
