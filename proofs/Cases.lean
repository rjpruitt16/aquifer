import FairAdmission

open FairAdmission

def main : IO Unit := do
  let largest : Nat := 2^63 - 1
  let values : List Nat := [0, 1, 3, 4, 15, 18, 2^53 + 3, largest]
  for old in values do
    for budget in values do
      for held in values do
        for floor in values do
          IO.println s!"floor {old} {budget} {held} {floor} {nextFloor old budget held floor}"
  for budget in values do
    if budget == 0 then continue
    for floor in values do
      let base := max budget floor
      let cap := min largest (base + base / 4)
      for active in [1, 2, 3, 7] do
        let share := budget / active
        for queue in [1, share, share + 1] do
          for total in [budget + 1, cap, cap + 1] do
            if total <= budget || total > largest || queue == 0 || queue > total then continue
            let allow := withinGrace queue total active budget floor
            IO.println s!"grace {queue} {total} {active} {budget} {floor} {allow}"
