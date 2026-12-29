# Fair admission after budget changes

[FairAdmission.lean](FairAdmission.lean) models the integer policy in
[admission/fair.go](../internal/admission/fair.go). A budget of zero means
unlimited. If a target enables a limit of 4 with 15 jobs already held,
the ceiling for small queues is 18 jobs (15 plus a quarter, rounded down).
Above the budget, admission requires multiple active queues. The incoming
job must keep its queue within its share of the new budget of 4.

Lean checks that a repeated header keeps the floor, a cut below the backlog
sets it to the held count, a changed limit covering all work clears it, and
a partial raise can only reduce or preserve it. Each further cut uses the
backlog at that cut. The 25% bound applies separately to each such budget.

For projected counts above a positive budget, Lean proves the Go comparisons
equivalent to the exact share and 125% inequalities, and shows that the
subtraction fits a signed 64-bit integer for nonnegative int64 inputs.
Go rejects counts that cannot be incremented before applying that rule.

## Run locally

With Go and [Elan](https://github.com/leanprover/elan) installed, run from
this directory in Bash.

```bash
set -o pipefail
lake build
lake env lean --run Cases.lean | go run check.go
```

The model is handwritten. The second command runs Go against selected
Lean cases, including counts above the exact integer range of binary64
and near the int64 limit. It checks agreement on those inputs only.
The proofs exclude concurrent updates, the worker's separate clearing of
the floor on drain, and the probabilistic decision within budget.
