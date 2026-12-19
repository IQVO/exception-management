# Mutation testing

gremlins v0.6.0 (`.gremlins.yaml`: workers 1, timeout-coefficient 30, thresholds efficacy 99 and mutant-coverage 99 as
plain numbers; gremlins fails when the measured value is `<=` the threshold). The fleet rule is
`.claude/rules/fleet/property-and-fuzz-testing.md` section 4.

## What runs where

| Where | Command | Packages |
|---|---|---|
| CI `mutation-fast` (every push and PR, blocking, timeout 30 min, `ulimit -v 4000000`) | `make mutation` | each of `MUTATION_FAST_PKGS`, one `gremlins unleash` per package, stops at the first one below the gate |
| CI `mutation` (weekly + manual, `ulimit -v 4000000`) | `gremlins unleash ./internal/domain` | the whole domain layer at once |
| local | `make mutation` / `make mutation-full` | same as CI |

`MUTATION_FAST_PKGS` in the Makefile is the only list: `./internal/domain/exceptioncase ./internal/domain/exceptionpolicy
./internal/domain/shared`, i.e. both class-A aggregates (PBT.md "Model-based coverage") plus `shared`. Before this
change the CI job carried its own copy of the list in a shell loop; it now calls `make mutation`, so the two cannot
drift. The `ulimit -v` cap (also on the weekly job and the `drift` coverage-quality step) turns a runaway mutant (an
unbounded append loop) into a KILLED mutant instead of an exhausted runner; macOS refuses `ulimit -v`, so a local run
would report such a mutant TIMED OUT instead. None appeared in the measurements below.

## Measurements (cold test cache: `go clean -testcache`, private GOCACHE, macOS arm64)

| Package | Before (origin/develop) | After (this branch) |
|---|---|---|
| `internal/domain/exceptioncase` | 59 killed / 0 lived / 0 not covered: efficacy 100.00%, mutant-coverage 100.00% | 59 / 0 / 0: 100.00%, 100.00% |
| `internal/domain/exceptionpolicy` | 29 / 0 / 0: 100.00%, 100.00% | 29 / 0 / 0: 100.00%, 100.00% |
| `internal/domain/shared` | 49 / 0 / 0: 100.00%, 100.00% | 49 / 0 / 0: 100.00%, 100.00% |

Every package already passed the gate, so no threshold changed and no package is left out of the loop. The new model
tests (`TestCaseStateMachineProp`, `TestPolicyChainModelProp`, their coverage twins) run inside gremlins' test command
(no build tags) at rapid's default 100 checks; the coverage twins are stable at that depth (300 runs each, 0 misses),
so gremlins' coverage pass cannot flake on them.

## Equivalent mutants

None: no LIVED and no NOT COVERED mutant in any domain package.

## Hand mutations beyond gremlins

gremlins only mutates operators. The model tests were also checked against 21 hand-written semantic mutants (wrong
error, lost event field, rewritten history, wrong zone, a replayed key applied twice); all were killed. The list is
in PBT.md, "Hand mutations".
