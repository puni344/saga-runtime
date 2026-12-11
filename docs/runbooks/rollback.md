# Saga Runtime — Safe Rollback Runbook

Never use destructive history-rewriting commands (`git checkout -B`, `git reset --hard`, or deleting branches/tags) without first preserving the current upgrade commit on a named branch or tag.

## 1. Preserve Current State Before Rolling Back

```powershell
git branch backup/pre-rollback HEAD
git tag -f rollback-checkpoint HEAD
```

## 2. Non-Destructive Inspection in a Separate Git Worktree

Inspect or run tests from an earlier baseline or tag without altering the active working tree:

```powershell
git worktree add ..\saga-runtime-baseline s1-checkpoint
# ... run checks in ..\saga-runtime-baseline ...
git worktree remove ..\saga-runtime-baseline
```

## 3. Recovering via Dedicated Rollback Branch or Git Revert

Option A — Revert a specific commit cleanly while keeping full Git history:

```powershell
git checkout -b rollback/saga-revert
git revert <commit-sha>
```

Option B — Branch back to the verified baseline or S1 checkpoint for comparison/hotfix without touching `upgrade/production-readiness`:

```powershell
git checkout -b hotfix/from-s1-checkpoint s1-checkpoint
```
