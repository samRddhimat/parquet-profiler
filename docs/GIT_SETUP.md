# Moving this project to GitHub

## Option A: GitHub website + git

1. Create an empty repo at https://github.com/new (name it `parquet-profiler`, and do **not**
   add a README, .gitignore or license, since the project already has them).
2. In a terminal, from the unzipped `parquet-profiler` folder:

```bash
git init
git checkout -b main          # works on every Git version (older Git has no "git init -b")
git add .
git commit -m "Initial commit: Parquet Profiler prototype"
git remote add origin https://github.com/<your-user>/parquet-profiler.git
git push -u origin main
```

## Option B: GitHub CLI (one step)

```bash
git init && git checkout -b main && git add . && git commit -m "Initial commit: Parquet Profiler prototype"
gh auth login                       # once
gh repo create parquet-profiler --private --source=. --remote=origin --push
```

`data/` and `*.parquet` are in `.gitignore`, so sample data is not committed.
Regenerate it with `python scripts/make_sample.py`.

## Committing later changes

After you copy updated files into the folder:

```bash
git status                    # lists the changed (modified) and new (untracked) files
git add .                     # stage all of them
git commit -m "Describe the change"
git push
```
