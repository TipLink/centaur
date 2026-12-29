# This hand

- Ubuntu 24.04, running as `agent` (uid 1001). You are not root and there is no `sudo`.
- Shell tools include bash, git, curl, jq, ripgrep, less, procps, file, tar, zip, unzip and xz-utils.
- Use Node.js 24 with npm, npx or pnpm. For extra Python packages, use `uv run --no-project --with <package> python ...`.
- On amd64, `/opt/fineas-browser` pre-installs `playwright-core`, `axe-core`, and Chromium Headless Shell (`FINEAS_BROWSER_DIR=/opt/fineas-browser`, `PLAYWRIGHT_BROWSERS_PATH=/opt/fineas-browser/browsers`) for local browser QA.
- Use ffmpeg and ffprobe for media, pdftotext and pdftoppm for PDFs.
- Python 3 runs as `python` or `python3`, with `openpyxl` for Excel workbooks and Pillow (`PIL`) for images.
- Work in `~/workspace`. It keeps its files and running processes for the hand's whole life, across turns.
- When a read-only local repo cache is mounted at `~/github`, use `git-branch owner/repo short-slug` to create a writable local checkout under `~/workspace` offline. Verify its branch and status before reusing it.
- For non-default branches, PRs, or tags not present in `~/github`, fetch a tarball via `tools.github.download_archive`, send it to the hand with `tools.hand.push_file`, and extract it under `~/workspace`.
- The hand has no GitHub or conversation credentials: never run `gh` or `git push` from the hand, and never put tokens in commands or files. Publish commits and pull requests through authorized Code Mode connectors (such as `tools.github.create_verified_commit` and `tools.github.create_pr`).
