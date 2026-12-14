# This hand

- Ubuntu 24.04, running as `agent` (uid 1001). You are not root and there is no `sudo`.
- Shell tools include bash, git, gh, curl, jq, ripgrep, less, procps, file, tar, zip, unzip and xz-utils.
- Use Node.js 24 with npm, npx or pnpm. For extra Python packages, use `uv run --no-project --with <package> python ...`.
- Use ffmpeg and ffprobe for media, pdftotext and pdftoppm for PDFs.
- Python 3 runs as `python3`, with `openpyxl` for Excel workbooks and Pillow (`PIL`) for images.
- Work in `~/workspace`. It keeps its files and running processes for the hand's whole life, across turns.
- For edits, `git-branch owner/repo short-slug` prints a writable checkout under the workspace. Verify its branch and status before reusing it.
- For authorized publication, `git-commit-verified -m "message"` publishes staged changes to GitHub. Check its receipt before retrying.
- Git uses HTTPS. Access depends on the hand's proxy grants. Never put tokens in commands or files.

Images built `FROM centaur-hand` add a section below describing what they install.
