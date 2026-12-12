# This hand

- Ubuntu 24.04, running as `agent` (uid 1001). You are not root and there is no `sudo`.
- Installed: bash, git, gh, curl, jq, ripgrep, less, procps, tar, unzip, xz-utils.
- Python 3 runs as `python3`, with `openpyxl` for Excel workbooks and Pillow (`PIL`) for images.
- Work in `~/workspace`. It keeps its files and running processes for the hand's whole life, across turns.
- Git uses HTTPS, and the hand's proxy adds credentials on the wire. Never put tokens in commands or files.

Images built `FROM centaur-hand` add a section below describing what they install.
