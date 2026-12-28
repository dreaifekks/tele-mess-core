"""Check only incoming commits, including commits behind a merge."""

import re
import subprocess
import sys


assistant = re.compile(
    r"(?:Claude(?: Code| (?:Opus|Sonnet|Haiku)(?: [0-9.]+)?)?"
    r"|(?:OpenAI )?Codex(?: CLI)?|(?:Google )?Gemini(?: CLI| Code Assist)?"
    r"|(?:Google )?Antigravity)(?:\[bot\])?",
    re.IGNORECASE,
)


def check(base, tip):
    # Use raw author and committer fields and Git's trailer parser. Mentions
    # in a subject or an explanation are legitimate. Keep addresses out of CI.
    fmt = "%h%x00%an%x00%cn%x00%(trailers:key=Co-authored-by,valueonly,unfold,separator=%x00)"
    log = subprocess.check_output(
        ["git", "log", "--format=" + fmt, "--end-of-options", base + ".." + tip, "--"],
        text=True,
    )
    rejected = False
    for line in log.splitlines():
        sha, author, committer, *trailers = line.split("\0")
        for field, names in (("author", [author]), ("committer", [committer]), ("co-author", trailers)):
            if any(assistant.fullmatch(name.partition("<")[0].strip()) for name in names):
                print(f"{sha}: assistant {field} attribution", file=sys.stderr)
                rejected = True
    return int(rejected)


if __name__ == "__main__":
    sys.exit(check(*sys.argv[1:]))
