"""Show the first distinct diagnostics without changing the original build log."""

from collections import deque
from pathlib import Path
import re
import sys

ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
ERROR = re.compile(
    r"\berror(?:\[\w+\])?:|\[ERROR\]|\b(?:fatal error|CMake Error|undefined reference|"
    r"ld: |cannot find|No space left|Killed|ninja: build stopped|command not found|"
    r"Failed to|FAILED:|Caused by:|panicked at|FAIL:|Traceback \(most recent call last\))",
    re.IGNORECASE,
)


def summarize(lines):
    """Keep at most six distinct errors, one line of context each and a short tail."""
    errors = {}
    tail = deque(maxlen=4)
    context = {}
    pending = False
    for number, line in enumerate(lines, 1):
        line = ANSI.sub("", line).strip()
        if not line:
            continue
        text = line if len(line) <= 240 else line[:158] + " … " + line[-78:]
        tail.append((number, text))
        if ERROR.search(line):
            if len(errors) < 6 and text not in errors:
                errors[text] = number
                pending = True
        elif pending:
            context.setdefault(text, number)
            pending = False
    selected = {**context, **errors}
    for number, text in tail:
        selected.setdefault(text, number)
    for text, number in sorted(selected.items(), key=lambda entry: entry[1]):
        yield f"{number}: {text}"


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: ci_failure_summary.py LOG")
    with Path(sys.argv[1]).open(encoding="utf-8", errors="replace") as source:
        print("\n".join(summarize(source)) or "No diagnostic output")
