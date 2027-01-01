"""An actual old code assertion failure, not arbitrary compile/network failure."""
import re
import sys
from pathlib import Path

CASES=(
    ("actual_concrete_native_advanced_log_order_rejects_descending_append",
     "assertionfailed:store.append(descending,IOFlushed::signal(tx)).await.is_err()"),
    ("actual_concrete_native_advanced_log_order_quarantines_descending_reopen",
     "assertionfailed:StoreAdapter::<MetaConfig,_>::open(invalid.clone(),codec,limits,permits).await.is_err()"),
)
def verify(text):
    normalized="".join(text.split())
    for name,assertion in CASES:
        pattern=re.compile(r"^test (?:[A-Za-z_][A-Za-z0-9_]*::)*"+name+r" \.\.\. (.+)$",re.M)
        if pattern.findall(text)!=["FAILED"]:
            raise ValueError("old actual test did not fail exactly once: "+name)
        if assertion not in normalized:
            raise ValueError("old test failed for unrelated reason: "+name)
    statuses=re.findall(r"^test result: (.+)$",text,re.M)
    if len(statuses)!=1 or not re.fullmatch(r"FAILED\. 0 passed; 2 failed; 0 ignored; 0 measured; \d+ filtered out; finished in .+",statuses[0]):
        raise ValueError("old actual test result was not exactly the two expected assertion failures")
    print("actual pre-fix native advanced LogId regressions: 2/2 expected RED assertions (no compile/skip substitution)")

if __name__=="__main__":
    verify(Path(sys.argv[1]).read_text())
