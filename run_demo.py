
import json
from pathlib import Path
from scheduler import inversion_demo,fairshare_demo,preemption_demo,adversarial_demo
out=Path("diagnostic_output");out.mkdir(exist_ok=True)
r={"priority_inheritance":inversion_demo(),"fair_share":fairshare_demo(),
   "safe_preemption":preemption_demo(),"adversarial_starvation":adversarial_demo()}
(out/"scheduler_report.json").write_text(json.dumps(r,indent=2))
print(json.dumps({
"priority_inheritance":{k:r["priority_inheritance"][k] for k in ("low_inherited_seen","high_done_tick","medium_first_run_tick")},
"fair_share":r["fair_share"],
"safe_preemption":{k:r["safe_preemption"][k] for k in ("saved_before","saved_progress","checkpoint_progress","batch_preemptions","batch_checkpoints","batch_progress_final")},
"adversarial_starvation":r["adversarial_starvation"]},indent=2))
