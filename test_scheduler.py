
from scheduler import Scheduler,Job,inversion_demo,fairshare_demo,preemption_demo,adversarial_demo
def test_inheritance_boost(): assert inversion_demo()["low_inherited_seen"]
def test_waiter_beats_medium(): 
    r=inversion_demo();assert r["high_done_tick"]<r["medium_first_run_tick"]
def test_fair_share_balanced():
    r=fairshare_demo();assert abs(r["run_counts"]["A"]-r["run_counts"]["B"])<=1
def test_fair_share_interleaves():
    x=fairshare_demo()["first24"];assert x.count("A")>=10 and x.count("B")>=10
def test_preempt_checkpoint_first():
    r=preemption_demo();assert r["batch_preemptions"]==1 and r["batch_checkpoints"]==1
def test_preempt_saved_progress_exact():
    r=preemption_demo();assert r["saved_progress"]==r["saved_before"]==r["checkpoint_progress"]
def test_resume_no_progress_loss():
    r=preemption_demo();assert r["batch_progress_final"]==6 and r["urgent_done"]
def test_adversarial_no_starvation():
    r=adversarial_demo();assert r["victim_done"] and len(r["victim_run_ticks"])==5
def test_aging_boost():
    s=Scheduler(aging_interval=2);j=Job("j","t",1,1,submitted_tick=0);s.submit(j);s.tick=6;assert s.priority(j)>=4
def test_same_resource_holder_not_preempted():
    s=Scheduler();s.add_resource("r");low=Job("low","L",1,3,"r");s.submit(low);s.step()
    s.force_running("low");high=Job("high","H",10,1,"r",submitted_tick=s.tick);s.submit(high);s.step()
    assert not any(e["event"]=="preempt" and e["job"]=="low" for e in s.events)
def test_deterministic_tie():
    s=Scheduler();s.submit(Job("a","T",5,1));s.submit(Job("b","T",5,1));s.step()
    assert next(e["job"] for e in s.events if e["event"]=="run")=="a"
