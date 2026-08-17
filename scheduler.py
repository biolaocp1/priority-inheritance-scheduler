
from dataclasses import dataclass,asdict
from collections import defaultdict
from typing import Optional

@dataclass
class Job:
    job_id:str
    tenant:str
    base_priority:int
    total_work:int
    required_resource:Optional[str]=None
    checkpointable:bool=True
    submitted_tick:int=0
    progress:int=0
    state:str="QUEUED"
    inherited_priority:int=0
    last_run_tick:int=-1
    preemptions:int=0
    checkpoints:int=0
    @property
    def effective_priority(self):
        return max(self.base_priority,self.inherited_priority)

@dataclass
class Resource:
    name:str
    holder:Optional[str]=None

class Scheduler:
    def __init__(self,quantum=1,aging_interval=5):
        self.jobs={};self.resources={};self.tick=0;self.quantum=quantum
        self.aging_interval=aging_interval;self.tenant_vruntime=defaultdict(float)
        self.events=[];self.running=None
    def add_resource(self,name): self.resources.setdefault(name,Resource(name))
    def submit(self,j):
        self.jobs[j.job_id]=j
        if j.required_resource:self.add_resource(j.required_resource)
        self.events.append({"tick":self.tick,"event":"submit","job":j.job_id,"tenant":j.tenant})
    def age_boost(self,j):
        anchor=max(j.submitted_tick,j.last_run_tick+1)
        return max(0,self.tick-anchor)//self.aging_interval
    def priority(self,j): return j.effective_priority+self.age_boost(j)
    def recompute_inheritance(self):
        for j in self.jobs.values():j.inherited_priority=0
        changed=True
        while changed:
            changed=False
            for w in self.jobs.values():
                if w.state not in ("QUEUED","PREEMPTED"):continue
                if not w.required_resource:continue
                h=self.resources[w.required_resource].holder
                if h and h!=w.job_id:
                    holder=self.jobs[h]; wanted=self.priority(w)
                    if wanted>holder.inherited_priority:
                        holder.inherited_priority=wanted;changed=True
    def runnable(self,j):
        if j.state not in ("QUEUED","PREEMPTED"):return False
        if not j.required_resource:return True
        return self.resources[j.required_resource].holder in (None,j.job_id)
    def select_next(self):
        self.recompute_inheritance()
        cand=[j for j in self.jobs.values() if self.runnable(j)]
        if not cand:return None
        p=max(self.priority(j) for j in cand)
        cand=[j for j in cand if self.priority(j)==p]
        cand.sort(key=lambda j:(self.tenant_vruntime[j.tenant],j.submitted_tick,j.job_id))
        return cand[0]
    def checkpoint(self,j):
        if not j.checkpointable:return False
        j.checkpoints+=1
        self.events.append({"tick":self.tick,"event":"checkpoint","job":j.job_id,"progress":j.progress})
        return True
    def force_running(self,job_id):
        j=self.jobs[job_id]
        j.state="RUNNING";self.running=job_id
        self.events.append({"tick":self.tick,"event":"resume_running","job":job_id,"progress":j.progress})
    def maybe_preempt_running(self,nxt):
        if not self.running or nxt is None:return False
        cur=self.jobs[self.running]
        if cur.state!="RUNNING" or nxt.job_id==cur.job_id:return False
        if self.priority(nxt)<=self.priority(cur):return False
        if nxt.required_resource and cur.required_resource==nxt.required_resource:return False
        if not self.checkpoint(cur):return False
        cur.state="PREEMPTED";cur.preemptions+=1
        self.events.append({"tick":self.tick,"event":"preempt","job":cur.job_id,"by":nxt.job_id,"saved_progress":cur.progress})
        self.running=None
        return True
    def acquire(self,j):
        if not j.required_resource:return True
        r=self.resources[j.required_resource]
        if r.holder is None:
            r.holder=j.job_id
            self.events.append({"tick":self.tick,"event":"acquire","job":j.job_id,"resource":r.name})
        return r.holder==j.job_id
    def release(self,j):
        if j.required_resource:
            r=self.resources[j.required_resource]
            if r.holder==j.job_id:
                r.holder=None
                self.events.append({"tick":self.tick,"event":"release","job":j.job_id,"resource":r.name})
    def execute_quantum(self,j):
        if not self.acquire(j):return
        j.state="RUNNING";self.running=j.job_id
        before=j.progress;j.progress=min(j.total_work,j.progress+self.quantum);j.last_run_tick=self.tick
        self.tenant_vruntime[j.tenant]+=self.quantum/max(1,j.effective_priority)
        self.events.append({"tick":self.tick,"event":"run","job":j.job_id,"tenant":j.tenant,
                            "priority":j.effective_priority,"progress_before":before,"progress_after":j.progress})
        if j.progress>=j.total_work:
            j.state="DONE";self.release(j);self.events.append({"tick":self.tick,"event":"done","job":j.job_id});self.running=None
        else:
            # cooperative quantum boundary for ordinary fair-share scheduling
            j.state="QUEUED";self.running=None
    def step(self):
        nxt=self.select_next()
        self.maybe_preempt_running(nxt)
        if self.running:
            cur=self.jobs[self.running]
            self.execute_quantum(cur)
        elif nxt:
            self.execute_quantum(nxt)
        else:self.events.append({"tick":self.tick,"event":"idle"})
        self.tick+=1
    def run_until_done(self,max_ticks=10000):
        for _ in range(max_ticks):
            if all(j.state=="DONE" for j in self.jobs.values()):return True
            self.step()
        return False

def inversion_demo():
    s=Scheduler(1,4);s.add_resource("gpu0")
    low=Job("low-holder","tenant-low",1,4,"gpu0",True,0);s.submit(low);s.step()
    high=Job("high-waiter","tenant-high",10,1,"gpu0",True,s.tick)
    med=Job("medium-cpu","tenant-med",5,8,None,True,s.tick);s.submit(high);s.submit(med)
    s.run_until_done()
    return {
      "low_inherited_seen":any(e["event"]=="run" and e["job"]=="low-holder" and e["priority"]>=10 for e in s.events),
      "high_done_tick":next(e["tick"] for e in s.events if e["event"]=="done" and e["job"]=="high-waiter"),
      "medium_first_run_tick":next(e["tick"] for e in s.events if e["event"]=="run" and e["job"]=="medium-cpu"),
      "events":s.events}

def fairshare_demo():
    s=Scheduler(1,100)
    for i in range(6):
        s.submit(Job(f"a{i}","A",5,3,submitted_tick=0));s.submit(Job(f"b{i}","B",5,3,submitted_tick=0))
    s.run_until_done();counts=defaultdict(int);first=[]
    for e in s.events:
        if e["event"]=="run":
            counts[e["tenant"]]+=1
            if len(first)<24:first.append(e["tenant"])
    return {"run_counts":dict(counts),"first24":first}

def preemption_demo():
    s=Scheduler(1,10)
    low=Job("batch","tenant-a",2,6,None,True,0);s.submit(low)
    s.step();s.step()  # two durable units of work completed
    saved_before=low.progress
    # Model the job actively executing its next slice when urgent work arrives.
    s.force_running("batch")
    high=Job("urgent","tenant-b",9,2,None,True,s.tick);s.submit(high)
    s.step()
    preempt_event=next(e for e in s.events if e["event"]=="preempt")
    checkpoint_event=next(e for e in s.events if e["event"]=="checkpoint")
    s.run_until_done()
    return {"saved_before":saved_before,"saved_progress":preempt_event["saved_progress"],
            "checkpoint_progress":checkpoint_event["progress"],"batch_progress_final":low.progress,
            "batch_preemptions":low.preemptions,"batch_checkpoints":low.checkpoints,
            "urgent_done":high.state=="DONE","events":s.events}

def adversarial_demo():
    s=Scheduler(1,3);victim=Job("victim","victim",3,5,None,True,0);s.submit(victim)
    for t in range(40):
        s.submit(Job(f"atk-{t}","attacker",3,1,None,True,s.tick));s.step()
    s.run_until_done(500)
    vr=[e["tick"] for e in s.events if e["event"]=="run" and e["job"]=="victim"]
    return {"victim_done":victim.state=="DONE","victim_run_ticks":vr,
            "victim_finish_tick":next(e["tick"] for e in s.events if e["event"]=="done" and e["job"]=="victim")}
