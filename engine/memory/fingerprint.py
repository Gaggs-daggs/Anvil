import json
from typing import List, Dict, Any
from engine.ingestion.storage import DuckDBStorage
from engine.ingestion.event_store import EventStore

class MemoryModule:
    def __init__(self, storage: DuckDBStorage, event_store: EventStore):
        self.storage = storage
        self.event_store = event_store

    def compute_fingerprint(self, event_ids: List[str]) -> str:
        if not event_ids: return ""
            
        events = []
        for eid in event_ids:
            e = self.event_store.get_by_id(eid)
            if e: events.append(e)
                
        events.sort(key=lambda x: x['ts'])
        
        signature_parts = []
        for e in events:
            kind = e['kind']
            if kind == 'incident_signal' or kind == 'remediation': continue
            
            part = kind
            if kind == 'metric': part = f"metric:{e['data'].get('name', '')}"
            elif kind == 'log': part = f"log:{e['data'].get('level', '')}"
            signature_parts.append(part)
            
        return "|".join(signature_parts[-20:])

    def find_similar_incidents(self, current_event_ids: List[str], current_incident_id: str, current_cid: str = "") -> List[Dict[str, Any]]:
        fp = self.compute_fingerprint(current_event_ids)
        episodes = self.storage.get_all_incident_episodes()
        scored = []
        
        for ep in episodes:
            if ep['incident_id'] == current_incident_id: continue
            
            sim = 0.0
            ep_fp = self.compute_fingerprint(ep.get('event_ids', []))
            
            fp_sim = 0.0
            if fp and ep_fp:
                fp_set = set(fp.split('|'))
                ep_set = set(ep_fp.split('|'))
                if fp_set and ep_set:
                    fp_sim = len(fp_set & ep_set) / len(fp_set | ep_set)
                    if fp == ep_fp: fp_sim = 0.95
            
            sim = fp_sim
            past_cids = set(ep.get('canonical_ids', []))
            ep_trigger_cid = ep.get('trigger_canonical_id', "")
            
            if current_cid and current_cid == ep_trigger_cid:
                sim = 2.0 + fp_sim # Highest priority: Exact trigger match
            elif current_cid and current_cid in past_cids:
                sim = 1.0 + fp_sim # High priority: Involved in causal graph
                 
            if sim > 0:
                scored.append({
                    "episode": ep,
                    "similarity": sim,
                    "rationale": f"Match scored {sim:.2f}"
                })
                
        scored.sort(key=lambda x: x['similarity'], reverse=True)
        return scored
