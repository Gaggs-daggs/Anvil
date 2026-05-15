from typing import Literal, Dict, Any, List
from engine.ingestion.ingestor import Ingestor
from engine.memory.fingerprint import MemoryModule

class ContextCompiler:
    def __init__(self, ingestor: Ingestor):
        self.ingestor = ingestor
        self.memory = MemoryModule(ingestor.get_storage(), ingestor.get_event_store())
        
    def build_context(self, signal: Dict[str, Any], mode: Literal["fast", "deep"] = "fast") -> Dict[str, Any]:
        incident_id = signal["incident_id"]
        svc = signal.get("service", "")
        ts = signal["ts"]
        
        cid = self.ingestor.get_identity().resolve(svc, ts)
        
        episode = self.ingestor._active_incidents.get(incident_id)
        current_event_ids = episode['event_ids'] if episode else []
        
        similar_scored = self.memory.find_similar_incidents(current_event_ids, incident_id, cid)
        
        matches = []
        for s in similar_scored[:5]:
            matches.append({
                "incident_id": s["episode"]["incident_id"],
                "similarity": s["similarity"],
                "rationale": s["rationale"]
            })
            
        suggestions = []
        for s in similar_scored[:5]:
            ep = s["episode"]
            if ep.get("remediation_action"):
                # Always safely map the remediation target to what its current alias is
                target = ep.get("remediation_target", "")
                if target:
                    # Resolve to canonical first
                    target_cid = self.ingestor.get_identity().resolve(target, ts)
                    current_name = self.ingestor.get_identity().get_current_name(target_cid) or target
                else:
                    current_name = svc
                    
                suggestions.append({
                    "action": ep["remediation_action"],
                    "target": current_name,
                    "historical_outcome": ep.get("remediation_outcome", "unknown"),
                    "confidence": s["similarity"] * ep.get("remediation_confidence", 0.5)
                })
                
        seen = set()
        dedup_suggestions = []
        for sug in suggestions:
            key = (sug["action"], sug["target"])
            if key not in seen:
                seen.add(key)
                dedup_suggestions.append(sug)
                
        recent_norm = self.ingestor.get_event_store().get_recent_for_service(cid, limit=50)
        related_events = [n["data"] for n in recent_norm]
        
        causal_chain = []
        if episode and episode.get('causal_chain_ids'):
            chain_ids = episode['causal_chain_ids']
            placeholders = ",".join(["?"] * len(chain_ids))
            query = f"SELECT cause_event_id, effect_event_id, evidence, confidence FROM causal_edges WHERE edge_id IN ({placeholders})"
            edges = self.ingestor.get_storage().conn.execute(query, chain_ids).fetchall()
            for edge in edges:
                 cause_id, effect_id, evidence, conf = edge
                 causal_chain.append({
                     "cause_event_id": cause_id,
                     "effect_event_id": effect_id,
                     "evidence": evidence,
                     "confidence": conf
                 })
                 
        return {
            "related_events": related_events,
            "causal_chain": causal_chain,
            "similar_past_incidents": matches,
            "suggested_remediations": dedup_suggestions,
            "confidence": 0.8 if matches else 0.4,
            "explain": "Compiled with precise Jaccard behavioral fingerprinting and causal traversal."
        }
