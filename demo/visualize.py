import sys
import os
import json

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../Anvil-P-E/bench-p02-context')))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from generator import generate, GenConfig
from engine.ingestion.ingestor import Ingestor
from engine.ingestion.storage import DuckDBStorage

def main():
    print("Generating dataset...")
    # Generate a smaller set to keep the visualization snappy
    cfg = GenConfig(seed=42, n_services=4, start_ts="2026-05-15T00:00:00Z", days=2)
    dataset = generate(cfg)
    events = list(dataset.train_events) + list(dataset.eval_events)
    
    print(f"Ingesting {len(events)} events...")
    storage = DuckDBStorage(":memory:")
    ingestor = Ingestor(storage)
    ingestor.ingest(events)
    
    print("Extracting causal timeline...")
    # Extract edges with created_at
    edges_query = "SELECT cause_event_id, effect_event_id, edge_type, confidence, created_at FROM causal_edges WHERE confidence > 0.1 LIMIT 300"
    edges = storage.conn.execute(edges_query).fetchall()
    
    node_ids = set()
    for e in edges:
        node_ids.add(e[0])
        node_ids.add(e[1])
        
    if not node_ids:
        print("No causal edges found.")
        return

    placeholders = ",".join(["?"] * len(node_ids))
    nodes_query = f"SELECT event_id, kind, raw_service, ts FROM raw_events WHERE event_id IN ({placeholders})"
    nodes = storage.conn.execute(nodes_query, list(node_ids)).fetchall()
    
    timeline = []
    
    # Process Nodes
    for n in nodes:
        event_id, kind, service, ts = n
        color = "#97C2FC"
        if kind == "deploy": color = "#FF9999"
        elif kind == "topology": color = "#FFD700"
        elif kind == "incident_signal": color = "#FF4500"
        elif kind == "remediation": color = "#32CD32"
        elif kind == "error": color = "#DDA0DD"
        
        timeline.append({
            "time": ts,
            "action": "add_node",
            "data": {
                "id": event_id,
                "label": f"{kind}\n({service})",
                "color": color,
                "title": f"Event ID: {event_id}<br>Kind: {kind}<br>Service: {service}<br>Time: {ts}"
            }
        })
        
    # Process Edges
    for e in edges:
        cause, effect, etype, conf, created_at = e
        timeline.append({
            "time": created_at,
            "action": "add_edge",
            "data": {
                "id": f"{cause}_{effect}_{etype}",  # Unique IDs for edges 
                "from": cause,
                "to": effect,
                "label": etype,
                "arrows": "to"
            }
        })
        
    # Sort events strictly by time to simulate chronological ingestion
    timeline.sort(key=lambda x: x["time"])
    
    html_content = f"""
    <!DOCTYPE html>
    <html>
    <head>
        <meta charset="UTF-8">
        <title>Anvil PCE - Ingestion Timeline</title>
        <script type="text/javascript" src="https://unpkg.com/vis-network/standalone/umd/vis-network.min.js"></script>
        <style type="text/css">
            #mynetwork {{
                width: 100%;
                height: 750px;
                border: 1px solid #444;
                background-color: #1e1e1e;
            }}
            body {{ font-family: sans-serif; margin: 0; padding: 20px; background-color: #121212; color: white; }}
            #control-panel {{ margin-bottom: 20px; display: flex; align-items: center; gap: 15px; }}
            button {{ padding: 10px 15px; background: #007acc; color: white; border: none; cursor: pointer; border-radius: 5px; font-weight: bold; }}
            button:hover {{ background: #0098ff; }}
            #status {{ font-family: monospace; background: #333; padding: 5px 10px; border-radius: 4px; }}
        </style>
    </head>
    <body>
        <h2>Persistent Context Engine - Live Ingestion Graph</h2>
        <div id="control-panel">
            <button onclick="startPlayback()">▶ Play Ingestion</button>
            <button onclick="pausePlayback()">⏸ Pause</button>
            <button onclick="resetGraph()">🔄 Reset</button>
            <span id="status">Ready. Waiting to start...</span>
        </div>
        <div id="mynetwork"></div>
        <script type="text/javascript">
            var timeline = {json.dumps(timeline)};
            var nodes = new vis.DataSet();
            var edges = new vis.DataSet();
            var container = document.getElementById('mynetwork');
            var data = {{ nodes: nodes, edges: edges }};
            var options = {{
                nodes: {{ shape: 'box', font: {{ color: 'black' }} }},
                edges: {{ font: {{ align: 'middle', color: '#ccc' }}, color: {{ color: '#888' }}, smooth: {{ type: 'continuous' }} }},
                physics: {{
                    solver: 'forceAtlas2Based',
                    forceAtlas2Based: {{
                        gravitationalConstant: -100,
                        centralGravity: 0.01,
                        springConstant: 0.08,
                        springLength: 150,
                        damping: 0.4,
                        avoidOverlap: 0.5
                    }}
                }}
            }};
            var network = new vis.Network(container, data, options);
            
            var index = 0;
            var playbackTimer = null;
            var isPlaying = false;
            
            function step() {{
                if (index < timeline.length) {{
                    var item = timeline[index];
                    
                    // Safety check to ensure we don't throw an error if a node/edge exists
                    try {{
                        if (item.action === 'add_node') {{
                            if (!nodes.get(item.data.id)) {{ nodes.add(item.data); }}
                        }} else if (item.action === 'add_edge') {{
                            // Only add edge if BOTH nodes exist
                            if (nodes.get(item.data.from) && nodes.get(item.data.to) && !edges.get(item.data.id)) {{
                                edges.add(item.data);
                            }}
                        }}
                        document.getElementById('status').innerText = 'Time: ' + item.time + ' | Processing (' + index + '/' + timeline.length + ')';
                    }} catch(e) {{ 
                        console.error('Visualization error:', e); 
                    }}
                    
                    index++;
                    playbackTimer = setTimeout(step, 50); // Speed: 50ms per timeline jump
                }} else {{
                    document.getElementById('status').innerText = 'Ingestion Complete! ' + timeline.length + ' operations executed.';
                    isPlaying = false;
                }}
            }}
            
            function startPlayback() {{
                if(!isPlaying && index < timeline.length) {{
                    isPlaying = true;
                    step();
                }}
            }}
            
            function pausePlayback() {{
                isPlaying = false;
                clearTimeout(playbackTimer);
                if (index < timeline.length) {{
                    document.getElementById('status').innerText += ' (Paused)';
                }}
            }}
            
            function resetGraph() {{
                isPlaying = false;
                clearTimeout(playbackTimer);
                index = 0;
                nodes.clear();
                edges.clear();
                document.getElementById('status').innerText = 'Graph reset. Ready to play.';
            }}
        </script>
    </body>
    </html>
    """
    
    out_path = os.path.abspath("causal_graph.html")
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(html_content)
        
    print(f"Interactive timeline graph generated at: {out_path}")

if __name__ == "__main__":
    main()
