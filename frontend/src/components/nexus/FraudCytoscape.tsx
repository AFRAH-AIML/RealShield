"use client";

import cytoscape, { type Core, type ElementDefinition } from "cytoscape";
import { useEffect, useRef } from "react";

type Props = {
  assessments: Record<string, unknown>[];
  incidents: Record<string, unknown>[];
};

/**
 * Force-directed view of users ↔ transactions ↔ devices and users ↔ incidents.
 * Data comes from live Kafka assessments (not Neo4j round-trips).
 */
export function FraudCytoscape({ assessments, incidents }: Props) {
  const host = useRef<HTMLDivElement>(null);
  const cyRef = useRef<Core | null>(null);

  useEffect(() => {
    if (!host.current) return;
    const cy = cytoscape({
      container: host.current,
      elements: [],
      style: [
        {
          selector: "node",
          style: {
            "background-color": "#38bdf8",
            label: "data(label)",
            color: "#e2e8f0",
            "font-size": "11px",
            "font-weight": "bold",
            "text-wrap": "ellipsis",
            "text-max-width": "72px",
            "text-outline-width": "2px",
            "text-outline-color": "#0f172a",
            width: 28,
            height: 28,
          },
        },
        {
          selector: "node[type = 'user']",
          style: { "background-color": "#818cf8", width: 30, height: 30 },
        },
        {
          selector: "node[type = 'transaction']",
          style: { "background-color": "#22d3ee", width: 26, height: 26 },
        },
        {
          selector: "node[type = 'incident']",
          style: { "background-color": "#f43f5e", width: 34, height: 34 },
        },
        {
          selector: "node[type = 'device']",
          style: { "background-color": "#facc15", width: 20, height: 20, "font-size": "9px" },
        },
        {
          selector: "edge",
          style: {
            width: 2,
            "line-color": "#334155",
            "target-arrow-color": "#334155",
            "curve-style": "bezier",
            "arrow-scale": 0.9,
            opacity: 0.75,
          },
        },
        {
          selector: "edge.high",
          style: {
            "line-color": "#fb7185",
            "target-arrow-color": "#fb7185",
            width: 3,
            opacity: 1,
          },
        },
      ],
      layout: { name: "preset" },
      minZoom: 0.2,
      maxZoom: 2.75,
      wheelSensitivity: 0.32,
      boxSelectionEnabled: false,
    });
    cyRef.current = cy;
    return () => {
      cy.destroy();
      cyRef.current = null;
    };
  }, []);

  useEffect(() => {
    const cy = cyRef.current;
    if (!cy) return;
    const elements: ElementDefinition[] = [];
    const pushUnique = (ele: ElementDefinition) => {
      if (!elements.find((e) => e.data.id === ele.data.id)) {
        elements.push(ele);
      }
    };

    for (const a of assessments.slice(0, 40)) {
      const uid = String(a.user_id ?? "unknown");
      const tid = String(a.transaction_id ?? "");
      const score = Number(a.fraud_score ?? 0);

      pushUnique({
        data: { id: `u:${uid}`, label: `User ${uid.slice(0, 6)}`, type: "user" },
      });
      pushUnique({
        data: {
          id: `t:${tid}`,
          label: score.toFixed(3),
          type: "transaction",
        },
      });
      if (tid) {
        pushUnique({
          data: {
            id: `e:${uid}-${tid}`,
            source: `u:${uid}`,
            target: `t:${tid}`,
          },
          classes: score > 0.75 ? "high" : "",
        });
      }
      if (a.device_id) {
        const did = String(a.device_id);
        pushUnique({
          data: { id: `d:${did}`, label: `Dev ${did.slice(0, 4)}`, type: "device" },
        });
        pushUnique({
          data: {
            id: `ed:${uid}-${did}`,
            source: `u:${uid}`,
            target: `d:${did}`,
          },
        });
      }
    }

    for (const inc of incidents.slice(0, 25)) {
      const iid = String(inc.incident_id ?? "");
      const uid = String(inc.user_id ?? "unknown");
      if (!iid) continue;
      pushUnique({
        data: { id: `i:${iid}`, label: `Case ${iid.slice(0, 6)}`, type: "incident" },
      });
      pushUnique({
        data: {
          id: `ei:${uid}-${iid}`,
          source: `u:${uid}`,
          target: `i:${iid}`,
        },
        classes: "high",
      });
    }

    cy.elements().remove();
    if (!elements.length) return;

    cy.add(elements);
    cy.layout({
      name: "cose",
      animate: false,
      randomize: true,
      padding: 40,
      nodeRepulsion: 8500,
      idealEdgeLength: 90,
      edgeElasticity: 0.45,
      nodeDimensionsIncludeLabels: true,
      componentSpacing: 100,
    }).run();

    requestAnimationFrame(() => {
      cy.fit(undefined, 56);
      cy.center();
    });
  }, [assessments, incidents]);

  return (
    <div
      ref={host}
      className="h-[420px] w-full cursor-grab rounded-xl border border-cyan-500/20 bg-slate-950/60 shadow-[0_0_40px_rgba(34,211,238,0.12)] active:cursor-grabbing"
      title="Drag background to pan, scroll to zoom. Nodes: users, scores (txn), devices, incidents."
    />
  );
}
