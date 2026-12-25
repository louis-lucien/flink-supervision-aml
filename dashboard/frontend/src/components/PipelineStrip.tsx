import type { ReactNode } from "react";
import { fmtNumber, SEVERITY_ICON } from "../format";
import type { Bucket, ServerStatus } from "../types";

type Tone = "ok" | "warn" | "down" | "idle";

interface Stage {
  kind: "topic" | "job" | "sink";
  title: string;
  value: string;
  caption: string;
  footer: ReactNode;
  tone: Tone;
}

/** Le pipeline vu de haut, en direct : chaque étape avec son état et son chiffre clé.
 *  Remplace la rangée d'indicateurs : une seule lecture, de gauche à droite, comme la donnée. */
export function PipelineStrip({ status, buckets }: { status: ServerStatus | null; buckets: Bucket[] }) {
  const job = (name: string) => status?.jobs?.find((j) => j.name === name);
  const lag = (name: string) => status?.lags[name];
  const q = status?.stats.quality;
  const s = status?.stats;
  const recent = buckets.slice(-35, -5);
  const rate = recent.length ? recent.reduce((n, b) => n + b.operations, 0) / recent.length : null;
  const rejets = q?.rejets.reduce((acc, r) => acc + r.n, 0);
  const ecartes = q && rejets != null ? rejets + q.retards + q.copies_ecartees : null;

  const jobTone = (name: string): Tone => {
    if (!status) return "idle";
    const j = job(name);
    if (!j || j.state !== "RUNNING") return "down";
    const l = lag(name);
    return l != null && l > 500 ? "warn" : "ok";
  };
  const jobFooter = (name: string) => {
    const j = job(name);
    if (status && (!j || j.state !== "RUNNING")) return <span className="down-text">✕ {j?.state ?? "absent"}</span>;
    return j?.checkpoint?.last_id != null ? `● en cours · checkpoint n° ${j.checkpoint.last_id}` : "–";
  };
  const feedTone: Tone = !status ? "idle" : status.feed.connected ? "ok" : "warn";

  const stages: Stage[] = [
    {
      kind: "topic", title: "transactions", tone: feedTone,
      value: rate == null ? "–" : rate.toLocaleString("fr-FR", { maximumFractionDigits: 1 }),
      caption: "opérations / s entrantes",
      footer: `Kafka · retard du job 1 : ${fmtCount(lag("aml-01-ingestion"))}`,
    },
    {
      kind: "job", title: "Job 1 · Ingestion", tone: jobTone("aml-01-ingestion"),
      value: fmtCount(ecartes),
      caption: `écartées : ${fmtCount(rejets)} rejets · ${fmtCount(q?.retards)} retards · ${fmtCount(q?.copies_ecartees)} doublons`,
      footer: jobFooter("aml-01-ingestion"),
    },
    {
      kind: "topic", title: "transactions-propres", tone: feedTone,
      value: fmtCount(lag("aml-02-detection")),
      caption: "messages en attente du job 2",
      footer: "Kafka · exactly-once",
    },
    {
      kind: "job", title: "Job 2 · Détection", tone: jobTone("aml-02-detection"),
      value: fmtCount(s?.total_alerts),
      caption: "alertes détectées · 7 règles",
      footer: jobFooter("aml-02-detection"),
    },
    {
      kind: "sink", title: "Alertes à traiter", tone: status ? (s && s.open_alerts.CRITIQUE > 0 ? "warn" : "ok") : "idle",
      value: s ? fmtNumber(s.open_alerts.CRITIQUE + s.open_alerts.MAJEURE + s.open_alerts.MINEURE) : "–",
      caption: "ouvertes",
      footer: s ? (
        <span className="sev-split">
          <b className="c">{SEVERITY_ICON.CRITIQUE} {s.open_alerts.CRITIQUE}</b>
          <b className="m">{SEVERITY_ICON.MAJEURE} {s.open_alerts.MAJEURE}</b>
          <b className="n">{SEVERITY_ICON.MINEURE} {s.open_alerts.MINEURE}</b>
        </span>
      ) : "–",
    },
  ];

  return (
    <div className="pipeline" aria-label="Pipeline de traitement en direct">
      {stages.map((st, i) => (
        <div key={st.title} className="pipeline-step">
          <div className={`stage ${st.kind} ${st.tone}`}>
            <div className="stage-head">
              <span className={`dot ${st.tone}`} aria-hidden />
              <span className="stage-kind">{st.kind === "job" ? "Job Flink" : st.kind === "topic" ? "Topic Kafka" : "Sortie"}</span>
            </div>
            <div className="stage-title">{st.title}</div>
            <div className="stage-value">{st.value}</div>
            <div className="stage-caption">{st.caption}</div>
            <div className="stage-footer">{st.footer}</div>
          </div>
          {i < stages.length - 1 && <div className={`flow ${feedTone}`} aria-hidden><span /></div>}
        </div>
      ))}
    </div>
  );
}

const fmtCount = (n: number | null | undefined) => (n == null ? "–" : fmtNumber(n));
