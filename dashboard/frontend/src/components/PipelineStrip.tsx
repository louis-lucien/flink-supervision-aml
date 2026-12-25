import { fmtNumber, JOB_LABELS } from "../format";
import type { Bucket, ServerStatus } from "../types";

type Tone = "ok" | "warn" | "down" | "idle";

interface Stage {
  kind: "topic" | "job" | "sink";
  title: string;
  subtitle: string;
  lines: string[];
  tone: Tone;
}

/** Le pipeline vu de haut, en direct : chaque étape avec son état et ses chiffres clés. */
export function PipelineStrip({ status, buckets }: { status: ServerStatus | null; buckets: Bucket[] }) {
  const job = (name: string) => status?.jobs?.find((j) => j.name === name);
  const lag = (name: string) => status?.lags[name];
  const q = status?.stats.quality;
  const recent = buckets.slice(-35, -5);
  const rate = recent.length ? recent.reduce((n, b) => n + b.operations, 0) / recent.length : null;
  const rejets = q?.rejets.reduce((s, r) => s + r.n, 0);

  const jobTone = (name: string): Tone => {
    const j = job(name);
    if (!status) return "idle";
    if (!j || j.state !== "RUNNING") return "down";
    const l = lag(name);
    return l != null && l > 500 ? "warn" : "ok";
  };

  const j1 = job("aml-01-ingestion");
  const j2 = job("aml-02-detection");
  const stages: Stage[] = [
    {
      kind: "topic", title: "transactions", subtitle: "Kafka · flux brut",
      lines: [`Retard du job 1 : ${fmtCount(lag("aml-01-ingestion"))}`],
      tone: status?.feed.connected ? "ok" : "idle",
    },
    {
      kind: "job", title: JOB_LABELS["aml-01-ingestion"], subtitle: "contrôle · retards · doublons",
      lines: [
        `Rejets ${fmtCount(rejets)} · retards ${fmtCount(q?.retards)} · doublons ${fmtCount(q?.copies_ecartees)}`,
        j1?.checkpoint?.last_id != null ? `Checkpoint n° ${j1.checkpoint.last_id}` : "Checkpoint –",
      ],
      tone: jobTone("aml-01-ingestion"),
    },
    {
      kind: "topic", title: "transactions-propres", subtitle: "Kafka · exactly-once",
      lines: [rate == null ? "– op/s" : `${rate.toLocaleString("fr-FR", { maximumFractionDigits: 1 })} op/s`],
      tone: status?.feed.connected ? "ok" : "idle",
    },
    {
      kind: "job", title: JOB_LABELS["aml-02-detection"], subtitle: "7 règles · Redis",
      lines: [
        `Retard ${fmtCount(lag("aml-02-detection"))} msg`,
        j2?.checkpoint?.last_id != null ? `Checkpoint n° ${j2.checkpoint.last_id}` : "Checkpoint –",
      ],
      tone: jobTone("aml-02-detection"),
    },
    {
      kind: "sink", title: "Alertes", subtitle: "Kafka + PostgreSQL",
      lines: [
        `${fmtCount(status?.stats.total_alerts)} détectées`,
        `${fmtCount(status?.stats.open_alerts.CRITIQUE)} critiques ouvertes`,
      ],
      tone: status ? "ok" : "idle",
    },
  ];

  return (
    <div className="pipeline" aria-label="Pipeline de traitement">
      {stages.map((s, i) => (
        <div key={s.title} className="pipeline-step">
          <div className={`stage ${s.kind} ${s.tone}`}>
            <div className="stage-head">
              <span className={`dot ${s.tone}`} aria-hidden />
              <span className="stage-kind">{s.kind === "job" ? "Job Flink" : s.kind === "topic" ? "Topic" : "Sortie"}</span>
            </div>
            <div className="stage-title">{s.title}</div>
            <div className="stage-sub">{s.subtitle}</div>
            {s.lines.map((l) => <div key={l} className="stage-line">{l}</div>)}
          </div>
          {i < stages.length - 1 && <div className="arrow" aria-hidden>→</div>}
        </div>
      ))}
    </div>
  );
}

const fmtCount = (n: number | null | undefined) => (n == null ? "–" : fmtNumber(n));
