import { fmtBytes, fmtDuration, fmtNumber, fmtTime, JOB_LABELS } from "../format";
import type { ServerStatus } from "../types";

/** État des deux jobs Flink : lu toutes les 2 s dans l'API REST du JobManager. */
export function FlinkPanel({ status }: { status: ServerStatus | null }) {
  const jobs = status?.jobs;
  if (status && jobs == null) {
    return <p className="hint">API Flink injoignable (http://localhost:8081). Les alertes déjà détectées restent visibles.</p>;
  }
  return (
    <div className="jobs">
      {(jobs ?? []).map((job) => {
        const cp = job.checkpoint;
        const lag = status?.lags[job.name];
        const running = job.state === "RUNNING";
        return (
          <div key={job.name} className="job-card">
            <div className="job-head">
              <h3>{JOB_LABELS[job.name] ?? job.name}</h3>
              <span className={`state ${running ? "ok-text" : "warn-text"}`}>{running ? "● En cours" : `✕ ${job.state}`}</span>
            </div>
            <dl className="kv">
              <dt>Démarré depuis</dt><dd>{fmtDuration(job.duration_ms)}</dd>
              <dt>Checkpoints réussis</dt>
              <dd>{cp ? fmtNumber(cp.completed) : "–"}{cp && cp.failed > 0 && <span className="warn-text"> · {cp.failed} échec(s)</span>}</dd>
              <dt>Dernier checkpoint</dt>
              <dd>{cp?.last_id != null
                ? <>n° {cp.last_id} · {fmtTime(cp.last_at!)} · {cp.last_duration_ms} ms{cp.last_size != null && <> · {fmtBytes(cp.last_size)}</>}</>
                : "–"}</dd>
              <dt>Reprise après panne</dt>
              <dd>{cp?.restored_id != null ? <span className="warn-text">repris du checkpoint n° {cp.restored_id}</span> : "aucune"}</dd>
              <dt>Retard Kafka</dt>
              <dd className={lag != null && lag > 500 ? "warn-text" : ""}>{lag == null ? "–" : `${fmtNumber(lag)} message(s)`}</dd>
            </dl>
          </div>
        );
      })}
      {!status && <p className="muted">Chargement…</p>}
      <p className="note">
        Les offsets Kafka et les écritures sont validés à chaque checkpoint (toutes les 5 s) : quelques dizaines de
        messages de retard sont normales. Après une panne, Flink repart du dernier checkpoint sans perte ni doublon.
      </p>
    </div>
  );
}
