import { useEffect, useMemo, useState } from "react";
import { useRealtime } from "./useRealtime";
import { api } from "./api";
import { ConnectionBadge } from "./components/ConnectionBadge";
import { PipelineStrip } from "./components/PipelineStrip";
import { UrgencyBanner } from "./components/UrgencyBanner";
import { CorridorsPanel } from "./components/CorridorsPanel";
import { ThroughputChart } from "./components/ThroughputChart";
import { AlertsByRuleChart } from "./components/AlertsByRuleChart";
import { KpiMinuteChart } from "./components/KpiMinuteChart";
import { AlertsPanel } from "./components/AlertsPanel";
import { TransactionsTable } from "./components/TransactionsTable";
import { FlinkPanel } from "./components/FlinkPanel";
import { QualityPanel } from "./components/QualityPanel";
import { ConnectionLog } from "./components/ConnectionLog";

function loadOperator(): string {
  try {
    return localStorage.getItem("operator") ?? "";
  } catch {
    return "";
  }
}

export default function App() {
  const rt = useRealtime();
  const [operator, setOperator] = useState(loadOperator);

  useEffect(() => {
    try {
      localStorage.setItem("operator", operator);
    } catch {
      /* stockage indisponible : sans conséquence */
    }
  }, [operator]);

  // Règles déclenchées par opération, pour marquer les lignes du tableau.
  const rulesByTx = useMemo(() => {
    const map = new Map<string, string[]>();
    for (const a of rt.alerts.values()) map.set(a.tx_id, [...(map.get(a.tx_id) ?? []), a.regle]);
    return map;
  }, [rt.alerts]);

  const outage = rt.status?.ws_outage_remaining ?? 0;
  const cutConnection = async () => {
    try {
      await api.wsOutage(15);
      rt.addLog("info", "Coupure de la connexion temps réel simulée (15 s).");
    } catch (e) {
      rt.addLog("warn", `Échec : ${(e as Error).message}`);
    }
  };

  return (
    <>
      <header className="topbar">
        <div className="brand">
          <div className="logo" aria-hidden>AML</div>
          <div>
            <h1>Centre de conformité AML/CFT</h1>
            <p className="subtitle">Détection en temps réel par Apache Flink SQL · 7 règles · garantie exactly-once · zone UEMOA</p>
          </div>
        </div>
        <div className="topbar-right">
          <label className="operator">
            Analyste
            <input value={operator} onChange={(e) => setOperator(e.target.value)} placeholder="Votre nom" maxLength={100} />
          </label>
          <ConnectionBadge connection={rt.connection} />
        </div>
      </header>

      <div className="app">
        <UrgencyBanner status={rt.status} />
        <PipelineStrip status={rt.status} buckets={rt.buckets} />

        <div className="layout">
          <main className="main-col">
            <div className="row">
              <section className="panel grow">
                <h2>Activité du flux <span className="muted">· 2 dernières minutes, heure de l'opération</span></h2>
                <ThroughputChart buckets={rt.buckets} />
              </section>
              <section className="panel side">
                <h2>Alertes ouvertes par règle</h2>
                <AlertsByRuleChart openByRule={rt.status?.stats.open_by_rule} />
              </section>
            </div>

            <section className="panel table-panel">
              <h2>Flux propre <span className="muted">· sortie du job d'ingestion, les plus récentes en haut</span></h2>
              <TransactionsTable transactions={rt.transactions} rulesByTx={rulesByTx} />
            </section>

            <div className="row">
              <section className="panel half">
                <h2>Corridors de paiement <span className="muted">· destinations depuis le Sénégal</span></h2>
                <CorridorsPanel corridors={rt.corridors} />
              </section>
              <section className="panel half">
                <h2>Opérations par minute et par canal <span className="muted">· fenêtre TUMBLE Flink</span></h2>
                <KpiMinuteChart rows={rt.kpi} />
              </section>
            </div>

            <div className="row">
              <section className="panel half">
                <h2>Jobs Flink</h2>
                <FlinkPanel status={rt.status} />
              </section>
              <section className="panel half">
                <h2>Qualité du flux</h2>
                <QualityPanel status={rt.status} />
              </section>
            </div>

            <section className="panel">
              <div className="alerts-head">
                <h2>Journal de connexion</h2>
                <button className="danger" disabled={outage > 0} onClick={cutConnection}
                  title="Le serveur coupe les WebSocket 15 s ; Flink continue de détecter, le tableau de bord rattrape à la reconnexion">
                  {outage > 0 ? `Coupure en cours · ${outage} s` : "Simuler une coupure 15 s"}
                </button>
              </div>
              <ConnectionLog entries={rt.log} />
            </section>
          </main>

          <aside className="queue" aria-label="File des alertes">
            <AlertsPanel alerts={rt.alerts} totalOpen={rt.status?.stats.open_alerts} operator={operator} onAcknowledge={rt.acknowledge} />
          </aside>
        </div>
      </div>
    </>
  );
}
