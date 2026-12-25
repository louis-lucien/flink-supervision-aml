import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "./api";
import type {
  Alert, Bucket, Connection, Corridor, KpiRow, LogEntry, ServerMessage, ServerStatus, Transaction,
} from "./types";

const MAX_TX = 100;            // transactions gardées pour le tableau
const HISTORY_TX = 2000;       // transactions chargées à l'ouverture pour remplir le graphique
const WINDOW_S = 120;          // largeur du graphique (secondes)
const FLUSH_MS = 500;          // les messages sont appliqués par lots, 2 fois par seconde
const WATCHDOG_MS = 10_000;    // sans message pendant 10 s, la connexion est considérée morte
const MAX_BACKOFF_MS = 15_000;
const CORRIDOR_TX = 3000;      // opérations prises en compte pour les corridors (~6 min à 8 op/s)

/**
 * Chargement initial par REST, puis flux WebSocket.
 * - chaque transaction porte un numéro croissant (seq) ; le client retient le dernier reçu ;
 * - à la reconnexion, il ouvre /ws?since=<seq> et le serveur renvoie d'abord ce qui a été manqué ;
 * - les alertes, stockées par Flink dans PostgreSQL, sont rechargées après chaque reconnexion ;
 * - reconnexion avec attente exponentielle (1 s, 2 s, 4 s… plafonnée à 15 s) et un peu d'aléa.
 */
export function useRealtime() {
  const [transactions, setTransactions] = useState<Transaction[]>([]);
  const [alerts, setAlerts] = useState<Map<string, Alert>>(new Map());
  const [status, setStatus] = useState<ServerStatus | null>(null);
  const [kpi, setKpi] = useState<KpiRow[]>([]);
  const [buckets, setBuckets] = useState<Bucket[]>([]);
  const [connection, setConnection] = useState<Connection>({ state: "connexion", attempt: 0, nextRetryAt: null });
  const [log, setLog] = useState<LogEntry[]>([]);
  const [corridors, setCorridors] = useState<Corridor[]>([]);
  const corridorRef = useRef<{ to: string; amount: number }[]>([]);

  const lastSeqRef = useRef(0);
  // Le graphique se cale sur l'heure du serveur, pas sur celle du poste (leçon du décalage d'horloge).
  const clockOffsetRef = useRef(0);
  const bufferRef = useRef<ServerMessage[]>([]);
  const opsRef = useRef(new Map<number, number>());          // seconde → nombre d'opérations
  const alertedRef = useRef(new Map<number, Set<string>>()); // seconde → tx_id alertés

  const addLog = useCallback((level: LogEntry["level"], text: string) => {
    setLog((entries) => [{ at: Date.now(), level, text }, ...entries].slice(0, 40));
  }, []);

  const countAlert = (a: Alert) => {
    const second = Math.floor(Date.parse(a.heure_evenement) / 1000);
    const set = alertedRef.current.get(second) ?? new Set<string>();
    set.add(a.tx_id);
    alertedRef.current.set(second, set);
  };

  const reloadAlerts = useCallback(async () => {
    const list = await api.alerts();
    list.forEach(countAlert);
    setAlerts(new Map(list.map((a) => [a.alert_id, a])));
  }, []);

  useEffect(() => {
    let disposed = false;
    let ws: WebSocket | null = null;
    let attempt = 0;
    let lastMessageAt = Date.now();
    let retryTimer: number | undefined;

    const countTx = (tx: Transaction) => {
      const second = Math.floor(Date.parse(tx.ts) / 1000);
      opsRef.current.set(second, (opsRef.current.get(second) ?? 0) + 1);
      corridorRef.current.push({ to: tx.country_to, amount: tx.amount });
      if (corridorRef.current.length > CORRIDOR_TX * 1.2) corridorRef.current = corridorRef.current.slice(-CORRIDOR_TX);
    };

    const computeCorridors = () => {
      const byCountry = new Map<string, Corridor>();
      for (const { to, amount } of corridorRef.current.slice(-CORRIDOR_TX)) {
        const c = byCountry.get(to) ?? { to, n: 0, volume: 0 };
        c.n += 1;
        c.volume += amount;
        byCountry.set(to, c);
      }
      setCorridors([...byCountry.values()].sort((a, b) => b.n - a.n));
    };

    const flush = () => {
      const messages = bufferRef.current;
      bufferRef.current = [];
      const newTx: Transaction[] = [];
      const alertUpdates: Alert[] = [];
      let latestStatus: ServerStatus | null = null;

      for (const m of messages) {
        if (m.type === "transaction") {
          newTx.push(m.data);
          countTx(m.data);
        } else if (m.type === "alert") {
          alertUpdates.push(m.data);
          countAlert(m.data);
        } else if (m.type === "status") {
          latestStatus = m.data;
        } else if (m.type === "kpi") {
          setKpi(m.data);
        }
      }
      if (newTx.length) {
        setTransactions((prev) => [...newTx.reverse(), ...prev].slice(0, MAX_TX));
        computeCorridors();
      }
      if (alertUpdates.length) {
        setAlerts((prev) => {
          const next = new Map(prev);
          for (const a of alertUpdates) {
            const known = next.get(a.alert_id);
            // Une alerte rejouée par Flink ne doit pas effacer un acquittement déjà fait.
            next.set(a.alert_id, known?.statut === "ACQUITTEE" && a.statut === "OUVERTE" ? known : a);
          }
          return next;
        });
      }
      if (latestStatus) {
        setStatus(latestStatus);
        clockOffsetRef.current = Date.parse(latestStatus.server_time) - Date.now();
      }

      const now = Math.floor((Date.now() + clockOffsetRef.current) / 1000);
      for (const map of [opsRef.current, alertedRef.current] as Map<number, unknown>[]) {
        for (const key of map.keys()) if (key <= now - WINDOW_S) map.delete(key);
      }
      const series: Bucket[] = [];
      for (let t = now - WINDOW_S + 1; t <= now; t++) {
        series.push({ t, operations: opsRef.current.get(t) ?? 0, alertees: alertedRef.current.get(t)?.size ?? 0 });
      }
      setBuckets(series);
    };

    const scheduleReconnect = (reason: string) => {
      if (disposed) return;
      attempt += 1;
      const base = Math.min(MAX_BACKOFF_MS, 1000 * 2 ** (attempt - 1));
      const delay = Math.round(base * (0.8 + Math.random() * 0.4));
      setConnection({ state: "deconnecte", attempt, nextRetryAt: Date.now() + delay });
      const seconds = (delay / 1000).toFixed(1);
      addLog("warn", attempt === 1
        ? `Connexion perdue (${reason}). Nouvelle tentative dans ${seconds} s.`
        : `Tentative ${attempt - 1} échouée (${reason}). Nouvelle tentative dans ${seconds} s.`);
      retryTimer = window.setTimeout(connect, delay);
    };

    const handleClose = (socket: WebSocket, reason: string) => {
      if (ws !== socket) return;
      ws = null;
      scheduleReconnect(reason);
    };

    function connect() {
      if (disposed) return;
      setConnection((c) => ({ ...c, state: "connexion", nextRetryAt: null }));
      const protocol = location.protocol === "https:" ? "wss" : "ws";
      const socket = new WebSocket(`${protocol}://${location.host}/ws?since=${lastSeqRef.current}`);
      ws = socket;

      socket.onopen = () => {
        lastMessageAt = Date.now();
        addLog("ok", attempt > 0 ? `Reconnecté après ${attempt} tentative(s).` : "Connecté au flux temps réel.");
        attempt = 0;
        setConnection({ state: "connecte", attempt: 0, nextRetryAt: null });
      };

      socket.onmessage = (event) => {
        lastMessageAt = Date.now();
        const message = JSON.parse(event.data) as ServerMessage;
        if (message.type === "transaction") {
          if (message.data.seq <= lastSeqRef.current) return;
          lastSeqRef.current = message.data.seq;
          bufferRef.current.push(message);
        } else if (message.type === "replay_done") {
          if (message.count > 0) addLog("ok", `${message.count} transaction(s) manquée(s) récupérée(s).`);
          if (message.gap) addLog("warn", "Une partie du flux manqué n'est plus en mémoire : les alertes, elles, sont complètes.");
          reloadAlerts().catch((e: Error) => addLog("warn", `Rechargement des alertes impossible : ${e.message}`));
        } else {
          bufferRef.current.push(message);
        }
      };

      socket.onclose = (event) => {
        const reason = event.reason || (event.code === 1006 ? "serveur injoignable" : `code ${event.code}`);
        handleClose(socket, reason);
      };
    }

    const flushTimer = window.setInterval(flush, FLUSH_MS);
    const watchdog = window.setInterval(() => {
      if (ws && ws.readyState === WebSocket.OPEN && Date.now() - lastMessageAt > WATCHDOG_MS) {
        const dead = ws;
        addLog("warn", "Aucun message depuis 10 s : connexion considérée comme morte.");
        handleClose(dead, "silence du serveur");
        dead.onclose = null;
        dead.close();
      }
    }, 2000);

    (async () => {
      try {
        const [txs, , kpiRows] = await Promise.all([api.latestTransactions(HISTORY_TX), reloadAlerts(), api.kpi()]);
        if (disposed) return;
        txs.forEach(countTx);
        computeCorridors();
        setTransactions(txs.slice(-MAX_TX).reverse());
        lastSeqRef.current = txs.length ? txs[txs.length - 1].seq : 0;
        setKpi(kpiRows);
      } catch (e) {
        addLog("warn", `Chargement initial impossible : ${(e as Error).message}`);
      }
      connect();
    })();

    return () => {
      disposed = true;
      window.clearInterval(flushTimer);
      window.clearInterval(watchdog);
      window.clearTimeout(retryTimer);
      if (ws) {
        ws.onclose = null;
        ws.close();
      }
    };
  }, [addLog, reloadAlerts]);

  const acknowledge = useCallback(async (id: string, operator: string, comment: string) => {
    const updated = await api.ack(id, operator, comment);
    setAlerts((prev) => new Map(prev).set(updated.alert_id, updated));
  }, []);

  return { transactions, alerts, status, kpi, buckets, corridors, connection, log, acknowledge, addLog };
}
