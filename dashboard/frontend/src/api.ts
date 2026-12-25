import type { Alert, KpiRow, Transaction } from "./types";

async function http<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...init,
    headers: { "Content-Type": "application/json", ...init?.headers },
  });
  if (!response.ok) {
    let detail = `${response.status} ${response.statusText}`;
    try {
      const body = await response.json();
      if (typeof body.detail === "string") detail = body.detail;
    } catch {
      /* réponse sans JSON */
    }
    throw new Error(detail);
  }
  return response.json() as Promise<T>;
}

export const api = {
  latestTransactions: (limit: number) => http<Transaction[]>(`/api/transactions?limit=${limit}`),
  alerts: () => http<Alert[]>("/api/alerts?limit=500"),
  kpi: () => http<KpiRow[]>("/api/kpi?minutes=15"),
  ack: (id: string, operator: string, comment: string) =>
    http<Alert>(`/api/alerts/${encodeURIComponent(id)}/ack`, {
      method: "POST",
      body: JSON.stringify({ operator, comment: comment || null }),
    }),
  wsOutage: (seconds: number) =>
    http<{ disconnected: number }>("/api/simulation/ws-outage", {
      method: "POST",
      body: JSON.stringify({ seconds }),
    }),
};
