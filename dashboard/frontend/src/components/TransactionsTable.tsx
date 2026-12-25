import { CHANNEL_LABELS, fmtAmount, fmtTime, RULE_LABELS } from "../format";
import type { Transaction } from "../types";

interface Props {
  transactions: Transaction[];
  rulesByTx: Map<string, string[]>;
}

export function TransactionsTable({ transactions, rulesByTx }: Props) {
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Heure</th>
            <th>Émetteur</th>
            <th>Bénéficiaire</th>
            <th className="num">Montant</th>
            <th>Canal</th>
            <th>Pays</th>
            <th>Origine Kafka</th>
            <th>Alertes Flink</th>
          </tr>
        </thead>
        <tbody>
          {transactions.map((tx) => {
            const rules = rulesByTx.get(tx.tx_id) ?? [];
            return (
              <tr key={tx.seq} className={rules.length ? "flagged" : ""}>
                <td className="mono">{fmtTime(tx.ts)}</td>
                <td>
                  <div>{tx.sender_name}</div>
                  <div className="mono muted small">{tx.sender}</div>
                </td>
                <td>
                  <div>{tx.receiver_name}</div>
                  <div className="mono muted small">{tx.receiver}</div>
                </td>
                <td className="num mono">{fmtAmount(tx.amount)}</td>
                <td>{CHANNEL_LABELS[tx.channel] ?? tx.channel}</td>
                <td className="mono">{tx.country_from} → {tx.country_to}</td>
                <td className="mono muted small" title="Position dans le topic brut « transactions »">
                  {tx.src_partition != null ? `p${tx.src_partition} · ${tx.src_offset}` : "–"}
                </td>
                <td>
                  {rules.map((r) => <span key={r} className="chip">{RULE_LABELS[r] ?? r}</span>)}
                </td>
              </tr>
            );
          })}
          {transactions.length === 0 && (
            <tr>
              <td colSpan={8} className="empty">En attente des premières opérations du flux propre…</td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}
