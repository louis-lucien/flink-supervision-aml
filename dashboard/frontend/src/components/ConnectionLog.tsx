import { fmtTime } from "../format";
import type { LogEntry } from "../types";

export function ConnectionLog({ entries }: { entries: LogEntry[] }) {
  return (
    <ul className="log">
      {entries.length === 0 && <li className="empty">Aucun événement de connexion.</li>}
      {entries.map((e, i) => (
        <li key={`${e.at}-${i}`} className={e.level}>
          <span className="mono muted">{fmtTime(e.at)}</span> {e.text}
        </li>
      ))}
    </ul>
  );
}
