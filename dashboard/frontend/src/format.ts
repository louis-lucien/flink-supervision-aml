import type { Severity } from "./types";

const numberFormat = new Intl.NumberFormat("fr-FR");
const timeFormat = new Intl.DateTimeFormat("fr-FR", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
const minuteFormat = new Intl.DateTimeFormat("fr-FR", { hour: "2-digit", minute: "2-digit" });

export const fmtNumber = (n: number) => numberFormat.format(n);
export const fmtAmount = (n: number) => `${numberFormat.format(n)} F CFA`;
export const fmtTime = (iso: string | number) => timeFormat.format(new Date(iso));
export const fmtMinute = (iso: string | number) => minuteFormat.format(new Date(iso));
export const fmtSeconds = (s: number) => `${s.toLocaleString("fr-FR", { maximumFractionDigits: 1 })} s`;

export function fmtDuration(ms: number): string {
  const s = Math.floor(ms / 1000);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  if (h) return `${h} h ${m} min`;
  if (m) return `${m} min ${s % 60} s`;
  return `${s} s`;
}

export function fmtBytes(n: number): string {
  if (n < 1024) return `${n} o`;
  if (n < 1024 ** 2) return `${(n / 1024).toFixed(1)} Ko`;
  return `${(n / 1024 ** 2).toFixed(1)} Mo`;
}

export const RULE_LABELS: Record<string, string> = {
  MONTANT_ELEVE: "Montant élevé",
  FRACTIONNEMENT: "Fractionnement",
  RAFALE: "Rafale d'opérations",
  TEST_PUIS_GROS: "Test puis gros montant",
  PAYS_A_RISQUE: "Pays à risque",
  LISTE_SANCTIONS: "Liste de sanctions",
  PLAFOND_KYC: "Plafond KYC dépassé",
};

/** Technique Flink SQL utilisée par chaque règle (affichée dans les cartes d'alerte). */
export const RULE_TECHNIQUE: Record<string, string> = {
  MONTANT_ELEVE: "filtre",
  FRACTIONNEMENT: "fenêtre OVER 10 min",
  RAFALE: "fenêtre OVER 30 s",
  TEST_PUIS_GROS: "MATCH_RECOGNIZE",
  PAYS_A_RISQUE: "lookup Redis",
  LISTE_SANCTIONS: "lookup Redis",
  PLAFOND_KYC: "lookup Redis",
};

export const JOB_LABELS: Record<string, string> = {
  "aml-01-ingestion": "Job 1 · Ingestion",
  "aml-02-detection": "Job 2 · Détection",
};

export const MOTIF_LABELS: Record<string, string> = {
  IDENTIFIANT_ABSENT: "Identifiant absent",
  HEURE_ABSENTE: "Heure absente",
  MONTANT_ABSENT: "Montant absent",
  MONTANT_NEGATIF_OU_NUL: "Montant négatif ou nul",
  COMPTE_ABSENT: "Compte absent",
  DEVISE_INATTENDUE: "Devise inattendue",
};

export const SEVERITY_ORDER: Record<Severity, number> = { CRITIQUE: 0, MAJEURE: 1, MINEURE: 2 };

/** Le symbole double la couleur : l'information reste lisible sans distinguer les couleurs. */
export const SEVERITY_ICON: Record<Severity, string> = { CRITIQUE: "▲", MAJEURE: "◆", MINEURE: "●" };

export const CHANNEL_LABELS: Record<string, string> = {
  MOBILE_MONEY: "Mobile money",
  VIREMENT: "Virement",
  CARTE: "Carte",
  GUICHET: "Guichet",
};
