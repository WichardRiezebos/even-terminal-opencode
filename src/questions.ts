import { randomBytes } from "node:crypto";
import type { EvenMessage } from "./types.ts";

export interface NativeChoice {
  sessionId: string;
  formId: string;
  prompt: string;
  header: string;
  options: Array<{ label: string; value: string }>;
}

const bounded = (v: unknown, max = 256): v is string =>
  typeof v === "string" && v.trim().length > 0 && v.length <= max;

/** Native IDs are opaque path segments, not paths or composite keys. */
export function isNativeQuestionId(value: unknown): value is string {
  return typeof value === "string" && value.length >= 1 && value.length <= 256 && !/[^A-Za-z0-9_-]/.test(value);
}

/** Normalize only the small, verified one-field native question form. */
export function normalizeQuestionForm(value: unknown): NativeChoice | null {
  if (!value || typeof value !== "object") return null;
  const f = value as Record<string, any>;
  const fields = Array.isArray(f.fields) ? f.fields : [];
  if (f.metadata?.kind !== "question" || fields.length !== 1) return null;
  const q = fields[0];
  if (q?.key !== "q0" || q?.type !== "string") return null;
  const options = Array.isArray(q.options) ? q.options : [];
  if (!options.length || options.length > 12) return null;
  const normalized: NativeChoice["options"] = [];
  const labels = new Set<string>();
  const values = new Set<string>();
  for (const option of options) {
    if (!bounded(option?.label, 80) || !bounded(option?.value, 256) ||
        labels.has(option.label) || values.has(option.value)) return null;
    labels.add(option.label);
    values.add(option.value);
    normalized.push({ label: option.label, value: option.value });
  }
  const sessionId = f.sessionID;
  const formId = f.id;
  if (!isNativeQuestionId(sessionId) || !isNativeQuestionId(formId)) return null;
  if (typeof q.description !== "string" || !q.description.trim() || q.description.length > 500) return null;
  if (typeof q.title !== "string" || !q.title.trim() || q.title.length > 80) return null;
  const prompt = q.description;
  const header = q.title;
  return { sessionId, formId, prompt, header, options: normalized };
}

export function markedQuestion(choice: NativeChoice): { msg: EvenMessage; marker: string } {
  const marker = `[Q:${randomBytes(9).toString("base64url")}] `;
  return {
    marker,
    msg: {
      type: "user_question",
      questions: [{
        question: marker + choice.prompt,
        header: marker + choice.header,
        options: choice.options.map(({ label }) => ({ label, description: "", preview: "" })),
      }],
      toolUseId: choice.formId,
    },
  };
}

export function decodeMarkedChoice(answer: unknown, marker: string, choice: NativeChoice): { value: string; label: string } | null {
  let parsed = answer;
  if (typeof parsed === "string") {
    try { parsed = JSON.parse(parsed); } catch { return null; }
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  const entries = Object.entries(parsed as Record<string, unknown>);
  if (entries.length !== 1) return null;
  const [key, label] = entries[0]!;
  if (key !== marker + choice.prompt && key !== marker + choice.header) return null;
  if (typeof label !== "string") return null;
  const selected = choice.options.find((option) => option.label === label);
  return selected ? { value: selected.value, label: selected.label } : null;
}

/** Reserve the marker namespace by map key, never by searching answer values. */
export function hasQuestionMarker(answer: unknown): boolean {
  let parsed = answer;
  if (typeof parsed === "string") {
    const trimmed = parsed.trim();
    if (trimmed.startsWith("[Q:")) return true;
    try { parsed = JSON.parse(trimmed); } catch { return trimmed.startsWith("{") && trimmed.includes('"[Q:'); }
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return false;
  return Object.keys(parsed as Record<string, unknown>).some((key) => key.startsWith("[Q:"));
}
