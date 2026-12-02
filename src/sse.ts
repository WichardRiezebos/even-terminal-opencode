// Upstream SSE connection to OpenChamber with reconnect + backoff,
// plus a pure SSE parser for tests.

import { setTimeout as delay } from "node:timers/promises";

export interface UpstreamEvent {
  id?: string;
  type: string;
  properties: Record<string, unknown>;
  /** Local provenance only; never serialized to Even. */
  source?: "primary" | "secondary";
}

export type UpstreamHandler = (event: UpstreamEvent) => void;

/** Exponential backoff schedule: 500ms -> max 30s, +-20% jitter. */
export function backoffDelay(attempt: number, rand: () => number = Math.random): number {
  const base = Math.min(500 * 2 ** attempt, 30_000);
  const jitter = 0.8 + rand() * 0.4; // 80%..120%
  return Math.round(base * jitter);
}

/** Incremental SSE parser: feed chunks, get `data:` payloads per event. */
export function createSseParser(onData: (data: string) => void): {
  push: (chunk: string) => void;
} {
  let buffer = "";
  return {
    push(chunk: string) {
      buffer += chunk;
      let idx: number;
      while ((idx = buffer.search(/\r?\n\r?\n/)) !== -1) {
        const rawEvent = buffer.slice(0, idx);
        const delimiter = buffer.slice(idx).match(/^\r?\n\r?\n/)?.[0] ?? "\n\n";
        buffer = buffer.slice(idx + delimiter.length);
        const dataLines = rawEvent
          .split(/\r?\n/)
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trimStart());
        if (dataLines.length > 0) onData(dataLines.join("\n"));
      }
    },
  };
}

/** Normalizes an SSE data payload into an UpstreamEvent (or null to ignore). */
export function parseUpstreamData(payload: string): UpstreamEvent | null {
  return parseUpstreamEvent(payload);
}

interface SseController {
  abort(): void;
}

interface SseDeps {
  url: string;
  authorization?: string;
  fetchImpl?: typeof fetch;
  onEvent: UpstreamHandler;
  source?: "primary" | "secondary";
  onConnected?: () => void;
  onDisconnected?: () => void;
  signal?: AbortSignal;
  rand?: () => number;
  /** injectable sleep for tests (defaults to real timers) */
  sleep?: (ms: number) => Promise<void>;
}

/** The authenticated feed must be an exact, local OpenCode event endpoint. */
export function isLocalEventUrl(url: string): boolean {
  const match = /^http:\/\/127\.0\.0\.1:([1-9]\d{0,4})\/api\/event$/.exec(url);
  return match !== null && match[0] === url && Number(match[1]) <= 65_535;
}

/**
 * Opens the upstream event stream and keeps it alive with reconnects.
 * Events are dispatched synchronously; parsing failures are skipped.
 */
export function connectUpstream(deps: SseDeps): SseController {
  if (deps.authorization !== undefined && !isLocalEventUrl(deps.url)) {
    throw new Error("Authenticated event URL must be a local OpenCode event endpoint");
  }
  const fetchImpl = deps.fetchImpl ?? fetch;
  const rand = deps.rand ?? Math.random;
  const ac = new AbortController();
  const signal = deps.signal ? AbortSignal.any([ac.signal, deps.signal]) : ac.signal;
  let attempt = 0;

  void (async () => {
    while (!signal.aborted) {
      try {
        const res = await fetchImpl(deps.url, {
          signal,
          headers: {
            Accept: "text/event-stream",
            ...(deps.authorization !== undefined ? { Authorization: deps.authorization } : {}),
          },
          ...(deps.authorization !== undefined ? { redirect: "error" } : {}),
        });
        if (!res.ok || !res.body || (deps.authorization !== undefined &&
            !res.headers.get("content-type")?.toLowerCase().startsWith("text/event-stream"))) {
          await res.body?.cancel();
          throw new Error(`upstream HTTP ${res.status}`);
        }
        attempt = 0;
        deps.onConnected?.();
        const parser = createSseParser((data) => {
          const event = parseUpstreamEvent(data);
          if (event) deps.onEvent({ ...event, source: deps.source ?? "primary" });
        });
        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          parser.push(decoder.decode(value, { stream: true }));
        }
        deps.onDisconnected?.();
      } catch {
        deps.onDisconnected?.();
      }
      if (signal.aborted) return;
      const ms = backoffDelay(attempt++, rand);
      if (deps.sleep) await deps.sleep(ms);
      else await delay(ms, undefined, { signal }).catch(() => undefined);
    }
  })();

  return { abort: () => ac.abort() };
}

export function parseUpstreamEvent(payload: string): UpstreamEvent | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(payload);
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null) return null;
  const obj = parsed as Record<string, unknown>;
  const inner = typeof obj.payload === "object" && obj.payload !== null ? obj.payload : obj;
  const ev = inner as Record<string, unknown>;
  if (typeof ev.type !== "string") return null;
  // This is an internal normalized shape, never an accepted upstream event.
  if (ev.type === "session.inbox.user_prompt" || ev.type === "native.tool.started" || ev.type === "native.tool.ended") return null;
  const data = record(ev.data);
  const properties = record(ev.properties);
  return normalizeOpenChamberEvent({
    id: typeof ev.id === "string" ? ev.id : undefined,
    type: ev.type,
    properties: Object.keys(properties).length ? properties : data,
  });
}

function record(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}

/** Explicitly adapt the public V2 event subset; unknown/private events stay inert. */
function normalizeOpenChamberEvent(event: UpstreamEvent): UpstreamEvent | null {
  const p = event.properties;
  const sessionID = typeof p.sessionID === "string" && p.sessionID.trim() ? p.sessionID : "";
  const boundedIdentity = (value: unknown): string =>
    typeof value === "string" && value.trim() && value.length <= 256 ? value : "";
  const boundedToolName = (value: unknown): string =>
    typeof value === "string" && value.length <= 64 && /^[A-Za-z0-9_.-]+$/.test(value) ? value : "";
  if (event.type === "session.inbox.enqueued") {
    const inboxID = typeof p.inboxID === "string" && p.inboxID.trim() ? p.inboxID : "";
    const item = record(p.item);
    const payload = record(item.payload);
    const text = typeof payload.text === "string" ? capPromptText(payload.text) : "";
    if (!sessionID || !inboxID || item.type !== "user" || !text.trim()) return null;
    return { ...event, type: "session.inbox.user_prompt", properties: { sessionID, inboxID, text } };
  }
  if (event.type === "session.execution.started") {
    return sessionID ? { ...event, type: "session.status", properties: { sessionID, status: { type: "busy" } } } : null;
  }
  if (event.type === "session.execution.succeeded" || event.type === "session.execution.interrupted") {
    if (!sessionID) return null;
    if (event.type.endsWith("interrupted") && p.reason === "shutdown") return null;
    return { ...event, type: "session.status", properties: { sessionID, status: { type: "idle" } } };
  }
  if (event.type === "session.tool.input.started" || event.type === "session.tool.called") {
    const toolUseID = boundedIdentity(p.id);
    const name = boundedToolName(p.name);
    if (!boundedIdentity(sessionID) || !toolUseID || (event.type.endsWith("started") && !name)) return null;
    return { ...event, type: "native.tool.started", properties: { sessionID, toolUseID: `native:tool:${toolUseID}`, ...(name ? { name } : {}) } };
  }
  if (event.type === "session.tool.success" || event.type === "session.tool.failed") {
    const toolUseID = boundedIdentity(p.id);
    if (!boundedIdentity(sessionID) || !toolUseID) return null;
    return {
      ...event,
      type: "native.tool.ended",
      properties: { sessionID, toolUseID: `native:tool:${toolUseID}`, status: event.type.endsWith("failed") ? "failed" : "success" },
    };
  }
  if (event.type === "session.shell.started" || event.type === "session.shell.ended") {
    const shell = record(p.shell);
    const shellID = boundedIdentity(shell.id);
    if (!boundedIdentity(sessionID) || !shellID) return null;
    return {
      ...event,
      type: event.type.endsWith("started") ? "native.tool.started" : "native.tool.ended",
      properties: {
        sessionID,
        toolUseID: `native:shell:${shellID}`,
        ...(event.type.endsWith("started")
          ? { name: "shell" }
          : {
              status: typeof shell.signal === "string" && shell.signal
                ? "failed"
                : typeof shell.exit === "number" ? shell.exit === 0 ? "success" : "failed" : "finished",
            }),
      },
    };
  }
  if (!event.type.startsWith("session.text.")) return event;
  // Only public assistant text events are normalized. Other session.text
  // variants may contain reasoning/tool input and must never become deltas.
  if (!["session.text.started", "session.text.delta", "session.text.ended"].includes(event.type)) return null;
  const messageID = typeof p.assistantMessageID === "string" && p.assistantMessageID.trim() ? p.assistantMessageID : "";
  const ordinal = p.ordinal;
  if (!sessionID || !messageID || typeof ordinal !== "number" || !Number.isSafeInteger(ordinal) || ordinal < 0) return null;
  const partID = `${messageID}:${ordinal}`;
  if (event.type === "session.text.delta") {
    const delta = typeof p.delta === "string" ? p.delta : "";
    return delta ? { ...event, type: "message.part.delta", properties: { sessionID, messageID, partID, field: "text", delta } } : null;
  }
  const text = event.type === "session.text.started" ? "" : p.text;
  if (typeof text !== "string") return null;
  return {
    ...event,
    type: "message.part.updated",
    properties: { part: { sessionID, messageID, id: partID, type: "text", text } },
  };
}

/** Cap UTF-16 code units, backing off rather than returning a lone surrogate. */
export function capPromptText(text: string): string {
  if (text.length <= 4000) return text;
  let end = 4000;
  const last = text.charCodeAt(end - 1);
  const next = text.charCodeAt(end);
  if (last >= 0xd800 && last <= 0xdbff && next >= 0xdc00 && next <= 0xdfff) end--;
  return text.slice(0, end);
}
