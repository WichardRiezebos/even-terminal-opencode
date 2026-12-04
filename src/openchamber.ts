// OpenChamber local API client (:57123). Endpoints verified against the
// OpenChamber desktop app (v1.22) — see vendor/ README notes.

import { execFileSync } from "node:child_process";
import { isLocalEventUrl } from "./sse.ts";

export interface OcSession {
  id: string;
  title?: string;
  directory?: string;
  projectID?: string;
  parentID?: string | null;
  agent?: string;
  model?: { id: string; providerID: string; variant?: string };
  time?: { created?: number; updated?: number; archived?: number | null };
}

export interface OcMessage {
  info: { id: string; role: string; time?: { created?: number } };
  parts: Array<{
    type: string;
    text?: string;
    synthetic?: boolean;
    ignored?: boolean;
    tool?: string;
    callID?: string;
    state?: {
      status?: string;
      title?: string;
      input?: unknown;
      output?: string;
      metadata?: unknown;
    };
  }>;
}

/** Pending permission as served by GET /api/permission. */
export interface OcPermission {
  id: string;
  sessionID?: string;
  sessionId?: string;
  type?: string;
  title?: string;
  pattern?: string | string[];
  patterns?: string[];
  metadata?: { always?: string[] } & Record<string, unknown>;
  [key: string]: unknown;
}

/** Ask-user question as surfaced by opencode's question API. */
export interface OcQuestion {
  id: string;
  sessionID?: string;
  sessionId?: string;
  questions?: Array<{
    question?: string;
    header?: string;
    multiple?: boolean;
    options?: Array<{ label?: string; description?: string }>;
  }>;
  [key: string]: unknown;
}

export interface OcSessionActivity {
  [sessionId: string]: { type: string };
}

const DEFAULT_TIMEOUT_MS = 8000;

function collection<T>(value: unknown, label: string, normalize: (item: unknown) => T | null): T[] {
  const rows = Array.isArray(value)
    ? value
    : typeof value === "object" && value !== null && Array.isArray((value as { data?: unknown }).data)
      ? (value as { data: unknown[] }).data
      : null;
  if (!rows) throw new Error(`OpenChamber ${label}: invalid collection response`);
  return rows.map(normalize).filter((row): row is T => row !== null);
}

function normalizeSession(value: unknown): OcSession {
  if (typeof value !== "object" || value === null || typeof (value as { id?: unknown }).id !== "string") {
    throw new Error("OpenChamber session: invalid row");
  }
  const row = value as OcSession & { location?: { directory?: unknown } };
  if (row.directory === undefined && typeof row.location?.directory === "string") {
    return { ...row, directory: row.location.directory };
  }
  return row;
}

function normalizeProject(value: unknown): { id: string; worktree?: string; sandboxes?: string[] } {
  if (typeof value !== "object" || value === null || typeof (value as { id?: unknown }).id !== "string") {
    throw new Error("OpenChamber project: invalid row");
  }
  const row = value as { id: string; worktree?: string; sandboxes?: string[]; canonical?: unknown };
  return {
    ...row,
    ...(row.worktree === undefined && typeof row.canonical === "string" ? { worktree: row.canonical } : {}),
  };
}

function normalizeMessage(value: unknown): OcMessage | null {
  if (typeof value !== "object" || value === null) throw new Error("OpenChamber message: invalid row");
  const row = value as { info?: OcMessage["info"]; parts?: OcMessage["parts"]; id?: unknown; type?: unknown; text?: unknown; content?: unknown; time?: { created?: number }; synthetic?: unknown };
  if (row.info && Array.isArray(row.parts)) {
    if (!["user", "assistant"].includes(row.info.role)) return null;
    return {
      info: row.info,
      parts: row.parts.filter((part) =>
        !part.synthetic && !part.ignored && (part.type === "text" || part.type === "tool"),
      ),
    };
  }
  if (typeof row.id !== "string" || typeof row.type !== "string") {
    throw new Error("OpenChamber message: invalid row");
  }
  if (row.synthetic === true || !["user", "assistant"].includes(row.type)) {
    return null;
  }
  const parts: OcMessage["parts"] = [];
  if (row.type === "user" && typeof row.text === "string") {
    parts.push({ type: "text", text: row.text });
  } else if (row.type === "assistant") {
    if (!Array.isArray(row.content)) return null;
    for (const item of row.content) {
      if (typeof item !== "object" || item === null) continue;
      const part = item as { type?: unknown; text?: unknown; name?: unknown; synthetic?: unknown; ignored?: unknown };
      if (part.synthetic === true || part.ignored === true) continue;
      if (part.type === "text" && typeof part.text === "string") {
        parts.push({ type: "text", text: part.text });
      } else if (part.type === "tool" && typeof part.name === "string") {
        // Only the public tool name is safe history metadata; omit inputs, results and internals.
        parts.push({ type: "tool", tool: part.name });
      }
    }
  }
  return { info: { id: row.id, role: row.type, time: row.time }, parts };
}

export class OpenChamberClient {
  private readonly base: string;
  private readonly fetchImpl: typeof fetch;

  constructor(base: string, fetchImpl: typeof fetch = fetch) {
    this.base = base;
    this.fetchImpl = fetchImpl;
  }

  /** Submit a native form answer to this configured OpenChamber origin only. */
  async replyForm(sessionId: string, formId: string, value: string, secondary?: { url: string; authorization: string }): Promise<number> {
    if (secondary && !isLocalEventUrl(secondary.url)) throw new Error("Invalid configured secondary event endpoint");
    const base = secondary ? new URL(secondary.url).origin : this.base;
    const authorization = secondary?.authorization;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), DEFAULT_TIMEOUT_MS);
    try {
      const response = await this.fetchImpl(
        `${base}/api/session/${encodeURIComponent(sessionId)}/form/${encodeURIComponent(formId)}/reply`,
        {
          method: "POST",
          redirect: "error",
          signal: controller.signal,
          headers: { Accept: "application/json", "Content-Type": "application/json", ...(authorization ? { Authorization: authorization } : {}) },
          body: JSON.stringify({ answer: { q0: value } }),
        },
      );
      if (response.status !== 204) {
        await response.body?.cancel();
        throw Object.assign(new Error("OpenChamber form reply was not accepted"), {
          statusCode: response.status === 404 || response.status === 409 ? response.status : 502,
        });
      }
      return response.status;
    } finally {
      clearTimeout(timer);
    }
  }

  // ── direct opencode server access ─────────────────────
  // OpenChamber's local HTTP API has no reply routes (the desktop app
  // answers asks/permissions via internal IPC). The opencode server itself
  // exposes them with HTTP Basic auth (user "opencode", password from the
  // serve process env OPENCODE_SERVER_PASSWORD).

  private directBase = "";
  private directAuth = "";

  /** Find the opencode serve process: port from argv, password from env. */
  async resolveDirectServer(
    run: (cmd: string, args: string[]) => string = (cmd, args) =>
      execFileSync(cmd, args, { encoding: "utf8" }),
  ): Promise<boolean> {
    try {
      const pgrepOut = run("pgrep", ["-f", "opencode serve"]);
      for (const pid of pgrepOut.split("\n").filter(Boolean)) {
        const env = run("ps", ["eww", pid]);
        const port = env.match(/--port (\d+)/)?.[1];
        const password = env.match(/OPENCODE_SERVER_PASSWORD=([^\s]+)/)?.[1];
        if (port && password) {
          this.directBase = `http://127.0.0.1:${port}`;
          this.directAuth = `Basic ${Buffer.from(`opencode:${password}`).toString("base64")}`;
          return true;
        }
      }
    } catch {
      // ps/pgrep unavailable or no opencode serve process
    }
    return false;
  }

  private async directRequest<T>(path: string, body: unknown, directory?: string): Promise<T> {
    if (!this.directBase) {
      const ok = await this.resolveDirectServer();
      if (!ok) throw new Error("opencode server not discoverable");
    }
    const qs = directory ? `?directory=${encodeURIComponent(directory)}` : "";
    const res = await this.fetchImpl(`${this.directBase}${path}${qs}`, {
      method: "POST",
      headers: {
        Authorization: this.directAuth,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(body),
    });
    if (res.status === 401) {
      this.resetDirectServer();
      throw new Error(`opencode ${path} -> HTTP 401 (re-discovering)`);
    }
    if (!res.ok) throw new Error(`opencode ${path} -> HTTP ${res.status}`);
    if (res.status === 204) return undefined as T;
    const ct = res.headers.get("content-type") ?? "";
    if (!ct.includes("json")) return undefined as T;
    return (await res.json()) as T;
  }

  /**
   * Reply to an opencode question directly on the opencode server.
   * `answers` is one array of selected labels per question (multi-select).
   */
  replyQuestionDirect(requestId: string, answers: string[][], directory?: string): Promise<unknown> {
    return this.directRequest(`/question/${encodeURIComponent(requestId)}/reply`, { answers }, directory);
  }

  /** Reply to an opencode permission request directly (reply: once|always|reject). */
  replyPermissionDirect(requestId: string, reply: string, directory?: string): Promise<unknown> {
    return this.directRequest(`/permission/${encodeURIComponent(requestId)}/reply`, { reply }, directory);
  }

  /** Invalidate direct-server discovery (e.g. after a 401). */
  resetDirectServer(): void {
    this.directBase = "";
    this.directAuth = "";
  }

  private async request<T>(
    path: string,
    init: RequestInit & { timeoutMs?: number; expectedStatus?: number } = {},
  ): Promise<T> {
    const controller = new AbortController();
    const timer = setTimeout(
      () => controller.abort(),
      init.timeoutMs ?? DEFAULT_TIMEOUT_MS,
    );
    try {
      const { timeoutMs: _timeoutMs, expectedStatus, ...requestInit } = init;
      const res = await this.fetchImpl(`${this.base}${path}`, {
        ...requestInit,
        signal: controller.signal,
        headers: {
          Accept: "application/json",
          ...(requestInit.body ? { "Content-Type": "application/json" } : {}),
          ...requestInit.headers,
        },
      });
      if (expectedStatus !== undefined && res.status !== expectedStatus) {
        await res.body?.cancel();
        throw new Error(`OpenChamber ${requestInit.method ?? "GET"} ${path} -> HTTP ${res.status}`);
      }
      if (!res.ok) {
        throw new Error(`OpenChamber ${init.method ?? "GET"} ${path} -> HTTP ${res.status}`);
      }
      if (res.status === 204) return undefined as T;
      const ct = res.headers.get("content-type") ?? "";
      if (!ct.includes("json")) {
        throw new Error(`OpenChamber ${path}: unexpected content-type ${ct || "(none)"}`);
      }
      return (await res.json()) as T;
    } finally {
      clearTimeout(timer);
    }
  }

  async listSessions(directory?: string): Promise<OcSession[]> {
    const qs = directory ? `?directory=${encodeURIComponent(directory)}` : "";
    return collection(await this.request<unknown>(`/api/session${qs}`), "sessions", normalizeSession);
  }

  /** Create a new session (defaults to OpenChamber's default directory). */
  createSession(title?: string, directory?: string): Promise<OcSession> {
    const qs = directory ? `?directory=${encodeURIComponent(directory)}` : "";
    return this.request<OcSession>(`/api/session${qs}`, {
      method: "POST",
      body: JSON.stringify({ title: title ?? "New chat" }),
      headers: { "Content-Type": "application/json" },
      timeoutMs: 15000,
    });
  }

  async listProjects(): Promise<Array<{ id: string; worktree?: string; sandboxes?: string[] }>> {
    return collection(await this.request<unknown>("/api/project"), "projects", normalizeProject);
  }

  sessionActivity(): Promise<OcSessionActivity> {
    return this.request<OcSessionActivity>("/api/session-activity");
  }

  async messages(sessionId: string, directory?: string): Promise<OcMessage[]> {
    const qs = directory ? `?directory=${encodeURIComponent(directory)}` : "";
    const response = await this.request<unknown>(
      `/api/session/${encodeURIComponent(sessionId)}/message${qs}`,
    );
    // The legacy API already returns the internal shape in chronological order.
    if (Array.isArray(response)) return response as OcMessage[];
    // Current OpenChamber envelopes are newest-first.
    return collection(response, "messages", normalizeMessage).reverse();
  }

  /** Enqueue a prompt on the primary OpenCode server and return its inbox ID. */
  enqueuePrompt(
    sessionId: string,
    text: string,
    directory?: string,
  ): Promise<{ id: string; sessionID: string; type: "user" }> {
    const qs = directory ? `?directory=${encodeURIComponent(directory)}` : "";
    return this.request<{ data?: unknown }>(
      `/api/session/${encodeURIComponent(sessionId)}/prompt${qs}`,
      {
        method: "POST",
        body: JSON.stringify({ text }),
        headers: { "Content-Type": "application/json" },
        timeoutMs: 15000,
        expectedStatus: 200,
      } as RequestInit & { timeoutMs?: number; expectedStatus: number },
    ).then((response) => {
      const data = response.data;
      if (
        typeof data !== "object" || data === null ||
        typeof (data as { id?: unknown }).id !== "string" ||
        !(data as { id: string }).id.trim() ||
        (data as { sessionID?: unknown }).sessionID !== sessionId ||
        (data as { type?: unknown }).type !== "user"
      ) {
        throw new Error("OpenChamber prompt: invalid inbox acknowledgement");
      }
      return data as { id: string; sessionID: string; type: "user" };
    });
  }

  pendingPermissions(): Promise<OcPermission[]> {
    return this.request<OcPermission[]>("/api/permission");
  }

  pendingQuestions(): Promise<OcQuestion[]> {
    return this.request<OcQuestion[]>("/api/question");
  }

  replyPermission(
    sessionId: string,
    requestId: string,
    response: "once" | "always" | "reject",
    directory?: string,
  ): Promise<void> {
    const qs = directory ? `?directory=${encodeURIComponent(directory)}` : "";
    return this.request<void>(
      `/api/session/${encodeURIComponent(sessionId)}/permission/${encodeURIComponent(requestId)}/reply${qs}`,
      { method: "POST", body: JSON.stringify({ response }), headers: { "Content-Type": "application/json" } },
    );
  }

  replyQuestion(
    sessionId: string,
    requestId: string,
    answers: string[],
    directory?: string,
  ): Promise<void> {
    const qs = directory ? `?directory=${encodeURIComponent(directory)}` : "";
    return this.request<void>(
      `/api/session/${encodeURIComponent(sessionId)}/question/${encodeURIComponent(requestId)}/reply${qs}`,
      { method: "POST", body: JSON.stringify({ answers }), headers: { "Content-Type": "application/json" } },
    );
  }

  rejectQuestion(sessionId: string, requestId: string, directory?: string): Promise<void> {
    const qs = directory ? `?directory=${encodeURIComponent(directory)}` : "";
    return this.request<void>(
      `/api/session/${encodeURIComponent(sessionId)}/question/${encodeURIComponent(requestId)}/reject${qs}`,
      { method: "POST", body: JSON.stringify({}) },
    );
  }

  interrupt(sessionId: string, directory?: string): Promise<void> {
    const qs = directory ? `?directory=${encodeURIComponent(directory)}` : "";
    return this.request<void>(
      `/api/session/${encodeURIComponent(sessionId)}/interrupt${qs}`,
      { method: "POST", body: JSON.stringify({}) },
    );
  }
}
