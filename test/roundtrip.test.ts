import { test } from "node:test";
import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { MessageHub } from "../src/hub.ts";
import { OpenChamberClient } from "../src/openchamber.ts";
import { createOpencodeProvider } from "../src/provider.ts";
import { normalizeQuestionForm } from "../src/questions.ts";

// ── stub OpenChamber ────────────────────────────────────

interface Stub {
  url: string;
  requests: Array<{ path: string; query?: string; body: unknown; authorization?: string }>;
  setSessions(list: unknown): void;
  setPermissions(list: unknown[]): void;
  setQuestions(list: unknown[]): void;
  setProjects(list: unknown): void;
  setProject2Sessions(list: unknown): void;
  createdSessions: Array<{ id: string }>;
  setMessages(list: unknown): void;
  setPromptResponse(status: number, body?: unknown): void;
  pushEvent(payload: unknown): void;
  waitEventReady(): Promise<void>;
  holdPromptResponses(): void;
  waitHeldPromptResponses(count: number): Promise<void>;
  releasePromptResponse(index: number): void;
  holdFormResponses(): void;
  waitHeldFormResponses(count: number): Promise<void>;
  releaseFormResponse(index: number, status?: number): void;
  close(): Promise<void>;
  closeAllConnections(): void;
}

function startStub(eventStatus = 200): Promise<Stub> {
  const requests: Array<{ path: string; query?: string; body: unknown; authorization?: string }> = [];
  let sessions: unknown[] = [];
  let permissions: unknown[] = [];
  let questions: unknown[] = [];
  let projectRows: unknown[] = [{ id: "p1", worktree: "/tmp/project", sandboxes: [] }];
  let project2Sessions: unknown[] = [];
  let messages: unknown[] = [];
  const createdSessions: Array<{ id: string }> = [];
  const sseClients = new Set<ServerResponse>();
  let resolveEventReady!: () => void;
  const eventReady = new Promise<void>((resolve) => (resolveEventReady = resolve));
  let holdPrompts = false;
  const heldPrompts: Array<{ response: ServerResponse; status: number; body: unknown }> = [];
  let promptResponseOverride: { status: number; body: unknown } | null = null;
  let holdForms = false;
  const heldForms: ServerResponse[] = [];
  const formWaiters: Array<{ count: number; resolve: () => void }> = [];
  const promptWaiters: Array<{ count: number; resolve: () => void }> = [];

  const server: Server = createServer((req, res) => {
    void handle(req, res);
  });

  async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? "/", "http://stub");
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : {};
    requests.push({ path: url.pathname, query: url.search, body, authorization: req.headers.authorization });

    if (url.pathname.endsWith("/prompt_async")) {
      res.writeHead(404).end();
      return;
    }
    if (url.pathname === "/api/session" && req.method === "GET") {
      const dir = url.searchParams.get("directory");
      if (dir === "/tmp/project2") return send(res, project2Sessions);
      return send(res, sessions);
    }
    if (url.pathname === "/api/session-activity") return send(res, { ses1: { type: "busy" } });
    if (url.pathname === "/api/permission") return send(res, permissions);
    if (url.pathname === "/api/question") return send(res, questions);
    if (url.pathname === "/api/project") return send(res, projectRows);

    if (["ses1", "ses2", "current"].some((id) => url.pathname === `/api/session/${id}/message`)) {
      return send(res, messages);
    }
    if (url.pathname === "/api/global/event" || url.pathname === "/api/event") {
      if (eventStatus !== 200) {
        res.writeHead(eventStatus).end();
        resolveEventReady();
        return;
      }
      res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
      res.write(":ok\n\n");
      sseClients.add(res);
      resolveEventReady();
      req.on("close", () => sseClients.delete(res));
      return;
    }
    if (url.pathname === "/api/session" && req.method === "POST") {
      createdSessions.push({ id: "ses_new1" });
      return send(res, { id: "ses_new1", title: "New chat", directory: "/tmp/project" });
    }
    if (url.pathname.includes("/form/") && url.pathname.endsWith("/reply") && holdForms) {
      heldForms.push(res);
      for (let i = formWaiters.length - 1; i >= 0; i--) {
        if (heldForms.length >= formWaiters[i]!.count) formWaiters.splice(i, 1)[0]!.resolve();
      }
      return;
    }
    if (url.pathname.includes("/form/") && url.pathname.endsWith("/reply")) {
      res.writeHead(204).end();
      return;
    }
    if (/^\/api\/session\/[^/]+\/prompt$/.test(url.pathname) && req.method === "POST") {
      const sessionID = decodeURIComponent(url.pathname.split("/")[3]!);
      const inboxNumber = requests.filter((entry) => entry.path.endsWith("/prompt")).length;
      if (typeof body.text !== "string" || Object.keys(body).length !== 1) {
        res.writeHead(400).end();
        return;
      }
      const result = promptResponseOverride ?? {
        status: 200,
        body: { data: { id: `inbox-${inboxNumber}`, sessionID, type: "user" } },
      };
      promptResponseOverride = null;
      if (holdPrompts) {
        heldPrompts.push({ response: res, ...result });
        for (let i = promptWaiters.length - 1; i >= 0; i--) {
          if (heldPrompts.length >= promptWaiters[i]!.count) promptWaiters.splice(i, 1)[0]!.resolve();
        }
        return;
      }
      res.writeHead(result.status, { "Content-Type": "application/json" }).end(JSON.stringify(result.body));
      return;
    }
    // capture reply routes, then ack
    send(res, { ok: true });
  }

  function send(res: ServerResponse, data: unknown): void {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(data));
  }

  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address() as { port: number };
      resolve({
        url: `http://127.0.0.1:${addr.port}`,
        requests,
        setSessions: (l) => (sessions = l as unknown[]),
        setPermissions: (l) => (permissions = l),
        setQuestions: (l) => (questions = l),
        setProjects: (l) => (projectRows = l as unknown[]),
        setProject2Sessions: (l) => (project2Sessions = l as unknown[]),
        createdSessions,
        setMessages: (l) => (messages = l as unknown[]),
        setPromptResponse: (status, responseBody = { data: { id: "inbox-override", sessionID: "ses1", type: "user" } }) => {
          promptResponseOverride = { status, body: responseBody };
        },
        pushEvent: (payload) => {
          for (const client of sseClients) client.write(`data: ${JSON.stringify({ payload })}\n\n`);
        },
        waitEventReady: () => eventReady,
        holdPromptResponses: () => { holdPrompts = true; },
        waitHeldPromptResponses: (count) => heldPrompts.length >= count
          ? Promise.resolve()
          : new Promise<void>((resolve, reject) => {
              const timer = setTimeout(() => reject(new Error("timed out waiting for held prompts")), 2000);
              promptWaiters.push({ count, resolve: () => { clearTimeout(timer); resolve(); } });
            }),
        releasePromptResponse: (index) => {
          const held = heldPrompts.splice(index, 1)[0];
          if (!held) throw new Error(`no held prompt response at index ${index}`);
          held.response.writeHead(held.status, { "Content-Type": "application/json" }).end(JSON.stringify(held.body));
        },
        holdFormResponses: () => { holdForms = true; },
        waitHeldFormResponses: (count) => heldForms.length >= count
          ? Promise.resolve()
          : new Promise<void>((resolve, reject) => {
              const timer = setTimeout(() => reject(new Error("timed out waiting for held form replies")), 2000);
              formWaiters.push({ count, resolve: () => { clearTimeout(timer); resolve(); } });
            }),
        releaseFormResponse: (index, status = 204) => {
          const response = heldForms.splice(index, 1)[0];
          if (!response) throw new Error(`no held form response at index ${index}`);
          response.writeHead(status).end();
        },
        close: () => new Promise((r) => server.close(() => r())),
        closeAllConnections: () => server.closeAllConnections(),
      });
    });
  });
}

// ── rig ─────────────────────────────────────────────────

async function startRig(withSecondary: boolean | "denied" = false): Promise<{
  bridgeUrl: string;
  stub: Stub;
  secondaryStub?: Stub;
  provider: Awaited<ReturnType<typeof import("../src/provider.ts")["createOpencodeProvider"]>> & {
    syncNow: () => Promise<void>;
  };
  close: () => Promise<void>;
}> {
  const stub = await startStub();
  const secondaryStub = withSecondary ? await startStub(withSecondary === "denied" ? 401 : 200) : undefined;
  const hub = new MessageHub();
  const oc = new OpenChamberClient(stub.url);
  const provider = createOpencodeProvider({
    oc,
    hub,
    eventUrl: `${stub.url}/api/global/event`,
    secondaryEvent: secondaryStub
      ? { url: `${secondaryStub.url}/api/event`, authorization: "Basic dGVzdDpmaXh0dXJl" }
      : undefined,
    mergeTtlMs: 50,
    registryPath: `${tmpdir()}/eto-test-registry-${process.pid}-${Math.random().toString(36).slice(2)}.json`,
  });
  const { createBridgeServer } = await import("../src/server.ts");
  const bridge = createBridgeServer({ provider, hub, token: "testtoken" });
  await new Promise<void>((resolve) => bridge.listen(0, "127.0.0.1", resolve));
  const addr = bridge.address() as { port: number };
  provider.start();
  await new Promise((r) => setTimeout(r, 60)); // let upstream connect + sync
  return {
    bridgeUrl: `http://127.0.0.1:${addr.port}`,
    stub,
    secondaryStub,
    provider: provider as typeof provider & { syncNow: () => Promise<void> },
    close: async () => {
      provider.stop();
      bridge.close();
      bridge.closeAllConnections();
      const primaryClose = stub.close();
      stub.closeAllConnections();
      const secondaryClose = secondaryStub?.close();
      secondaryStub?.closeAllConnections();
      await Promise.all([primaryClose, secondaryClose]);
      await new Promise((r) => setTimeout(r, 20));
    },
  };
}

/** Collect bridge SSE messages until predicate matches or timeout. */
async function collectSse(
  url: string,
  opts: {
    until?: (msg: Record<string, unknown>) => boolean;
    max?: number;
    timeoutMs?: number;
    onReady?: () => void;
    onMessage?: (msg: Record<string, unknown>) => void;
  } = {},
): Promise<Array<Record<string, unknown>>> {
  const controller = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, opts.timeoutMs ?? 2000);
  const res = await fetch(url, { signal: controller.signal });
  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  const messages: Array<Record<string, unknown>> = [];
  let buffer = "";
  try {
    while (messages.length < (opts.max ?? 100)) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += new TextDecoder().decode(value);
      let idx: number;
      while ((idx = buffer.indexOf("\n\n")) !== -1) {
        const raw = buffer.slice(0, idx);
        buffer = buffer.slice(idx + 2);
        if (raw.trim() === ":ok") opts.onReady?.();
        for (const line of raw.split("\n")) {
          if (!line.startsWith("data:")) continue;
          const message = JSON.parse(line.slice(5).trim()) as Record<string, unknown>;
          messages.push(message);
          opts.onMessage?.(message);
        }
      }
      if (opts.until && messages.some(opts.until)) break;
    }
  } catch (err) {
    if ((err as Error).name !== "AbortError") throw err;
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
  if (timedOut) throw new Error(`SSE collection timed out after ${opts.timeoutMs ?? 2000}ms`);
  return messages;
}

async function post(
  url: string,
  body: unknown,
  token = "testtoken",
): Promise<{ status: number; json: Record<string, unknown> }> {
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
    body: JSON.stringify(body),
  });
  const text = await res.text();
  return { status: res.status, json: text ? (JSON.parse(text) as Record<string, unknown>) : {} };
}

function beforeStreamEnds<T>(value: Promise<T>, stream: Promise<unknown>): Promise<T> {
  return Promise.race([value, stream.then(() => { throw new Error("SSE ended before expected observation"); })]);
}

async function observeNativeMessage(
  rig: Awaited<ReturnType<typeof startRig>>,
  match: (message: Record<string, unknown>) => boolean,
  sendEvent: () => void,
): Promise<Record<string, unknown>> {
  let signalReady!: () => void;
  const ready = new Promise<void>((resolve) => { signalReady = resolve; });
  const stream = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&token=testtoken`, {
    onReady: signalReady, until: match, timeoutMs: 3000,
  });
  await beforeStreamEnds(ready, stream);
  sendEvent();
  const matched = (await stream).find(match);
  assert.ok(matched);
  return matched;
}

const TOKEN = "testtoken";
const AUTH = { Authorization: `Bearer ${TOKEN}` };

const SESSION_ROW = {
  id: "ses1",
  title: "Fix the bug",
  directory: "/tmp/project",
  time: { updated: 1_700_000_000_000 },
};

// ── tests ───────────────────────────────────────────────

test("current OpenChamber session listing", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions({
      data: [
        {
          id: "current",
          title: "Current session",
          location: { directory: "/tmp/current-project" },
          model: { id: "model-x", providerID: "provider-x" },
          time: { updated: 1_700_000_000_000 },
        },
        { id: "archived", title: "Archived", time: { updated: 1_700_000_000_001, archived: 1 } },
        { id: "child", title: "Child", parentID: "current", time: { updated: 1_700_000_000_002 } },
      ],
      cursor: "not-followed",
    });
    rig.stub.setProjects({ data: [{ id: "project-current", canonical: "/tmp/current-project" }], cursor: null });
    const normalized = await new OpenChamberClient(rig.stub.url).listSessions();
    assert.equal(normalized[0]!.directory, "/tmp/current-project");
    assert.equal(normalized[0]!.model?.id, "model-x");
    const response = await fetch(`${rig.bridgeUrl}/api/sessions?token=testtoken&provider=claude&limit=10`);
    const body = (await response.json()) as { sessions: Array<{ id: string; title: string; cwd: string }> };
    assert.equal(response.status, 200);
    assert.deepEqual(body.sessions.map((session) => session.id), ["current"]);
    assert.equal(body.sessions[0]!.title, "current… · Current session");
    assert.equal(body.sessions[0]!.cwd, "/tmp/current-project");
  } finally {
    await rig.close();
  }
});

test("current OpenChamber history", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions({
      data: [{ id: "current", title: "History session", location: { directory: "/tmp/current-project" } }],
      cursor: "not-followed",
    });
    rig.stub.setMessages({
      data: [
        {
          id: "assistant-1",
          type: "assistant",
          content: [
            { type: "reasoning", text: "private reasoning must not escape" },
            { type: "text", text: "synthetic current part", synthetic: true },
            { type: "text", text: "ignored current part", ignored: true },
            { type: "text", text: "The answer" },
            { type: "tool", name: "bash", input: { command: "secret command" }, output: "secret result" },
          ],
        },
        { id: "user-1", type: "user", text: "Question" },
        { id: "synthetic-1", type: "assistant", synthetic: true, content: [{ type: "text", text: "synthetic leak" }] },
        { id: "idle-1", type: "idle", content: [{ type: "text", text: "lifecycle leak" }] },
        { id: "compact-1", type: "compaction", content: [{ type: "text", text: "compaction leak" }] },
        {
          info: { id: "legacy", role: "assistant" },
          parts: [
            { type: "text", text: "Legacy public text" },
            { type: "text", text: "synthetic legacy leak", synthetic: true },
            { type: "reasoning", text: "legacy reasoning leak" },
            { type: "text", text: "ignored legacy leak", ignored: true },
          ],
        },
      ],
      cursor: null,
    });
    await rig.provider.syncNow();
    const response = await fetch(`${rig.bridgeUrl}/api/sessions/current/history?token=testtoken&limit=20`);
    const body = (await response.json()) as { history: Array<{ role: string; text: string }> };
    assert.equal(response.status, 200);
    assert.deepEqual(body.history, [
      { role: "assistant", text: "Legacy public text" },
      { role: "user", text: "you: Question" },
      { role: "assistant", text: "The answer" },
      { role: "tool", text: "> bash" },
    ], JSON.stringify(body));
    assert.doesNotMatch(JSON.stringify(body.history), /reasoning|secret|synthetic|legacy leak|lifecycle|compaction/i);
  } finally {
    await rig.close();
  }
});

test("auth rejects requests without a token", async () => {
  const rig = await startRig();
  try {
    const res = await fetch(`${rig.bridgeUrl}/api/sessions`);
    assert.equal(res.status, 401);
  } finally {
    await rig.close();
  }
});

test("sessions listing maps opencode sessions with status", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW, { id: "sub", title: "subagent", parentID: "ses1" }]);
    const res = await fetch(`${rig.bridgeUrl}/api/sessions?token=${"testtoken"}&provider=claude&limit=10`);
    const body = (await res.json()) as { sessions: Array<{ id: string; status: string; provider: string }> };
    assert.equal(res.status, 200);
    assert.deepEqual(
      body.sessions.map((s) => s.id),
      ["ses1"],
    );
    assert.equal(body.sessions[0]!.status, "busy"); // from /api/session-activity
    assert.equal(body.sessions[0]!.provider, "claude");
  } finally {
    await rig.close();
  }
});

test("even-app flow: prompt streams user_prompt + busy, upstream deltas become text_delta, idle becomes result", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    rig.stub.setMessages([
      { info: { id: "m1", role: "user" }, parts: [{ type: "text", text: "do it" }] },
      { info: { id: "m2", role: "assistant" }, parts: [{ type: "text", text: "all done" }] },
    ]);
    await new Promise((r) => setTimeout(r, 60)); // allow syncSnapshot to learn sessions

    const ssePromise = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (m) => m.type === "result",
      timeoutMs: 3000,
    });
    await new Promise((r) => setTimeout(r, 30));

    const promptRes = await post(`${rig.bridgeUrl}/api/prompt`, { sessionId: "ses1", text: "do the thing" });
    assert.equal(promptRes.status, 202);
    assert.equal(promptRes.json.ok, true);
    assert.equal(promptRes.json.sessionId, "ses1");

    // bridge -> OpenChamber used the V2 prompt route and plain-text schema
    const promptCall = rig.stub.requests.find((r) => r.path === "/api/session/ses1/prompt");
    assert.ok(promptCall);
    assert.deepEqual(promptCall.body, { text: "do the thing" });
    assert.equal(rig.stub.requests.filter((r) => r.path.endsWith("/prompt")).length, 1);
    assert.equal(rig.secondaryStub, undefined, "the prompt is submitted only to the configured primary");

    // upstream stream -> deltas
    rig.stub.pushEvent({
      id: "e1",
      type: "message.part.updated",
      properties: { part: { id: "p1", messageID: "mm", sessionID: "ses1", type: "text", text: "hello" } },
    });
    rig.stub.pushEvent({
      id: "e2",
      type: "message.part.updated",
      properties: { part: { id: "p1", messageID: "mm", sessionID: "ses1", type: "text", text: "hello world" } },
    });
    rig.stub.pushEvent({ id: "e3", type: "session.status", properties: { sessionID: "ses1", status: { type: "idle" } } });

    const messages = await ssePromise;
    const types = messages.map((m) => m.type);
    assert.ok(types.includes("user_prompt"), `missing user_prompt in ${types.join(",")}`);
    assert.ok(types.includes("text_delta"), `missing text_delta in ${types.join(",")}`);
    assert.ok(types.includes("result"), `missing result in ${types.join(",")}`);
    const result = messages.find((m) => m.type === "result") as { text: string; success: boolean };
    assert.equal(result.success, true);
    assert.equal(result.text, "all done");
  } finally {
    await rig.close();
  }
});

test("permission-response routes ring decisions to OpenChamber reply", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await new Promise((r) => setTimeout(r, 60));

    // pending permission arrives -> bridge broadcasts permission_request
    rig.stub.setPermissions([{ id: "req1", sessionID: "ses1", type: "bash", title: "Run rm" }]);
    await rig.provider.syncNow();
    const requestPhase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (m) => m.type === "permission_request",
      timeoutMs: 3000,
    });
    const request = ((await requestPhase).find((m) => m.type === "permission_request") ?? {}) as {
      toolName: string;
      toolUseId: string;
    };
    assert.ok(request.toolName, "expected permission_request broadcast");
    assert.equal(request.toolName, "bash");
    assert.equal(request.toolUseId, "req1");

    // ring tap "allow" -> POST /api/permission-response -> OpenChamber reply
    const resultPhase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (m) => m.type === "permission_result",
      timeoutMs: 3000,
    });
    await new Promise((r) => setTimeout(r, 30));
    const reply = await post(`${rig.bridgeUrl}/api/permission-response`, {
      sessionId: "ses1",
      decision: "allow",
    });
    assert.equal(reply.status, 200);
    await new Promise((r) => setTimeout(r, 50)); // reply POST is fire-and-forget
    const replyCall = rig.stub.requests.find((r) => r.path === "/api/session/ses1/permission/req1/reply");
    assert.ok(replyCall, "expected permission reply request");
    assert.deepEqual(replyCall.body, { response: "once" });

    const resultMsg = (await resultPhase).find((m) => m.type === "permission_result") as {
      decision: string;
    } | undefined;
    assert.ok(resultMsg, "expected permission_result broadcast");
    assert.equal(resultMsg.decision, "allowed");
  } finally {
    await rig.close();
  }
});

test("interrupt routes to OpenChamber and marks idle", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    const res = await post(`${rig.bridgeUrl}/api/interrupt`, { sessionId: "ses1" });
    assert.equal(res.status, 200);
    await new Promise((r) => setTimeout(r, 50)); // interrupt POST is fire-and-forget
    const interrupt = rig.stub.requests.find((r) => r.path === "/api/session/ses1/interrupt");
    assert.ok(interrupt, "expected interrupt request to OpenChamber");
    // unknown session -> 404
    const missing = await post(`${rig.bridgeUrl}/api/interrupt`, { sessionId: "nope" });
    assert.equal(missing.status, 404);
  } finally {
    await rig.close();
  }
});

test("prompt without text is rejected", async () => {
  const rig = await startRig();
  try {
    const res = await post(`${rig.bridgeUrl}/api/prompt`, { sessionId: "ses1" });
    assert.equal(res.status, 400);
  } finally {
    await rig.close();
  }
});

test("prompt rejection, unexpected 2xx and malformed 200 never publish local success", async () => {
  const cases = [
    { status: 503, body: { error: "unavailable" } },
    { status: 201, body: { data: { id: "inbox-created", sessionID: "ses1", type: "user" } } },
    { status: 200, body: { data: { id: "inbox-malformed", sessionID: "other", type: "user" } } },
    { status: 200, body: { data: { id: "  ", sessionID: "ses1", type: "user" } } },
  ];
  for (const scenario of cases) {
    const rig = await startRig();
    try {
      rig.stub.setSessions([SESSION_ROW]);
      await rig.provider.syncNow();
      rig.stub.setPromptResponse(scenario.status, scenario.body);
      const result = await post(`${rig.bridgeUrl}/api/prompt`, { sessionId: "ses1", text: "must not appear" });
      assert.notEqual(result.status, 202, `HTTP ${scenario.status} must not acknowledge the G2 request`);
      const replay = await (await fetch(`${rig.bridgeUrl}/api/messages?sessionId=ses1&token=testtoken`)).json() as {
        messages: Array<Record<string, unknown>>;
      };
      assert.equal(replay.messages.some((message) => message.type === "user_prompt" || message.type === "status" && message.state === "busy"), false);
    } finally {
      await rig.close();
    }
  }
});

test("question lifecycle: asked event -> user_question, answer -> OpenChamber reply", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();

    rig.stub.pushEvent({
      id: "q-evt",
      type: "question.asked",
      properties: {
        sessionID: "ses1",
        id: "quest1",
        questions: [
          { question: "Which DB?", header: "Choice", options: [{ label: "SQLite", description: "embedded" }, { label: "Postgres", description: "server" }] },
        ],
      },
    });
    const phase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (m) => m.type === "user_question",
      timeoutMs: 3000,
    });
    const seen = await phase;
    const q = seen.find((m) => m.type === "user_question") as { questions: Array<{ question: string }>; toolUseId: string } | undefined;
    assert.ok(q, "expected user_question broadcast");
    assert.equal(q.questions[0]!.question, "Which DB?");
    assert.equal(q.toolUseId, "quest1");

    // answer via the Even app
    const reply = await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer: "SQLite" });
    assert.equal(reply.status, 200);
    await new Promise((r) => setTimeout(r, 50));
    const replyCall = rig.stub.requests.find((r) => r.path === "/api/session/ses1/question/quest1/reply");
    assert.ok(replyCall, "expected question reply request");
    assert.deepEqual(replyCall.body, { answers: ["SQLite"] });
  } finally {
    await rig.close();
  }
});

test("native choice roundtrip holds acknowledgement", async () => {
  const rig = await startRig(true);
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    let ready!: () => void;
    let resolveCard!: (message: Record<string, unknown>) => void;
    let confirmations = 0;
    const subscriberReady = new Promise<void>((resolve) => { ready = resolve; });
    const cardSeen = new Promise<Record<string, unknown>>((resolve) => { resolveCard = resolve; });
    const stream = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&token=testtoken`, {
      onReady: ready,
      until: (message) => message.type === "question_answer",
      timeoutMs: 3000,
      onMessage: (message) => {
        if (message.type === "user_question") resolveCard(message);
        if (message.type === "question_answer") confirmations++;
      },
    });
    await beforeStreamEnds(Promise.all([subscriberReady, rig.stub.waitEventReady(), rig.secondaryStub!.waitEventReady()]), stream);
    rig.secondaryStub!.holdFormResponses();
    rig.secondaryStub!.pushEvent({
      id: "same-envelope",
      type: "form.created",
      data: { form: {
        id: "form-secondary",
        sessionID: "ses1",
        metadata: { kind: "question" },
        fields: [{ key: "q0", type: "string", title: "Color", description: "Pick a color", options: [
          { label: "Blue", value: "blue" }, { label: "Green", value: "green" },
        ] }],
      } },
    });
    const message = await beforeStreamEnds(cardSeen, stream);
    const status = await (await fetch(`${rig.bridgeUrl}/api/status?sessionId=ses1&token=testtoken`)).json() as { state: string };
    assert.equal(status.state, "awaiting");
    const question = (message as { questions: Array<{ question: string; header: string }> }).questions[0]!;
    assert.match(question.question, /^\[Q:[A-Za-z0-9_-]{12}\] /);
    const marker = question.question.slice(0, question.question.indexOf("] ") + 2);
    assert.ok(question.header.startsWith(marker));
    let submitCompleted = false;
    const submit = post(`${rig.bridgeUrl}/api/question-response`, {
      sessionId: "ses1",
      answer: { [question.question]: "Blue" },
    }).finally(() => { submitCompleted = true; });
    void submit.catch(() => {});
    await rig.secondaryStub!.waitHeldFormResponses(1);
    const request = rig.secondaryStub!.requests.find((entry) => entry.path === "/api/session/ses1/form/form-secondary/reply")!;
    assert.ok(request);
    assert.equal(request.authorization, "Basic dGVzdDpmaXh0dXJl");
    assert.deepEqual(request.body, { answer: { q0: "blue" } });
    assert.equal(rig.stub.requests.filter((entry) => entry.path.includes("/form/")).length, 0);
    await observeNativeMessage(rig, (event) => event.type === "status" && event.state === "busy", () => {
      rig.secondaryStub!.pushEvent({ type: "form.replied", data: { sessionID: "ses1", id: "form-secondary" } });
      // The next event on the same upstream connection proves settlement was processed.
      rig.secondaryStub!.pushEvent({ type: "session.status", properties: { sessionID: "ses1", status: { type: "busy" } } });
    });
    const during = await (await fetch(`${rig.bridgeUrl}/api/messages?sessionId=ses1&token=testtoken`)).json() as { messages: Array<Record<string, unknown>> };
    assert.equal(during.messages.some((entry) => entry.type === "user_question"), false, "settled card leaves replay even before the HTTP reply finishes");
    assert.equal(during.messages.some((entry) => entry.type === "notification"), false, "the pending HTTP answer owns the eventual acknowledgement");
    assert.equal(submitCompleted, false, "the bridge cannot acknowledge the HTTP request before upstream acceptance");
    assert.equal(confirmations, 0, "no success event before upstream accepts the form");
    rig.secondaryStub!.releaseFormResponse(0, 204);
    assert.equal((await submit).status, 200);
    const seen = await stream;
    assert.equal(seen.filter((entry) => entry.type === "question_answer").length, 1);
    assert.equal(confirmations, 1);
    const remaining = await (await fetch(`${rig.bridgeUrl}/api/messages?sessionId=ses1&token=testtoken`)).json() as { messages: Array<Record<string, unknown>> };
    assert.equal(remaining.messages.some((entry) => entry.type === "user_question"), false);
    assert.equal(remaining.messages.filter((entry) => entry.type === "question_answer").length, 1);
    const replay = await collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (entry) => entry.type === "question_answer",
    });
    assert.equal(replay.some((entry) => entry.type === "user_question"), false);
  } finally {
    await rig.close();
  }
});

test("native question normalization rejects duplicate choice values", () => {
  assert.equal(normalizeQuestionForm({
    id: "form", sessionID: "ses1", metadata: { kind: "question" },
    fields: [{
      key: "q0", type: "string", title: "Choice", description: "Choose",
      options: [{ label: "A", value: "same" }, { label: "B", value: "same" }],
    }],
  }), null);
});

test("native forms with the same envelope id retain independent runtime provenance", async () => {
  const rig = await startRig(true);
  try {
    rig.stub.setSessions([SESSION_ROW, { ...SESSION_ROW, id: "ses2" }]);
    await rig.provider.syncNow();
    await rig.stub.waitEventReady();
    await rig.secondaryStub!.waitEventReady();
    let ready1!: () => void;
    let ready2!: () => void;
    const subscriber1 = new Promise<void>((resolve) => { ready1 = resolve; });
    const subscriber2 = new Promise<void>((resolve) => { ready2 = resolve; });
    const stream1 = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&token=testtoken`, {
      onReady: ready1, until: (message) => message.type === "user_question", timeoutMs: 2000,
    });
    const stream2 = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses2&token=testtoken`, {
      onReady: ready2, until: (message) => message.type === "user_question", timeoutMs: 2000,
    });
    await Promise.all([beforeStreamEnds(subscriber1, stream1), beforeStreamEnds(subscriber2, stream2)]);
    const form = (id: string, sessionID: string) => ({
      id, sessionID, metadata: { kind: "question" },
      fields: [{ key: "q0", type: "string", title: "Choice", description: "Pick one", options: [{ label: "A", value: `${id}-value` }] }],
    });
    rig.stub.pushEvent({ id: "same-form-envelope", type: "form.created", properties: { sessionID: "ses1", form: form("primary-form", "ses1") } });
    rig.secondaryStub!.pushEvent({ id: "same-form-envelope", type: "form.created", data: { form: form("secondary-form", "ses2") } });
    const [primaryCard, secondaryCard] = await Promise.all([stream1, stream2]);
    const p = (primaryCard[0] as { questions: Array<{ header: string }> }).questions[0]!.header;
    const s = (secondaryCard[0] as { questions: Array<{ question: string }> }).questions[0]!.question;
    assert.equal((await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer: JSON.stringify({ [p]: "A" }) })).status, 200);
    assert.equal((await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses2", answer: { [s]: "A" } })).status, 200);
    assert.ok(rig.stub.requests.some((entry) => entry.path === "/api/session/ses1/form/primary-form/reply"));
    assert.ok(rig.secondaryStub!.requests.some((entry) => entry.path === "/api/session/ses2/form/secondary-form/reply"));
    assert.equal(rig.stub.requests.some((entry) => entry.path.includes("secondary-form")), false);
    assert.equal(rig.secondaryStub!.requests.some((entry) => entry.path.includes("primary-form")), false);
  } finally {
    await rig.close();
  }
});

test("native stale, overlapping and invalid markers never fall through to legacy replies", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW, { ...SESSION_ROW, id: "ses2" }]);
    await rig.provider.syncNow();
    const open = () => {
      let notifyReady!: () => void;
      const ready = new Promise<void>((resolve) => { notifyReady = resolve; });
      const stream = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&token=testtoken`, {
        onReady: notifyReady, until: (message) => message.type === "user_question", timeoutMs: 2000,
      });
      return { ready: beforeStreamEnds(ready, stream), stream };
    };
    const form = (id: string) => ({
      id, sessionID: "ses1", metadata: { kind: "question" },
      fields: [{ key: "q0", type: "string", title: "Repeat", description: "Same question", options: [{ label: "Yes", value: "yes" }] }],
    });
    const firstStream = open();
    await firstStream.ready;
    rig.stub.pushEvent({ type: "form.created", data: { form: form("old-form") } });
    const first = (await firstStream.stream)[0] as { questions: Array<{ question: string }> };
    const staleAnswer = { [first.questions[0]!.question]: "Yes" };
    await observeNativeMessage(rig, (event) => event.type === "notification" && event.message === "Question was answered elsewhere", () => {
      rig.stub.pushEvent({ type: "form.replied", properties: { sessionID: "ses1", id: "old-form" } });
    });
    const settledMessages = await (await fetch(`${rig.bridgeUrl}/api/messages?sessionId=ses1&token=testtoken`)).json() as { messages: Array<Record<string, unknown>> };
    assert.equal(settledMessages.messages.some((message) => message.type === "user_question"), false);
    assert.ok(settledMessages.messages.some((message) => message.type === "notification" && message.message === "Question was answered elsewhere"));
    const secondStream = open();
    await secondStream.ready;
    rig.stub.pushEvent({ type: "form.created", data: { form: form("new-form") } });
    const second = (await secondStream.stream)[0] as { questions: Array<{ question: string }> };
    assert.notEqual(first.questions[0]!.question, second.questions[0]!.question);
    assert.notEqual((await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer: staleAnswer })).status, 200);
    assert.notEqual((await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses2", answer: { [second.questions[0]!.question]: "Yes" } })).status, 200);
    assert.equal((await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer: "Yes" })).status, 400);
    assert.equal((await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer: { [second.questions[0]!.question]: "unknown" } })).status, 400);
    assert.equal(rig.stub.requests.some((entry) => entry.path.includes("/form/") || entry.path.includes("/question/")), false);

    await observeNativeMessage(rig, (event) => event.type === "user_question" && event.toolUseId === "legacy-overlap", () => {
      rig.stub.pushEvent({
        type: "question.asked",
        properties: { id: "legacy-overlap", sessionID: "ses1", questions: [{ question: "Legacy", options: [{ label: "Yes" }] }] },
      });
    });
    assert.equal((await post(`${rig.bridgeUrl}/api/question-response`, {
      sessionId: "ses1", answer: { [second.questions[0]!.question]: "Yes" },
    })).status, 409);
    assert.equal(rig.stub.requests.some((entry) => entry.path.includes("/form/") || entry.path.includes("/question/")), false);
    await observeNativeMessage(rig, (event) => event.type === "notification" && event.message === "Question timed out or answered elsewhere", () => {
      rig.stub.pushEvent({ type: "question.replied", properties: { sessionID: "ses1", requestID: "legacy-overlap" } });
    });

    const thirdStream = open();
    await thirdStream.ready;
    rig.stub.pushEvent({ type: "form.created", data: { form: form("third-form") } });
    const fourthStream = open();
    await fourthStream.ready;
    rig.stub.pushEvent({ type: "form.created", data: { form: form("fourth-form") } });
    const [third, fourth] = await Promise.all([thirdStream.stream, fourthStream.stream]);
    const thirdQuestion = (third[0] as { questions: Array<{ question: string }> }).questions[0]!.question;
    const fourthQuestion = (fourth[0] as { questions: Array<{ question: string }> }).questions[0]!.question;
    assert.notEqual((await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer: { [thirdQuestion]: "Yes" } })).status, 200);
    assert.notEqual((await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer: { [fourthQuestion]: "Yes" } })).status, 200);
    assert.equal(rig.stub.requests.some((entry) => entry.path.includes("/form/") || entry.path.includes("/question/")), false);
  } finally {
    await rig.close();
  }
});

test("native transient reply stays retryable; duplicate in-flight reply is rejected", async () => {
  const rig = await startRig(true);
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    const stream = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&token=testtoken`, {
      until: (message) => message.type === "question_answer", timeoutMs: 3000,
    });
    await rig.secondaryStub!.waitEventReady();
    rig.secondaryStub!.holdFormResponses();
    const q = await observeNativeMessage(rig, (event) => event.type === "user_question", () => rig.secondaryStub!.pushEvent({
      type: "form.created",
      data: { form: {
        id: "retry-form", sessionID: "ses1", metadata: { kind: "question" },
        fields: [{ key: "q0", type: "string", title: "Pick", description: "Pick one", options: [{ label: "Blue", value: "blue" }] }],
      } },
    }));
    const answer = { [(q as { questions: Array<{ question: string }> }).questions[0]!.question]: "Blue" };
    const first = post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer });
    await rig.secondaryStub!.waitHeldFormResponses(1);
    assert.equal((await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer })).status, 409);
    rig.secondaryStub!.releaseFormResponse(0, 503);
    assert.equal((await first).status, 502);
    const afterFailure = await (await fetch(`${rig.bridgeUrl}/api/messages?sessionId=ses1&token=testtoken`)).json() as { messages: Array<Record<string, unknown>> };
    assert.ok(afterFailure.messages.some((message) => message.type === "user_question"));
    assert.equal(afterFailure.messages.some((message) => message.type === "question_answer"), false);
    const retry = post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses1", answer });
    await rig.secondaryStub!.waitHeldFormResponses(1);
    rig.secondaryStub!.releaseFormResponse(0, 204);
    assert.equal((await retry).status, 200);
    const seen = await stream;
    assert.equal(seen.filter((message) => message.type === "question_answer").length, 1);
  } finally {
    await rig.close();
  }
});

test("native upstream 404 clears only its exact replay card without confirmation", async () => {
  const rig = await startRig(true);
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    await rig.secondaryStub!.waitEventReady();
    rig.secondaryStub!.holdFormResponses();
    const question = await observeNativeMessage(rig, (event) => event.type === "user_question", () => rig.secondaryStub!.pushEvent({
      type: "form.created",
      data: { form: {
        id: "gone-form", sessionID: "ses1", metadata: { kind: "question" },
        fields: [{ key: "q0", type: "string", title: "Pick", description: "Pick one", options: [{ label: "A", value: "a" }] }],
      } },
    }));
    const submit = post(`${rig.bridgeUrl}/api/question-response`, {
      sessionId: "ses1", answer: { [(question as { questions: Array<{ question: string }> }).questions[0]!.question]: "A" },
    });
    await rig.secondaryStub!.waitHeldFormResponses(1);
    rig.secondaryStub!.releaseFormResponse(0, 404);
    assert.equal((await submit).status, 404);
    const after = await (await fetch(`${rig.bridgeUrl}/api/messages?sessionId=ses1&token=testtoken`)).json() as { messages: Array<Record<string, unknown>> };
    assert.equal(after.messages.some((message) => message.type === "user_question"), false);
    assert.equal(after.messages.some((message) => message.type === "question_answer"), false);
  } finally {
    await rig.close();
  }
});

test("text streaming rides message.part.delta events", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    const phase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (m) => m.type === "text_delta" && (m as { text: string }).text.endsWith("world"),
      timeoutMs: 3000,
    });
    await new Promise((r) => setTimeout(r, 30));
    rig.stub.pushEvent({
      type: "message.part.delta",
      properties: { sessionID: "ses1", messageID: "mm", partID: "pp", field: "text", delta: "hello" },
    });
    rig.stub.pushEvent({
      type: "message.part.delta",
      properties: { sessionID: "ses1", messageID: "mm", partID: "pp", field: "text", delta: " world" },
    });
    const seen = await phase;
    const deltas = seen.filter((m) => m.type === "text_delta") as Array<{ text: string }>;
    assert.deepEqual(deltas.map((d) => d.text), ["hello", " world"]);
  } finally {
    await rig.close();
  }
});

test("two upstream feeds stream without duplicates", async () => {
  const rig = await startRig(true);
  try {
    rig.stub.setSessions([SESSION_ROW, { ...SESSION_ROW, id: "ses2", title: "Secondary turn" }]);
    await rig.provider.syncNow();
    let readyPrimary!: () => void;
    let readySecondary!: () => void;
    const primaryReady = new Promise<void>((resolve) => (readyPrimary = resolve));
    const secondaryReady = new Promise<void>((resolve) => (readySecondary = resolve));
    const primaryDeltas: string[] = [];
    const secondaryDeltas: string[] = [];
    const primaryAcks = new Map<number, () => void>();
    const secondaryAcks = new Map<number, () => void>();
    let resolvePrimaryResult!: () => void;
    let resolveSecondaryResult!: () => void;
    const primaryResult = new Promise<void>((resolve) => (resolvePrimaryResult = resolve));
    const secondaryResult = new Promise<void>((resolve) => (resolveSecondaryResult = resolve));
    const primary = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (m) => m.type === "result",
      timeoutMs: 3000,
      onReady: readyPrimary,
      onMessage: (message) => {
        if (message.type === "text_delta") {
          primaryDeltas.push((message as { text: string }).text);
          primaryAcks.get(primaryDeltas.length)?.();
        }
        if (message.type === "result") resolvePrimaryResult();
      },
    });
    const secondary = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses2&needReplay=true&token=testtoken`, {
      until: (m) => m.type === "result",
      timeoutMs: 3000,
      onReady: readySecondary,
      onMessage: (message) => {
        if (message.type === "text_delta") {
          secondaryDeltas.push((message as { text: string }).text);
          secondaryAcks.get(secondaryDeltas.length)?.();
        }
        if (message.type === "result") resolveSecondaryResult();
      },
    });
    const closed = (stream: Promise<unknown>) => stream.then(() => {
      throw new Error("SSE subscription closed before expected event");
    });
    await Promise.race([Promise.all([
      primaryReady,
      secondaryReady,
      rig.stub.waitEventReady(),
      rig.secondaryStub!.waitEventReady(),
    ]), closed(primary), closed(secondary)]);
    const v2Delta = (sessionID: string, delta: string) => ({
      type: "session.text.delta",
      data: { sessionID, assistantMessageID: `assistant-${sessionID}`, ordinal: 0, delta },
    });
    const waitForCount = (waiters: Map<number, () => void>, count: number) => new Promise<void>((resolve) => {
      waiters.set(count, resolve);
    });
    const primaryFirst = waitForCount(primaryAcks, 1);
    const primarySecond = waitForCount(primaryAcks, 2);
    const primaryThird = waitForCount(primaryAcks, 3);
    const secondaryFirst = waitForCount(secondaryAcks, 1);
    rig.stub.pushEvent({ id: "same-id", ...v2Delta("ses1", "once") });
    await Promise.race([primaryFirst, closed(primary)]);
    assert.equal(primaryDeltas.length, 1);
    rig.secondaryStub!.pushEvent({ id: "same-id", ...v2Delta("ses1", "once") });
    // Observe a later event on the same feed before closing the primary
    // subscriber; this ensures the replay had a chance to reach it.
    rig.secondaryStub!.pushEvent({ id: "secondary-turn-delta", ...v2Delta("ses2", "secondary") });
    await Promise.race([secondaryFirst, closed(secondary)]);
    rig.stub.pushEvent(v2Delta("ses1", "+idless"));
    await Promise.race([primarySecond, closed(primary)]);
    rig.stub.pushEvent(v2Delta("ses1", "+idless"));
    await Promise.race([primaryThird, closed(primary)]);
    rig.stub.pushEvent({ type: "session.execution.succeeded", data: { sessionID: "ses1" } });
    await Promise.race([primaryResult, closed(primary)]);
    rig.secondaryStub!.pushEvent({
      id: "secondary-turn-end",
      type: "session.execution.succeeded",
      data: { sessionID: "ses2" },
    });
    await Promise.race([secondaryResult, closed(secondary)]);
    const [primarySeen, secondarySeen] = await Promise.all([primary, secondary]);
    assert.deepEqual(primaryDeltas, ["once", "+idless", "+idless"]);
    assert.deepEqual(secondaryDeltas, ["secondary"]);
    assert.equal(primarySeen.filter((message) => message.type === "result").length, 1);
    assert.equal(secondarySeen.filter((message) => message.type === "result").length, 1);
    assert.ok(primarySeen.findIndex((message) => message.type === "text_delta") < primarySeen.findIndex((message) => message.type === "result"));
    assert.ok(secondarySeen.findIndex((message) => message.type === "text_delta") < secondarySeen.findIndex((message) => message.type === "result"));
  } finally {
    await rig.close();
  }
});

test("primary keeps streaming when secondary API denies auth", async () => {
  const rig = await startRig("denied");
  try {
    let ready!: () => void;
    const open = new Promise<void>((resolve) => (ready = resolve));
    const phase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&token=testtoken`, {
      onReady: ready,
      until: (m) => m.type === "text_delta",
      timeoutMs: 2500,
    });
    await Promise.race([
      Promise.all([open, rig.stub.waitEventReady(), rig.secondaryStub!.waitEventReady()]),
      phase.then(() => { throw Error("subscription closed before readiness"); }),
    ]);
    rig.stub.pushEvent({
      type: "message.part.delta",
      properties: { sessionID: "ses1", messageID: "m", partID: "p", delta: "still streaming" },
    });
    assert.deepEqual((await phase).filter((m) => m.type === "text_delta").map((m) => m.text), ["still streaming"]);
  } finally {
    await rig.close();
  }
});

test("current OpenChamber turn streams while open", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    rig.stub.setMessages([
      { info: { id: "assistant-1", role: "assistant" }, parts: [{ type: "text", text: "streamed before completion" }] },
    ]);
    let ready!: () => void;
    let delivered!: () => void;
    const subscriberReady = new Promise<void>((resolve) => (ready = resolve));
    const firstDeltaDelivered = new Promise<void>((resolve) => (delivered = resolve));
    const phase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (m) => m.type === "result",
      timeoutMs: 3000,
      onReady: ready,
      onMessage: (message) => {
        if (message.type === "text_delta") delivered();
      },
    });
    await Promise.race([
      subscriberReady,
      phase.then(() => {
        throw new Error("subscriber ended before readiness");
      }),
    ]);
    // A direct upstream turn: no bridge prompt request.
    rig.stub.pushEvent({
      id: "v2-start",
      type: "session.execution.started",
      data: { sessionID: "ses1" },
    });
    rig.stub.pushEvent({
      id: "v2-delta",
      type: "session.text.delta",
      data: { sessionID: "ses1", assistantMessageID: "assistant-1", ordinal: 0, delta: "streamed before completion" },
    });
    rig.stub.pushEvent({
      type: "session.text.delta",
      data: { sessionID: "other-session", assistantMessageID: "other", ordinal: 0, delta: "wrong session" },
    });
    rig.stub.pushEvent({
      type: "session.execution.started",
      data: { sessionID: "other-session" },
    });
    rig.stub.pushEvent({
      type: "session.reasoning.delta",
      data: { sessionID: "ses1", assistantMessageID: "assistant-1", ordinal: 1, delta: "private reasoning" },
    });
    rig.stub.pushEvent({
      type: "session.tool.input.delta",
      data: { sessionID: "ses1", assistantMessageID: "assistant-1", ordinal: 2, delta: "private tool input" },
    });
    // Do not send completion until the subscriber has actually received text.
    await Promise.race([
      firstDeltaDelivered,
      phase.then(() => {
        throw new Error("subscriber ended before first text delta");
      }),
    ]);
    rig.stub.pushEvent({
      id: "v2-ended",
      type: "session.text.ended",
      data: { sessionID: "ses1", assistantMessageID: "assistant-1", ordinal: 0, text: "streamed before completion" },
    });
    rig.stub.pushEvent({
      id: "v2-success",
      type: "session.execution.succeeded",
      data: { sessionID: "ses1" },
    });
    const seen = await phase;
    const types = seen.map((m) => m.type);
    assert.deepEqual(types, ["status", "status", "text_delta", "status", "result"]);
    assert.equal((seen.find((m) => m.type === "text_delta") as { text: string }).text, "streamed before completion");
    assert.equal(seen.filter((m) => m.type === "text_delta").length, 1, "text end must not duplicate the delta");
    assert.equal(types.indexOf("text_delta") < types.indexOf("result"), true);
    assert.equal((seen.at(-1) as { text: string }).text, "streamed before completion");
    assert.doesNotMatch(JSON.stringify(seen), /wrong session|private reasoning|private tool input/);
  } finally {
    await rig.close();
  }
});

test("native prompts appear while open", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    let ready!: () => void;
    let promptDelivered!: () => void;
    const subscriberReady = new Promise<void>((resolve) => (ready = resolve));
    const promptSeen = new Promise<void>((resolve) => (promptDelivered = resolve));
    const phase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (message) => message.type === "text_delta",
      timeoutMs: 3000,
      onReady: ready,
      onMessage: (message) => {
        if (message.type === "user_prompt" && (message as { text: string }).text === "from OpenChamber") {
          promptDelivered();
        }
      },
    });
    const stillOpen = phase.then(() => {
      throw new Error("SSE collection ended before the expected prompt/delta");
    });
    await Promise.race([subscriberReady, stillOpen]);
    const enqueue = {
      id: "inbox-first",
      type: "session.inbox.enqueued",
      data: {
        sessionID: "ses1",
        inboxID: "inbox1",
        item: { type: "user", payload: { text: "from OpenChamber" } },
      },
    };
    rig.stub.pushEvent(enqueue);
    await Promise.race([promptSeen, stillOpen]);
    // A different transport event ID must not bypass the inbox replay guard.
    rig.stub.pushEvent({ ...enqueue, id: "inbox-replayed-with-new-event-id" });
    rig.stub.pushEvent({
      id: "assistant-after-prompt",
      type: "session.text.delta",
      data: { sessionID: "ses1", assistantMessageID: "assistant-1", ordinal: 0, delta: "reply" },
    });
    const seen = await phase;
    const prompts = seen.filter((message) => message.type === "user_prompt");
    const deltas = seen.filter((message) => message.type === "text_delta");
    assert.equal(prompts.length, 1, "the same inbox ID is rendered only once");
    assert.equal(prompts[0]!.text, "from OpenChamber");
    assert.equal(deltas.length, 1);
    assert.equal(deltas[0]!.text, "reply");
    assert.ok(seen.indexOf(prompts[0]!) < seen.indexOf(deltas[0]!));
  } finally {
    await rig.close();
  }
});

test("native action tools stream while open", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    let ready!: () => void;
    let started!: () => void;
    const subscriberReady = new Promise<void>((resolve) => (ready = resolve));
    const toolStarted = new Promise<void>((resolve) => (started = resolve));
    const phase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (message) => message.type === "text_delta",
      timeoutMs: 3000,
      onReady: ready,
      onMessage: (message) => {
        if (message.type === "tool_start" && message.name === "shell") started();
      },
    });
    const endedEarly = phase.then(() => { throw new Error("SSE ended before the native tool start"); });
    await Promise.race([Promise.all([subscriberReady, rig.stub.waitEventReady()]), endedEarly]);
    rig.stub.pushEvent({
      id: "native-tool-prompt",
      type: "session.inbox.enqueued",
      data: { sessionID: "ses1", inboxID: "tool-prompt", item: { type: "user", payload: { text: "Run an action" } } },
    });
    rig.stub.pushEvent({
      id: "native-shell-start",
      type: "session.tool.input.started",
      data: { sessionID: "ses1", assistantMessageID: "assistant-tool", id: "call-1", name: "shell", input: { command: "SECRET COMMAND" } },
    });
    rig.stub.pushEvent({
      id: "native-other-session",
      type: "session.tool.input.started",
      data: { sessionID: "other-session", assistantMessageID: "other", id: "call-1", name: "patch", input: { patch: "OTHER PRIVATE" } },
    });
    await Promise.race([toolStarted, endedEarly]);
    rig.stub.pushEvent({
      id: "native-shell-success",
      type: "session.tool.success",
      data: { sessionID: "ses1", assistantMessageID: "assistant-tool", id: "call-1", result: "SECRET RESULT" },
    });
    rig.stub.pushEvent({
      id: "native-tool-reply",
      type: "session.text.delta",
      data: { sessionID: "ses1", assistantMessageID: "assistant-tool", ordinal: 0, delta: "Action completed" },
    });
    const seen = await phase;
    assert.deepEqual(seen.filter((message) => message.type !== "status").map((message) => message.type),
      ["user_prompt", "tool_start", "tool_end", "text_delta"]);
    const cards = seen.filter((message) => message.type === "tool_start" || message.type === "tool_end");
    assert.deepEqual(cards.map((message) => message.type), ["tool_start", "tool_end"]);
    assert.equal(cards[0]!.name, "shell");
    assert.equal(cards[1]!.name, "shell");
    assert.equal(cards[0]!.toolId, cards[1]!.toolId);
    assert.equal(cards[0]!.toolId, "native:tool:call-1");
    assert.equal(cards[1]!.summary, "Completed");
    assert.doesNotMatch(JSON.stringify(cards), /SECRET COMMAND|SECRET RESULT|OTHER PRIVATE|"(?:input|result|detail)"\s*:/);
  } finally {
    await rig.close();
  }
});

test("acknowledged prompt deduplicates its exact inbox ID; distinct inboxes remain visible", async () => {
  const rig = await startRig(true);
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    let ready!: () => void;
    let resolvePrompts!: () => void;
    const subscriberReady = new Promise<void>((resolve) => (ready = resolve));
    const promptsSeen = new Promise<void>((resolve) => (resolvePrompts = resolve));
    let promptCount = 0;
    const phase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (message) => message.type === "user_prompt" && promptCount >= 3,
      timeoutMs: 3000,
      onReady: ready,
      onMessage: (message) => {
        if (message.type === "user_prompt") {
          promptCount++;
          if (promptCount >= 3) resolvePrompts();
        }
      },
    });
    await Promise.race([subscriberReady, phase.then(() => { throw new Error("SSE ended before ready"); })]);
    await rig.stub.waitEventReady();
    await rig.secondaryStub!.waitEventReady();
    await rig.provider.prompt("ses1", "same prompt");
    const promptWrites = (stub: Stub) => stub.requests.filter((request) =>
      request.path.endsWith("/prompt") || request.path.endsWith("/prompt_async"),
    ).length;
    assert.equal(promptWrites(rig.stub), 1, "the bridge submits one prompt to the primary");
    assert.equal(promptWrites(rig.secondaryStub!), 0, "the bridge never submits prompts to the secondary");
    const inbox = (id: string) => ({
      id: `event-${id}`,
      type: "session.inbox.enqueued",
      data: { sessionID: "ses1", inboxID: id, item: { type: "user", payload: { text: "same prompt" } } },
    });
    rig.stub.pushEvent(inbox("inbox-1"));
    rig.secondaryStub!.pushEvent(inbox("inbox-1"));
    rig.stub.pushEvent(inbox("primary-distinct"));
    rig.secondaryStub!.pushEvent(inbox("secondary-distinct"));
    await Promise.race([promptsSeen, phase.then(() => { throw new Error("SSE ended before prompts arrived"); })]);
    const seen = await phase;
    const prompts = seen.filter((message) => message.type === "user_prompt");
    assert.equal(prompts.length, 3, "one optimistic prompt plus two real external prompts");
    assert.deepEqual(prompts.map((message) => message.text), ["same prompt", "same prompt", "same prompt"]);
  } finally {
    await rig.close();
  }
});

test("concurrent identical prompts correlate by exact inbox IDs across either event order", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    rig.stub.holdPromptResponses();
    let ready!: () => void;
    let resolvePreAck!: (message: Record<string, unknown>) => void;
    let resolveUnrelated!: () => void;
    const subscriberReady = new Promise<void>((resolve) => (ready = resolve));
    const preAckPrompt = new Promise<Record<string, unknown>>((resolve) => (resolvePreAck = resolve));
    const unrelatedPrompt = new Promise<void>((resolve) => (resolveUnrelated = resolve));
    let promptCount = 0;
    let secondCompleted = false;
    const phase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (message) => message.type === "text_delta",
      timeoutMs: 5000,
      onReady: ready,
      onMessage: (message) => {
        if (message.type === "user_prompt") {
          promptCount++;
          if (message.text === "concurrent same" && promptCount === 1) resolvePreAck(message);
          if (message.text === "concurrent same" && promptCount === 2) resolveUnrelated();
        }
      },
    });
    await Promise.race([subscriberReady, phase.then(() => { throw new Error("SSE ended before ready"); })]);
    await rig.stub.waitEventReady();
    const first = rig.provider.prompt("ses1", "concurrent same");
    const second = rig.provider.prompt("ses1", "concurrent same").then((value) => {
      secondCompleted = true;
      return value;
    });
    await rig.stub.waitHeldPromptResponses(2);
    rig.stub.pushEvent({
      id: "event-before-ack",
      type: "session.inbox.enqueued",
      data: { sessionID: "ses1", inboxID: "inbox-2", item: { type: "user", payload: { text: "concurrent same" } } },
    });
    const canonicalBeforeAck = await Promise.race([
      preAckPrompt,
      phase.then(() => { throw new Error("SSE ended before pre-ack canonical prompt"); }),
    ]);
    assert.equal(canonicalBeforeAck.type, "user_prompt");
    assert.equal(canonicalBeforeAck.text, "concurrent same");
    assert.equal(secondCompleted, false, "inbox-2 was observed while its HTTP response was still held");
    rig.stub.releasePromptResponse(1);
    await second;
    rig.stub.pushEvent({
      id: "different-inbox-same-text",
      type: "session.inbox.enqueued",
      data: { sessionID: "ses1", inboxID: "independent", item: { type: "user", payload: { text: "concurrent same" } } },
    });
    await Promise.race([unrelatedPrompt, phase.then(() => { throw new Error("SSE ended before unrelated prompt"); })]);
    rig.stub.releasePromptResponse(0);
    await first;
    rig.stub.pushEvent({
      id: "event-after-ack",
      type: "session.inbox.enqueued",
      data: { sessionID: "ses1", inboxID: "inbox-1", item: { type: "user", payload: { text: "concurrent same" } } },
    });
    rig.stub.pushEvent({
      id: "after-concurrent-prompts-delta",
      type: "session.text.delta",
      data: { sessionID: "ses1", assistantMessageID: "assistant", ordinal: 0, delta: "reply" },
    });
    const seen = await phase;
    assert.equal(seen.filter((message) => message.type === "user_prompt").length, 3);
  } finally {
    await rig.close();
  }
});

test("unrelated identical-text inbox event stays visible before prompt acceptance", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    rig.stub.holdPromptResponses();
    let ready!: () => void;
    let resolveNativePrompt!: () => void;
    const subscriberReady = new Promise<void>((resolve) => (ready = resolve));
    const nativePromptSeen = new Promise<void>((resolve) => (resolveNativePrompt = resolve));
    const phase = collectSse(`${rig.bridgeUrl}/api/events?sessionId=ses1&needReplay=true&token=testtoken`, {
      until: (message) => message.type === "text_delta",
      timeoutMs: 3000,
      onReady: ready,
      onMessage: (message) => { if (message.type === "user_prompt") resolveNativePrompt(); },
    });
    await Promise.race([subscriberReady, phase.then(() => { throw new Error("SSE ended before ready"); })]);
    await rig.stub.waitEventReady();
    const sending = rig.provider.prompt("ses1", "same text");
    await rig.stub.waitHeldPromptResponses(1);
    rig.stub.pushEvent({
      id: "before-acceptance",
      type: "session.inbox.enqueued",
      data: {
        sessionID: "ses1",
        inboxID: "before-acceptance",
        item: { type: "user", payload: { text: "same text" } },
      },
    });
    await Promise.race([
      nativePromptSeen,
      phase.then(() => { throw new Error("SSE ended before native prompt"); }),
    ]);
    rig.stub.releasePromptResponse(0);
    await sending;
    rig.stub.pushEvent({
      id: "after-acceptance-delta",
      type: "session.text.delta",
      data: { sessionID: "ses1", assistantMessageID: "assistant", ordinal: 0, delta: "reply" },
    });
    const seen = await phase;
    assert.equal(seen.filter((message) => message.type === "user_prompt").length, 2);
    assert.equal((seen.filter((message) => message.type === "user_prompt")[1] as { text: string }).text, "same text");
  } finally {
    await rig.close();
  }
});

test("sessions list carries project labels from /api/project", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    const res = await fetch(`${rig.bridgeUrl}/api/sessions?token=testtoken&provider=claude&limit=10`);
    const body = (await res.json()) as { sessions: Array<{ title: string }> };
    assert.equal(body.sessions[0]!.title, "project · Fix the bug");
  } finally {
    await rig.close();
  }
});


test("new session from the glasses: prompt without sessionId creates one", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    await rig.provider.syncNow();
    const res = await post(`${rig.bridgeUrl}/api/prompt`, { text: "hello from the ring" });
    assert.equal(res.status, 202);
    assert.equal(res.json.sessionId, "ses_new1");
    await new Promise((r) => setTimeout(r, 50));
    const promptCall = rig.stub.requests.find((r) => r.path === "/api/session/ses_new1/prompt");
    assert.ok(promptCall, "expected V2 prompt on the new session");
    assert.deepEqual(promptCall.body, { text: "hello from the ring" });
    assert.equal(promptCall.query, "?directory=%2Ftmp%2Fproject");
    assert.ok(rig.stub.createdSessions.length > 0, "expected session create request");
  } finally {
    await rig.close();
  }
});


test("claude-sync provider alias is accepted (Terminal v2)", async () => {
  const rig = await startRig();
  try {
    rig.stub.setSessions([SESSION_ROW]);
    const res = await fetch(`${rig.bridgeUrl}/api/sessions?token=testtoken&provider=claude-sync&limit=5`);
    assert.equal(res.status, 200);
    const body = (await res.json()) as { sessions: unknown[] };
    assert.ok(Array.isArray(body.sessions));
  } finally {
    await rig.close();
  }
});

test("project-directory sessions are statusable and answerable (no 404 on ring replies)", async () => {
  const rig = await startRig();
  try {
    // a session that ONLY exists in a project-directory listing
    rig.stub.setSessions([]);
    rig.stub.setProjects([
      { id: "p1", worktree: "/tmp/project", sandboxes: [] },
      { id: "p2", worktree: "/tmp/project2", sandboxes: [] },
    ]);
    rig.stub.setProject2Sessions([
      { id: "ses_proj1", title: "Worktree task", directory: "/tmp/project2", time: { updated: 1_700_000_000_000 } },
    ]);
    await rig.provider.syncNow();
    const dirReqs = rig.stub.requests.filter((r) => r.path.includes("directory"));


    // statusable (this is exactly what 404'd before)
    const status = await fetch(`${rig.bridgeUrl}/api/status?sessionId=ses_proj1&token=testtoken`);
    assert.equal(status.status, 200, "project-directory session must be statusable");
    const statusBody = (await status.json()) as { state: string };
    assert.equal(statusBody.state, "idle");

    // answerable: pending question syncs from the snapshot, reply is routed
    rig.stub.setQuestions([
      { id: "qu_1", sessionID: "ses_proj1", questions: [{ question: "Go?", options: [{ label: "Yes" }] }] },
    ]);
    await rig.provider.syncNow();
    const reply = await post(`${rig.bridgeUrl}/api/question-response`, { sessionId: "ses_proj1", answer: "Yes" });
    assert.equal(reply.status, 200);
    await new Promise((r) => setTimeout(r, 50));
    const replyCall = rig.stub.requests.find((r) => r.path === "/api/session/ses_proj1/question/qu_1/reply");
    assert.ok(replyCall, "expected question reply request");
  } finally {
    await rig.close();
  }
});
