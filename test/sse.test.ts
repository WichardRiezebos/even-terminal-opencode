import { test } from "node:test";
import assert from "node:assert/strict";
import { backoffDelay, connectUpstream, createSseParser, isLocalEventUrl, parseUpstreamEvent } from "../src/sse.ts";
import type { UpstreamEvent } from "../src/sse.ts";

test("backoffDelay grows exponentially, caps at 30s, jitters +-20%", () => {
  const deterministic = (p: number) => () => p; // 0 -> 0.8x, 0.5 -> 1.0x, 1 -> 1.2x
  assert.equal(backoffDelay(0, deterministic(0.5)), 500);
  assert.equal(backoffDelay(1, deterministic(0.5)), 1000);
  assert.equal(backoffDelay(2, deterministic(0.5)), 2000);
  assert.equal(backoffDelay(6, deterministic(0.5)), 30_000);
  assert.equal(backoffDelay(20, deterministic(0)), 24_000); // 30s * 0.8
  assert.equal(backoffDelay(20, deterministic(1)), 36_000); // 30s * 1.2
});

test("createSseParser extracts data payloads across chunk boundaries", () => {
  const seen: string[] = [];
  const parser = createSseParser((d) => seen.push(d));
  parser.push('data: {"a":1}\n\ndata: {"b":');
  parser.push('2}\n\n:heartbeat\n\ndata: line1\ndata: line2\n\n');
  assert.deepEqual(seen, ['{"a":1}', '{"b":2}', "line1\nline2"]);
});

test("parseUpstreamEvent unwraps /api/global/event payloads and ignores junk", () => {
  const wrapped = parseUpstreamEvent(
    JSON.stringify({ payload: { id: "evt1", type: "session.status", properties: { sessionID: "s" } } }),
  );
  assert.equal(wrapped?.type, "session.status");
  assert.equal(wrapped?.properties.sessionID, "s");

  const flat = parseUpstreamEvent(JSON.stringify({ id: "evt2", type: "message.part.updated", properties: {} }));
  assert.equal(flat?.type, "message.part.updated");

  assert.equal(parseUpstreamEvent("not json"), null);
  assert.equal(parseUpstreamEvent(JSON.stringify({ noType: true })), null);
  assert.equal(parseUpstreamEvent('{"type":123}'), null);
});

test("SSE parser accepts split CRLF frames and V2 allowlisted event data", () => {
  const seen: string[] = [];
  const parser = createSseParser((data) => seen.push(data));
  parser.push('data: {"id":"v2-id","type":"session.text.delta","data":{"sessionID":"s",');
  parser.push('"assistantMessageID":"m","ordinal":2,"delta":"public"}}\r');
  parser.push('\n\r\n');
  assert.equal(seen.length, 1);
  const event = parseUpstreamEvent(seen[0]!);
  assert.equal(event?.id, "v2-id");
  assert.equal(event?.type, "message.part.delta");
  assert.deepEqual(event?.properties, {
    sessionID: "s", messageID: "m", partID: "m:2", field: "text", delta: "public",
  });
  assert.equal(parseUpstreamEvent(JSON.stringify({
    type: "session.reasoning.delta",
    data: { sessionID: "s", assistantMessageID: "m", ordinal: 2, delta: "private" },
  }))?.type, "session.reasoning.delta");
  assert.equal(parseUpstreamEvent(JSON.stringify({
    type: "session.tool.input.delta",
    data: { sessionID: "s", assistantMessageID: "m", ordinal: 2, delta: "private tool input" },
  }))?.type, "session.tool.input.delta");
  assert.equal(parseUpstreamEvent(JSON.stringify({
    type: "session.text.delta",
    data: { sessionID: "s", ordinal: 2, delta: "missing message id" },
  })), null);
  const malformed = [
    { sessionID: "s", assistantMessageID: "m", ordinal: "2", delta: "bad ordinal" },
    { sessionID: "s", assistantMessageID: "m", ordinal: -1, delta: "negative ordinal" },
    { sessionID: "s", assistantMessageID: "m", ordinal: 0.5, delta: "fractional ordinal" },
    { sessionID: " ", assistantMessageID: "m", ordinal: 0, delta: "empty session" },
    { sessionID: "s", assistantMessageID: "  ", ordinal: 0, delta: "empty message" },
  ];
  for (const data of malformed) {
    assert.equal(parseUpstreamEvent(JSON.stringify({ type: "session.text.delta", data })), null);
  }
  assert.equal(parseUpstreamEvent(JSON.stringify({
    type: "session.text.ended",
    data: { sessionID: "s", assistantMessageID: "m", ordinal: 0 },
  })), null, "text-ended requires a string, including when that string is empty");
  const startedText = parseUpstreamEvent(JSON.stringify({
    type: "session.text.started",
    data: { sessionID: "s", assistantMessageID: "m", ordinal: 0, text: "must be ignored" },
  }));
  assert.deepEqual((startedText?.properties.part as { text: string }).text, "");
  const started = parseUpstreamEvent(JSON.stringify({
    type: "session.execution.started", data: { sessionID: "s" },
  }));
  assert.deepEqual(started?.properties.status, { type: "busy" });
  assert.equal(parseUpstreamEvent(JSON.stringify({
    type: "session.execution.interrupted", data: { sessionID: "s", reason: "shutdown" },
  })), null);
  assert.deepEqual(parseUpstreamEvent(JSON.stringify({
    type: "session.execution.succeeded", data: { sessionID: "s" },
  }))?.properties.status, { type: "idle" });
});

test("native inbox events expose only validated capped plain user text", () => {
  const valid = parseUpstreamEvent(JSON.stringify({
    id: "inbox-event",
    type: "session.inbox.enqueued",
    data: {
      sessionID: "s",
      inboxID: "inbox-1",
      item: { type: "user", payload: { text: "  hello  ", attachments: [{ secret: "hidden" }] }, metadata: { secret: "hidden" } },
    },
  }));
  assert.equal(valid?.type, "session.inbox.user_prompt");
  assert.deepEqual(valid?.properties, { sessionID: "s", inboxID: "inbox-1", text: "  hello  " });
  assert.doesNotMatch(JSON.stringify(valid), /attachment|secret|metadata/);

  for (const data of [
    { sessionID: "s", inboxID: "i", item: { type: "assistant", payload: { text: "synthetic" } } },
    { sessionID: "s", inboxID: "i", item: { type: "user", payload: { text: " " } } },
    { sessionID: "s", inboxID: "i", item: { type: "user", payload: { text: 12 } } },
    { sessionID: "s", inboxID: "", item: { type: "user", payload: { text: "missing id" } } },
    { sessionID: "", inboxID: "i", item: { type: "user", payload: { text: "missing session" } } },
  ]) {
    assert.equal(parseUpstreamEvent(JSON.stringify({ type: "session.inbox.enqueued", data })), null);
  }
  const attachmentText = parseUpstreamEvent(JSON.stringify({
    type: "session.inbox.enqueued",
    data: {
      sessionID: "s",
      inboxID: "attachment-text",
      item: { type: "user", payload: { text: "keep plain text", attachments: [{ secret: "hidden" }] } },
    },
  }));
  assert.deepEqual(attachmentText?.properties, {
    sessionID: "s", inboxID: "attachment-text", text: "keep plain text",
  });
  assert.doesNotMatch(JSON.stringify(attachmentText), /attachments|secret/);
  assert.equal(parseUpstreamEvent(JSON.stringify({
    type: "session.inbox.user_prompt",
    properties: { sessionID: "s", inboxID: "i", text: "bypass" },
  })), null, "internal event shape must not be accepted from upstream");

  const boundary = `${"a".repeat(3999)}😀tail`;
  const capped = parseUpstreamEvent(JSON.stringify({
    type: "session.inbox.enqueued",
    data: { sessionID: "s", inboxID: "i", item: { type: "user", payload: { text: boundary } } },
  }))!;
  const text = capped.properties.text as string;
  assert.equal(text.length, 3999);
  assert.ok(!/[\uD800-\uDBFF]$/.test(text));
});

test("native tool events normalize exact public lifecycle types without payloads", () => {
  const started = parseUpstreamEvent(JSON.stringify({
    id: "tool-start",
    type: "session.tool.input.started",
    data: { sessionID: "s", assistantMessageID: "m", id: "c", name: "patch", input: { patch: "PRIVATE PATCH" } },
  }));
  assert.deepEqual(started?.properties, { sessionID: "s", toolUseID: "native:tool:c", name: "patch" });
  const called = parseUpstreamEvent(JSON.stringify({
    type: "session.tool.called",
    data: { sessionID: "s", assistantMessageID: "m", id: "c", args: { command: "PRIVATE" } },
  }));
  assert.deepEqual(called?.properties, { sessionID: "s", toolUseID: "native:tool:c" });
  const failed = parseUpstreamEvent(JSON.stringify({
    type: "session.tool.failed",
    data: { sessionID: "s", id: "c", error: "PRIVATE ERROR" },
  }));
  assert.deepEqual(failed?.properties, { sessionID: "s", toolUseID: "native:tool:c", status: "failed" });
  const successful = parseUpstreamEvent(JSON.stringify({
    type: "session.tool.success",
    data: { sessionID: "s", id: "c", result: "PRIVATE RESULT" },
  }));
  assert.deepEqual(successful?.properties, { sessionID: "s", toolUseID: "native:tool:c", status: "success" });
  const shell = parseUpstreamEvent(JSON.stringify({
    type: "session.shell.ended",
    data: { sessionID: "s", shell: { id: "sh", exit: 3, signal: "", command: "PRIVATE COMMAND", output: "PRIVATE OUTPUT" } },
  }));
  assert.deepEqual(shell?.properties, { sessionID: "s", toolUseID: "native:shell:sh", status: "failed" });
  const unknownShellExit = parseUpstreamEvent(JSON.stringify({
    type: "session.shell.ended", data: { sessionID: "s", shell: { id: "sh2" } },
  }));
  assert.deepEqual(unknownShellExit?.properties, { sessionID: "s", toolUseID: "native:shell:sh2", status: "finished" });
  assert.doesNotMatch(
    JSON.stringify([started, called, failed, successful, shell, unknownShellExit]),
    /PRIVATE|"(?:command|output|error|result|input|patch)"\s*:/,
  );

  for (const event of [
    { type: "session.tool.input.started", data: { sessionID: "s", id: "c", name: "bad name" } },
    { type: "session.tool.input.started", data: { sessionID: "s", id: "x".repeat(257), name: "shell" } },
    { type: "session.tool.called", data: { sessionID: "s", name: "shell" } },
    { type: "native.tool.started", properties: { sessionID: "s", toolUseID: "tool:c", name: "shell" } },
    { type: "native.tool.ended", properties: { sessionID: "s", toolUseID: "tool:c", status: "success" } },
  ]) assert.equal(parseUpstreamEvent(JSON.stringify(event)), null);
});

test("connectUpstream reconnects with backoff and dispatches events", async () => {
  const received: UpstreamEvent[] = [];
  let connections = 0;
  const sleeps: number[] = [];

  // A stub fetch that serves two SSE responses then hangs (aborted via controller)
  const ac = new AbortController();
  let call = 0;
  const fetchImpl = (async () => {
    connections++;
    const body = new ReadableStream({
      start(controller) {
        const encoder = new TextEncoder();
        if (call === 0) {
          controller.enqueue(encoder.encode('data: {"type":"e1","properties":{}}\n\n'));
          call++;
          // then die
          setTimeout(() => controller.error(new Error("boom")), 5);
        } else {
          controller.enqueue(encoder.encode('data: {"type":"e2","properties":{}}\n\n'));
        }
      },
    });
    return new Response(body, { status: 200, headers: { "content-type": "text/event-stream" } });
  }) as unknown as typeof fetch;

  const upstream = connectUpstream({
    url: "http://stub/api/global/event",
    fetchImpl,
    onEvent: (e) => received.push(e),
    signal: ac.signal,
    rand: () => 0.5,
  });
  void upstream;

  // second connection happens after the first backoff (~500ms)
  const deadline = Date.now() + 3000;
  while (!received.some((e) => e.type === "e2") && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 25));
  }
  ac.abort();
  assert.deepEqual(
    received.map((e) => e.type),
    ["e1", "e2"],
  );
  assert.equal(connections, 2);
  assert.ok(backoffDelay(0, () => 0.5) >= 400 && backoffDelay(0, () => 0.5) <= 600);
});

test("authenticated stream rejects noncanonical URLs before fetching", () => {
  assert.equal(isLocalEventUrl("http://127.0.0.1:17319/api/event"), true);
  for (const url of [
    "http://localhost:17319/api/event", "http://127.000.0.1:17319/api/event",
    "http://127.0.0.1:0/api/event", "http://127.0.0.1:65536/api/event",
    "http://127.0.0.1:17319/api/event?", "http://127.0.0.1:17319/api/event#",
    "http://someone@127.0.0.1:17319/api/event", "http://127.0.0.1:17319/other",
  ]) {
    assert.equal(isLocalEventUrl(url), false);
    assert.throws(() => connectUpstream({ url, authorization: "Basic fixture", onEvent: () => {} }));
  }
});
