import { spawn, type ChildProcess } from "node:child_process";
import { mkdtemp, chmod, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer } from "node:net";
import { symlink } from "node:fs/promises";
import { once } from "node:events";
import { spawnSync } from "node:child_process";
import { createServer as createHttpServer } from "node:http";
import test from "node:test";
import assert from "node:assert/strict";
import { listenWithAddressRetry } from "../src/server.ts";

async function freePort(): Promise<number> {
  const server = createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = (server.address() as { port: number }).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

async function startUpstreamStub(): Promise<{
  base: string; close: () => Promise<void>; requestCount: () => number; authCount: () => number;
}> {
  let requests = 0;
  let authorized = 0;
  const server = createHttpServer((req, res) => {
    requests++;
    if (req.headers.authorization !== undefined) authorized++;
    if (req.url === "/api/global/event") {
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      res.write(":ready\n\n");
      return;
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(req.url === "/api/session-activity" ? {} : []));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = (server.address() as { port: number }).port;
  return {
    base: `http://127.0.0.1:${port}`,
    requestCount: () => requests,
    authCount: () => authorized,
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

async function stopChild(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null) return;
  child.kill("SIGTERM");
  let exited = await Promise.race([
    once(child, "exit").then(() => true),
    new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 1000)),
  ]);
  if (!exited && child.exitCode === null) {
    child.kill("SIGKILL");
    exited = await Promise.race([
      once(child, "exit").then(() => true),
      new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 1000)),
    ]);
  }
  assert.equal(exited, true, "owned CLI child did not exit after bounded shutdown");
}

async function waitForChildExit(child: ChildProcess, timeoutMs = 3000): Promise<number | null> {
  if (child.exitCode !== null) return child.exitCode;
  const result = await Promise.race([
    once(child, "exit").then(([code]) => ({ code, timedOut: false })),
    new Promise<{ code: number | null; timedOut: boolean }>((resolve) =>
      setTimeout(() => resolve({ code: child.exitCode, timedOut: true }), timeoutMs)),
  ]);
  if (result.timedOut) {
    await stopChild(child);
    throw new Error(`CLI child exceeded ${timeoutMs}ms exit budget`);
  }
  return result.code;
}

test("managed token authenticates on loopback without disclosure in logs", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "even-terminal-cli-"));
  const token = "a".repeat(64);
  const tokenFile = join(dir, "token");
  await writeFile(tokenFile, `${token}\n`, { mode: 0o600 });
  await chmod(tokenFile, 0o600);
  const port = await freePort();
  const upstream = await startUpstreamStub();
  let output = "";
  let child: ChildProcess | undefined;
  t.after(async () => {
    if (child && child.exitCode === null) {
      await stopChild(child);
    }
    await upstream.close();
    await rm(dir, { recursive: true, force: true });
  });

  child = spawn(process.execPath, ["src/cli.ts", "--port", String(port)], {
    cwd: process.cwd(),
    env: { ...process.env, BRIDGE_TOKEN_FILE: tokenFile, BRIDGE_NO_PAIRING: "1", OC_BASE: upstream.base },
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.stdout?.on("data", (chunk) => { output += chunk.toString(); });
  child.stderr?.on("data", (chunk) => { output += chunk.toString(); });

  let response: Response | undefined;
  const deadline = Date.now() + 5000;
  while (!response && Date.now() < deadline && child.exitCode === null) {
    try {
      response = await fetch(`http://127.0.0.1:${port}/api/info`, {
        headers: { Authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(250),
      });
    } catch {
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }
  assert.equal(child.exitCode, null, output);
  assert.ok(response, output);
  assert.equal(response.status, 200);
  const noToken = await fetch(`http://127.0.0.1:${port}/api/info`);
  assert.equal(noToken.status, 401);
  const rejected = await fetch(`http://127.0.0.1:${port}/api/info`, {
    headers: { Authorization: `Bearer ${"f".repeat(64)}` },
  });
  assert.equal(rejected.status, 401);
  const unauthorized = await fetch(`http://127.0.0.1:${port}/api/info?token=${token}`);
  assert.equal(unauthorized.status, 200);
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(output.includes(token), false);
  assert.equal(output.includes("token="), false);
});

test("wildcard IPv4 is rejected alone or in a configured address list", async () => {
  const dir = await mkdtemp(join(tmpdir(), "even-terminal-wildcard-"));
  const file = join(dir, "token");
  await writeFile(file, "a".repeat(64), { mode: 0o600 });
  await chmod(file, 0o600);
  try {
    for (const hosts of ["0.0.0.0", "127.0.0.1,0.0.0.0"]) {
      const child = spawn(process.execPath, ["src/cli.ts"], {
        cwd: process.cwd(),
        env: { ...process.env, BRIDGE_TOKEN_FILE: file, BRIDGE_NO_PAIRING: "1", BRIDGE_BIND_HOSTS: hosts },
        stdio: ["ignore", "ignore", "pipe"],
      });
      let stderr = "";
      child.stderr?.on("data", (data) => { stderr += data.toString(); });
      const code = await waitForChildExit(child);
      assert.notEqual(code, 0);
      assert.match(stderr, /BRIDGE_BIND_HOSTS must contain unique explicit IPv4 addresses/);
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("temporary address unavailability retries independently without advertising it as listening", async () => {
  let attempts = 0;
  let unavailable = 0;
  let bound = 0;
  let fatal = 0;
  const logs: string[] = [];
  const stop = await listenWithAddressRetry(async () => {
    attempts++;
    if (attempts === 1) throw Object.assign(new Error(), { code: "EADDRNOTAVAIL" });
  }, {
    onBound: () => { bound++; logs.push("Listening on http://192.0.2.1:3456"); },
    onUnavailable: () => { unavailable++; logs.push("[warn] Configured address 192.0.2.1 unavailable; retrying"); },
    onFatal: () => { fatal++; },
  }, 30);
  try {
    await listenWithAddressRetry(async () => {}, {
      onBound: () => { logs.push("Listening on http://127.0.0.1:3456"); },
      onUnavailable: () => { assert.fail("available address reported unavailable"); },
      onFatal: () => { assert.fail("available address failed"); },
    }, 30);
    assert.ok(logs.includes("Listening on http://127.0.0.1:3456"));
    assert.equal(logs.includes("Listening on http://192.0.2.1:3456"), false);
    const recovered = await Promise.race([
      new Promise<boolean>((resolve) => {
        const check = () => {
          if (bound > 0) resolve(true);
          else setTimeout(check, 5);
        };
        check();
      }),
      new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 500)),
    ]);
    assert.equal(recovered, true);
  assert.equal(attempts, 2);
    assert.equal(unavailable, 1);
    assert.equal(bound, 1);
  assert.equal(fatal, 0);
  assert.ok(logs.includes("Listening on http://192.0.2.1:3456"));
  } finally {
    stop();
  }
});

test("configured address conflicts fail startup without wildcard fallback", async () => {
  const dir = await mkdtemp(join(tmpdir(), "even-terminal-conflict-"));
  const file = join(dir, "token");
  await writeFile(file, "9".repeat(64), { mode: 0o600 });
  await chmod(file, 0o600);
  const occupied = createServer();
  occupied.listen(0, "127.0.0.1");
  await once(occupied, "listening");
  const port = (occupied.address() as { port: number }).port;
  try {
    const child = spawn(process.execPath, ["src/cli.ts", "--port", String(port)], {
      cwd: process.cwd(),
      env: { ...process.env, BRIDGE_TOKEN_FILE: file, BRIDGE_NO_PAIRING: "1", BRIDGE_BIND_HOSTS: "127.0.0.1" },
      stdio: ["ignore", "ignore", "pipe"],
    });
    let stderr = "";
    child.stderr?.on("data", (data) => { stderr += data.toString(); });
    const code = await waitForChildExit(child);
    const result = { code, stderr };
    assert.notEqual(result.code, 0);
    assert.match(result.stderr, /Cannot bind 127\.0\.0\.1:\d+ \(EADDRINUSE\)/);
    assert.equal(result.stderr.includes("0.0.0.0"), false);
  } finally {
    await new Promise<void>((resolve) => occupied.close(() => resolve()));
    await rm(dir, { recursive: true, force: true });
  }
});

test("managed invalid token files fail before listening", async () => {
  const dir = await mkdtemp(join(tmpdir(), "even-terminal-invalid-"));
  const port = await freePort();
  const run = async (file: string) => {
    const child = spawn(process.execPath, ["src/cli.ts", "--port", String(port)], {
      cwd: process.cwd(),
      env: { ...process.env, BRIDGE_TOKEN_FILE: file, BRIDGE_NO_PAIRING: "1" },
      stdio: ["ignore", "ignore", "pipe"],
    });
    let stderr = "";
    child.stderr?.on("data", (data) => { stderr += data.toString(); });
    const code = await waitForChildExit(child);
    return { code, stderr };
  };
  try {
    const missing = await run(join(dir, "missing"));
    assert.notEqual(missing.code, 0);
    for (const [name, contents, mode] of [
      ["malformed", "not-a-token", 0o600],
      ["permissive", "b".repeat(64), 0o644],
    ] as const) {
      const file = join(dir, name);
      await writeFile(file, contents, { mode });
      await chmod(file, mode);
      const result = await run(file);
      assert.notEqual(result.code, 0, name);
      assert.equal(result.stderr.includes(contents), false);
    }
    const target = join(dir, "target");
    await writeFile(target, "c".repeat(64), { mode: 0o600 });
    const link = join(dir, "link");
    await symlink(target, link);
    assert.notEqual((await run(link)).code, 0);

    const fifo = join(dir, "fifo");
    const mkfifo = spawnSync("mkfifo", [fifo], { timeout: 1000 });
    assert.equal(mkfifo.status, 0, mkfifo.stderr.toString());
    const child = spawn(process.execPath, ["src/cli.ts", "--port", String(port)], {
      cwd: process.cwd(),
      env: { ...process.env, BRIDGE_TOKEN_FILE: fifo, BRIDGE_NO_PAIRING: "1" },
      stdio: ["ignore", "ignore", "pipe"],
    });
    const exitResult = await Promise.race([
      once(child, "exit").then(([code]) => ({ code, timedOut: false })),
      new Promise<{ code: number | null; timedOut: boolean }>((resolve) =>
        setTimeout(() => resolve({ code: child.exitCode, timedOut: true }), 1500)),
    ]);
    if (exitResult.timedOut) await stopChild(child);
    assert.equal(exitResult.timedOut, false, "FIFO token input must fail promptly");
    assert.notEqual(exitResult.code, 0);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("configured bind accepts authenticated requests only on its designated loopback address", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "even-terminal-bind-"));
  const file = join(dir, "token");
  const token = "d".repeat(64);
  await writeFile(file, token, { mode: 0o600 });
  await chmod(file, 0o600);
  const port = await freePort();
  const upstream = await startUpstreamStub();
  const child = spawn(process.execPath, ["src/cli.ts", "--port", String(port)], {
    cwd: process.cwd(),
    env: { ...process.env, BRIDGE_TOKEN_FILE: file, BRIDGE_NO_PAIRING: "1", BRIDGE_BIND_HOSTS: "127.0.0.1", OC_BASE: upstream.base },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout?.on("data", (data) => { output += data.toString(); });
  child.stderr?.on("data", (data) => { output += data.toString(); });
  t.after(async () => {
    if (child.exitCode === null) {
      await stopChild(child);
    }
    await upstream.close();
    await rm(dir, { recursive: true, force: true });
  });
  for (const host of ["127.0.0.1"]) {
    let response: Response | undefined;
    const deadline = Date.now() + 5000;
    while (!response && Date.now() < deadline && child.exitCode === null) {
      try {
        response = await fetch(`http://${host}:${port}/api/info`, {
          headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(250),
        });
      } catch {
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
    }
    assert.ok(response, output);
    assert.equal(response.status, 200);
  }
  assert.match(output, /Listening on http:\/\/127\.0\.0\.1:/);
  assert.equal(output.includes(token), false);
  assert.equal(output.includes("0.0.0.0"), false);
});

test("managed pairing prints the requested host, token and provider without starting a listener", async () => {
  const dir = await mkdtemp(join(tmpdir(), "even-terminal-pair-"));
  const token = "e".repeat(64);
  const file = join(dir, "token");
  await writeFile(file, token, { mode: 0o600 });
  await chmod(file, 0o600);
  const upstream = await startUpstreamStub();
  const occupied = createServer();
  occupied.listen(0, "127.0.0.1");
  await once(occupied, "listening");
  const port = (occupied.address() as { port: number }).port;
  const child = spawn(process.execPath, ["src/cli.ts", "--pair", "127.0.0.1", "--port", String(port)], {
      cwd: process.cwd(),
      env: {
        ...process.env, BRIDGE_TOKEN_FILE: file, OC_BASE: upstream.base,
        BRIDGE_SECONDARY_EVENT_CONFIG: join(dir, "intentionally-missing.json"),
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
  let stdout = "";
  let stderr = "";
  child.stdout?.on("data", (data) => { stdout += data.toString(); });
  child.stderr?.on("data", (data) => { stderr += data.toString(); });
  try {
    const code = await waitForChildExit(child);
    const result = { code, stdout, stderr };
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`http://127\\.0\\.0\\.1:${port}\\?token=e{64}&defaultProvider=claude`));
    assert.equal(result.stderr, "");
    assert.equal(upstream.requestCount(), 0);
  } finally {
    await new Promise<void>((resolve) => occupied.close(() => resolve()));
    await upstream.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("secondary config fails closed without logging its contents or path", async () => {
  const dir = await mkdtemp(join(tmpdir(), "even-terminal-secondary-invalid-"));
  try {
    const secret = "synthetic-configuration-value";
    const malformed = join(dir, "malformed.json");
    const permissive = join(dir, "permissive.json");
    const link = join(dir, "symlink.json");
    const wrongAddress = join(dir, "wrong-address.json");
    await writeFile(malformed, `{"password":"${secret}"`, { mode: 0o600 });
    const valid = { url: "http://127.0.0.1:23125/api/event", username: "tester", password: secret };
    await writeFile(permissive, JSON.stringify(valid), { mode: 0o644 });
    await chmod(permissive, 0o644);
    await symlink(malformed, link);
    await writeFile(wrongAddress, JSON.stringify({ ...valid, url: "http://localhost:23125/api/event" }), { mode: 0o600 });
    for (const file of [join(dir, "missing.json"), malformed, permissive, link, wrongAddress, "relative.json"]) {
      const child = spawn(process.execPath, ["src/cli.ts", "--port", "0"], {
        env: { ...process.env, BRIDGE_SECONDARY_EVENT_CONFIG: file },
        stdio: ["ignore", "pipe", "pipe"],
      });
      let output = "";
      child.stdout?.on("data", (d) => { output += d.toString(); });
      child.stderr?.on("data", (d) => { output += d.toString(); });
      assert.equal(await waitForChildExit(child), 1);
      assert.match(output, /BRIDGE_SECONDARY_EVENT_CONFIG must be an owner-only JSON file/);
      assert.equal(output.includes(secret), false);
      assert.equal(output.includes(file), false);
      assert.doesNotMatch(output, /Listening|Scan with/);
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("secondary credential stays on the intended request and does not follow a redirect", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "even-terminal-secondary-auth-"));
  const token = "a".repeat(64);
  const file = join(dir, "bridge-token");
  const configPath = join(dir, "event.json");
  const password = "synthetic-secondary-password";
  const authorization = `Basic ${Buffer.from(`fixture:${password}`).toString("base64")}`;
  let correctHeaders = true;
  let targetRequests = 0;
  let expectedRequests = 0;
  let connected!: () => void;
  const ready = new Promise<void>((resolve) => (connected = resolve));
  const secondary = createHttpServer((req, res) => {
    if (req.url !== "/api/event") {
      targetRequests++;
      res.writeHead(404).end();
      return;
    }
    correctHeaders &&= req.headers.authorization === authorization;
    if (++expectedRequests === 1) {
      res.writeHead(302, { Location: "/unapproved-redirect" }).end();
      return;
    }
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write(":ready\n\n");
    connected();
  });
  secondary.listen(0, "127.0.0.1");
  await once(secondary, "listening");
  const primary = await startUpstreamStub();
  let child: ChildProcess | undefined;
  t.after(async () => {
    if (child?.exitCode === null) await stopChild(child);
    await primary.close();
    const closed = new Promise<void>((resolve) => secondary.close(() => resolve()));
    secondary.closeAllConnections();
    await closed;
    await rm(dir, { recursive: true, force: true });
  });
  const port = await freePort();
  await writeFile(file, token, { mode: 0o600 });
  await writeFile(configPath, JSON.stringify({
    url: `http://127.0.0.1:${(secondary.address() as { port: number }).port}/api/event`,
    username: "fixture", password,
  }), { mode: 0o600 });
  child = spawn(process.execPath, ["src/cli.ts", "--port", String(port)], {
    env: {
      ...process.env, BRIDGE_TOKEN_FILE: file, BRIDGE_NO_PAIRING: "1", BRIDGE_BIND_HOSTS: "127.0.0.1",
      OC_BASE: primary.base, BRIDGE_SECONDARY_EVENT_CONFIG: configPath,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout?.on("data", (d) => { output += d.toString(); });
  child.stderr?.on("data", (d) => { output += d.toString(); });
  const deadline = AbortSignal.timeout(4500);
  await Promise.race([ready, new Promise<never>((_, reject) => {
    deadline.addEventListener("abort", () => reject(Error("secondary stream was not opened")), { once: true });
  })]);
  const unauth = await fetch(`http://127.0.0.1:${port}/api/sessions`, {
    headers: { Authorization: authorization }, signal: AbortSignal.timeout(750),
  });
  assert.equal(unauth.status, 401);
  await unauth.body?.cancel();
  assert.equal(expectedRequests, 2);
  assert.equal(targetRequests, 0);
  assert.equal(correctHeaders, true);
  assert.ok(primary.requestCount() > 0);
  assert.equal(primary.authCount(), 0);
  assert.equal(output.includes(password), false);
  assert.equal(output.includes(authorization), false);
});
