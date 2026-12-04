#!/usr/bin/env node
// even-terminal-opencode — opencode sessions (via OpenChamber) on Even G2 glasses.

import { networkInterfaces } from "node:os";
import { randomBytes } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { isIPv4 } from "node:net";
import { isAbsolute } from "node:path";
import { MessageHub } from "./hub.ts";
import { OpenChamberClient } from "./openchamber.ts";
import { createOpencodeProvider, PROVIDER_NAME } from "./provider.ts";
import { ADDRESS_RETRY_INTERVAL_MS, createBridgeServer, listenWithAddressRetry } from "./server.ts";
import { isLocalEventUrl } from "./sse.ts";
import type { Server } from "node:http";

interface CliOpts {
  port: number;
  token: string;
  name: string;
  ocBase: string;
  prefixTitles: boolean;
  verbose: boolean;
  newSessionDir: string;
  tokenFile: string;
  noPairing: boolean;
  bindHosts: string[];
  pairHost: string;
}

function parseArgs(argv: string[]): CliOpts {
  const opts: CliOpts = {
    port: Number(process.env.PORT ?? "3456"),
    token: process.env.BRIDGE_TOKEN ?? "",
    name: process.env.EVEN_TERMINAL_NAME ?? "",
    ocBase: process.env.OC_BASE ?? "http://127.0.0.1:57123",
    prefixTitles: process.env.NO_PREFIX !== "1",
    verbose: process.env.VERBOSE === "1",
    newSessionDir: process.env.NEW_SESSION_DIR ?? "",
    tokenFile: process.env.BRIDGE_TOKEN_FILE ?? "",
    noPairing: process.env.BRIDGE_NO_PAIRING === "1",
    bindHosts: [],
    pairHost: "",
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const next = argv[i + 1];
    switch (arg) {
      case "-p":
      case "--port":
        if (next) opts.port = Number(next);
        i++;
        break;
      case "-t":
      case "--token":
        if (next) opts.token = next;
        i++;
        break;
      case "-n":
      case "--name":
        if (next) opts.name = next;
        i++;
        break;
      case "--oc":
        if (next) opts.ocBase = next;
        i++;
        break;
      case "--no-prefix":
        opts.prefixTitles = false;
        break;
      case "--verbose":
        opts.verbose = true;
        break;
      case "--new-session-dir":
        if (next) opts.newSessionDir = next;
        i++;
        break;
      case "--pair":
        if (!next || !isIPv4(next)) throw new Error("--pair requires an IPv4 address");
        opts.pairHost = next;
        i++;
        break;
      case "-h":
      case "--help":
        printHelp();
        process.exit(0);
        break;
      default:
        if (arg?.startsWith("-")) {
          console.error(`Unknown option: ${arg}`);
          printHelp();
          process.exit(1);
        }
    }
  }
  return opts;
}

function printHelp(): void {
  console.log(`even-terminal-opencode — opencode sessions on Even G2 glasses

Usage: even-terminal-opencode [options]

  -p, --port <n>      bridge port (default 3456)
  -t, --token <str>   auth token (default: random per run)
  -n, --name <str>    host name shown in the Even app
      --oc <url>      OpenChamber base URL (default http://127.0.0.1:57123)
      --no-prefix     do not prefix session titles with the project label
      --new-session-dir <path>  where new glasses sessions are created
                      (default: your most recently active project)
      --verbose       show tool cards for read-only tools (reads, greps) too
  -h, --help          show this help

Env: PORT, BRIDGE_TOKEN, BRIDGE_TOKEN_FILE, BRIDGE_NO_PAIRING=1, BRIDGE_BIND_HOSTS,
     BRIDGE_SECONDARY_EVENT_CONFIG, EVEN_TERMINAL_NAME, OC_BASE, NO_PREFIX=1`);
}

async function loadSecondaryEvent(
  file: string | undefined,
): Promise<{ url: string; authorization: string } | undefined> {
  if (file === undefined) return;
  try {
    if (!isAbsolute(file)) throw new Error();
    const handle = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    let input: unknown;
    try {
      const stat = await handle.stat();
      if (!stat.isFile() || stat.uid !== process.getuid?.() || (stat.mode & 0o7777) !== 0o600 ||
          stat.size === 0 || stat.size > 8192) throw new Error();
      input = JSON.parse(await handle.readFile("utf8"));
    } finally {
      await handle.close();
    }
    if (!input || typeof input !== "object" || Array.isArray(input)) throw new Error();
    const { url, username, password } = input as Record<string, unknown>;
    if (Object.keys(input).length !== 3 || typeof url !== "string" || !isLocalEventUrl(url) ||
        typeof username !== "string" || !username.trim() || /[:\x00-\x1f\x7f]/.test(username) ||
        typeof password !== "string" || !password || /[\x00-\x1f\x7f]/.test(password)) throw new Error();
    return { url, authorization: `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}` };
  } catch {
    throw new Error("BRIDGE_SECONDARY_EVENT_CONFIG must be an owner-only JSON file for a local OpenCode event endpoint");
  }
}

function lanAddress(): string | undefined {
  for (const ifaces of Object.values(networkInterfaces())) {
    for (const iface of ifaces ?? []) {
      if (iface.family === "IPv4" && !iface.internal) return iface.address;
    }
  }
  return undefined;
}

process.on("uncaughtException", (err: Error) => {
  console.error(`[bridge] uncaught exception: ${err.stack ?? err.message}`);
});
process.on("unhandledRejection", (reason) => {
  console.error(`[bridge] unhandled rejection: ${(reason as Error)?.stack ?? reason}`);
});

async function main(): Promise<void> {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.tokenFile) {
    if (opts.token) throw new Error("BRIDGE_TOKEN and BRIDGE_TOKEN_FILE cannot both be configured");
    let tokenHandle: Awaited<ReturnType<typeof open>>;
    try {
      tokenHandle = await open(opts.tokenFile, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    } catch {
      throw new Error("BRIDGE_TOKEN_FILE must be a readable regular, non-symlink file");
    }
    let content: string;
    try {
      const stat = await tokenHandle.stat();
      if (!stat.isFile()) throw new Error("invalid file type");
      if (stat.uid !== process.getuid?.() || (stat.mode & 0o7777) !== 0o600) {
        throw new Error("invalid file owner or mode");
      }
      content = await tokenHandle.readFile("utf8");
    } finally {
      await tokenHandle.close();
    }
    const token = content.endsWith("\n") ? content.slice(0, -1) : content;
    if (!/^[0-9a-f]{64}$/.test(token)) throw new Error("BRIDGE_TOKEN_FILE has invalid token content");
    opts.token = token;
  } else if (!opts.token) {
    opts.token = randomBytes(16).toString("hex");
  }
  if (opts.noPairing && !opts.tokenFile) throw new Error("BRIDGE_NO_PAIRING=1 requires BRIDGE_TOKEN_FILE");
  if (process.env.BRIDGE_BIND_HOSTS !== undefined) {
    opts.bindHosts = process.env.BRIDGE_BIND_HOSTS.split(",").map((host) => host.trim());
    if (!opts.bindHosts.length || opts.bindHosts.some((host) => !isIPv4(host) || host === "0.0.0.0") ||
        new Set(opts.bindHosts).size !== opts.bindHosts.length) {
      throw new Error("BRIDGE_BIND_HOSTS must contain unique explicit IPv4 addresses");
    }
  }
  if (opts.pairHost) {
    if (!opts.tokenFile) throw new Error("--pair requires BRIDGE_TOKEN_FILE");
    const params = new URLSearchParams({ token: opts.token, defaultProvider: PROVIDER_NAME });
    if (opts.name) params.set("name", opts.name);
    const pairUrl = `http://${opts.pairHost}:${opts.port}?${params.toString()}`;
    console.log("Display this pairing code privately:");
    try {
      const { default: qrcode } = await import("qrcode-terminal");
      qrcode.generate(pairUrl, { small: true });
    } catch {}
    console.log(pairUrl);
    return;
  }
  const secondaryEvent = await loadSecondaryEvent(process.env.BRIDGE_SECONDARY_EVENT_CONFIG);
  const hub = new MessageHub();
  const oc = new OpenChamberClient(opts.ocBase);
  const provider = createOpencodeProvider({
    oc,
    hub,
    eventUrl: `${opts.ocBase}/api/global/event`,
    secondaryEvent,
    hostLabel: opts.name,
    prefixTitles: opts.prefixTitles,
    newSessionDir: opts.newSessionDir || undefined,
  });

  const hosts = opts.bindHosts.length ? opts.bindHosts : ["0.0.0.0"];
  const servers: Server[] = [];
  const listenOn = async (host: string): Promise<void> => {
    const server = createBridgeServer({ provider, hub, token: opts.token });
    try {
      await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(opts.port, host, resolve);
      });
      servers.push(server);
    } catch (error) {
      server.close();
      throw error;
    }
  };
  for (const host of hosts) {
    if (!opts.bindHosts.length) {
      try {
        await listenOn(host);
      } catch (error) {
        const code = (error as NodeJS.ErrnoException).code ?? "error";
        throw new Error(`Cannot bind ${host}:${opts.port} (${code})`);
      }
      continue;
    }
    try {
      await listenWithAddressRetry(() => listenOn(host), {
        onBound: () => {
          console.log(`Listening on http://${host}:${opts.port}`);
        },
        onUnavailable: () => {
          console.warn(`[warn] Configured address ${host} unavailable; retrying every ${ADDRESS_RETRY_INTERVAL_MS}ms`);
        },
        onFatal: (error) => {
          console.error(`Cannot bind ${host}:${opts.port} (${error.code ?? "error"})`);
          process.exit(1);
        },
      });
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code ?? "error";
      throw new Error(`Cannot bind ${host}:${opts.port} (${code})`);
    }
  }
  provider.start();

  // fail fast when OpenChamber isn't running
  try {
    await oc.listProjects();
  } catch (err) {
    console.warn(`[warn] OpenChamber not reachable at ${opts.ocBase}: ${(err as Error).message}`);
    console.warn("[warn] start OpenChamber, or pass --oc <url>");
  }

  const lan = lanAddress();
  const params = new URLSearchParams({ token: opts.token, defaultProvider: PROVIDER_NAME });
  if (opts.name) params.set("name", opts.name);
  const pairUrl = `http://${lan ?? "127.0.0.1"}:${opts.port}?${params.toString()}`;

  const pad = (label: string) => label.padEnd(7);
  console.log("");
  console.log(`  even-terminal-opencode — opencode on Even G2`);
  if (!opts.bindHosts.length) console.log(`  ${pad("Local")}http://localhost:${opts.port}`);
  if (!opts.bindHosts.length && lan) console.log(`  ${pad("LAN")}http://${lan}:${opts.port}`);
  console.log(`  ${pad("OpenCh")}${opts.ocBase}`);
  if (!opts.noPairing && !opts.tokenFile) console.log(`  ${pad("Token")}${opts.token.slice(0, 8)}...${opts.token.slice(-4)}`);
  console.log("");
  console.log("  Scan with the Even app (Terminal Mode):");
  try {
    if (opts.noPairing || opts.tokenFile) return;
    const { default: qrcode } = await import("qrcode-terminal");
    qrcode.generate(pairUrl, { small: true });
  } catch {
    if (!opts.tokenFile) console.log(`  ${pairUrl}`);
  }
  console.log(`  ${pairUrl}`);
  console.log("");
}

main().catch((err: Error) => {
  console.error(`fatal: ${err.message}`);
  process.exit(1);
});
