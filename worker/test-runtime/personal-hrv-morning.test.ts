/** Actual run_morning Personal HTTP -> canonical/index bytes -> authenticated MCP. */
import { env, createExecutionContext, waitOnExecutionContext } from "cloudflare:test";
import { exportJWK, generateKeyPair, SignJWT } from "jose";
import { afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { PROTOCOL_VERSION_META_KEY, CLIENT_CAPABILITIES_META_KEY } from "@modelcontextprotocol/server";
import worker from "../src/index";
import { outputSchemas } from "../src/mcp-output";
import contract from "./generated/personal-hrv-morning.json";

const issuer = "https://personal-morning.cloudflareaccess.com", host = "personal-morning.example";
let privateKey: CryptoKey, jwk: Record<string, unknown>, token: string;
const stored = new Set<string>(), writes: string[] = [];
const bucket = new Proxy(env.SLIPSTREAM_DATA, { get(target, property) {
  const value = Reflect.get(target, property);
  if (typeof value !== "function") return value;
  return (...args: unknown[]) => {
    if (property === "put" || property === "delete") writes.push(String(property));
    return Reflect.apply(value, target, args);
  };
}});
const testEnv = { ...env, ACCESS_TEAM_DOMAIN: issuer, ACCESS_AUD: "personal-morning", MCP_HOSTNAME: host,
  HEALTH_TIMEZONE: "Europe/Oslo", SLIPSTREAM_DATA: bucket, MCP_WRITES_ENABLED: "false",
  GITHUB_ACTIONS_TOKEN: "", GITHUB_REPOSITORY: "", MCP_RATE_LIMITER: { limit: async () => ({ success: true }) } };

beforeAll(async () => {
  const pair = await generateKeyPair("RS256", { extractable: true }); privateKey = pair.privateKey;
  jwk = { ...await exportJWK(pair.publicKey), kid: "morning", alg: "RS256", use: "sig" };
});
beforeEach(async () => {
  writes.length = 0;
  vi.spyOn(globalThis, "fetch").mockImplementation(async input => {
    if ((input instanceof Request ? input.url : String(input)) === `${issuer}/cdn-cgi/access/certs`) {
      return Response.json({ keys: [jwk] });
    }
    throw new Error("Unexpected network request in synthetic Personal morning test");
  });
  token = await new SignJWT({ type: "app", email: "synthetic@example.invalid" })
    .setProtectedHeader({ alg: "RS256", kid: "morning" }).setIssuer(issuer).setAudience("personal-morning")
    .setSubject(crypto.randomUUID()).setIssuedAt().setExpirationTime("5m").sign(privateKey);
});
afterEach(async () => {
  try { expect(writes).toEqual([]); }
  finally { await env.SLIPSTREAM_DATA.delete([...stored]); stored.clear(); vi.restoreAllMocks(); }
});

async function call(protocol: string, name: "hrv_curve" | "hrv_history", args: Record<string, unknown>) {
  const modern = protocol === "2026-07-28", ctx = createExecutionContext();
  const response = await worker.fetch(new Request(`https://${host}/mcp`, { method: "POST", headers: {
    host, "content-type": "application/json", accept: "application/json, text/event-stream",
    "cf-access-jwt-assertion": token, "mcp-protocol-version": protocol,
    ...(modern ? { "mcp-method": "tools/call", "mcp-name": name } : {}),
  }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args,
    ...(modern ? { _meta: { [PROTOCOL_VERSION_META_KEY]: protocol, [CLIENT_CAPABILITIES_META_KEY]: {} } } : {}) } }) }), testEnv, ctx);
  const raw = await response.text(); await waitOnExecutionContext(ctx);
  expect(response.status).toBe(200);
  expect(response.headers.get("content-type")).toContain(modern ? "application/json" : "text/event-stream");
  expect(response.headers.get("cache-control")).toContain("no-store");
  const line = raw.split("\n").find(row => row.startsWith("data: "));
  const message = JSON.parse(line ? line.slice(6) : raw);
  expect(message.error).toBeUndefined(); expect(message.result.isError).not.toBe(true);
  const result = message.result.structuredContent;
  expect(JSON.parse(message.result.content[0].text)).toEqual(result);
  expect(outputSchemas[name].parse(result)).toEqual(result);
  return result;
}

it.each(["2026-07-28", "2025-03-26"])("%s Personal morning HRV survives five-day gap and repeated collection through both readers", async protocol => {
  for (const snapshot of contract.snapshots) {
    await env.SLIPSTREAM_DATA.delete([...stored]); stored.clear();
    for (const [key, value] of Object.entries(snapshot.objects)) {
      const bytes = Uint8Array.from(atob(value.base64), c => c.charCodeAt(0));
      const object = await env.SLIPSTREAM_DATA.put(key, bytes, { httpMetadata: {
        contentType: value.content_type, contentEncoding: value.content_encoding ?? undefined } });
      expect(`"${object.etag}"`).toBe(value.etag); stored.add(key);
    }
    writes.length = 0;
    expect(snapshot.report.status).toBe("partial");
    expect(snapshot.report.streams.sleep.status).toBe("unsupported");
    expect([...stored].some(key => key.startsWith("refresh/checks/v1/night/"))).toBe(false);
    const curve = await call(protocol, "hrv_curve", { date: "2026-10-25" });
    expect(curve).toMatchObject({ available: true, date: "2026-10-25" });
    expect(curve.readings).toEqual([
      { timestamp: "2026-10-24T22:05:00", hrv_ms: 46, time_basis: "utc", timestamp_field: "readingTimeGMT", timestamp_unit: "iso8601" },
      { timestamp: "2026-10-24T22:10:00", hrv_ms: 48, time_basis: "utc", timestamp_field: "readingTimeGMT", timestamp_unit: "iso8601" },
    ]);
    const history = await call(protocol, "hrv_history", { start_date: "2026-10-25", end_date: snapshot.wake_date,
      granularity: "daily", detail_level: "summary" });
    const available = history.days.filter((day: { status: string }) => day.status === "available");
    expect(available.map((day: { date: string }) => day.date)).toEqual(snapshot.name === "first"
      ? ["2026-10-25"] : ["2026-10-25", "2026-10-30"]);
    expect(available[0]).toMatchObject({ date: "2026-10-25", index_state: "verified", derived: { mean_ms: 47 } });
    if (snapshot.name !== "first") {
      expect(available[1]).toMatchObject({ date: "2026-10-30", index_state: "verified", derived: { mean_ms: 51 } });
      const resumed = await call(protocol, "hrv_curve", { date: "2026-10-30" });
      expect(resumed.readings.map((row: { hrv_ms: number }) => row.hrv_ms)).toEqual([50, 52]);
    }
    expect(writes).toEqual([]);
    for (const [key, value] of Object.entries(snapshot.objects)) {
      expect(Array.from(new Uint8Array(await (await env.SLIPSTREAM_DATA.get(key))!.arrayBuffer())))
        .toEqual(Array.from(atob(value.base64), c => c.charCodeAt(0)));
    }
  }
});
