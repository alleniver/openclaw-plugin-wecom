/**
 * Unit tests for callback-inbound.js
 *
 * Tests the XML parser and the HTTP handler factory (security checks & routing).
 * The `processCallbackMessage` dispatch path exercises the full OpenClaw core
 * and is tested through integration tests; here we test only the request
 * validation and parsing logic.
 */

import { afterEach, beforeEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import { EventEmitter } from "node:events";
import { createServer } from "node:http";
import os from "node:os";
import path from "node:path";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import {
  parseCallbackMessageXml,
  createCallbackHandler,
  callbackInboundTesting,
} from "../wecom/callback-inbound.js";
import { setApiBaseUrl } from "../wecom/constants.js";
import { resetStateForTesting, setWecomTestOverrides } from "../wecom/state.js";
import { TEXT_CHUNK_LIMIT } from "../wecom/constants.js";
import { splitTextByByteLimit } from "../utils.js";

// ---------------------------------------------------------------------------
// Crypto helpers (mirror callback-crypto.js internals for test data creation)
// ---------------------------------------------------------------------------

function computeSignature({ token, timestamp, nonce, msgEncrypt }) {
  const items = [token, timestamp, nonce, msgEncrypt].sort();
  return crypto.createHash("sha1").update(items.join("")).digest("hex");
}

function makeTestKey() {
  const keyBuf = crypto.randomBytes(32);
  const encodingAESKey = keyBuf.toString("base64").replace(/=+$/, "");
  const iv = keyBuf.subarray(0, 16);
  return { keyBuf, iv, encodingAESKey };
}

function encryptForCallback({ keyBuf, iv, xml, corpId }) {
  const plainBuf = Buffer.from(xml, "utf8");
  const random = crypto.randomBytes(16);
  const msgLen = Buffer.allocUnsafe(4);
  msgLen.writeUInt32BE(plainBuf.length, 0);
  const corpBuf = Buffer.from(corpId, "utf8");
  const content = Buffer.concat([random, msgLen, plainBuf, corpBuf]);
  const blockSize = 32;
  const padLen = blockSize - (content.length % blockSize);
  const padded = Buffer.concat([content, Buffer.alloc(padLen, padLen)]);
  const cipher = crypto.createCipheriv("aes-256-cbc", keyBuf, iv);
  cipher.setAutoPadding(false);
  return Buffer.concat([cipher.update(padded), cipher.final()]).toString("base64");
}

function wrapInOuterXml(msgEncrypt) {
  return `<xml><Encrypt><![CDATA[${msgEncrypt}]]></Encrypt></xml>`;
}

// ---------------------------------------------------------------------------
// Mock HTTP request / response helpers
// ---------------------------------------------------------------------------

function makeMockReq({ method, url, body = "" }) {
  const req = new EventEmitter();
  req.method = method;
  req.url = url;
  // Emit data asynchronously (mirrors real readable stream behaviour)
  process.nextTick(() => {
    if (body) req.emit("data", Buffer.from(body, "utf8"));
    req.emit("end");
  });
  return req;
}

function makeMockRes() {
  const res = {
    status: null,
    headers: {},
    body: "",
    writeHead(code, hdrs = {}) {
      this.status = code;
      Object.assign(this.headers, hdrs);
    },
    end(data = "") {
      this.body = String(data);
    },
  };
  return res;
}

function delay(ms = 0) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function eventually(assertion, { timeoutMs = 2_000, intervalMs = 20 } = {}) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try {
      return await assertion();
    } catch (error) {
      lastError = error;
      await delay(intervalMs);
    }
  }
  throw lastError ?? new Error("condition not met in time");
}

async function createAgentApiServer({ onMessageSend } = {}) {
  const calls = {
    getToken: 0,
    sends: [],
    appchatSends: [],
    uploads: [],
  };

  const server = createServer(async (req, res) => {
    const url = new URL(req.url, "http://127.0.0.1");
    const chunks = [];
    for await (const chunk of req) {
      chunks.push(chunk);
    }
    const bodyBuffer = Buffer.concat(chunks);

    if (url.pathname === "/cgi-bin/gettoken") {
      calls.getToken += 1;
      res.setHeader("Content-Type", "application/json");
      res.end(JSON.stringify({ access_token: "agent-token", expires_in: 7200 }));
      return;
    }

    if (url.pathname === "/cgi-bin/message/send") {
      const payload = {
        ...JSON.parse(bodyBuffer.toString("utf8")),
        receivedAt: Date.now(),
      };
      calls.sends.push(payload);
      if (typeof onMessageSend === "function") {
        await onMessageSend(payload, calls);
      }
      res.setHeader("Content-Type", "application/json");
      res.end(JSON.stringify({ errcode: 0, errmsg: "ok" }));
      return;
    }

    if (url.pathname === "/cgi-bin/appchat/send") {
      calls.appchatSends.push({
        ...JSON.parse(bodyBuffer.toString("utf8")),
        receivedAt: Date.now(),
      });
      res.setHeader("Content-Type", "application/json");
      res.end(JSON.stringify({ errcode: 0, errmsg: "ok" }));
      return;
    }

    if (url.pathname === "/cgi-bin/media/upload") {
      calls.uploads.push({
        type: url.searchParams.get("type"),
        bodyLength: bodyBuffer.length,
      });
      res.setHeader("Content-Type", "application/json");
      res.end(JSON.stringify({ media_id: `media-${url.searchParams.get("type")}` }));
      return;
    }

    res.statusCode = 404;
    res.end("not found");
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();

  return {
    calls,
    apiBaseUrl: `http://127.0.0.1:${address.port}`,
    async close() {
      await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
    },
  };
}

// ---------------------------------------------------------------------------
// Test account factory
// ---------------------------------------------------------------------------

function makeAccount(overrides = {}) {
  const { keyBuf, iv, encodingAESKey } = makeTestKey();
  const corpId = "wxTESTCORPID0001";

  return {
    accountId: "test",
    callbackConfig: {
      token: "testToken123",
      encodingAESKey,
      corpId,
      path: "/api/channels/wecom/callback",
    },
    agentCredentials: { corpId, corpSecret: "secret", agentId: 100001 },
    config: {},
    // Expose raw key material so callers can construct valid test messages
    _keyBuf: keyBuf,
    _iv: iv,
    ...overrides,
  };
}

function makeDispatchAccount({ apiBaseUrl, sendThinkingMessage = true } = {}) {
  return {
    accountId: "test",
    sendThinkingMessage,
    agentReplyFormat: "text",
    config: {
      dmPolicy: "open",
      allowFrom: ["*"],
      groupPolicy: "open",
      dynamicAgents: { enabled: false },
      groupChat: { enabled: true, requireMention: false },
      commands: { enabled: false },
      network: apiBaseUrl ? { apiBaseUrl } : {},
    },
    agentCredentials: {
      corpId: "wx-test",
      corpSecret: "corp-secret",
      agentId: 100001,
    },
  };
}

function createDispatchRuntime({
  tempDir,
  dispatchReply,
  replyPayloadFactory = () => ({ text: "收到" }),
} = {}) {
  const ctxs = [];

  return {
    ctxs,
    routing: {
      resolveAgentRoute: ({ peer }) => ({
        agentId: "main",
        sessionKey: `session:${peer.kind}:${peer.id}`,
      }),
    },
    reply: {
      resolveEnvelopeFormatOptions: () => ({}),
      formatAgentEnvelope: ({ body }) => body,
      finalizeInboundContext: (ctx) => ctx,
      dispatchReplyWithBufferedBlockDispatcher: async ({ ctx, dispatcherOptions, replyOptions }) => {
        ctxs.push(ctx);
        if (typeof dispatchReply === "function") {
          await dispatchReply({ ctx, dispatcherOptions, replyOptions });
          return;
        }
        const response = await replyPayloadFactory(ctx);
        const steps = Array.isArray(response) ? response : response ? [response] : [];
        for (const step of steps) {
          await dispatcherOptions.deliver(
            {
              text: step.text ?? "",
              mediaUrl: step.mediaUrl,
              mediaUrls: step.mediaUrls,
            },
            { kind: step.kind ?? "final" },
          );
        }
      },
    },
    session: {
      resolveStorePath: () => path.join(tempDir, "sessions"),
      readSessionUpdatedAt: () => null,
      recordSessionMetaFromInbound: async () => {},
    },
  };
}

function makeParsedCallbackMessage(text, overrides = {}) {
  return {
    msgId: overrides.msgId ?? `msg-${Date.now()}`,
    senderId: overrides.senderId ?? "zhangsan",
    chatId: overrides.chatId ?? overrides.senderId ?? "zhangsan",
    isGroupChat: false,
    text,
    mediaId: null,
    mediaType: null,
    voiceRecognition: null,
  };
}

// ---------------------------------------------------------------------------
// parseCallbackMessageXml
// ---------------------------------------------------------------------------

describe("parseCallbackMessageXml", () => {
  it("returns null for an event message", () => {
    const xml = `<xml>
      <ToUserName><![CDATA[toUser]]></ToUserName>
      <FromUserName><![CDATA[fromUser001]]></FromUserName>
      <MsgType><![CDATA[event]]></MsgType>
      <Event><![CDATA[enter_chat]]></Event>
    </xml>`;
    assert.equal(parseCallbackMessageXml(xml), null);
  });

  it("returns null when FromUserName is empty", () => {
    const xml = `<xml>
      <FromUserName><![CDATA[]]></FromUserName>
      <MsgType><![CDATA[text]]></MsgType>
      <Content><![CDATA[hello]]></Content>
      <MsgId>12345</MsgId>
    </xml>`;
    assert.equal(parseCallbackMessageXml(xml), null);
  });

  it("parses a text message", () => {
    const xml = `<xml>
      <FromUserName><![CDATA[lisi]]></FromUserName>
      <MsgType><![CDATA[text]]></MsgType>
      <Content><![CDATA[你好世界]]></Content>
      <MsgId>88888888</MsgId>
    </xml>`;
    const msg = parseCallbackMessageXml(xml);
    assert.ok(msg);
    assert.equal(msg.senderId, "lisi");
    assert.equal(msg.text, "你好世界");
    assert.equal(msg.msgId, "88888888");
    assert.equal(msg.isGroupChat, false);
    assert.equal(msg.mediaId, null);
  });

  it("parses an image message", () => {
    const xml = `<xml>
      <FromUserName><![CDATA[userABC]]></FromUserName>
      <MsgType><![CDATA[image]]></MsgType>
      <MediaId><![CDATA[MEDIA_ID_001]]></MediaId>
      <MsgId>99999</MsgId>
    </xml>`;
    const msg = parseCallbackMessageXml(xml);
    assert.ok(msg);
    assert.equal(msg.senderId, "userABC");
    assert.equal(msg.mediaId, "MEDIA_ID_001");
    assert.equal(msg.mediaType, "image");
    assert.equal(msg.text, null);
  });

  it("parses a voice message and prefers Recognition as text", () => {
    const xml = `<xml>
      <FromUserName><![CDATA[voiceUser]]></FromUserName>
      <MsgType><![CDATA[voice]]></MsgType>
      <MediaId><![CDATA[VOICE_MEDIA]]></MediaId>
      <Recognition><![CDATA[今天天气怎么样]]></Recognition>
      <MsgId>55555</MsgId>
    </xml>`;
    const msg = parseCallbackMessageXml(xml);
    assert.ok(msg);
    assert.equal(msg.mediaType, "voice");
    assert.equal(msg.voiceRecognition, "今天天气怎么样");
    assert.equal(msg.text, "今天天气怎么样");
  });

  it("parses a file message", () => {
    const xml = `<xml>
      <FromUserName><![CDATA[fileUser]]></FromUserName>
      <MsgType><![CDATA[file]]></MsgType>
      <MediaId><![CDATA[FILE_MEDIA_123]]></MediaId>
      <MsgId>11111</MsgId>
    </xml>`;
    const msg = parseCallbackMessageXml(xml);
    assert.ok(msg);
    assert.equal(msg.mediaType, "file");
    assert.equal(msg.mediaId, "FILE_MEDIA_123");
  });

  it("returns null for an unknown MsgType", () => {
    const xml = `<xml>
      <FromUserName><![CDATA[u1]]></FromUserName>
      <MsgType><![CDATA[location]]></MsgType>
      <MsgId>22222</MsgId>
    </xml>`;
    assert.equal(parseCallbackMessageXml(xml), null);
  });
});

describe("loadLocalReplyMedia", () => {
  it("loads workspace files in fallback mode when runtime.media is unavailable", async () => {
    const tempDir = await mkdtemp(path.join(os.tmpdir(), "wecom-callback-media-"));
    const originalStateDir = process.env.OPENCLAW_STATE_DIR;

    try {
      process.env.OPENCLAW_STATE_DIR = tempDir;
      const workspaceDir = path.join(tempDir, "workspace-test-agent");
      const reportPath = path.join(workspaceDir, "report.txt");
      await mkdir(workspaceDir, { recursive: true });
      await writeFile(reportPath, "hello fallback");

      const loaded = await callbackInboundTesting.loadLocalReplyMedia("/workspace/report.txt", {}, "test-agent", {});
      assert.equal(loaded.buffer.toString("utf8"), "hello fallback");
      assert.equal(loaded.filename, "report.txt");
    } finally {
      if (originalStateDir === undefined) {
        delete process.env.OPENCLAW_STATE_DIR;
      } else {
        process.env.OPENCLAW_STATE_DIR = originalStateDir;
      }
      await rm(tempDir, { recursive: true, force: true });
    }
  });

  it("rejects symlink escapes in fallback mode", async () => {
    const tempDir = await mkdtemp(path.join(os.tmpdir(), "wecom-callback-media-"));
    const originalStateDir = process.env.OPENCLAW_STATE_DIR;

    try {
      process.env.OPENCLAW_STATE_DIR = tempDir;
      const workspaceDir = path.join(tempDir, "workspace-test-agent");
      const outsidePath = path.join(tempDir, "secret.txt");
      const linkPath = path.join(workspaceDir, "secret-link.txt");
      await mkdir(workspaceDir, { recursive: true });
      await writeFile(outsidePath, "do not read");
      await symlink(outsidePath, linkPath);

      await assert.rejects(
        callbackInboundTesting.loadLocalReplyMedia("/workspace/secret-link.txt", {}, "test-agent", {}),
        /Sandbox violation/,
      );
    } finally {
      if (originalStateDir === undefined) {
        delete process.env.OPENCLAW_STATE_DIR;
      } else {
        process.env.OPENCLAW_STATE_DIR = originalStateDir;
      }
      await rm(tempDir, { recursive: true, force: true });
    }
  });
});

describe("resolveCallbackFinalText", () => {
  it("strips think-tag variants before returning visible text replies", () => {
    const text = callbackInboundTesting.resolveCallbackFinalText("<thinking>先分析</thinking>\n最终答复", []);
    assert.equal(text, "最终答复");
  });

  it("strips hidden progress directives from callback final text", () => {
    const text = callbackInboundTesting.resolveCallbackFinalText(
      "[[wecom_status:正在查询订单信息]]\n最终答复",
      [],
    );
    assert.equal(text, "最终答复");
  });

  it("does not inject the model-unavailable fallback for media-only replies", () => {
    const text = callbackInboundTesting.resolveCallbackFinalText("", ["/workspace/USER.md"]);
    assert.equal(text, "");
  });

  it("keeps the fallback for replies with neither text nor media", () => {
    const text = callbackInboundTesting.resolveCallbackFinalText("", []);
    assert.equal(text, "⚠️ 我这边刚才没拿到有效结果，你可以再发我一次，我继续帮你看。");
  });
});

// ---------------------------------------------------------------------------
// createCallbackHandler — GET (URL verification)
// ---------------------------------------------------------------------------

describe("createCallbackHandler GET", () => {
  it("returns 403 when the GET signature is invalid", async () => {
    const account = makeAccount();
    const { token, path } = account.callbackConfig;

    const echostrCipher = "INVALIDCIPHERTEXT==";
    // Deliberately compute signature with wrong token
    const signature = computeSignature({
      token: "wrongToken",
      timestamp: "1700000000",
      nonce: "nonce1",
      msgEncrypt: echostrCipher,
    });

    const url =
      `${path}?msg_signature=${signature}&timestamp=1700000000&nonce=nonce1&echostr=${encodeURIComponent(echostrCipher)}`;
    const req = makeMockReq({ method: "GET", url });
    const res = makeMockRes();

    const handler = createCallbackHandler({ account, config: {}, runtime: {} });
    await handler(req, res);

    assert.equal(res.status, 403);
  });

  it("returns 400 when GET has no echostr query param", async () => {
    const account = makeAccount();
    const { path } = account.callbackConfig;

    const url = `${path}?msg_signature=abc&timestamp=1700000000&nonce=nonce1`;
    const req = makeMockReq({ method: "GET", url });
    const res = makeMockRes();

    const handler = createCallbackHandler({ account, config: {}, runtime: {} });
    await handler(req, res);

    assert.equal(res.status, 400);
  });

  it("returns 200 with the decrypted echostr for a valid GET", async () => {
    const account = makeAccount();
    const { token, encodingAESKey, corpId, path } = account.callbackConfig;
    const { _keyBuf: keyBuf, _iv: iv } = account;

    // The echostr is itself just a random string, but WeCom wraps it the same
    // way as a message (xml = random_plain_echostr, corpId = corpId).
    const plainEchostr = String(Math.random());
    const echostrCipher = encryptForCallback({ keyBuf, iv, xml: plainEchostr, corpId });
    const timestamp = "1700000000";
    const nonce = "nonce42";
    const signature = computeSignature({ token, timestamp, nonce, msgEncrypt: echostrCipher });

    const url =
      `${path}?msg_signature=${signature}&timestamp=${timestamp}&nonce=${nonce}&echostr=${encodeURIComponent(echostrCipher)}`;
    const req = makeMockReq({ method: "GET", url });
    const res = makeMockRes();

    const handler = createCallbackHandler({ account, config: {}, runtime: {} });
    await handler(req, res);

    assert.equal(res.status, 200);
    assert.equal(res.body, plainEchostr);
  });
});

// ---------------------------------------------------------------------------
// createCallbackHandler — POST (message callback)
// ---------------------------------------------------------------------------

describe("createCallbackHandler POST", () => {
  it("returns 405 for non-GET/POST methods", async () => {
    const account = makeAccount();
    const req = makeMockReq({ method: "PUT", url: account.callbackConfig.path });
    const res = makeMockRes();

    const handler = createCallbackHandler({ account, config: {}, runtime: {} });
    await handler(req, res);
    assert.equal(res.status, 405);
  });

  it("returns 403 when timestamp is too old", async () => {
    const account = makeAccount();
    const { token, encodingAESKey, corpId, path } = account.callbackConfig;
    const { _keyBuf: keyBuf, _iv: iv } = account;

    const innerXml = "<xml><MsgType><![CDATA[text]]></MsgType><FromUserName><![CDATA[u1]]></FromUserName><Content><![CDATA[hi]]></Content><MsgId>1</MsgId></xml>";
    const msgEncrypt = encryptForCallback({ keyBuf, iv, xml: innerXml, corpId });
    // Use a timestamp from 10 minutes ago (well outside the 5-minute tolerance)
    const oldTimestamp = String(Math.floor(Date.now() / 1000) - 700);
    const nonce = "nonce1";
    const signature = computeSignature({ token, timestamp: oldTimestamp, nonce, msgEncrypt });

    const body = wrapInOuterXml(msgEncrypt);
    const url = `${path}?msg_signature=${signature}&timestamp=${oldTimestamp}&nonce=${nonce}`;
    const req = makeMockReq({ method: "POST", url, body });
    const res = makeMockRes();

    const handler = createCallbackHandler({ account, config: {}, runtime: {} });
    await handler(req, res);
    assert.equal(res.status, 403);
  });

  it("returns 403 when the POST signature is invalid", async () => {
    const account = makeAccount();
    const { corpId, path } = account.callbackConfig;
    const { _keyBuf: keyBuf, _iv: iv } = account;

    const innerXml = "<xml><MsgType><![CDATA[text]]></MsgType><FromUserName><![CDATA[u1]]></FromUserName><Content><![CDATA[hi]]></Content><MsgId>1</MsgId></xml>";
    const msgEncrypt = encryptForCallback({ keyBuf, iv, xml: innerXml, corpId });
    const nowTs = String(Math.floor(Date.now() / 1000));
    const nonce = "nonce2";
    // Deliberately wrong signature
    const signature = "0000000000000000000000000000000000000000";

    const body = wrapInOuterXml(msgEncrypt);
    const url = `${path}?msg_signature=${signature}&timestamp=${nowTs}&nonce=${nonce}`;
    const req = makeMockReq({ method: "POST", url, body });
    const res = makeMockRes();

    const handler = createCallbackHandler({ account, config: {}, runtime: {} });
    await handler(req, res);
    assert.equal(res.status, 403);
  });

  it("returns 403 when corpId in decrypted message does not match accountconfig", async () => {
    const account = makeAccount();
    const { token, path } = account.callbackConfig;
    const { _keyBuf: keyBuf, _iv: iv } = account;

    const innerXml = "<xml><MsgType><![CDATA[text]]></MsgType><FromUserName><![CDATA[u1]]></FromUserName><Content><![CDATA[hi]]></Content><MsgId>2</MsgId></xml>";
    // Encrypt with a different corpId so the integrity check fails
    const wrongCorpId = "wxWRONGCORPID9999";
    const msgEncrypt = encryptForCallback({ keyBuf, iv, xml: innerXml, corpId: wrongCorpId });
    const nowTs = String(Math.floor(Date.now() / 1000));
    const nonce = "nonce3";
    const signature = computeSignature({ token, timestamp: nowTs, nonce, msgEncrypt });

    const body = wrapInOuterXml(msgEncrypt);
    const url = `${path}?msg_signature=${signature}&timestamp=${nowTs}&nonce=${nonce}`;
    const req = makeMockReq({ method: "POST", url, body });
    const res = makeMockRes();

    const handler = createCallbackHandler({ account, config: {}, runtime: {} });
    await handler(req, res);
    assert.equal(res.status, 403);
  });

  it("returns 200 and skips dispatch for an event message", async () => {
    const account = makeAccount();
    const { token, corpId, path } = account.callbackConfig;
    const { _keyBuf: keyBuf, _iv: iv } = account;

    const innerXml =
      "<xml><FromUserName><![CDATA[u1]]></FromUserName><MsgType><![CDATA[event]]></MsgType><Event><![CDATA[enter_chat]]></Event></xml>";
    const msgEncrypt = encryptForCallback({ keyBuf, iv, xml: innerXml, corpId });
    const nowTs = String(Math.floor(Date.now() / 1000));
    const nonce = "nonce4";
    const signature = computeSignature({ token, timestamp: nowTs, nonce, msgEncrypt });

    const body = wrapInOuterXml(msgEncrypt);
    const url = `${path}?msg_signature=${signature}&timestamp=${nowTs}&nonce=${nonce}`;
    const req = makeMockReq({ method: "POST", url, body });
    const res = makeMockRes();

    const handler = createCallbackHandler({ account, config: {}, runtime: {} });
    await handler(req, res);
    // Event messages still get an immediate 200 "success" response
    assert.equal(res.status, 200);
    assert.equal(res.body, "success");
  });
});

describe("processCallbackMessage background mode", () => {
  let tempDir;
  let originalStateDir;

  beforeEach(async () => {
    originalStateDir = process.env.OPENCLAW_STATE_DIR;
    tempDir = await mkdtemp(path.join(os.tmpdir(), "wecom-callback-dispatch-"));
    process.env.OPENCLAW_STATE_DIR = tempDir;
    resetStateForTesting();
    setWecomTestOverrides({ messageProcessTimeoutMs: null });
    setApiBaseUrl("");
  });

  afterEach(async () => {
    resetStateForTesting();
    setWecomTestOverrides({ messageProcessTimeoutMs: null });
    setApiBaseUrl("");
    if (originalStateDir === undefined) {
      delete process.env.OPENCLAW_STATE_DIR;
    } else {
      process.env.OPENCLAW_STATE_DIR = originalStateDir;
    }
    await rm(tempDir, { recursive: true, force: true });
  });

  it("sends friendly progress first and then returns the final callback result without a background prefix", async () => {
    const agentApi = await createAgentApiServer();
    setApiBaseUrl(agentApi.apiBaseUrl);

    try {
      const account = makeDispatchAccount({ apiBaseUrl: agentApi.apiBaseUrl });
      const runtime = createDispatchRuntime({
        tempDir,
        dispatchReply: async ({ dispatcherOptions }) => {
          await delay(2_100);
          await dispatcherOptions.deliver(
            { text: "[[wecom_status:正在查询订单信息]]\n订单结果正文" },
            { kind: "final" },
          );
        },
      });

      await callbackInboundTesting.processCallbackMessage({
        parsedMsg: makeParsedCallbackMessage("帮我查订单", { msgId: "slow-1" }),
        account,
        config: { agents: { list: [{ id: "main", default: true }] } },
        runtime,
      });

      await eventually(() => assert.equal(agentApi.calls.sends.length, 2), {
        timeoutMs: 6_000,
      });
      assert.equal(
        agentApi.calls.sends[0].text.content,
        "⏳ 我先帮你看一下",
      );
      assert.equal(agentApi.calls.sends[1].text.content, "订单结果正文");
      assert.doesNotMatch(agentApi.calls.sends[1].text.content, /\[\[wecom_status:/);
    } finally {
      await agentApi.close();
    }
  });

  it("does not leak split status directives into callback-visible text", async () => {
    const agentApi = await createAgentApiServer();
    setApiBaseUrl(agentApi.apiBaseUrl);

    try {
      const account = makeDispatchAccount({ apiBaseUrl: agentApi.apiBaseUrl });
      const runtime = createDispatchRuntime({
        tempDir,
        dispatchReply: async ({ dispatcherOptions }) => {
          await dispatcherOptions.deliver({ text: "[[wecom_st" }, { kind: "stream" });
          await delay(20);
          await dispatcherOptions.deliver(
            { text: "atus:正在确认你的身份信息]]\n请提供合同号" },
            { kind: "final" },
          );
        },
      });

      await callbackInboundTesting.processCallbackMessage({
        parsedMsg: makeParsedCallbackMessage("合同", { msgId: "split-status-1" }),
        account,
        config: { agents: { list: [{ id: "main", default: true }] } },
        runtime,
      });

      await eventually(() => assert.equal(agentApi.calls.sends.length, 1), {
        timeoutMs: 2_000,
      });
      assert.equal(agentApi.calls.sends[0].text.content, "请提供合同号");
      assert.doesNotMatch(agentApi.calls.sends[0].text.content, /\[\[wecom_status:/);
    } finally {
      await agentApi.close();
    }
  });

  it("does not switch fast analytics-like callback results into a background flow", async () => {
    const agentApi = await createAgentApiServer();
    setApiBaseUrl(agentApi.apiBaseUrl);

    try {
      const account = makeDispatchAccount({ apiBaseUrl: agentApi.apiBaseUrl });
      const runtime = createDispatchRuntime({
        tempDir,
        dispatchReply: async ({ dispatcherOptions }) => {
          await delay(50);
          await dispatcherOptions.deliver(
            { text: "[[wecom_status:正在汇总统计数据]]\n分析结果正文" },
            { kind: "final" },
          );
        },
      });

      const startedAt = Date.now();
      await callbackInboundTesting.processCallbackMessage({
        parsedMsg: makeParsedCallbackMessage("帮我统计客户排名", { msgId: "analytics-1" }),
        account,
        config: { agents: { list: [{ id: "main", default: true }] } },
        runtime,
      });

      await eventually(() => assert.equal(agentApi.calls.sends.length, 1), {
        timeoutMs: 2_000,
      });
      assert.equal(agentApi.calls[0], undefined);
      assert.equal(agentApi.calls.sends[0].text.content, "分析结果正文");
      assert.ok(
        agentApi.calls.sends[0].receivedAt - startedAt < 1_000,
        `expected analytics result before 1000ms, got ${agentApi.calls.sends[0].receivedAt - startedAt}ms`,
      );
    } finally {
      await agentApi.close();
    }
  });

  it("does not late-push a superseded background callback result", async () => {
    const agentApi = await createAgentApiServer();
    setApiBaseUrl(agentApi.apiBaseUrl);

    try {
      const account = makeDispatchAccount({ apiBaseUrl: agentApi.apiBaseUrl });
      const runtime = createDispatchRuntime({
        tempDir,
        dispatchReply: async ({ ctx, dispatcherOptions }) => {
          if (ctx.Body === "第一条慢消息") {
            await delay(2_100);
            await dispatcherOptions.deliver(
              { text: "[[wecom_status:正在查询订单信息]]\n旧请求结果" },
              { kind: "final" },
            );
            return;
          }

          await delay(20);
          await dispatcherOptions.deliver({ text: "新请求结果" }, { kind: "final" });
        },
      });

      const firstDispatch = callbackInboundTesting.processCallbackMessage({
        parsedMsg: makeParsedCallbackMessage("第一条慢消息", { msgId: "supersede-1" }),
        account,
        config: { agents: { list: [{ id: "main", default: true }] } },
        runtime,
      });

      await eventually(() => assert.equal(agentApi.calls.sends.length, 1), {
        timeoutMs: 6_000,
      });

      const secondDispatch = callbackInboundTesting.processCallbackMessage({
        parsedMsg: makeParsedCallbackMessage("第二条新消息", { msgId: "supersede-2" }),
        account,
        config: { agents: { list: [{ id: "main", default: true }] } },
        runtime,
      });

      await Promise.all([firstDispatch, secondDispatch]);
      await delay(200);

      const sentTexts = agentApi.calls.sends.map((payload) => payload.text.content);
      assert.deepEqual(sentTexts, [
        "⏳ 我先帮你看一下",
        "新请求结果",
      ]);
      assert.equal(sentTexts.some((text) => text.includes("旧请求结果")), false);
    } finally {
      await agentApi.close();
    }
  });

  it("does not late-push a timed out background callback result", async () => {
    const agentApi = await createAgentApiServer();
    setApiBaseUrl(agentApi.apiBaseUrl);
    setWecomTestOverrides({ messageProcessTimeoutMs: 2_250 });

    try {
      const account = makeDispatchAccount({ apiBaseUrl: agentApi.apiBaseUrl });
      const runtime = createDispatchRuntime({
        tempDir,
        dispatchReply: async ({ dispatcherOptions }) => {
          await delay(2_400);
          await dispatcherOptions.deliver(
            { text: "[[wecom_status:正在查询订单信息]]\n超时后的旧结果" },
            { kind: "final" },
          );
        },
      });

      await callbackInboundTesting.processCallbackMessage({
        parsedMsg: makeParsedCallbackMessage("超时的慢消息", { msgId: "timeout-1" }),
        account,
        config: { agents: { list: [{ id: "main", default: true }] } },
        runtime,
      });
      await delay(300);

      const sentTexts = agentApi.calls.sends.map((payload) => payload.text.content);
      assert.deepEqual(sentTexts, [
        "⏳ 我先帮你看一下",
        "⚠️ 我这边这次查得有点久，先停在这里。你可以稍后再发我一次，或者把范围说得更具体一点，我继续帮你看。",
      ]);
      assert.equal(sentTexts.some((text) => text.includes("超时后的旧结果")), false);
    } finally {
      await agentApi.close();
    }
  });

  it("does not late-push a failed background callback result", async () => {
    const agentApi = await createAgentApiServer();
    setApiBaseUrl(agentApi.apiBaseUrl);

    try {
      const account = makeDispatchAccount({ apiBaseUrl: agentApi.apiBaseUrl });
      const runtime = createDispatchRuntime({
        tempDir,
        dispatchReply: async ({ dispatcherOptions }) => {
          await delay(2_100);
          setTimeout(() => {
            void dispatcherOptions.deliver({ text: "失败后的旧结果" }, { kind: "final" });
          }, 40);
          throw new Error("模拟后台失败");
        },
      });

      await callbackInboundTesting.processCallbackMessage({
        parsedMsg: makeParsedCallbackMessage("失败的慢消息", { msgId: "failed-1" }),
        account,
        config: { agents: { list: [{ id: "main", default: true }] } },
        runtime,
      });
      await delay(200);

      const sentTexts = agentApi.calls.sends.map((payload) => payload.text.content);
      assert.equal(sentTexts[0], "⏳ 我先帮你看一下");
      assert.match(sentTexts[1], /处理消息时出错，请稍后再试。/);
      assert.equal(sentTexts.some((text) => text.includes("失败后的旧结果")), false);
    } finally {
      await agentApi.close();
    }
  });

  it("suppresses a multi-chunk final once the request has been superseded", async () => {
    let secondDispatchPromise = Promise.resolve();
    let triggerSupersede;

    const agentApi = await createAgentApiServer({
      onMessageSend: async (payload, calls) => {
        if (calls.sends.length !== 2 || payload.text?.content?.includes("新请求结果")) {
          return;
        }
        if (triggerSupersede) {
          triggerSupersede();
          await delay(80);
        }
      },
    });
    setApiBaseUrl(agentApi.apiBaseUrl);

    try {
      const account = makeDispatchAccount({ apiBaseUrl: agentApi.apiBaseUrl });
      const longBody = `${"A".repeat(TEXT_CHUNK_LIMIT + 200)}\nSECOND_CHUNK_MARKER`;
      const expectedChunks = splitTextByByteLimit(longBody, TEXT_CHUNK_LIMIT);
      assert.ok(expectedChunks.length >= 2, "expected final to span multiple chunks");

      const runtime = createDispatchRuntime({
        tempDir,
        dispatchReply: async ({ ctx, dispatcherOptions }) => {
          if (ctx.Body === "第一条慢消息") {
            await delay(2_050);
            await dispatcherOptions.deliver(
              { text: "[[wecom_status:正在查询订单信息]]\n" + longBody },
              { kind: "final" },
            );
            return;
          }

          await delay(10);
          await dispatcherOptions.deliver({ text: "新请求结果" }, { kind: "final" });
        },
      });

      const firstDispatch = callbackInboundTesting.processCallbackMessage({
        parsedMsg: makeParsedCallbackMessage("第一条慢消息", { msgId: "atomic-1" }),
        account,
        config: { agents: { list: [{ id: "main", default: true }] } },
        runtime,
      });

      await eventually(() => assert.equal(agentApi.calls.sends.length, 1), {
        timeoutMs: 6_000,
      });

      secondDispatchPromise = new Promise((resolve) => {
        triggerSupersede = () => {
          secondDispatchPromise = callbackInboundTesting.processCallbackMessage({
            parsedMsg: makeParsedCallbackMessage("第二条新消息", { msgId: "atomic-2" }),
            account,
            config: { agents: { list: [{ id: "main", default: true }] } },
            runtime,
          }).finally(resolve);
        };
      });

      await Promise.all([firstDispatch, secondDispatchPromise]);
      await delay(200);

      const sentTexts = agentApi.calls.sends.map((payload) => payload.text.content);
      assert.deepEqual(sentTexts, [
        "⏳ 我先帮你看一下",
        expectedChunks[0],
        "新请求结果",
      ]);
      assert.equal(sentTexts.some((text) => text.includes("SECOND_CHUNK_MARKER")), false);
    } finally {
      await agentApi.close();
    }
  });
});

describe("createCallbackHandler POST background mode", () => {
  let tempDir;
  let originalStateDir;

  beforeEach(async () => {
    originalStateDir = process.env.OPENCLAW_STATE_DIR;
    tempDir = await mkdtemp(path.join(os.tmpdir(), "wecom-callback-handler-"));
    process.env.OPENCLAW_STATE_DIR = tempDir;
    resetStateForTesting();
    setWecomTestOverrides({ messageProcessTimeoutMs: null });
    setApiBaseUrl("");
  });

  afterEach(async () => {
    resetStateForTesting();
    setWecomTestOverrides({ messageProcessTimeoutMs: null });
    setApiBaseUrl("");
    if (originalStateDir === undefined) {
      delete process.env.OPENCLAW_STATE_DIR;
    } else {
      process.env.OPENCLAW_STATE_DIR = originalStateDir;
    }
    await rm(tempDir, { recursive: true, force: true });
  });

  it("acknowledges HTTP callback immediately and later sends friendly progress plus the final result", async () => {
    const agentApi = await createAgentApiServer();

    try {
      const account = makeAccount({
        sendThinkingMessage: true,
        agentReplyFormat: "text",
        config: {
          dmPolicy: "open",
          allowFrom: ["*"],
          groupPolicy: "open",
          dynamicAgents: { enabled: false },
          groupChat: { enabled: true, requireMention: false },
          commands: { enabled: false },
          network: { apiBaseUrl: agentApi.apiBaseUrl },
        },
      });
      const runtime = createDispatchRuntime({
        tempDir,
        dispatchReply: async ({ dispatcherOptions }) => {
          await delay(120);
          await dispatcherOptions.deliver(
            { text: "[[wecom_status:正在汇总统计数据]]\n分析结果正文" },
            { kind: "final" },
          );
        },
      });

      const innerXml = `<xml>
        <FromUserName><![CDATA[zhangsan]]></FromUserName>
        <MsgType><![CDATA[text]]></MsgType>
        <Content><![CDATA[帮我统计客户排名]]></Content>
        <MsgId>cb-post-analytics-1</MsgId>
      </xml>`;
      const msgEncrypt = encryptForCallback({
        keyBuf: account._keyBuf,
        iv: account._iv,
        xml: innerXml,
        corpId: account.callbackConfig.corpId,
      });
      const timestamp = String(Math.floor(Date.now() / 1000));
      const nonce = "handler-analytics-1";
      const signature = computeSignature({
        token: account.callbackConfig.token,
        timestamp,
        nonce,
        msgEncrypt,
      });

      const req = makeMockReq({
        method: "POST",
        url: `${account.callbackConfig.path}?msg_signature=${signature}&timestamp=${timestamp}&nonce=${nonce}`,
        body: wrapInOuterXml(msgEncrypt),
      });
      const res = makeMockRes();
      const handler = createCallbackHandler({ account, config: { agents: { list: [{ id: "main", default: true }] } }, runtime });

      const startedAt = Date.now();
      await handler(req, res);
      const ackElapsedMs = Date.now() - startedAt;

      assert.equal(res.status, 200);
      assert.equal(res.body, "success");
      assert.equal(agentApi.calls.sends.length, 0);
      assert.ok(ackElapsedMs < 100, `expected HTTP ack before 100ms, got ${ackElapsedMs}ms`);

      await eventually(() => assert.equal(agentApi.calls.sends.length, 1), {
        timeoutMs: 2_000,
      });
      assert.equal(agentApi.calls.sends[0].text.content, "分析结果正文");
      assert.ok(
        agentApi.calls.sends[0].receivedAt >= startedAt,
        "expected Agent API result to happen after handler started",
      );
    } finally {
      await agentApi.close();
    }
  });
});
