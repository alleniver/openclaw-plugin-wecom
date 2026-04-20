import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { getBackgroundAckText } from "../wecom/background-mode.js";
import { wsMonitorTesting } from "../wecom/ws-monitor.js";

const { buildWsStreamContent, resolveWsKeepaliveContent } = wsMonitorTesting;

describe("ws keepalive content", () => {
  it("prefers the current non-empty stream content", () => {
    const content = resolveWsKeepaliveContent({
      progressText: "⏳ 我继续查一下，你稍等我看下",
      visibleText: "",
      lastStreamText: "",
    });

    assert.equal(content, buildWsStreamContent({
      progressText: "⏳ 我继续查一下，你稍等我看下",
      visibleText: "",
    }));
  });

  it("falls back to the last non-empty stream payload when no new text exists", () => {
    const content = resolveWsKeepaliveContent({
      reasoningText: "",
      visibleText: "",
      lastStreamText: "<think>先分析问题",
    });

    assert.equal(content, "<think>先分析问题");
  });

  it("falls back to the thinking placeholder before the model emits any token", () => {
    const content = resolveWsKeepaliveContent({
      progressText: "",
      visibleText: "",
      lastStreamText: "",
    });

    assert.equal(content, getBackgroundAckText());
  });
});
