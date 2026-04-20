import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { getBackgroundAckText, shouldUseBackgroundMode } from "../wecom/background-mode.js";
import {
  consumeProgressStatuses,
  createProgressTimeline,
  extractProgressStatuses,
  nextProgressMessage,
  NO_VISIBLE_RESULT_FALLBACK_TEXT,
  setProgressTerminalState,
} from "../wecom/progress-status.js";

describe("progress-status", () => {
  it("keeps friendly progress in the current conversation instead of switching into background mode", () => {
    assert.deepEqual(
      shouldUseBackgroundMode({
        elapsedMs: 500,
        statuses: ["正在汇总统计数据"],
        visibleText: "",
      }),
      { enabled: false, mode: "foreground", reason: "conversation_progress" },
    );

    assert.deepEqual(
      shouldUseBackgroundMode({
        elapsedMs: 500,
        statuses: ["正在按权限范围生成分析结果"],
        visibleText: "",
      }),
      { enabled: false, mode: "foreground", reason: "conversation_progress" },
    );

    assert.deepEqual(
      shouldUseBackgroundMode({
        elapsedMs: 500,
        statuses: ["正在查询订单信息", "正在按权限范围生成分析结果"],
        visibleText: "",
      }),
      { enabled: false, mode: "foreground", reason: "conversation_progress" },
    );

    assert.deepEqual(
      shouldUseBackgroundMode({
        elapsedMs: 2_001,
        statuses: [],
        visibleText: "",
      }),
      { enabled: false, mode: "foreground", reason: "conversation_progress" },
    );

    assert.deepEqual(
      shouldUseBackgroundMode({
        elapsedMs: 2_000,
        statuses: [],
        visibleText: "",
      }),
      { enabled: false, mode: "foreground", reason: "conversation_progress" },
    );
  });

  it("exports the updated friendly waiting copy", () => {
    assert.equal(
      getBackgroundAckText(),
      "⏳ 我先帮你看一下",
    );
  });

  it("initializes the earliest wake time from timeoutMs when it is sooner than the first milestone", () => {
    const timeline = createProgressTimeline({ timeoutMs: 1_000 });

    assert.equal(timeline.nextWakeAtMs, 1_000);
  });

  it("extracts hidden status directives and strips them from visible text", () => {
    const result = extractProgressStatuses(
      "[[wecom_status:正在确认身份]]\n[[wecom_status:正在查询订单信息]]\n最终结果",
    );

    assert.deepEqual(result.statuses, ["正在确认身份", "正在查询订单信息"]);
    assert.equal(result.visibleText, "最终结果");
  });

  it("keeps split status directives hidden until the closing marker arrives", () => {
    const firstChunk = consumeProgressStatuses("[[wecom_st");
    assert.deepEqual(firstChunk.statuses, []);
    assert.equal(firstChunk.visibleText, "");
    assert.equal(firstChunk.pendingDirectiveText, "[[wecom_st");

    const secondChunk = consumeProgressStatuses(
      "atus:正在确认你的身份信息]]\n请稍等",
      firstChunk.pendingDirectiveText,
    );
    assert.deepEqual(secondChunk.statuses, ["正在确认你的身份信息"]);
    assert.equal(secondChunk.visibleText, "请稍等");
    assert.equal(secondChunk.pendingDirectiveText, "");
  });

  it("emits milestone-driven progress events with business priority and timeout closure", () => {
    const timeline = createProgressTimeline();

    assert.deepEqual(nextProgressMessage(timeline, 1_000, []), {
      kind: "none",
      text: "",
      terminal: false,
      nextDueInMs: 1_000,
    });
    assert.deepEqual(nextProgressMessage(timeline, 2_100, []), {
      kind: "generic",
      text: "⏳ 我先帮你看一下",
      terminal: false,
      nextDueInMs: 5_900,
    });
    assert.deepEqual(nextProgressMessage(timeline, 8_100, []), {
      kind: "generic",
      text: "⏳ 我继续查一下，你稍等我看下",
      terminal: false,
      nextDueInMs: 21_900,
    });
    assert.deepEqual(nextProgressMessage(timeline, 8_200, ["正在查询订单信息"]), {
      kind: "business",
      text: "🔎 我先帮你查下订单情况",
      terminal: false,
      nextDueInMs: 21_800,
    });
    assert.deepEqual(nextProgressMessage(timeline, 30_100, ["正在查询订单信息"]), {
      kind: "generic",
      text: "⏳ 这次要看的内容有点多，我还在帮你查",
      terminal: false,
      nextDueInMs: 59_900,
    });
    assert.deepEqual(nextProgressMessage(timeline, 90_100, ["正在查询订单信息"]), {
      kind: "generic",
      text: "⏳ 这次比平时久一点，我还在继续看；如果涉及统计或跨范围数据，通常会慢一些",
      terminal: false,
      nextDueInMs: 89_900,
    });
    assert.deepEqual(nextProgressMessage(timeline, 180_100, ["正在查询订单信息"]), {
      kind: "timeout",
      text: "⚠️ 我这边这次查得有点久，先停在这里。你可以稍后再发我一次，或者把范围说得更具体一点，我继续帮你看。",
      terminal: true,
      nextDueInMs: null,
    });
    assert.equal(timeline.terminalState, "timed_out");
  });

  it("promotes business status at 8 seconds before the generic slow-query hint", () => {
    const timeline = createProgressTimeline();

    assert.equal(
      nextProgressMessage(timeline, 2_100, []).text,
      "⏳ 我先帮你看一下",
    );
    assert.equal(nextProgressMessage(timeline, 8_100, ["正在查询订单信息"]).kind, "business");
    assert.equal(nextProgressMessage(timeline, 8_100, ["正在查询订单信息"]).kind, "none");
  });

  it("handles non-array statuses safely", () => {
    const timeline = createProgressTimeline();

    assert.doesNotThrow(() => {
      const result = nextProgressMessage(timeline, 2_100, "正在查询订单信息");
      assert.equal(result.kind, "generic");
      assert.equal(
        result.text,
        "⏳ 我先帮你看一下",
      );
    });
  });

  it("stops scheduling once the timeline reaches a terminal state", () => {
    const timeline = createProgressTimeline();
    setProgressTerminalState(timeline, "superseded");
    assert.deepEqual(nextProgressMessage(timeline, 30_000, ["正在查询订单信息"]), {
      kind: "none",
      text: "",
      terminal: false,
      nextDueInMs: null,
    });
  });

  it("exports a single fallback for replies with no visible result", () => {
    assert.equal(
      NO_VISIBLE_RESULT_FALLBACK_TEXT,
      "⚠️ 我这边刚才没拿到有效结果，你可以再发我一次，我继续帮你看。",
    );
  });
});
