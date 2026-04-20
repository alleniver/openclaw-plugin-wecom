import { getBackgroundAckText } from "./background-mode.js";
const STATUS_DIRECTIVE_PATTERN = /\[\[wecom_status:([^[\]]+)\]\]/g;
const STATUS_DIRECTIVE_START = "[[wecom_status:";

const BUSINESS_STATUS_MIN_AFTER_MS = 8_000;
const GENERIC_STAGE_COOLDOWN_MS = 15_000;
const MAX_PROGRESS_MESSAGES_BEFORE_TIMEOUT = Number.POSITIVE_INFINITY;
export const NO_VISIBLE_RESULT_FALLBACK_TEXT =
  "⚠️ 我这边刚才没拿到有效结果，你可以再发我一次，我继续帮你看。";
const BUSINESS_STATUS_DISPLAY_TEXT = Object.freeze({
  "正在确认你的身份信息": "👤 我先核一下你的身份信息",
  "正在等待你确认候选身份": "👤 我找到几个可能的身份，你看下是哪一个",
  "身份已确认，继续为你查询": "✅ 好了，我接着帮你往下查",
  "正在查询订单信息": "🔎 我先帮你查下订单情况",
  "正在查询收款信息": "💰 我帮你核一下收款这块",
  "正在查询库存信息": "📦 我先看下库存情况",
  "正在查询报价信息": "🧾 我帮你看下报价信息",
  "正在查询流转和责任主体": "🔄 我帮你看下现在流转到哪了、谁在跟",
  "正在检查当前配置": "🛠️ 我先帮你看下当前配置",
  "正在读取提醒与订阅情况": "🔔 我帮你看下现在的提醒和订阅情况",
  "正在准备变更确认信息": "✍️ 我先把这次变更内容整理给你确认",
  "正在汇总统计数据": "📊 我先帮你汇总一下数据",
  "正在按权限范围生成分析结果": "📊 我按你现在能看的范围整理一下结果",
  "正在整理结果": "🧾 我这边查到了，整理一下发你",
});
const DEFAULT_MILESTONES = Object.freeze([
  { key: "generic:received", afterMs: 2_000, text: getBackgroundAckText() },
  { key: "generic:slow", afterMs: 8_000, text: "⏳ 我继续查一下，你稍等我看下" },
  { key: "generic:long", afterMs: 30_000, text: "⏳ 这次要看的内容有点多，我还在帮你查" },
  {
    key: "generic:very-long",
    afterMs: 90_000,
    text: "⏳ 这次比平时久一点，我还在继续看；如果涉及统计或跨范围数据，通常会慢一些",
  },
]);

const DEFAULT_TIMEOUT_TEXT =
  "⚠️ 我这边这次查得有点久，先停在这里。你可以稍后再发我一次，或者把范围说得更具体一点，我继续帮你看。";

function normalizeStatuses(statuses = []) {
  if (!Array.isArray(statuses)) {
    return [];
  }

  return statuses
    .map((entry) => String(entry ?? "").trim())
    .filter(Boolean);
}

function buildBusinessKey(status) {
  return `business:${status}`;
}

export function resolveProgressDisplayText(text, kind = "business") {
  const normalized = String(text ?? "").trim();
  if (!normalized) {
    return "";
  }
  if (kind === "business") {
    return BUSINESS_STATUS_DISPLAY_TEXT[normalized] ?? normalized;
  }
  return normalized;
}

function canEmitGenericStage(timeline, elapsedMs, stage) {
  if (timeline.progressMessagesSent >= timeline.maxProgressMessagesBeforeTimeout) {
    return false;
  }

  if (elapsedMs < stage.afterMs) {
    return false;
  }

  if (
    stage.afterMs > BUSINESS_STATUS_MIN_AFTER_MS &&
    Number.isFinite(timeline.lastBusinessStatusAtMs) &&
    timeline.lastBusinessStatusAtMs >= 0 &&
    elapsedMs - timeline.lastBusinessStatusAtMs < timeline.genericStageCooldownMs
  ) {
    return false;
  }

  return true;
}

function computeNextDueInMs(timeline, elapsedMs, latestStatus) {
  if (!timeline || timeline.terminalState !== "active") {
    return null;
  }

  let nextAtMs = Infinity;

  if (
    latestStatus &&
    !timeline.sentKeys.has(buildBusinessKey(latestStatus)) &&
    elapsedMs < BUSINESS_STATUS_MIN_AFTER_MS &&
    timeline.progressMessagesSent < timeline.maxProgressMessagesBeforeTimeout
  ) {
    nextAtMs = Math.min(nextAtMs, BUSINESS_STATUS_MIN_AFTER_MS);
  }

  if (timeline.progressMessagesSent < timeline.maxProgressMessagesBeforeTimeout) {
    for (const stage of timeline.milestones) {
      if (timeline.sentKeys.has(stage.key)) {
        continue;
      }

      let dueAtMs = stage.afterMs;
      if (
        stage.afterMs > BUSINESS_STATUS_MIN_AFTER_MS &&
        Number.isFinite(timeline.lastBusinessStatusAtMs) &&
        timeline.lastBusinessStatusAtMs >= 0
      ) {
        dueAtMs = Math.max(dueAtMs, timeline.lastBusinessStatusAtMs + timeline.genericStageCooldownMs);
      }

      if (dueAtMs > elapsedMs) {
        nextAtMs = Math.min(nextAtMs, dueAtMs);
      }
    }
  }

  if (!timeline.sentKeys.has("terminal:timeout") && elapsedMs < timeline.timeoutMs) {
    nextAtMs = Math.min(nextAtMs, timeline.timeoutMs);
  }

  return Number.isFinite(nextAtMs) ? Math.max(0, nextAtMs - elapsedMs) : null;
}

function createEvent({ kind, text = "", terminal = false, nextDueInMs = null }) {
  return { kind, text, terminal, nextDueInMs };
}

function splitTrailingStatusDirectiveCarry(text) {
  const source = String(text ?? "");
  if (!source) {
    return { visibleText: "", pendingDirectiveText: "" };
  }

  const fullStartIndex = source.lastIndexOf(STATUS_DIRECTIVE_START);
  if (fullStartIndex >= 0 && source.indexOf("]]", fullStartIndex) === -1) {
    return {
      visibleText: source.slice(0, fullStartIndex),
      pendingDirectiveText: source.slice(fullStartIndex),
    };
  }

  const maxPrefixLength = Math.min(source.length, STATUS_DIRECTIVE_START.length - 1);
  for (let length = maxPrefixLength; length > 0; length -= 1) {
    const suffix = source.slice(-length);
    if (STATUS_DIRECTIVE_START.startsWith(suffix)) {
      return {
        visibleText: source.slice(0, -length),
        pendingDirectiveText: suffix,
      };
    }
  }

  return { visibleText: source, pendingDirectiveText: "" };
}

function registerProgressEvent(timeline, { key, text, kind, elapsedMs, terminalState = "active" }) {
  const displayText = resolveProgressDisplayText(text, kind);
  timeline.sentKeys.add(key);
  timeline.lastVisibleText = displayText;
  timeline.nextWakeAtMs = null;
  if (kind === "business") {
    timeline.lastBusinessStatusText = displayText;
    timeline.lastBusinessStatusAtMs = elapsedMs;
  }
  if (kind === "generic" || kind === "business") {
    timeline.progressMessagesSent += 1;
  }
  if (terminalState !== "active") {
    timeline.terminalState = terminalState;
    return createEvent({
      kind,
      text: displayText,
      terminal: true,
      nextDueInMs: null,
    });
  }
  const nextDueInMs = computeNextDueInMs(
    timeline,
    elapsedMs,
    kind === "business" ? displayText : timeline.lastBusinessStatusText,
  );
  timeline.nextWakeAtMs = nextDueInMs == null ? null : elapsedMs + nextDueInMs;
  return createEvent({
    kind,
    text: displayText,
    terminal: false,
    nextDueInMs,
  });
}

export function extractProgressStatuses(text) {
  const { statuses, visibleText } = consumeProgressStatuses(text);

  return {
    statuses,
    visibleText: visibleText.trim(),
  };
}

export function consumeProgressStatuses(text, pendingDirectiveText = "") {
  const source = `${String(pendingDirectiveText ?? "")}${String(text ?? "")}`;
  const statuses = [];
  const stripped = source
    .replace(STATUS_DIRECTIVE_PATTERN, (_, rawStatus) => {
      const status = String(rawStatus ?? "").trim();
      if (status) {
        statuses.push(status);
      }
      return "";
    })
    .replace(/\n{3,}/g, "\n\n");
  const carried = splitTrailingStatusDirectiveCarry(stripped);
  const visibleText =
    statuses.length > 0 && source.trimStart().startsWith(STATUS_DIRECTIVE_START)
      ? carried.visibleText.replace(/^\s*\n/, "")
      : carried.visibleText;

  return {
    statuses,
    visibleText,
    pendingDirectiveText: carried.pendingDirectiveText,
  };
}

export function createProgressTimeline(overrides = {}) {
  const timeoutMs =
    typeof overrides.timeoutMs === "number" && Number.isFinite(overrides.timeoutMs)
      ? overrides.timeoutMs
      : 180_000;
  const timeoutText = String(overrides.timeoutText ?? DEFAULT_TIMEOUT_TEXT);
  const genericStageCooldownMs =
    typeof overrides.genericStageCooldownMs === "number" && Number.isFinite(overrides.genericStageCooldownMs)
      ? overrides.genericStageCooldownMs
      : GENERIC_STAGE_COOLDOWN_MS;
  const maxProgressMessagesBeforeTimeout =
    typeof overrides.maxProgressMessagesBeforeTimeout === "number" &&
    Number.isFinite(overrides.maxProgressMessagesBeforeTimeout)
      ? overrides.maxProgressMessagesBeforeTimeout
      : MAX_PROGRESS_MESSAGES_BEFORE_TIMEOUT;
  const milestonesSource = Array.isArray(overrides.milestones) && overrides.milestones.length > 0
    ? overrides.milestones
    : DEFAULT_MILESTONES;
  const firstMilestoneAfterMs = milestonesSource[0]?.afterMs ?? Infinity;
  const earliestWakeAtMs = Math.min(timeoutMs, firstMilestoneAfterMs);
  return {
    sentKeys: new Set(),
    terminalState: "active",
    lastVisibleText: "",
    lastBusinessStatusText: "",
    lastBusinessStatusAtMs: -1,
    progressMessagesSent: 0,
    maxProgressMessagesBeforeTimeout,
    genericStageCooldownMs,
    milestones: milestonesSource.map((stage) => ({ ...stage })),
    timeoutMs,
    timeoutText,
    nextWakeAtMs: Number.isFinite(earliestWakeAtMs) ? earliestWakeAtMs : null,
  };
}

export function setProgressTerminalState(timeline, terminalState) {
  if (!timeline || timeline.terminalState === terminalState) {
    return;
  }
  timeline.terminalState = terminalState;
  timeline.nextWakeAtMs = null;
}

export function createForcedTimeoutEvent(timeline, elapsedMs = 0) {
  const resolvedTimeline = timeline ?? createProgressTimeline();
  if (resolvedTimeline.sentKeys.has("terminal:timeout")) {
    return createEvent({ kind: "none" });
  }
  return registerProgressEvent(resolvedTimeline, {
    key: "terminal:timeout",
    text: resolvedTimeline.timeoutText,
    kind: "timeout",
    elapsedMs,
    terminalState: "timed_out",
  });
}

export function nextProgressMessage(timeline, elapsedMs, statuses = []) {
  const resolvedTimeline = timeline ?? createProgressTimeline();
  const normalizedStatuses = normalizeStatuses(statuses);
  const latestStatus = normalizedStatuses.at(-1) || "";

  if (resolvedTimeline.terminalState !== "active") {
    return createEvent({ kind: "none" });
  }

  if (elapsedMs >= resolvedTimeline.timeoutMs && !resolvedTimeline.sentKeys.has("terminal:timeout")) {
    return registerProgressEvent(resolvedTimeline, {
      key: "terminal:timeout",
      text: resolvedTimeline.timeoutText,
      kind: "timeout",
      elapsedMs,
      terminalState: "timed_out",
    });
  }

  if (
    latestStatus &&
    elapsedMs >= BUSINESS_STATUS_MIN_AFTER_MS &&
    !resolvedTimeline.sentKeys.has(buildBusinessKey(latestStatus)) &&
    resolvedTimeline.progressMessagesSent < resolvedTimeline.maxProgressMessagesBeforeTimeout
  ) {
    return registerProgressEvent(resolvedTimeline, {
      key: buildBusinessKey(latestStatus),
      text: latestStatus,
      kind: "business",
      elapsedMs,
    });
  }

  for (const stage of resolvedTimeline.milestones) {
    if (resolvedTimeline.sentKeys.has(stage.key)) {
      continue;
    }
    if (stage.key === "generic:slow" && latestStatus && elapsedMs >= BUSINESS_STATUS_MIN_AFTER_MS) {
      continue;
    }
    if (!canEmitGenericStage(resolvedTimeline, elapsedMs, stage)) {
      continue;
    }
    return registerProgressEvent(resolvedTimeline, {
      key: stage.key,
      text: stage.text,
      kind: "generic",
      elapsedMs,
    });
  }

  const nextDueInMs = computeNextDueInMs(resolvedTimeline, elapsedMs, latestStatus);
  resolvedTimeline.nextWakeAtMs = nextDueInMs == null ? null : elapsedMs + nextDueInMs;
  return createEvent({
    kind: "none",
    nextDueInMs,
  });
}
