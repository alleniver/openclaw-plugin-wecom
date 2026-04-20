export function shouldUseBackgroundMode({ elapsedMs, statuses = [], visibleText = "" } = {}) {
  void elapsedMs;
  void statuses;
  void visibleText;
  return { enabled: false, mode: "foreground", reason: "conversation_progress" };
}

export function getBackgroundAckText() {
  return "⏳ 我先帮你看一下";
}

export function getBackgroundFinalPrefix({ businessLabel = "" } = {}) {
  const normalizedBusinessLabel = String(businessLabel ?? "").trim();
  if (normalizedBusinessLabel) {
    return `你刚才查的${normalizedBusinessLabel}我已经处理好了，结果如下：`;
  }
  return "你刚才那条查询已经处理好了，结果如下：";
}
