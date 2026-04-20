import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { callbackInboundTesting } from "../wecom/callback-inbound.js";

describe("callback friendly progress text handling", () => {
  it("strips think-tag variants before returning visible callback text", () => {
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

  it("keeps only visible callback text when think tags and hidden directives are mixed", () => {
    const text = callbackInboundTesting.resolveCallbackFinalText(
      "<thinking>先分析</thinking>\n[[wecom_status:正在查询订单信息]]\n你刚才查的订单我已经处理好了，结果如下：\n\n订单结果正文",
      [],
    );
    assert.equal(text, "你刚才查的订单我已经处理好了，结果如下：\n\n订单结果正文");
  });
});
