import { describe, expect, it } from "vitest";
import { phaseMeta } from "../strategy/StrategyList";

describe("StrategyList phaseMeta status stratification", () => {
  const base = {
    enabled: true,
    statusPhase: "idle",
    lastError: null as string | null,
    statusNote: null as string | null,
  };

  it("maps disabled strategy to neutral 已停用 regardless of phase", () => {
    expect(phaseMeta({ ...base, enabled: false, statusPhase: "paused", lastError: "err" })).toEqual({
      label: "已停用",
      tone: "neutral",
      sub: null,
    });
  });

  it("separates transient rescuing and reconciling phases into warn tone", () => {
    expect(phaseMeta({ ...base, statusPhase: "rescuing" })).toEqual({
      label: "补平中",
      tone: "warn",
      sub: "正在对冲残余敞口",
    });
    expect(phaseMeta({ ...base, statusPhase: "rescuing", statusNote: "补平 BTC 0.05" })).toEqual({
      label: "补平中",
      tone: "warn",
      sub: "补平 BTC 0.05",
    });
    expect(phaseMeta({ ...base, statusPhase: "reconciling", statusNote: "核对双腿持仓" })).toEqual({
      label: "对账中",
      tone: "warn",
      sub: "核对双腿持仓",
    });
  });

  it("maps paused to warn 暂停保护 and lastError to down 异常", () => {
    expect(phaseMeta({ ...base, statusPhase: "paused", statusNote: "风控暂停" })).toEqual({
      label: "暂停保护",
      tone: "warn",
      sub: "风控暂停",
    });
    expect(phaseMeta({ ...base, statusPhase: "monitoring", lastError: "保证金不足" })).toEqual({
      label: "异常",
      tone: "down",
      sub: "保证金不足",
    });
  });

  it("maps holding, trading, recording (warmup vs recording), and default monitoring cleanly", () => {
    expect(phaseMeta({ ...base, statusPhase: "holding" })).toEqual({
      label: "持仓中",
      tone: "up",
      sub: null,
    });
    expect(phaseMeta({ ...base, statusPhase: "trading" })).toEqual({
      label: "下单中",
      tone: "info",
      sub: null,
    });
    expect(phaseMeta({ ...base, statusPhase: "recording", statusNote: "预热 12/20" })).toEqual({
      label: "预热中",
      tone: "info",
      sub: "预热 12/20",
    });
    expect(phaseMeta({ ...base, statusPhase: "recording", statusNote: "已录 11 个" })).toEqual({
      label: "录制中",
      tone: "info",
      sub: "已录 11 个",
    });
    expect(phaseMeta({ ...base, statusPhase: "monitoring" })).toEqual({
      label: "监控中",
      tone: "info",
      sub: null,
    });
  });
});
