import {
  DEFAULT_PARAMS,
  DEFAULT_ROTATION_PARAMS,
  ROTATION_NUMERIC_KEYS,
  type RotationFormValues,
  type RotationNumericKey,
  type RotationParams,
} from "../../../lib/types";
import type { ValidationResult } from "../spread/validate";

export function validateRotationForm(form: RotationFormValues): ValidationResult {
  const errors: Record<string, string> = {};

  if (!form.legA.accountId) errors.legA = "请选择 A 腿账户。";
  if (!form.legB.accountId) errors.legB = "请选择 B 腿账户。";
  if (
    form.legA.accountId &&
    form.legB.accountId &&
    form.legA.accountId === form.legB.accountId
  ) {
    errors.legB = "A/B 腿不能选择同一个账户。";
  }

  const parsed: Record<RotationNumericKey, number> = {
    marginPerLegUsd: DEFAULT_ROTATION_PARAMS.marginPerLegUsd,
    leverageA: 0,
    leverageB: 0,
    feeBpsA: 0,
    feeBpsB: 0,
    minFundingAprPct: DEFAULT_ROTATION_PARAMS.minFundingAprPct,
    maxRoundTripCostBps: DEFAULT_ROTATION_PARAMS.maxRoundTripCostBps,
    minLiqDistancePct: DEFAULT_ROTATION_PARAMS.minLiqDistancePct,
    basisFavorBps: DEFAULT_ROTATION_PARAMS.basisFavorBps,
    maxBasisWaitMin: DEFAULT_ROTATION_PARAMS.maxBasisWaitMin,
    takeProfitBps: DEFAULT_ROTATION_PARAMS.takeProfitBps,
    exitNegativeFundingHours: DEFAULT_ROTATION_PARAMS.exitNegativeFundingHours,
    cooldownSec: DEFAULT_ROTATION_PARAMS.cooldownSec,
    legSlippageBps: DEFAULT_ROTATION_PARAMS.legSlippageBps,
    hedgeSlippageBps: DEFAULT_ROTATION_PARAMS.hedgeSlippageBps,
    maxConsecutiveFailures: DEFAULT_ROTATION_PARAMS.maxConsecutiveFailures,
  };

  for (const key of ROTATION_NUMERIC_KEYS) {
    const raw = (form.params[key] ?? "").trim();
    if (raw === "") {
      parsed[key] = DEFAULT_ROTATION_PARAMS[key];
      continue;
    }
    const n = Number(raw);
    if (!Number.isFinite(n)) {
      errors[key] = "必须是有效数字。";
      continue;
    }
    if (n < 0) {
      errors[key] = "不能为负数。";
      continue;
    }
    parsed[key] = n;
  }

  if (!errors.marginPerLegUsd && parsed.marginPerLegUsd <= 0) {
    errors.marginPerLegUsd = "每腿保证金必须大于 0。";
  }
  if (!errors.minFundingAprPct && parsed.minFundingAprPct > 5000) {
    errors.minFundingAprPct = "最低净年化费率不能超过 5000%。";
  }
  if (
    !errors.maxRoundTripCostBps &&
    (parsed.maxRoundTripCostBps <= 0 || parsed.maxRoundTripCostBps > 500)
  ) {
    errors.maxRoundTripCostBps = "最大往返损耗必须大于 0 且不超过 500 bps。";
  }
  if (
    !errors.minLiqDistancePct &&
    (parsed.minLiqDistancePct < 0.5 || parsed.minLiqDistancePct > 50)
  ) {
    errors.minLiqDistancePct = "最小强平距离必须在 0.5% 到 50% 之间。";
  }
  if (!errors.basisFavorBps && parsed.basisFavorBps > 500) {
    errors.basisFavorBps = "基差择时优势不能超过 500 bps。";
  }
  if (!errors.maxBasisWaitMin && parsed.maxBasisWaitMin > 1440) {
    errors.maxBasisWaitMin = "基差最长等待不能超过 1440 分钟。";
  }
  if (!errors.takeProfitBps && parsed.takeProfitBps > 2000) {
    errors.takeProfitBps = "主动止盈阈值不能超过 2000 bps。";
  }
  if (!errors.exitNegativeFundingHours && parsed.exitNegativeFundingHours > 168) {
    errors.exitNegativeFundingHours = "负费率退出窗口不能超过 168 小时。";
  }
  if (!errors.cooldownSec && parsed.cooldownSec > 86400) {
    errors.cooldownSec = "轮换冷却时间不能超过 86400 秒。";
  }
  if (
    !errors.legSlippageBps &&
    (parsed.legSlippageBps <= 0 || parsed.legSlippageBps > 500)
  ) {
    errors.legSlippageBps = "平仓滑点保护必须大于 0 且不超过 500 bps。";
  }
  if (
    !errors.hedgeSlippageBps &&
    (parsed.hedgeSlippageBps <= 0 || parsed.hedgeSlippageBps > 500)
  ) {
    errors.hedgeSlippageBps = "补平滑点必须大于 0 且不超过 500 bps。";
  }
  if (
    !errors.maxConsecutiveFailures &&
    (!Number.isInteger(parsed.maxConsecutiveFailures) || parsed.maxConsecutiveFailures > 100)
  ) {
    errors.maxConsecutiveFailures = "连续失败停用次数必须为 0 到 100 的整数。";
  }

  if (Object.keys(errors).length > 0) {
    return { ok: false, errors };
  }

  const rotationParams: RotationParams = {
    marginPerLegUsd: parsed.marginPerLegUsd,
    leverageA: 0,
    leverageB: 0,
    feeBpsA: 0,
    feeBpsB: 0,
    minFundingAprPct: parsed.minFundingAprPct,
    maxRoundTripCostBps: parsed.maxRoundTripCostBps,
    minLiqDistancePct: parsed.minLiqDistancePct,
    basisFavorBps: parsed.basisFavorBps,
    maxBasisWaitMin: parsed.maxBasisWaitMin,
    takeProfitBps: parsed.takeProfitBps,
    exitNegativeFundingHours: parsed.exitNegativeFundingHours,
    cooldownSec: parsed.cooldownSec,
    legSlippageBps: parsed.legSlippageBps,
    hedgeSlippageBps: parsed.hedgeSlippageBps,
    maxConsecutiveFailures: parsed.maxConsecutiveFailures,
    autoProtectEnabled: form.autoProtectEnabled,
  };

  return {
    ok: true,
    input: {
      id: form.id,
      kind: "rotation",
      mode: "auto",
      legA: { ...form.legA, symbol: "" },
      legB: { ...form.legB, symbol: "" },
      params: {
        ...DEFAULT_PARAMS,
        marginPerLegUsd: parsed.marginPerLegUsd,
        leverageA: 0,
        leverageB: 0,
        legSlippageBps: parsed.legSlippageBps,
        hedgeSlippageBps: parsed.hedgeSlippageBps,
        cooldownSec: parsed.cooldownSec,
        maxConsecutiveFailures: parsed.maxConsecutiveFailures,
      },
      rotationParams,
      enabled: form.enabled,
      recordOnly: form.recordOnly,
    },
  };
}
