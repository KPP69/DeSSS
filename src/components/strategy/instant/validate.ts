import {
  DEFAULT_INSTANT_PARAMS,
  DEFAULT_PARAMS,
  INSTANT_PARAM_KEYS,
  toNativeSymbol,
} from "../../../lib/types";
import type {
  CommonSymbolRank,
  InstantParams,
  SaveStrategyInput,
  SpreadParams,
  StrategyFormValues,
  VenueSchema,
} from "../../../lib/types";

const INSTANT_SHARED_KEYS: readonly (keyof SpreadParams)[] = [
  "marginPerLegUsd",
  "leverageA",
  "leverageB",
  "pairs",
  "maxConsecutiveFailures",
  "maxPriceDiffBps",
  "autoPoolSize",
];

const parseNumbers = (
  values: Record<string, string>,
  keys: readonly string[],
  errors: Record<string, string>,
  optionalDefaults: Record<string, number>,
): Record<string, number> => {
  const out: Record<string, number> = {};
  for (const k of keys) {
    const raw = (values[k] ?? "").trim();
    if (raw === "" && k in optionalDefaults) {
      out[k] = optionalDefaults[k];
      continue;
    }
    const n = Number(raw);
    if (raw === "" || !Number.isFinite(n)) {
      errors[k] = "必须是数字。";
      continue;
    }
    if (n < 0) {
      errors[k] = "不能为负数。";
      continue;
    }
    out[k] = n;
  }
  return out;
};

export type ValidationResult =
  | { ok: true; input: SaveStrategyInput }
  | { ok: false; errors: Record<string, string> };

/** Strategy 2 (`spread_instant` — maker-then-hedge) independent form parser & validator. */
export function validateInstantForm(
  form: StrategyFormValues,
  ranked: CommonSymbolRank[] | null,
  venueSchemas: VenueSchema[] | null,
): ValidationResult {
  const isAuto = form.mode === "auto";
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
  if (!isAuto) {
    const sym = form.legA.symbol.trim();
    if (!sym) {
      errors.symbol = "请选择交易标的。";
    } else if (ranked !== null && !ranked.some((r) => r.baseSymbol === sym)) {
      errors.symbol = "所选标的不在两所共同标的中。";
    }
  }

  const sharedDefaults: Record<string, number> = {
    marginPerLegUsd: DEFAULT_PARAMS.marginPerLegUsd,
    leverageA: isAuto ? 0 : DEFAULT_PARAMS.leverageA,
    leverageB: isAuto ? 0 : DEFAULT_PARAMS.leverageB,
    pairs: DEFAULT_PARAMS.pairs,
    maxConsecutiveFailures: DEFAULT_PARAMS.maxConsecutiveFailures ?? 3,
    maxPriceDiffBps: DEFAULT_PARAMS.maxPriceDiffBps ?? 500,
    autoPoolSize: DEFAULT_PARAMS.autoPoolSize ?? 200,
  };
  const instantDefaults: Record<string, number> = {
    sizeBase: 0,
    maxPositionBase: 0,
    enterBps: DEFAULT_INSTANT_PARAMS.enterBps,
    feeMakerBps: DEFAULT_INSTANT_PARAMS.feeMakerBps,
    feeTakerBps: DEFAULT_INSTANT_PARAMS.feeTakerBps,
    fillTimeoutMs: DEFAULT_INSTANT_PARAMS.fillTimeoutMs,
    slippageBps: DEFAULT_INSTANT_PARAMS.slippageBps,
    longThresholdBps: DEFAULT_INSTANT_PARAMS.longThresholdBps ?? 0,
    shortThresholdBps: DEFAULT_INSTANT_PARAMS.shortThresholdBps ?? 0,
    cooldownSec: DEFAULT_INSTANT_PARAMS.cooldownSec ?? 0,
    hedgeSlippageBps: DEFAULT_INSTANT_PARAMS.hedgeSlippageBps ?? 20,
  };

  const parsedShared = parseNumbers(
    form.params,
    INSTANT_SHARED_KEYS,
    errors,
    sharedDefaults,
  ) as Partial<Record<keyof SpreadParams, number>>;
  if (isAuto) {
    parsedShared.leverageA = 0;
    parsedShared.leverageB = 0;
  }
  const parsedInstant = parseNumbers(
    form.instantParams,
    INSTANT_PARAM_KEYS,
    errors,
    instantDefaults,
  ) as Record<keyof InstantParams, number>;

  if (parsedShared.marginPerLegUsd !== undefined && parsedShared.marginPerLegUsd <= 0) {
    errors.marginPerLegUsd = "每腿保证金必须大于 0。";
  }
  if (!isAuto) {
    if (parsedShared.leverageA !== undefined && parsedShared.leverageA < 1) {
      errors.leverageA = "杠杆必须大于等于 1。";
    }
    if (parsedShared.leverageB !== undefined && parsedShared.leverageB < 1) {
      errors.leverageB = "杠杆必须大于等于 1。";
    }
  }
  if (parsedShared.pairs !== undefined && parsedShared.pairs < 1) {
    errors.pairs = "配对数必须大于等于 1。";
  }
  if (parsedShared.maxPriceDiffBps !== undefined && parsedShared.maxPriceDiffBps < 0) {
    errors.maxPriceDiffBps = "最大价差保护不能为负数。";
  }
  if (
    isAuto &&
    parsedShared.autoPoolSize !== undefined &&
    (!Number.isInteger(parsedShared.autoPoolSize) ||
      parsedShared.autoPoolSize < 0 ||
      parsedShared.autoPoolSize > 200)
  ) {
    errors.autoPoolSize = "标的池上限必须为 0–200 的整数（0 表示上限 200）。";
  }
  if (
    parsedInstant.sizeBase !== undefined &&
    parsedInstant.maxPositionBase !== undefined &&
    parsedInstant.sizeBase > 0 &&
    parsedInstant.maxPositionBase > 0 &&
    parsedInstant.sizeBase > parsedInstant.maxPositionBase
  ) {
    errors.sizeBase = "单笔数量不能大于最大仓位。";
  }
  if (parsedInstant.enterBps !== undefined && parsedInstant.enterBps <= 0) {
    errors.enterBps = "进场门槛必须大于 0。";
  }
  if (parsedInstant.fillTimeoutMs !== undefined && parsedInstant.fillTimeoutMs <= 0) {
    errors.fillTimeoutMs = "成交超时必须大于 0。";
  }
  if (parsedInstant.slippageBps !== undefined && parsedInstant.slippageBps < 0) {
    errors.slippageBps = "滑点保护不能为负数。";
  }
  if (parsedInstant.hedgeSlippageBps !== undefined && parsedInstant.hedgeSlippageBps < 0) {
    errors.hedgeSlippageBps = "补平滑点不能为负数。";
  }

  if (Object.keys(errors).length > 0) {
    return { ok: false, errors };
  }

  const base = isAuto ? "" : form.legA.symbol.trim();
  const matched = ranked?.find((r) => r.baseSymbol === base);
  const symA = isAuto
    ? ""
    : matched?.symbolA ?? toNativeSymbol(form.legA.exchangeId, base, venueSchemas);
  const symB = isAuto
    ? ""
    : matched?.symbolB ?? toNativeSymbol(form.legB.exchangeId, base, venueSchemas);

  return {
    ok: true,
    input: {
      id: form.id,
      kind: form.kind,
      mode: form.mode,
      legA: { ...form.legA, symbol: symA },
      legB: { ...form.legB, symbol: symB },
      params: { ...DEFAULT_PARAMS, ...parsedShared },
      instantParams: parsedInstant,
      enabled: form.enabled,
      recordOnly: form.recordOnly,
    },
  };
}
