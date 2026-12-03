import { describe, expect, it } from "vitest";
import type { AccountLive } from "../../lib/types";
import { mergeLiveUpdate } from "../useLiveStore";

function mkLive(overrides: Partial<AccountLive>): AccountLive {
  return {
    accountId: "acc-1",
    adapterId: "lighter_robinhood",
    status: "connecting",
    latencyMs: null,
    equityUsd: 0,
    availableUsd: null,
    pnlUsd: null,
    currency: "USDG",
    positions: [],
    source: "rest",
    degraded: true,
    error: null,
    ts: 1000,
    ...overrides,
  };
}

describe("mergeLiveUpdate", () => {
  it("never lets a connecting placeholder overwrite an already connected snapshot", () => {
    const connected = mkLive({
      status: "connected",
      latencyMs: 180,
      equityUsd: 120.5,
      availableUsd: 100.0,
      ts: 1050,
    });
    const placeholder = mkLive({
      status: "connecting",
      availableUsd: null,
      ts: 1000,
    });
    expect(mergeLiveUpdate(connected, placeholder)).toEqual(connected);
  });

  it("never lets a connecting placeholder overwrite an error snapshot", () => {
    const errored = mkLive({
      status: "error",
      availableUsd: 0,
      error: "[REST] 账户轮询失败：HTTP 403",
      ts: 1050,
    });
    const placeholder = mkLive({
      status: "connecting",
      availableUsd: null,
      ts: 1000,
    });
    expect(mergeLiveUpdate(errored, placeholder)).toEqual(errored);
  });

  it("applies real transitions normally", () => {
    const placeholder = mkLive({ status: "connecting", availableUsd: null });
    const connected = mkLive({ status: "connected", equityUsd: 50, availableUsd: 50 });
    expect(mergeLiveUpdate(undefined, placeholder)).toEqual(placeholder);
    expect(mergeLiveUpdate(placeholder, connected)).toEqual(connected);
  });
});
