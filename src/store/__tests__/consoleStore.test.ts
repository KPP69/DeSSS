import { beforeEach, describe, expect, it } from "vitest";
import {
  MAX_CONSOLE_LOGS,
  errorCount,
  filterConsoleLogs,
  useConsoleStore,
  warnCount,
} from "../useConsoleStore";
import type { LogEntry } from "../../lib/types";

function entry(level: LogEntry["level"], source: string, message: string, ts = 1): LogEntry {
  return { level, source, message, ts };
}

describe("useConsoleStore & filterConsoleLogs", () => {
  beforeEach(() => {
    useConsoleStore.setState({
      logs: [],
      filter: "all",
      sourceFilter: "all",
      showDebug: false,
      unreadErrorCount: 0,
      consoleOpen: false,
    });
  });

  it("hides debug logs by default and reveals them when showDebug is true", () => {
    const sample = [
      entry("debug", "行情", "[行情退订] Hyperliquid BTC", 4),
      entry("info", "策略", "[策略启用] BTC-USD", 3),
      entry("warn", "账户", "重连中", 2),
      entry("error", "委托", "下单失败", 1),
    ];

    const hidden = filterConsoleLogs(sample, {
      filter: "all",
      sourceFilter: "all",
      showDebug: false,
    });
    expect(hidden.map((l) => l.level)).toEqual(["info", "warn", "error"]);

    const shown = filterConsoleLogs(sample, {
      filter: "all",
      sourceFilter: "all",
      showDebug: true,
    });
    expect(shown.map((l) => l.level)).toEqual(["debug", "info", "warn", "error"]);
  });

  it("combines level filter (all / warn / error) with module sourceFilter", () => {
    const sample = [
      entry("error", "策略", "e1", 5),
      entry("warn", "策略", "w1", 4),
      entry("info", "策略", "i1", 3),
      entry("error", "账户", "e2", 2),
      entry("debug", "策略", "d1", 1),
    ];

    expect(
      filterConsoleLogs(sample, { filter: "warn", sourceFilter: "策略", showDebug: true }).map(
        (l) => l.message,
      ),
    ).toEqual(["e1", "w1"]);

    expect(
      filterConsoleLogs(sample, { filter: "error", sourceFilter: "策略", showDebug: true }).map(
        (l) => l.message,
      ),
    ).toEqual(["e1"]);

    expect(
      filterConsoleLogs(sample, { filter: "error", sourceFilter: "all", showDebug: false }).map(
        (l) => l.message,
      ),
    ).toEqual(["e1", "e2"]);

    expect(warnCount(sample)).toBe(3);
    expect(errorCount(sample)).toBe(2);

    const strategyScoped = sample.filter((l) => l.source === "策略");
    expect(warnCount(strategyScoped)).toBe(2);
    expect(errorCount(strategyScoped)).toBe(1);

    const accountScoped = sample.filter((l) => l.source === "账户");
    expect(warnCount(accountScoped)).toBe(1);
    expect(errorCount(accountScoped)).toBe(1);
  });

  it("assigns strictly increasing stable seq keys on addLog and addLogs", () => {
    const store = useConsoleStore.getState();
    store.addLog(entry("info", "策略", "first", 100));
    const firstSeq = useConsoleStore.getState().logs[0].seq;

    store.addLog(entry("warn", "策略", "second", 100));
    const afterSecond = useConsoleStore.getState().logs;
    expect(afterSecond[0].message).toBe("second");
    expect(afterSecond[1].message).toBe("first");
    expect(afterSecond[1].seq).toBe(firstSeq);
    expect(afterSecond[0].seq).toBeGreaterThan(firstSeq);

    store.addLogs([
      entry("error", "委托", "batch-1", 100),
      entry("info", "策略", "first", 100), // duplicate ignored
      entry("info", "账户", "batch-2", 100),
    ]);
    const afterBatch = useConsoleStore.getState().logs;
    const seqs = afterBatch.map((l) => l.seq);
    expect(new Set(seqs).size).toBe(afterBatch.length);
    expect(afterBatch.find((l) => l.message === "first")?.seq).toBe(firstSeq);
    const b1 = afterBatch.find((l) => l.message === "batch-1")!;
    const b2 = afterBatch.find((l) => l.message === "batch-2")!;
    expect(b1.seq).toBeGreaterThan(afterSecond[0].seq);
    expect(b2.seq).toBeGreaterThan(b1.seq);
  });

  it("evicts oldest debug logs before business logs when buffer exceeds 500", () => {
    const store = useConsoleStore.getState();
    for (let i = 0; i < 15; i++) {
      store.addLog(entry("info", "策略", `biz-${i}`, i + 1));
    }
    for (let i = 0; i < 600; i++) {
      store.addLog(entry("debug", "行情", `dbg-${i}`, 1000 + i));
    }
    const logs = useConsoleStore.getState().logs;
    expect(logs.length).toBe(MAX_CONSOLE_LOGS);
    const biz = logs.filter((l) => l.level === "info");
    expect(biz.length).toBe(15);
    expect(logs.some((l) => l.message === "dbg-599")).toBe(true);
    expect(logs.some((l) => l.message === "dbg-0")).toBe(false);
  });

  it("never increments unreadErrorCount for debug, info, or warn logs", () => {
    const store = useConsoleStore.getState();
    store.addLog(entry("debug", "行情", "d", 1));
    store.addLog(entry("info", "策略", "i", 2));
    store.addLog(entry("warn", "账户", "w", 3));
    expect(useConsoleStore.getState().unreadErrorCount).toBe(0);

    store.addLog(entry("error", "委托", "e", 4));
    expect(useConsoleStore.getState().unreadErrorCount).toBe(1);
  });
});
