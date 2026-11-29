import React, { useEffect } from "react";
import AppShell from "./components/AppShell";
import ErrorBoundary from "./components/ErrorBoundary";
import { useLiveStream } from "./hooks/useLiveStream";
import { useVenueSchemas } from "./hooks/useVenueSchemas";
import { useAppStore, type PageKey } from "./store/useAppStore";
import AccountPage from "./pages/AccountPage";
import StrategyPage from "./pages/StrategyPage";
import TradingPage from "./pages/TradingPage";
import DataPage from "./pages/DataPage";
import SystemPage from "./pages/SystemPage";
import UiShowcasePage from "./pages/UiShowcasePage";

const PAGE_TITLES: Record<PageKey, string> = {
  account: "账户",
  strategy: "策略",
  trading: "交易",
  data: "数据",
  system: "系统",
  _ui: "组件一览",
};

const PAGE_KEYS: PageKey[] = ["account", "strategy", "trading", "data", "system", "_ui"];

export default function App() {
  const page = useAppStore((s) => s.page);
  const setPage = useAppStore((s) => s.setPage);

  useLiveStream();
  useVenueSchemas();

  useEffect(() => {
    const fromHash = () => {
      const h = window.location.hash.replace(/^#\/?/, "");
      if ((PAGE_KEYS as string[]).includes(h)) setPage(h as PageKey);
    };
    fromHash();
    window.addEventListener("hashchange", fromHash);
    return () => window.removeEventListener("hashchange", fromHash);
  }, [setPage]);

  useEffect(() => {
    window.history.replaceState(null, "", `#/${page}`);
  }, [page]);

  return (
    <ErrorBoundary>
      <AppShell title={PAGE_TITLES[page]}>
        {page === "account" && <AccountPage />}
        {page === "strategy" && <StrategyPage />}
        {page === "trading" && <TradingPage />}
        {page === "data" && <DataPage />}
        {page === "system" && <SystemPage />}
        {page === "_ui" && <UiShowcasePage />}
      </AppShell>
    </ErrorBoundary>
  );
}
