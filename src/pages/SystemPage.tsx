import React, { useEffect, useLayoutEffect, useState } from "react";
import { openPath } from "@tauri-apps/plugin-opener";
import { Button, Input, RefreshButton } from "../components/ui";
import PageState from "../components/PageState";
import ThemeSwitcher from "../components/ThemeSwitcher";
import { useInvoke } from "../hooks/useInvoke";
import { fmtTime } from "../lib/format";
import { api } from "../lib/tauri";
import { useShellActions } from "../store/useShellActions";
import { toast } from "../store/useToastStore";
import { useVenueStore } from "../store/useVenueStore";

const CARD = "bg-ds-panel border border-ds-line rounded-[10px] shadow-card p-4";

export default function SystemPage() {
  const proxy = useInvoke(() => api.getProxy(), []);
  const catalog = useInvoke(() => api.getCatalogStatus(), []);
  const appInfo = useInvoke(() => api.getAppInfo(), []);
  const [input, setInput] = useState("");
  const [saving, setSaving] = useState(false);
  const names = useVenueStore((s) => s.names);
  const venueName = (id: string) => names[id] ?? id;

  useEffect(() => {
    if (proxy.data) setInput(proxy.data.custom ?? "");
  }, [proxy.data]);

  const onRefresh = () => {
    proxy.refresh();
    catalog.refresh();
    appInfo.refresh();
  };

  const register = useShellActions((s) => s.register);
  const unregister = useShellActions((s) => s.unregister);
  useLayoutEffect(() => {
    register("system", {
      right: (
        <RefreshButton
          onClick={onRefresh}
          loading={proxy.loading || catalog.loading || appInfo.loading}
        />
      ),
    });
    return () => unregister("system");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [register, unregister, proxy.loading, catalog.loading, appInfo.loading]);

  const save = async () => {
    setSaving(true);
    try {
      await api.setProxy(input);
      proxy.refresh();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const openDir = async (path: string) => {
    try {
      await openPath(path);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <div className="grid grid-cols-1 gap-5 lg:grid-cols-2">
      <div className={CARD}>
        <div className="text-base font-semibold text-ds-text-1 mb-1">外观主题</div>
        <div className="text-[13px] text-ds-text-2 mb-3 leading-relaxed">
          深色（默认）/ 暖色，切换后立即生效并保存在本机。
        </div>
        <ThemeSwitcher />
      </div>

      <div className={CARD}>
        <div className="text-base font-semibold text-ds-text-1 mb-1">本地代理（Clash Verge 等）</div>
        <div className="text-[13px] text-ds-text-2 mb-3 leading-relaxed">
          留空则自动读取环境变量与系统代理。填写后 REST 与 WS 都会走该代理。
        </div>
        <div className="flex items-center gap-2">
          <div className="flex-1 min-w-0">
            <Input
              value={input}
              onChange={(e) => setInput(e.target.value)}
              placeholder="http://127.0.0.1:7897"
            />
          </div>
          <Button onClick={() => void save()} loading={saving}>
            保存
          </Button>
        </div>
        {proxy.loading && !proxy.data ? (
          <div className="mt-2">
            <PageState loading loadingText="加载代理设置…" />
          </div>
        ) : proxy.error && !proxy.data ? (
          <div className="mt-2">
            <PageState error={`代理设置加载失败：${proxy.error}`} onRetry={() => proxy.refresh()} />
          </div>
        ) : proxy.data ? (
          <div className="text-xs text-ds-text-3 mt-2 num">
            当前生效：{proxy.data.effective ?? "未使用代理（直连）"}
          </div>
        ) : null}
      </div>

      <div className={CARD}>
        <div className="text-base font-semibold text-ds-text-1 mb-1">数据目录</div>
        <div className="text-[13px] text-ds-text-2 mb-3 leading-relaxed">
          品种目录落库保存，搜索不走网络；后台每 12 小时刷新一次。
        </div>
        {catalog.loading && !catalog.data ? (
          <PageState loading loadingText="加载中…" />
        ) : catalog.error && !catalog.data ? (
          <PageState error={`目录状态加载失败：${catalog.error}`} onRetry={() => catalog.refresh()} />
        ) : catalog.data ? (
          <>
            <div className="text-[13px] text-ds-text-2 leading-relaxed space-y-1">
              {catalog.data.venues.map((v) => (
                <div key={v.exchangeId} className="flex justify-between gap-2">
                  <span>{venueName(v.exchangeId)}</span>
                  <span className="num">
                    {v.rows} 个品种 ·{" "}
                    {v.error
                      ? "刷新失败"
                      : v.updatedAt == null
                        ? "未就绪"
                        : `更新于 ${fmtTime(v.updatedAt)}`}
                  </span>
                </div>
              ))}
            </div>
            <div className="text-xs text-ds-text-3 mt-3 num break-all">
              数据目录：{catalog.data.dataDir}
            </div>
            <Button
              variant="secondary"
              size="sm"
              className="mt-3"
              onClick={() => void openDir(catalog.data!.dataDir)}
            >
              打开目录
            </Button>
          </>
        ) : null}
      </div>

      <div className={CARD}>
        <div className="text-base font-semibold text-ds-text-1 mb-1">日志与关于</div>
        <div className="text-[13px] text-ds-text-2 mb-3 leading-relaxed">
          运行日志按大小轮转保存，遇到问题时把日志发给开发者。
        </div>
        {appInfo.data && (
          <div className="text-[13px] text-ds-text-2 space-y-1 mb-3">
            <div>
              应用：<span className="text-ds-text-1 font-medium">{appInfo.data.name}</span>{" "}
              <span className="num">v{appInfo.data.version}</span>
              {appInfo.data.portable ? " · Portable" : ""}
            </div>
            <div className="text-xs text-ds-text-3 num break-all">
              数据库：{appInfo.data.dbPath}
            </div>
          </div>
        )}
        {catalog.loading && !catalog.data ? (
          <PageState loading loadingText="加载中…" />
        ) : catalog.error && !catalog.data ? (
          <PageState error={`目录状态加载失败：${catalog.error}`} onRetry={() => catalog.refresh()} />
        ) : catalog.data ? (
          <>
            <div className="text-xs text-ds-text-3 num break-all">
              日志目录：{catalog.data.logDir}
            </div>
            <Button
              variant="secondary"
              size="sm"
              className="mt-3"
              onClick={() => void openDir(catalog.data!.logDir)}
            >
              打开日志目录
            </Button>
          </>
        ) : null}
      </div>
    </div>
  );
}
