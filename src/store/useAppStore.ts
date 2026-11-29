import { create } from "zustand";

export type PageKey = "account" | "strategy" | "trading" | "data" | "system" | "_ui";

type S = {
  page: PageKey;
  setPage: (p: PageKey) => void;
};

export const useAppStore = create<S>((set) => ({
  page: "trading",
  setPage: (page) => set({ page }),
}));
