import { create } from "zustand";
import type { AccountView } from "../lib/types";

/**
 * Account modal + unsaved draft state. Lives in Zustand so switching
 * pages while the modal is open preserves the user's typed draft.
 * Cleared explicitly on close / cancel / successful save.
 */
type S = {
  modalOpen: boolean;
  editing: AccountView | null;
  label: string;
  exchangeId: string;
  values: Record<string, string>;
  openAdd: () => void;
  openEdit: (a: AccountView) => void;
  close: () => void;
  setLabel: (label: string) => void;
  setExchangeId: (exchangeId: string) => void;
  setFieldValue: (key: string, value: string) => void;
};

export const useAccountUiStore = create<S>((set) => ({
  modalOpen: false,
  editing: null,
  label: "",
  exchangeId: "",
  values: {},
  openAdd: () =>
    set({
      modalOpen: true,
      editing: null,
      label: "",
      exchangeId: "",
      values: {},
    }),
  openEdit: (a) =>
    set({
      modalOpen: true,
      editing: a,
      label: a.label,
      exchangeId: a.exchangeId,
      values: {},
    }),
  close: () =>
    set({
      modalOpen: false,
      editing: null,
      label: "",
      exchangeId: "",
      values: {},
    }),
  setLabel: (label) => set({ label }),
  setExchangeId: (exchangeId) => set({ exchangeId, values: {} }),
  setFieldValue: (key, value) =>
    set((s) => ({ values: { ...s.values, [key]: value } })),
}));
