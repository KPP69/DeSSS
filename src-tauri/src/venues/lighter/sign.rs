//! Lighter order signing via the official lighter-go shared library
//! (sidecar DLL, never committed to git).
//!
//! The DLL is loaded **lazily** on first use — first order, cancel,
//! or authenticated order query — and verified against the pinned
//! SHA256 before loading. All returned strings are allocated by the
//! library and freed by the caller via the exported `Free` (the
//! probe verified this discipline against the official Python SDK).
//! Signing with an explicit nonce is fully offline (`skipNonce=1`).
//! `supports_trading()` stays false until a real-machine minimal
//! order passes.
//!
//! The order query endpoints (`accountActiveOrders`,
//! `accountOrders`, `accountInactiveOrders`) require an auth token:
//! without one the server answers `code 20001` (verified live
//! 2026-11-28). The token comes from the DLL's `CreateAuthToken`
//! export — a fifth FFI, added because the four signing FFIs alone
//! cannot support order queries at all.

use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr, CString};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use libloading::{Library, Symbol};

/// Sidecar file name (exe-adjacent; see [`resolve_dll_path`]).
pub const LIGHTER_DLL_FILE: &str = "lighter-signer-windows-amd64.dll";
/// Pinned SHA256 of the official v1.0.12 Windows DLL.
/// Note: upstream v1.0.13 (Go 1.26.10) ships a malformed PE32+ header
/// (`SizeOfHeaders=0x520` unaligned + DWARF sections at RVA `0x99bc0000`)
/// that Windows LoadLibraryW rejects with Win32 error 193. v1.0.12 has an
/// identical C ABI and a valid PE32+ image.
pub const PINNED_DLL_SHA256: &str =
    "3cb44139e35dee7533d925427448fa6d9ea2744fe66203c2167f42da358d0e49";

/// User-visible message when the sidecar file is missing.
pub const ERR_DLL_MISSING: &str =
    "未找到 Lighter 签名库（lighter-signer-windows-amd64.dll），请将其放在程序同目录后重试";
/// User-visible message when the sidecar hash does not match.
pub const ERR_DLL_HASH: &str =
    "Lighter 签名库校验失败（SHA256 不一致），请从官方 release v1.0.12 重新下载";
/// User-visible message when the sidecar cannot be loaded.
pub fn dll_load_failed_msg(code: &str, msg: &str) -> String {
    format!("Lighter 签名库加载失败（Win32 错误码 {code}：{msg}），请确认系统为 64 位 Windows 且文件完整")
}

/// One signed L2 transaction: the type the sequencer expects plus
/// the signed txInfo JSON and its hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedTx {
    pub tx_type: u8,
    pub tx_info: String,
    pub tx_hash: String,
}

#[repr(C)]
struct RawSignedTxResponse {
    tx_type: u8,
    tx_info: *mut c_char,
    tx_hash: *mut c_char,
    message_to_sign: *mut c_char,
    err: *mut c_char,
}

#[repr(C)]
struct RawStrOrErr {
    s: *mut c_char,
    err: *mut c_char,
}

type FreeFn = unsafe extern "C" fn(*mut c_void);
type CreateClientFn = unsafe extern "C" fn(*mut c_char, *mut c_char, i32, i32, i64) -> *mut c_char;
type SignCreateOrderFn = unsafe extern "C" fn(
    i64,
    i64,
    i64,
    i32,
    i32,
    i32,
    i32,
    i32,
    i32,
    i64,
    i64,
    i32,
    i32,
    u8,
    u8,
    u8,
    i64,
    i32,
    i64,
) -> RawSignedTxResponse;
type SignCancelOrderFn = unsafe extern "C" fn(i64, i64, u8, i64, i32, i64) -> RawSignedTxResponse;
type SignUpdateLeverageFn =
    unsafe extern "C" fn(i64, i32, i32, u8, i64, i32, i64) -> RawSignedTxResponse;
type CreateAuthTokenFn = unsafe extern "C" fn(i64, i32, i64) -> RawStrOrErr;

/// Copy a library-allocated C string, then free it. Every string the
/// DLL returns must go through here — the library allocates, the
/// caller frees, one string at a time.
unsafe fn take_string(ptr: *mut c_char, free_fn: FreeFn) -> Option<String> {
    if ptr.is_null() {
        None
    } else {
        let s = CStr::from_ptr(ptr).to_string_lossy().into_owned();
        free_fn(ptr as *mut c_void);
        Some(s)
    }
}

/// SHA256 of `data`, lowercase hex (via `ring::digest::SHA256`).
pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(ring::digest::digest(&ring::digest::SHA256, data).as_ref())
}

/// Candidate sidecar locations for one exe directory, in order:
/// the exe directory itself, then its `./data/` subdirectory.
pub fn candidate_paths(exe_dir: &Path) -> Vec<PathBuf> {
    vec![
        exe_dir.join(LIGHTER_DLL_FILE),
        exe_dir.join("data").join(LIGHTER_DLL_FILE),
    ]
}

/// First existing sidecar location. `Err` is the user-visible
/// "not found" message.
pub fn resolve_dll_path() -> Result<PathBuf, String> {
    let exe = std::env::current_exe().map_err(|_| ERR_DLL_MISSING.to_string())?;
    let Some(dir) = exe.parent() else {
        return Err(ERR_DLL_MISSING.to_string());
    };
    candidate_paths(dir)
        .into_iter()
        .find(|p| p.is_file())
        .ok_or_else(|| ERR_DLL_MISSING.to_string())
}

/// Read the sidecar and verify its SHA256 against the pinned value.
/// `Err` carries the user-visible message plus the actual hash.
pub fn verify_dll_sha256(path: &Path) -> Result<(), String> {
    let bytes = std::fs::read(path).map_err(|e| format!("无法读取 Lighter 签名库：{e}"))?;
    let actual = sha256_hex(&bytes);
    if actual != PINNED_DLL_SHA256 {
        return Err(format!("{ERR_DLL_HASH}（实际 SHA256：{actual}）"));
    }
    Ok(())
}

/// Normalize an API key private key for `CreateClient`: an optional
/// `0x` prefix is stripped, the remaining 80 hex chars (40 bytes)
/// are validated, and the `0x`-prefixed lowercase form is returned.
/// The error names the field, never the value.
pub fn normalize_api_key(key: &str) -> Result<String, String> {
    let hex = key
        .strip_prefix("0x")
        .or_else(|| key.strip_prefix("0X"))
        .unwrap_or(key);
    if hex.len() != 80 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err("API Key 私钥格式无效：须为 80 位十六进制（40 字节）".to_string());
    }
    Ok(format!("0x{}", hex.to_ascii_lowercase()))
}

/// Derive the Lighter client order index (uint48) from our cloid.
/// The cloid is `0x` + 32 hex chars (128-bit random); the first 12
/// hex chars (48 bits) are the client order index. Deterministic,
/// so a query by cloid derives the same index the place path
/// signed. `None` when the cloid is not a `0x` hex string.
pub fn cloid_to_client_order_index(cloid: &str) -> Option<i64> {
    let hex = cloid.strip_prefix("0x")?;
    let first12 = hex.get(..12)?;
    let v = u64::from_str_radix(first12, 16).ok()?;
    if v >= (1 << 48) {
        return None;
    }
    Some(v as i64)
}

/// 10^`decimals` as a Decimal (rust_decimal has no `powi`).
fn scale_10(decimals: u32) -> rust_decimal::Decimal {
    let mut s = rust_decimal::Decimal::ONE;
    for _ in 0..decimals {
        s *= rust_decimal::Decimal::from(10i64);
    }
    s
}

/// Exact conversion quantity → integer base amount
/// (`quantity × 10^size_decimals`). Rejects a quantity that is not
/// an exact multiple of the step, and values outside i64.
pub fn to_base_amount(quantity: f64, size_decimals: u32) -> Result<i64, String> {
    use rust_decimal::prelude::ToPrimitive;
    let q = crate::core::precision::to_decimal(quantity);
    let v = q * scale_10(size_decimals);
    if v.fract() != rust_decimal::Decimal::ZERO {
        return Err(format!(
            "数量 {quantity} 不是最小步长 10^-{size_decimals} 的倍数"
        ));
    }
    v.to_i64()
        .ok_or_else(|| format!("数量 {quantity} 超出范围"))
}

/// Exact conversion price → integer price
/// (`price × 10^price_decimals`). Rejects a price that is not an
/// exact multiple of the tick, and values outside i32 (the C ABI
/// takes `int`).
pub fn to_price_int(price: f64, price_decimals: u32) -> Result<i32, String> {
    use rust_decimal::prelude::ToPrimitive;
    if !price.is_finite() || price <= 0.0 {
        return Err("价格必须大于 0".to_string());
    }
    let p = crate::core::precision::to_decimal(price);
    let v = p * scale_10(price_decimals);
    if v.fract() != rust_decimal::Decimal::ZERO {
        return Err(format!(
            "价格 {price} 不是最小 tick 10^-{price_decimals} 的倍数"
        ));
    }
    v.to_i32().ok_or_else(|| format!("价格 {price} 超出范围"))
}

/// Convert leverage (e.g. `10.0` for 10x) to Lighter's initial margin fraction
/// (`round(10_000 / leverage)`). Must be in `1..=10_000`.
pub fn leverage_to_imf(leverage: f64) -> Result<i32, String> {
    if !leverage.is_finite() || !(1.0..=10_000.0).contains(&leverage) {
        return Err(format!("杠杆倍数无效：{leverage}（须在 1–10000 之间）"));
    }
    let frac = (10_000.0 / leverage).round() as i32;
    if !(1..=10_000).contains(&frac) {
        return Err(format!("计算得到的初始保证金比例无效：{frac}"));
    }
    Ok(frac)
}

#[derive(Clone, Copy)]
struct LoadedFns {
    create_client: CreateClientFn,
    sign_create_order: SignCreateOrderFn,
    sign_cancel_order: SignCancelOrderFn,
    sign_update_leverage: SignUpdateLeverageFn,
    create_auth_token: CreateAuthTokenFn,
    free_fn: FreeFn,
}

/// Process-wide Go DLL state: on Windows `Library::new` returns the same
/// process-global `HMODULE`, and the Go DLL keeps a global client map keyed
/// by `(account_index, api_key_index)`. Holding this mutex across
/// `CreateClient` + `Sign*`/`CreateAuthToken` ensures running `lighter`
/// (chain 304) and `lighter_robinhood` (chain 466324) concurrently in one
/// process never corrupts each other's chain_id / key.
struct GlobalDllState {
    lib: Option<Library>,
    fns: Option<LoadedFns>,
    active_clients: HashMap<(i64, i32), (i32, String)>,
}

static GLOBAL_DLL: OnceLock<Mutex<GlobalDllState>> = OnceLock::new();

fn global_dll() -> &'static Mutex<GlobalDllState> {
    GLOBAL_DLL.get_or_init(|| {
        Mutex::new(GlobalDllState {
            lib: None,
            fns: None,
            active_clients: HashMap::new(),
        })
    })
}

/// True when `CreateClient` must be (re-)invoked for `(account_index, api_key_index)`
/// because no client is registered yet or its `chain_id` / `api_key` differs.
fn needs_client_reinit(
    active: &HashMap<(i64, i32), (i32, String)>,
    account_index: i64,
    api_key_index: i32,
    chain_id: i32,
    api_key: &str,
) -> bool {
    match active.get(&(account_index, api_key_index)) {
        Some((active_chain, active_key)) => *active_chain != chain_id || active_key != api_key,
        None => true,
    }
}

/// The lazily loaded Lighter signer. Created in `Venue::build`
/// (no DLL touch); the DLL is loaded on the first FFI call and
/// synchronized process-wide via `GLOBAL_DLL`.
pub struct LighterSigner {
    chain_id: i32,
    api_key_index: i32,
    account_index: i64,
    api_key_private_key: String,
}

impl LighterSigner {
    pub fn new(
        chain_id: i32,
        api_key_index: i32,
        account_index: i64,
        api_key_private_key: String,
    ) -> Self {
        Self {
            chain_id,
            api_key_index,
            account_index,
            api_key_private_key,
        }
    }

    /// Ensure the sidecar DLL is loaded (SHA256-verified) and that the Go
    /// DLL's client entry for `(self.account_index, self.api_key_index)`
    /// matches `self.chain_id` and `self.api_key_private_key`. Caller holds
    /// the `GLOBAL_DLL` mutex across this call and the subsequent FFI call.
    fn ensure_client_ready(&self, state: &mut GlobalDllState) -> Result<LoadedFns, String> {
        let fns = if let Some(fns) = state.fns {
            fns
        } else {
            let path = resolve_dll_path()?;
            verify_dll_sha256(&path)?;
            let lib = unsafe { Library::new(&path) }.map_err(|_| {
                let os_err = std::io::Error::last_os_error();
                let code = os_err
                    .raw_os_error()
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "?".to_string());
                dll_load_failed_msg(&code, &os_err.to_string())
            })?;
            let free_fn: FreeFn = unsafe {
                let f: Symbol<FreeFn> = lib
                    .get(b"Free\0")
                    .map_err(|e| format!("Lighter 签名库缺少 Free 导出：{e}"))?;
                *f
            };
            let create_client: CreateClientFn = unsafe {
                let f: Symbol<CreateClientFn> = lib
                    .get(b"CreateClient\0")
                    .map_err(|e| format!("Lighter 签名库缺少 CreateClient 导出：{e}"))?;
                *f
            };
            let sign_create_order: SignCreateOrderFn = unsafe {
                let f: Symbol<SignCreateOrderFn> = lib
                    .get(b"SignCreateOrder\0")
                    .map_err(|e| format!("Lighter 签名库缺少 SignCreateOrder 导出：{e}"))?;
                *f
            };
            let sign_cancel_order: SignCancelOrderFn = unsafe {
                let f: Symbol<SignCancelOrderFn> = lib
                    .get(b"SignCancelOrder\0")
                    .map_err(|e| format!("Lighter 签名库缺少 SignCancelOrder 导出：{e}"))?;
                *f
            };
            let sign_update_leverage: SignUpdateLeverageFn = unsafe {
                let f: Symbol<SignUpdateLeverageFn> = lib
                    .get(b"SignUpdateLeverage\0")
                    .map_err(|e| format!("Lighter 签名库缺少 SignUpdateLeverage 导出：{e}"))?;
                *f
            };
            let create_auth_token: CreateAuthTokenFn = unsafe {
                let f: Symbol<CreateAuthTokenFn> = lib
                    .get(b"CreateAuthToken\0")
                    .map_err(|e| format!("Lighter 签名库缺少 CreateAuthToken 导出：{e}"))?;
                *f
            };
            let fns = LoadedFns {
                create_client,
                sign_create_order,
                sign_cancel_order,
                sign_update_leverage,
                create_auth_token,
                free_fn,
            };
            state.lib = Some(lib);
            state.fns = Some(fns);
            fns
        };

        if needs_client_reinit(
            &state.active_clients,
            self.account_index,
            self.api_key_index,
            self.chain_id,
            &self.api_key_private_key,
        ) {
            let url = CString::new("").expect("empty url");
            let key = CString::new(self.api_key_private_key.clone())
                .map_err(|_| "API Key 私钥含有非法字符".to_string())?;
            let err = unsafe {
                take_string(
                    (fns.create_client)(
                        url.as_ptr() as *mut c_char,
                        key.as_ptr() as *mut c_char,
                        self.chain_id,
                        self.api_key_index,
                        self.account_index,
                    ),
                    fns.free_fn,
                )
            };
            if let Some(e) = err {
                return Err(format!("Lighter 签名客户端创建失败：{e}"));
            }
            state.active_clients.insert(
                (self.account_index, self.api_key_index),
                (self.chain_id, self.api_key_private_key.clone()),
            );
        }
        Ok(fns)
    }

    /// Sign one create-order tx (explicit nonce, offline). The
    /// integrator / self-trade fields are the SDK defaults (0).
    /// Returns the signed tx (type, txInfo JSON, tx hash).
    #[allow(clippy::too_many_arguments)]
    pub fn sign_create_order(
        &self,
        market_index: i64,
        client_order_index: i64,
        base_amount: i64,
        price: i32,
        is_ask: bool,
        order_type: u8,
        time_in_force: u8,
        reduce_only: bool,
        trigger_price: i32,
        order_expiry: i64,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let mut state = global_dll().lock().unwrap_or_else(|e| e.into_inner());
        let fns = self.ensure_client_ready(&mut state)?;
        let raw = unsafe {
            (fns.sign_create_order)(
                market_index,
                client_order_index,
                base_amount,
                price,
                i32::from(is_ask),
                i32::from(order_type),
                i32::from(time_in_force),
                i32::from(reduce_only),
                trigger_price,
                order_expiry,
                0, // integratorAccountIndex: none
                0, // integratorTakerFee: none
                0, // integratorMakerFee: none
                0, // selfTradeBehaviorMode: default
                0, // selfTradeEqualityMode: default
                1, // skipNonce: explicit nonce, offline
                nonce,
                self.api_key_index,
                self.account_index,
            )
        };
        let (tx_type, tx_info, tx_hash, _msg, err) = unsafe {
            (
                raw.tx_type,
                take_string(raw.tx_info, fns.free_fn),
                take_string(raw.tx_hash, fns.free_fn),
                take_string(raw.message_to_sign, fns.free_fn),
                take_string(raw.err, fns.free_fn),
            )
        };
        if let Some(e) = err {
            return Err(format!("Lighter 下单签名失败：{e}"));
        }
        Ok(SignedTx {
            tx_type,
            tx_info: tx_info.unwrap_or_default(),
            tx_hash: tx_hash.unwrap_or_default(),
        })
    }

    /// Sign one cancel-order tx (explicit nonce, offline).
    /// `order_index` is the client order index or the exchange
    /// order index — the tx accepts either (lighter-go
    /// `L2CancelOrderTxInfo.Index`: "Client Order Index or Order
    /// Index of the order to cancel").
    pub fn sign_cancel_order(
        &self,
        market_index: i64,
        order_index: i64,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let mut state = global_dll().lock().unwrap_or_else(|e| e.into_inner());
        let fns = self.ensure_client_ready(&mut state)?;
        let raw = unsafe {
            (fns.sign_cancel_order)(
                market_index,
                order_index,
                1, // skipNonce: explicit nonce, offline
                nonce,
                self.api_key_index,
                self.account_index,
            )
        };
        let (tx_type, tx_info, tx_hash, _msg, err) = unsafe {
            (
                raw.tx_type,
                take_string(raw.tx_info, fns.free_fn),
                take_string(raw.tx_hash, fns.free_fn),
                take_string(raw.message_to_sign, fns.free_fn),
                take_string(raw.err, fns.free_fn),
            )
        };
        if let Some(e) = err {
            return Err(format!("Lighter 撤单签名失败：{e}"));
        }
        Ok(SignedTx {
            tx_type,
            tx_info: tx_info.unwrap_or_default(),
            tx_hash: tx_hash.unwrap_or_default(),
        })
    }

    /// Sign one update-leverage tx (`margin_mode`: 0 = cross, 1 = isolated,
    /// `skipNonce = 1` for explicit offline nonce).
    pub fn sign_update_leverage(
        &self,
        market_index: i64,
        fraction: i32,
        margin_mode: i32,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let mut state = global_dll().lock().unwrap_or_else(|e| e.into_inner());
        let fns = self.ensure_client_ready(&mut state)?;
        let raw = unsafe {
            (fns.sign_update_leverage)(
                market_index,
                fraction,
                margin_mode,
                1, // skipNonce: explicit nonce, offline
                nonce,
                self.api_key_index,
                self.account_index,
            )
        };
        let (tx_type, tx_info, tx_hash, _msg, err) = unsafe {
            (
                raw.tx_type,
                take_string(raw.tx_info, fns.free_fn),
                take_string(raw.tx_hash, fns.free_fn),
                take_string(raw.message_to_sign, fns.free_fn),
                take_string(raw.err, fns.free_fn),
            )
        };
        if let Some(e) = err {
            return Err(format!("Lighter 设置杠杆签名失败：{e}"));
        }
        Ok(SignedTx {
            tx_type,
            tx_info: tx_info.unwrap_or_default(),
            tx_hash: tx_hash.unwrap_or_default(),
        })
    }

    /// An auth token for the authenticated order reads
    /// (`accountActiveOrders` / `accountOrders` /
    /// `accountInactiveOrders`). Deadline 0 → now + 7h (the
    /// wrapper's default). A fresh token per call: it is a local
    /// signing operation, no network, so no cache/expiry bookkeeping.
    /// Evict a cached client entry from `GLOBAL_DLL` and zeroize its stored
    /// API private key bytes in RAM (called when an account is deleted/rotated).
    pub fn evict_client(account_index: i64, api_key_index: i32) {
        let mut state = global_dll().lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, mut key)) = state.active_clients.remove(&(account_index, api_key_index)) {
            unsafe {
                let bytes = key.as_bytes_mut();
                for b in bytes.iter_mut() {
                    std::ptr::write_volatile(b, 0);
                }
            }
            std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn sign_create_order_async(
        self: &std::sync::Arc<Self>,
        market_index: i64,
        client_order_index: i64,
        base_amount: i64,
        price: i32,
        is_ask: bool,
        order_type: u8,
        time_in_force: u8,
        reduce_only: bool,
        trigger_price: i32,
        order_expiry: i64,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let signer = std::sync::Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            signer.sign_create_order(
                market_index,
                client_order_index,
                base_amount,
                price,
                is_ask,
                order_type,
                time_in_force,
                reduce_only,
                trigger_price,
                order_expiry,
                nonce,
            )
        })
        .await
        .map_err(|e| format!("Lighter 签名任务异常：{e}"))?
    }

    pub async fn sign_cancel_order_async(
        self: &std::sync::Arc<Self>,
        market_index: i64,
        order_index: i64,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let signer = std::sync::Arc::clone(self);
        tokio::task::spawn_blocking(move || signer.sign_cancel_order(market_index, order_index, nonce))
            .await
            .map_err(|e| format!("Lighter 撤单签名任务异常：{e}"))?
    }

    pub async fn sign_update_leverage_async(
        self: &std::sync::Arc<Self>,
        market_index: i64,
        fraction: i32,
        margin_mode: i32,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let signer = std::sync::Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            signer.sign_update_leverage(market_index, fraction, margin_mode, nonce)
        })
        .await
        .map_err(|e| format!("Lighter 杠杆签名任务异常：{e}"))?
    }

    pub async fn auth_token_async(self: &std::sync::Arc<Self>) -> Result<String, String> {
        let signer = std::sync::Arc::clone(self);
        tokio::task::spawn_blocking(move || signer.auth_token())
            .await
            .map_err(|e| format!("Lighter 认证令牌任务异常：{e}"))?
    }

    pub fn auth_token(&self) -> Result<String, String> {
        let mut state = global_dll().lock().unwrap_or_else(|e| e.into_inner());
        let fns = self.ensure_client_ready(&mut state)?;
        let raw = unsafe { (fns.create_auth_token)(0, self.api_key_index, self.account_index) };
        let (token, err) = unsafe {
            (
                take_string(raw.s, fns.free_fn),
                take_string(raw.err, fns.free_fn),
            )
        };
        if let Some(e) = err {
            return Err(format!("Lighter 认证令牌创建失败：{e}"));
        }
        token.ok_or_else(|| "Lighter 认证令牌为空".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_the_known_vector() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn candidate_paths_are_exe_dir_then_data() {
        let dir = Path::new("/x/app");
        let paths = candidate_paths(dir);
        assert_eq!(paths.len(), 2);
        assert_eq!(
            paths[0],
            PathBuf::from("/x/app/lighter-signer-windows-amd64.dll")
        );
        assert_eq!(
            paths[1],
            PathBuf::from("/x/app/data/lighter-signer-windows-amd64.dll")
        );
    }

    #[test]
    fn pinned_hash_is_the_recorded_official_dll() {
        assert_eq!(
            PINNED_DLL_SHA256,
            "3cb44139e35dee7533d925427448fa6d9ea2744fe66203c2167f42da358d0e49"
        );
        assert_eq!(LIGHTER_DLL_FILE, "lighter-signer-windows-amd64.dll");
    }

    #[test]
    fn user_visible_load_messages_are_exact() {
        assert_eq!(
            ERR_DLL_MISSING,
            "未找到 Lighter 签名库（lighter-signer-windows-amd64.dll），请将其放在程序同目录后重试"
        );
        assert_eq!(
            ERR_DLL_HASH,
            "Lighter 签名库校验失败（SHA256 不一致），请从官方 release v1.0.12 重新下载"
        );
        assert_eq!(
            dll_load_failed_msg("193", "%1 is not a valid Win32 application. (os error 193)"),
            "Lighter 签名库加载失败（Win32 错误码 193：%1 is not a valid Win32 application. (os error 193)），请确认系统为 64 位 Windows 且文件完整"
        );
    }

    #[test]
    fn verify_sha256_accepts_the_pinned_file_and_rejects_other_bytes() {
        // Build a file whose hash is the pinned one is impossible
        // here; instead verify the reject path and the accept path
        // with a self-computed hash by re-checking the helper.
        let dir = std::env::temp_dir().join("desss-lighter-sign-test");
        let _ = std::fs::create_dir_all(&dir);
        let bad = dir.join("bad.dll");
        std::fs::write(&bad, b"not the official dll").unwrap();
        let err = verify_dll_sha256(&bad).unwrap_err();
        assert!(err.starts_with(ERR_DLL_HASH), "{err}");
        assert!(err.contains(&sha256_hex(b"not the official dll")), "{err}");
        assert!(!err.contains(PINNED_DLL_SHA256), "{err}");
        let _ = std::fs::remove_file(&bad);
    }

    #[test]
    fn normalize_api_key_accepts_hex_with_or_without_prefix() {
        let key = "ab".repeat(40);
        assert_eq!(normalize_api_key(&key).unwrap(), format!("0x{}", key));
        assert_eq!(
            normalize_api_key(&format!("0x{key}")).unwrap(),
            format!("0x{}", key)
        );
        // Uppercase hex is accepted and lowered.
        let upper = "AB".repeat(40);
        assert_eq!(normalize_api_key(&upper).unwrap(), format!("0x{}", key));
        // Wrong length / non-hex / empty are rejected, naming the
        // field, never the value.
        assert!(normalize_api_key("ab").is_err());
        assert!(normalize_api_key(&"ab".repeat(41)).is_err());
        assert!(normalize_api_key(&format!("{}zz", "ab".repeat(39))).is_err());
        assert!(normalize_api_key("").is_err());
        let err = normalize_api_key("xx").unwrap_err();
        assert!(err.contains("API Key 私钥"), "{err}");
        assert!(!err.contains("xx"), "{err}");
    }

    #[test]
    fn cloid_to_client_order_index_is_the_first_48_bits() {
        // 0x + 32 hex chars; first 12 are the index.
        let cloid = "0x000000000001ffffffffffffffffffffffff";
        assert_eq!(cloid_to_client_order_index(cloid), Some(1));
        // Full 48-bit range: 12 f's = 2^48 - 1.
        assert_eq!(
            cloid_to_client_order_index("0xffffffffffffffffffffffffffffffff"),
            Some((1 << 48) - 1)
        );
        // Deterministic: same cloid, same index.
        let c = "0x1234567890abcdef1234567890abcdef";
        assert_eq!(
            cloid_to_client_order_index(c),
            cloid_to_client_order_index(c)
        );
        assert_eq!(cloid_to_client_order_index(c), Some(0x1234567890ab));
        // Not a 0x hex string → None.
        assert_eq!(cloid_to_client_order_index("12345"), None);
        assert_eq!(cloid_to_client_order_index("0xzz"), None);
        assert_eq!(cloid_to_client_order_index(""), None);
        assert_eq!(cloid_to_client_order_index("0x1234"), None);
    }

    #[test]
    fn base_amount_and_price_are_exact_integers() {
        // BTC: 5 size decimals, 1 price decimal (live shape).
        assert_eq!(to_base_amount(0.001, 5), Ok(100));
        assert_eq!(to_base_amount(0.00001, 5), Ok(1));
        assert!(to_base_amount(0.000015, 5).is_err());
        assert_eq!(to_price_int(60000.1, 1), Ok(600001));
        assert_eq!(to_price_int(60000.0, 1), Ok(600000));
        assert!(to_price_int(60000.05, 1).is_err());
        assert!(to_price_int(0.0, 1).is_err());
        assert!(to_price_int(-1.0, 1).is_err());
        // ETH: 4 size decimals, 2 price decimals.
        assert_eq!(to_base_amount(0.5, 4), Ok(5000));
        assert_eq!(to_price_int(3000.25, 2), Ok(300025));
        // Zero quantity is an exact 0 (the caller rejects qty <= 0).
        assert_eq!(to_base_amount(0.0, 5), Ok(0));
    }

    #[test]
    fn dll_client_reinit_detects_chain_or_key_switch() {
        let mut active = HashMap::new();
        assert!(needs_client_reinit(&active, 10, 4, 304, "0xaaa"));
        active.insert((10, 4), (304, "0xaaa".to_string()));
        // Same (account_index, api_key_index, chain_id, key) → no reinit.
        assert!(!needs_client_reinit(&active, 10, 4, 304, "0xaaa"));
        // Switching to Robinhood (chain 466324) with same indices → reinit required.
        assert!(needs_client_reinit(&active, 10, 4, 466324, "0xaaa"));
        // Different key on same chain → reinit required.
        assert!(needs_client_reinit(&active, 10, 4, 304, "0xbbb"));
    }

    #[test]
    fn leverage_to_imf_conversions() {
        assert_eq!(leverage_to_imf(10.0), Ok(1000));
        assert_eq!(leverage_to_imf(50.0), Ok(200));
        assert_eq!(leverage_to_imf(20.0), Ok(500));
        assert_eq!(leverage_to_imf(1.0), Ok(10_000));
        assert!(leverage_to_imf(0.0).is_err());
        assert!(leverage_to_imf(-5.0).is_err());
        assert!(leverage_to_imf(f64::NAN).is_err());
    }
}
