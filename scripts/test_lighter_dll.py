import ctypes
import os
import sys


class SignedTxResponse(ctypes.Structure):
    _fields_ = [
        ("txType", ctypes.c_uint8),
        ("txInfo", ctypes.c_void_p),
        ("txHash", ctypes.c_void_p),
        ("messageToSign", ctypes.c_void_p),
        ("err", ctypes.c_void_p),
    ]


def main() -> None:
    dll_path = os.path.abspath(sys.argv[1])
    lib = ctypes.CDLL(dll_path)
    for sym in (
        "Free",
        "CreateClient",
        "SignCreateOrder",
        "SignCancelOrder",
        "SignUpdateLeverage",
        "CreateAuthToken",
    ):
        assert hasattr(lib, sym), f"Missing symbol {sym}"

    lib.Free.argtypes = [ctypes.c_void_p]
    lib.CreateClient.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_longlong,
    ]
    lib.CreateClient.restype = ctypes.c_void_p
    lib.SignUpdateLeverage.argtypes = [
        ctypes.c_longlong,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_uint8,
        ctypes.c_longlong,
        ctypes.c_int,
        ctypes.c_longlong,
    ]
    lib.SignUpdateLeverage.restype = SignedTxResponse

    err_ptr = lib.CreateClient(b"", b"0x" + b"11" * 40, 466324, 4, 1)
    assert not err_ptr, f"CreateClient failed: {ctypes.string_at(err_ptr).decode()}"

    res = lib.SignUpdateLeverage(35, 667, 0, 1, 1, 4, 1)
    assert not res.err, f"SignUpdateLeverage failed: {ctypes.string_at(res.err).decode()}"
    tx_info = ctypes.string_at(res.txInfo).decode()
    assert '"InitialMarginFraction":667' in tx_info, tx_info
    for ptr in (res.txInfo, res.txHash, res.messageToSign, res.err):
        if ptr:
            lib.Free(ptr)

    print("Windows DLL LoadLibrary + 6 exports + CreateClient + SignUpdateLeverage(7-arg) verified OK!")


if __name__ == "__main__":
    main()
