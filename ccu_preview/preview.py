import argparse, os, signal, sqlite3, threading
from pathlib import Path
from urllib.parse import quote
from .preview_approval import approve, read_lane_approval
from .preview_http import _parse_origin, serve
from .preview_page import read_page_html

def read_source_seq(log_path):
    conn = None
    try:
        conn = sqlite3.connect(f"file:{quote(str(Path(log_path).resolve()), safe='/')}?mode=ro", uri=True, timeout=1.0)
        row = conn.execute("SELECT value FROM state WHERE key='seq'").fetchone()
        val = row[0] if row else None
        return None if val is None or isinstance(val, (bool, float)) else int(val)
    except (sqlite3.Error, OSError, TypeError, ValueError):
        return None
    finally:
        if conn is not None:
            conn.close()

def prepare_state(state_dir, assets_dir, log_path):
    state, assets, log = Path(state_dir).resolve(), Path(assets_dir).resolve(), Path(log_path).resolve()
    if not log.is_file() or not assets.is_dir():
        raise ValueError("log file or assets dir missing")
    if state.is_relative_to(assets) or assets.is_relative_to(state) or log.is_relative_to(state) or log.is_relative_to(assets):
        raise ValueError("state dir must be separate from assets and log")
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(state, 0o700)
    for item in state.iterdir():
        if item.is_file() and not item.is_symlink():
            os.chmod(item, 0o600)
    return state, assets, log

class PreviewStore:
    def __init__(self, log_path, store_factory, snapshot_fn, approvals=None):
        self._log_path, self._applied_seq, self._lock = Path(log_path).resolve(), None, threading.Lock()
        self.approvals = approvals
        def _snap():
            seq, drives = snapshot_fn(self._log_path)
            if isinstance(seq, bool) or not isinstance(seq, int):
                raise ValueError("invalid seq")
            with self._lock:
                self._applied_seq = seq
            return seq, drives
        self._store = store_factory(_snap)
        if self._applied_seq is None:
            self._store.drives()
    def drives(self): return self._store.drives()
    def drive(self, drive_id): return self._store.drive(drive_id)
    def answer(self, body): return self._store.answer(body)
    def page(self, page_id): return read_page_html(self._log_path, page_id)
    def lane_approval(self, drive_id, lane_id, approval_id): return read_lane_approval(self._log_path, drive_id, lane_id, approval_id, self.approvals)
    def approve(self, drive_id, lane_id, approval_id, body): return approve(self._log_path, self.approvals, drive_id, lane_id, approval_id, body)
    def status(self):
        with self._lock:
            applied = self._applied_seq
        source = read_source_seq(self._log_path)
        lag = None if applied is None or source is None else source - applied
        return {"applied_seq": applied, "source_seq": source, "lag": lag, "caught_up": lag == 0}

def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="ccu_preview.preview")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--origin", default=None)
    for flag in ("--log", "--state", "--assets"):
        p.add_argument(flag, required=True)
    args = p.parse_args(argv)
    if not (0 <= args.port <= 65535):
        p.error("invalid --port")
    try:
        _parse_origin(args.origin)
    except ValueError as exc:
        p.error(str(exc))
    return args

def main(argv=None):
    args = parse_args(argv)
    from .ledger import Ledger
    from .preview_source import snapshot
    from .preview_store import Store
    old = os.umask(0o077)
    try:
        state, assets, log = prepare_state(args.state, args.assets, args.log)
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        with Ledger(state / "ledger.db") as ledger:
            store = PreviewStore(log, lambda snap: Store(ledger, snap), snapshot)
            with serve(store, assets, port=args.port, origin=args.origin) as srv:
                srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        os.umask(old)
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
