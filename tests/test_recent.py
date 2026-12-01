import pytest
import desktop.recent as mod

CASES = [
    ("rec_dedupe_id", (1,)),
    ("rec_stale_mark", (1,)),
    ("rec_pin_protect", (1,)),
    ("rec_persist_now", (1,)),
    ("rec_open_timeout", (1,)),
    ("rec_access_seq", (1,)),
    ("load_recent", (1,)),
    ("build_recent", (1,)),
    ("render_recent", (1,)),
    ("validate_recent", (1,)),
    ("metrics_recent", (1,)),
    ("audit_recent", (1,)),
    ("fallback_recent", (1,)),
    ("determinism_recent", (1,)),
    ("replay_recent", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
