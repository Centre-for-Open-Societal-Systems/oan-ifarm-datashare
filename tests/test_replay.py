from pathlib import Path

from ifarm_datashare.consumer import process_json_text
from ifarm_datashare.store import EventStore


SAMPLES = Path(__file__).resolve().parents[1] / "samples"


def test_replay_all_samples(tmp_path: Path):
    store = EventStore(tmp_path)
    files = sorted(SAMPLES.glob("*.json"))
    assert files, "expected sample JSON files"

    created = 0
    for path in files:
        if process_json_text(store, path.read_text(encoding="utf-8")):
            created += 1

    assert created == len(files)
    for path in files:
        assert process_json_text(store, path.read_text(encoding="utf-8")) is False
