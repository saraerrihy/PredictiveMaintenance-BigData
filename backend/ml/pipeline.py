from datetime import datetime, timezone
from pathlib import Path
from io import BytesIO
import json
import os

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.impute import SimpleImputer
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from backend.telemetry import NON_SENSOR_COLUMNS


ROOT = Path(__file__).resolve().parents[2]
_RAW_DIR = ROOT / "data" / "raw"
_LEGACY_DATA = _RAW_DIR / "dataset_train.csv"
_ACTUAL_DATA = _RAW_DIR / "MetroPT3(AirCompressor).csv"
DEFAULT_DATA = _LEGACY_DATA if _LEGACY_DATA.is_file() or not _ACTUAL_DATA.is_file() else _ACTUAL_DATA
MODEL_PATH = ROOT / "models" / "isolation_forest.joblib"
METADATA_PATH = ROOT / "models" / "metadata.json"
TIMESTAMP = "timestamp"


def _read_contamination() -> float:
    """Read and validate the Isolation Forest anomaly fraction."""
    raw_value = os.getenv("CONTAMINATION", "0.01")
    try:
        value = float(raw_value)
    except ValueError as exc:
        raise ValueError("CONTAMINATION doit être un nombre entre 0 et 0.5.") from exc
    if not 0.0 < value <= 0.5:
        raise ValueError("CONTAMINATION doit être strictement supérieur à 0 et inférieur ou égal à 0.5.")
    return value


def _read_positive_int(name: str, default: int, minimum: int = 1) -> int:
    raw_value = os.getenv(name, str(default))
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} doit être un entier supérieur ou égal à {minimum}.") from exc
    if value < minimum:
        raise ValueError(f"{name} doit être un entier supérieur ou égal à {minimum}.")
    return value


CONTAMINATION = _read_contamination()
N_ESTIMATORS = _read_positive_int("N_ESTIMATORS", 200)
MAX_TRAINING_SAMPLES = _read_positive_int("MAX_TRAINING_SAMPLES", 100_000, 2)
TRAINING_CHUNK_SIZE = _read_positive_int("TRAINING_CHUNK_SIZE", 100_000)
WARNING_DEVIATION_THRESHOLD = float(os.getenv("WARNING_DEVIATION_THRESHOLD", "3"))
if not np.isfinite(WARNING_DEVIATION_THRESHOLD):
    raise ValueError("WARNING_DEVIATION_THRESHOLD doit etre fini.")
CRITICAL_DEVIATION_THRESHOLD = float(os.getenv("CRITICAL_DEVIATION_THRESHOLD", "5"))
if not np.isfinite(CRITICAL_DEVIATION_THRESHOLD):
    raise ValueError("CRITICAL_DEVIATION_THRESHOLD doit etre fini.")
if WARNING_DEVIATION_THRESHOLD <= 0 or CRITICAL_DEVIATION_THRESHOLD <= WARNING_DEVIATION_THRESHOLD:
    raise ValueError("Les seuils de deviation doivent etre positifs et critical strictement superieur a warning.")


def feature_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Return numeric sensor features and cyclic time features."""
    frame = _normalize_unnamed_columns(frame)
    features = frame.drop(columns=[TIMESTAMP], errors="ignore").copy()
    features = features.select_dtypes(include=["number", "bool"])
    features = features.drop(columns=list(NON_SENSOR_COLUMNS), errors="ignore")
    features = features.drop(columns=[name for name in features.columns if str(name).startswith("Unnamed:")], errors="ignore")
    features = features.replace([np.inf, -np.inf], np.nan)
    if TIMESTAMP in frame.columns:
        dt = pd.to_datetime(frame[TIMESTAMP], errors="coerce")
        hour = dt.dt.hour + dt.dt.minute / 60 + dt.dt.second / 3600
        day = dt.dt.dayofweek
        features["hour_sin"] = np.sin(2 * np.pi * hour / 24)
        features["hour_cos"] = np.cos(2 * np.pi * hour / 24)
        features["weekday_sin"] = np.sin(2 * np.pi * day / 7)
        features["weekday_cos"] = np.cos(2 * np.pi * day / 7)
    return features


def make_model() -> object:
    return make_pipeline(
        SimpleImputer(strategy="median"),
        StandardScaler(),
        IsolationForest(
            n_estimators=N_ESTIMATORS,
            contamination=CONTAMINATION,
            random_state=42,
            n_jobs=-1,
        ),
    )


def load_recent_data(path: Path, max_rows: int = 30_000) -> pd.DataFrame:
    """Parse only the last rows of a line-oriented CSV instead of scanning the full dataset."""
    if max_rows < 1:
        raise ValueError("max_rows doit être supérieur ou égal à 1.")
    with path.open("rb") as stream:
        header = stream.readline()
        if not header:
            return pd.DataFrame()
        header_end = stream.tell()
        position = stream.seek(0, 2)
        blocks = []
        newline_count = 0
        while position > header_end and newline_count <= max_rows:
            block_size = min(1024 * 1024, position - header_end)
            position -= block_size
            stream.seek(position)
            block = stream.read(block_size)
            blocks.append(block)
            newline_count += block.count(b"\n")

    tail = b"".join(reversed(blocks))
    lines = tail.splitlines()
    if position > header_end and lines:
        lines = lines[1:]  # The first line may begin in the middle of a CSV row.
    lines = lines[-max_rows:]
    if not lines:
        return pd.DataFrame()
    return _normalize_unnamed_columns(pd.read_csv(BytesIO(header + b"\n".join(lines))))


def _normalize_unnamed_columns(frame: pd.DataFrame) -> pd.DataFrame:
    """Drop pandas index columns (e.g. 'Unnamed: 0') produced by upstream MetroPT CSV exports."""
    unnamed = [name for name in frame.columns if str(name).startswith("Unnamed:")]
    return frame.drop(columns=unnamed, errors="ignore") if unnamed else frame


def score_data(frame: pd.DataFrame) -> tuple[pd.DataFrame, str]:
    features = feature_frame(frame)
    if features.shape[1] == 0:
        raise ValueError("Aucune colonne numÃ©rique de capteur n'a Ã©tÃ© trouvÃ©e.")

    if MODEL_PATH.exists():
        model = joblib.load(MODEL_PATH)
        expected = getattr(model, "feature_names_in_", None)
        if expected is not None:
            features = features.reindex(columns=expected, fill_value=np.nan)
        status = "modÃ¨le entraÃ®nÃ©"
    else:
        model = make_model()
        model.fit(features)
        status = "modÃ¨le provisoire ajustÃ© sur les donnÃ©es affichÃ©es"

    prediction = model.predict(features)
    anomaly_score = -model.decision_function(features)
    output = frame.copy()
    output["anomaly"] = (prediction == -1).astype(int)
    output["anomaly_score"] = anomaly_score
    return output, status


def train_from_csv(
    path: Path,
    max_samples: int = MAX_TRAINING_SAMPLES,
    chunk_size: int = TRAINING_CHUNK_SIZE,
) -> dict:
    """Train on a bounded random sample spread across the full CSV."""
    if max_samples < 2:
        raise ValueError("max_samples doit être supérieur ou égal à 2.")
    if chunk_size < 1:
        raise ValueError("chunk_size doit être supérieur ou égal à 1.")
    if not path.is_file():
        raise FileNotFoundError(f"Fichier CSV introuvable : {path}")
    rng = np.random.default_rng(42)
    sampled = []
    per_chunk = max(500, max_samples // 30)
    for chunk in pd.read_csv(path, chunksize=chunk_size):
        if len(chunk) > per_chunk:
            chunk = chunk.sample(n=per_chunk, random_state=int(rng.integers(0, 2**31 - 1)))
        sampled.append(chunk)
    if not sampled:
        raise ValueError("Le CSV est vide.")

    training = pd.concat(sampled, ignore_index=True)
    if len(training) > max_samples:
        training = training.sample(n=max_samples, random_state=42)
    features = feature_frame(training)
    if features.shape[1] == 0:
        raise ValueError("Aucune colonne numÃ©rique de capteur n'a Ã©tÃ© trouvÃ©e.")

    model = make_model()
    model.fit(features)
    MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, MODEL_PATH)
    metadata = {
        "source": path.name,
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "training_rows": len(training),
        "features": list(features.columns),
        "contamination": CONTAMINATION,
        "n_estimators": N_ESTIMATORS,
        "max_training_samples": max_samples,
        "training_chunk_size": chunk_size,
    }
    METADATA_PATH.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    return metadata

