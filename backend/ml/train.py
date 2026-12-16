import argparse
from pathlib import Path

from backend.ml.pipeline import DEFAULT_DATA, MAX_TRAINING_SAMPLES, TRAINING_CHUNK_SIZE, train_from_csv


def main() -> None:
    parser = argparse.ArgumentParser(description="Entrainer le detecteur d'anomalies de maintenance.")
    parser.add_argument("--data", type=Path, default=DEFAULT_DATA, help="Chemin vers le CSV d'entrainement")
    parser.add_argument(
        "--max-samples",
        type=int,
        default=MAX_TRAINING_SAMPLES,
        help="Nombre maximal de lignes (defaut: MAX_TRAINING_SAMPLES)",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=TRAINING_CHUNK_SIZE,
        help="Nombre de lignes lues par lot (defaut: TRAINING_CHUNK_SIZE)",
    )
    args = parser.parse_args()
    if args.max_samples < 2:
        parser.error("--max-samples doit etre superieur ou egal a 2")
    if args.chunk_size < 1:
        parser.error("--chunk-size doit etre superieur ou egal a 1")
    metadata = train_from_csv(args.data, max_samples=args.max_samples, chunk_size=args.chunk_size)
    print(f"Modele enregistre. Lignes d'entrainement : {metadata['training_rows']}")


if __name__ == "__main__":
    main()
