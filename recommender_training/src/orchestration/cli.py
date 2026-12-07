"""Local Yelp bootstrap, Kafka retraining worker, and recommendation CLI."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import tempfile
import time
from datetime import datetime, timezone
from collections.abc import Callable
from pathlib import Path

import mlflow
from confluent_kafka import Consumer

from data.snapshot import counts, create_snapshot
from data.yelp_sample import prepare
from messaging.kafka import (RECOMMENDATIONS_TOPIC, REQUEST_TOPIC, READY_TOPIC, bootstrap_servers, producer, publish,
                             publish_all, replay)
from models.ranking import Ensemble, sampled_ndcg
from models.recbole_models import train_models
from orchestration.state import State


LOG = logging.getLogger("taste-match-training")
ROOT = Path(__file__).resolve().parents[2]
RUNTIME = Path(os.getenv("TRAINING_RUNTIME_DIR", ROOT / "runtime"))
MATRICES = Path(os.getenv("MATRIX_DIR", ROOT.parent / "kafka" / "data" / "yelp"))
YELP = Path(os.getenv("YELP_DIR", ROOT / "data" / "yelp"))
CONFIG = ROOT / "config" / "recbole.yaml"
RECOMMENDATION_LIMIT = int(os.getenv("RECOMMENDATION_LIMIT", "50"))
RETRAIN_MIN_EVENTS = int(os.getenv("RETRAIN_MIN_EVENTS", "300"))


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _state() -> State:
    return State(RUNTIME / "state.db")


def _tracking() -> None:
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    mlflow.set_experiment("restaurant-ensemble")


def _bundle(run_id: str) -> Path:
    return Path(mlflow.artifacts.download_artifacts(artifact_uri=f"runs:/{run_id}/bundle"))


def train_once(state: State, event_id: str, force: bool = False) -> dict | None:
    manifest_path = RUNTIME / "sample" / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError("A amostra Yelp ainda não foi preparada")
    current = counts(MATRICES)
    previous = state.get("last_counts", {})
    new_events = sum(max(0, current[name] - previous.get(name, 0)) for name in current)
    # The monitor already applies the threshold; checking again drops repeated requests left in the queue.
    if state.get("champion") and new_events < RETRAIN_MIN_EVENTS and not force:
        LOG.info("Só %d eventos novos desde o último treino; ignorando %s", new_events, event_id)
        state.set("pending_request", None)
        return None
    if not current or any(value == 0 for value in current.values()):
        raise RuntimeError("Matrizes Kafka ainda não contêm as três fontes")

    _tracking()
    RUNTIME.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="training-", dir=RUNTIME) as temporary:
        base = Path(temporary)
        snapshot = base / "snapshot"
        bundle = base / "bundle"
        metadata = create_snapshot(MATRICES, snapshot, manifest_path)
        if any(value < 20 for value in metadata["positive_counts"].values()):
            raise RuntimeError(f"Interações positivas insuficientes: {metadata['positive_counts']}")
        bundle.mkdir()
        (bundle / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
        with mlflow.start_run(run_name=f"snapshot-{sum(metadata['counts'].values())}") as run:
            mlflow.set_tag("request_event_id", event_id)
            mlflow.log_params({"users": len(metadata["users"]), "restaurants": len(metadata["restaurants"]),
                               "negative_sampling": "uni10", "model": "NeuMF"})
            model_metrics = train_models(snapshot, bundle, CONFIG)
            valid_score = sampled_ndcg(bundle, "valid")
            test_score = sampled_ndcg(bundle, "test")
            mlflow.log_metric("ensemble_valid_ndcg_at_10", valid_score)
            mlflow.log_metric("ensemble_test_ndcg_at_10", test_score)
            for signal, result in model_metrics.items():
                mlflow.log_metric(f"{signal}_valid_ndcg_at_10", result["valid"].get("ndcg@10", 0.0))
                mlflow.log_metric(f"{signal}_test_ndcg_at_10", result["test"].get("ndcg@10", 0.0))
                mlflow.log_metric(f"{signal}_positive_count", metadata["positive_counts"][signal])
            mlflow.log_artifacts(str(bundle), artifact_path="bundle")
            run_id = run.info.run_id

        # Every completed training becomes the model in use: the new-events threshold decides when to
        # train, and NDCG@10 stays in MLflow and in model.ready to follow the trend.
        selected = {"run_id": run_id, "metric": valid_score,
                    "bundle_uri": f"runs:/{run_id}/bundle", "counts": metadata["counts"]}
        ready = {"schema_version": 1, "event_id": f"model_ready:{run_id}",
                 "type": "model.ready", "run_id": run_id,
                 "bundle_uri": selected["bundle_uri"], "metric_name": "NDCG@10",
                 "metric_value": valid_score, "trained_until_counts": metadata["counts"],
                 "created_at": _now()}
        state.complete(metadata["counts"], champion=selected, ready_event=ready)
        LOG.info("Novo modelo em uso: %s, NDCG@10=%.4f", run_id, valid_score)
        return selected


def _drain_ready(state: State) -> None:
    client = producer()
    for event_id, raw in state.pending_ready():
        publish(client, READY_TOPIC, "ensemble", json.loads(raw))
        state.mark_ready_sent(event_id)


def worker() -> None:
    while True:
        state = _state()
        client = Consumer({"bootstrap.servers": bootstrap_servers(), "group.id": "recommender-training-v1",
                           "enable.auto.commit": False, "auto.offset.reset": "earliest",
                           "max.poll.interval.ms": 1800000})
        try:
            client.subscribe([REQUEST_TOPIC])
            while True:
                _drain_ready(state)
                message = client.poll(2)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(str(message.error()))
                event = json.loads(message.value())
                if event.get("type") != "recommender.retrain.requested" or event.get("schema_version") != 1:
                    LOG.warning("Pedido inválido descartado: %s", event)
                    client.commit(message=message, asynchronous=False)
                    continue
                train_once(state, event["event_id"], bool(event.get("force", False)))
                client.commit(message=message, asynchronous=False)
                _drain_ready(state)
        except Exception:
            LOG.exception("Falha no trabalhador; repetindo mensagem após reconexão")
            time.sleep(10)
        finally:
            client.close()
            state.close()


def publish_recommendations(ready: dict) -> int:
    """Rank every profile the promoted bundle knows; the compacted topic keeps the latest list per profile."""
    _tracking()
    run_id = ready["run_id"]
    ensemble = Ensemble(_bundle(run_id))
    generated_at = _now()
    messages = [(user_id, {"schema_version": 1, "event_id": f"recs:{run_id}:{user_id}",
                           "type": "recommendations.generated", "user_id": user_id, "run_id": run_id,
                           "generated_at": generated_at, "items": ensemble.recommend(user_id, RECOMMENDATION_LIMIT)})
                for user_id in ensemble.metadata["users"]]
    publish_all(producer(), RECOMMENDATIONS_TOPIC, messages)
    return len(messages)


def recommendation_publisher() -> None:
    while True:
        client = Consumer({"bootstrap.servers": bootstrap_servers(), "group.id": "recommendation-publisher-v1",
                           "enable.auto.commit": False, "auto.offset.reset": "earliest",
                           "max.poll.interval.ms": 1800000})
        try:
            client.subscribe([READY_TOPIC])
            while True:
                message = client.poll(2)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(str(message.error()))
                event = json.loads(message.value())
                if event.get("type") != "model.ready" or event.get("schema_version") != 1:
                    LOG.warning("Aviso de modelo inválido descartado: %s", event)
                else:
                    LOG.info("Listas publicadas para %d perfis com o modelo %s",
                             publish_recommendations(event), event["run_id"])
                client.commit(message=message, asynchronous=False)
        except Exception:
            LOG.exception("Falha no publicador; repetindo o aviso após reconexão")
            time.sleep(10)
        finally:
            client.close()


def monitor() -> None:
    while True:
        try:
            if not (RUNTIME / "seed.complete").exists():
                time.sleep(5)
                continue
            state = _state()
            try:
                current = counts(MATRICES)
                last = state.get("last_counts", {name: 0 for name in current})
                delta = sum(max(0, current[name] - last.get(name, 0)) for name in current)
                due = bool(current) and (state.get("champion") is None or delta >= RETRAIN_MIN_EVENTS)
                if due:
                    fingerprint = ":".join(f"{key}={current[key]}" for key in sorted(current))
                    event_id = "retrain:" + hashlib.sha256(fingerprint.encode()).hexdigest()[:24]
                    pending = state.get("pending_request")
                    if not pending or time.time() - pending.get("sent_at", 0) > 60:
                        event = {"schema_version": 1, "event_id": event_id,
                                 "type": "recommender.retrain.requested", "requested_at": _now(),
                                 "source": "sqlite-monitor", "observed_counts": current}
                        state.set("pending_request", {"event_id": event_id, "sent_at": time.time()})
                        publish(producer(), REQUEST_TOPIC, "ensemble", event)
                        LOG.info("Pedido de treino publicado: %s (%d eventos novos)", event_id, delta)
            finally:
                state.close()
        except Exception:
            LOG.exception("Monitor falhou; nova verificação em breve")
        time.sleep(10)


def _request_first_training() -> None:
    """Bootstrap do primeiro modelo, uma única vez, depois de a carga inicial entrar nas matrizes.

    O cep-processor conta as interações que chegam depois de ele subir e, por padrão, não lê a carga
    histórica do Yelp, então ele não fecharia um lote a partir dela. Sem este pedido não haveria primeiro
    modelo e o replay posterior esperaria pelo campeão para sempre. A regra recorrente, um pedido a cada
    RETRAIN_MIN_EVENTS interações novas, continua existindo somente na aplicação Kafka Streams.
    """
    state = _state()
    try:
        if state.get("champion"):
            LOG.info("Já existe um modelo em uso; a carga inicial não pede treino")
            return
    finally:
        state.close()
    current = counts(MATRICES)
    fingerprint = ":".join(f"{key}={current[key]}" for key in sorted(current))
    event = {"schema_version": 1,
             "event_id": "retrain:seed:" + hashlib.sha256(fingerprint.encode()).hexdigest()[:24],
             "type": "recommender.retrain.requested", "requested_at": _now(),
             "source": "seed-replay", "observed_counts": current}
    publish(producer(), REQUEST_TOPIC, "ensemble", event)
    LOG.info("Pedido do primeiro treino publicado depois da carga inicial: %s", event["event_id"])


def _wait_for_seed(count_by_topic: dict[str, int]) -> None:
    expected = {"views": count_by_topic["view-restaurant"],
                "comments": count_by_topic["comment-restaurant"],
                "reviews": count_by_topic["review-restaurant"]}
    deadline = time.monotonic() + 900
    while time.monotonic() < deadline:
        actual = counts(MATRICES)
        if actual and all(actual[signal] >= required for signal, required in expected.items()):
            (RUNTIME / "seed.complete").write_text(json.dumps(expected), encoding="utf-8")
            return
        time.sleep(3)
    raise TimeoutError(f"Consumidores não finalizaram carga: esperado={expected}, atual={counts(MATRICES)}")


def _seed_published() -> bool:
    """An earlier run already loaded the seed into the matrices; replaying it would only repeat event_ids."""
    marker = RUNTIME / "seed.complete"
    if not marker.exists():
        return False
    expected = json.loads(marker.read_text(encoding="utf-8"))
    actual = counts(MATRICES)
    return bool(actual) and all(actual.get(signal, 0) >= required for signal, required in expected.items())


def _live_progress() -> tuple[int, Callable[[int], None]]:
    """Lines of live.jsonl already published, so a restart resumes the replay instead of starting over."""
    path = RUNTIME / "live.progress"
    start = int(path.read_text(encoding="utf-8")) if path.exists() else 0

    def save(number: int) -> None:
        temporary = path.with_suffix(".tmp")
        temporary.write_text(str(number), encoding="utf-8")
        temporary.replace(path)

    return start, save


def _wait_for_champion() -> None:
    while True:
        state = _state()
        champion = state.get("champion")
        state.close()
        if champion:
            return
        time.sleep(5)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    subcommands.add_parser("prepare-yelp")
    replay_command = subcommands.add_parser("replay")
    replay_command.add_argument("split", choices=("seed", "live"))
    subcommands.add_parser("monitor")
    subcommands.add_parser("worker")
    subcommands.add_parser("publish-recommendations")
    subcommands.add_parser("status")
    subcommands.add_parser("sample-user")
    request_command = subcommands.add_parser("request-train")
    request_command.add_argument("--force", action="store_true")
    train_command = subcommands.add_parser("train")
    train_command.add_argument("--force", action="store_true")
    recommend_command = subcommands.add_parser("recommend")
    recommend_command.add_argument("user_id", nargs="?")
    recommend_command.add_argument("--user-id", dest="user_id_option")
    recommend_command.add_argument("--limit", type=int, default=10)
    args = parser.parse_args()
    if args.command == "prepare-yelp":
        sample = prepare(YELP, RUNTIME / "sample")
        LOG.info("Amostra pronta: %d usuários, %d restaurantes, %d reviews iniciais, %d posteriores",
                 len(sample["users"]), len(sample["restaurants"]), sample["seed_reviews"], sample["live_reviews"])
    elif args.command == "replay" and args.split == "seed":
        if _seed_published():
            LOG.info("Carga inicial já está nas matrizes; nada a publicar")
        else:
            result = replay(RUNTIME / "sample" / "seed.jsonl")
            LOG.info("Eventos publicados: %s", result)
            _wait_for_seed(result)
        # Também quando a carga já estava publicada: um ambiente que subiu antes e nunca treinou
        # ficaria sem campeão para sempre. O pedido é idempotente e só sai se ainda não houver modelo.
        _request_first_training()
    elif args.command == "replay":
        path = RUNTIME / "sample" / "live.jsonl"
        start, save = _live_progress()
        with path.open(encoding="utf-8") as source:
            total = sum(1 for _ in source)
        if start >= total:
            LOG.info("Replay posterior já publicou as %d linhas; nada a publicar", total)
            return
        _wait_for_champion()
        if start:
            LOG.info("Retomando o replay posterior na linha %d de %d", start + 1, total)
        result = replay(path, int(os.getenv("LIVE_REPLAY_INTERVAL_MS", "200")), start, save)
        LOG.info("Eventos publicados: %s", result)
    elif args.command == "monitor":
        monitor()
    elif args.command == "worker":
        worker()
    elif args.command == "publish-recommendations":
        recommendation_publisher()
    elif args.command == "train":
        state = _state()
        try:
            train_once(state, f"manual:{_now()}", args.force)
            _drain_ready(state)
        finally:
            state.close()
    elif args.command == "recommend":
        user_id = args.user_id_option or args.user_id
        if not user_id:
            parser.error("Informe o ID com --user-id (IDs Yelp podem começar com '-')")
        state = _state()
        champion = state.get("champion")
        state.close()
        if not champion:
            parser.error("Nenhum modelo foi promovido ainda")
        _tracking()
        ranking = Ensemble(_bundle(champion["run_id"])).recommend(user_id, args.limit)
        print(json.dumps({"user_id": user_id, "run_id": champion["run_id"], "restaurants": ranking}))
    elif args.command == "status":
        state = _state()
        result = {"champion": state.get("champion"), "last_counts": state.get("last_counts"),
                  "current_counts": counts(MATRICES), "pending_request": state.get("pending_request")}
        state.close()
        print(json.dumps(result, indent=2))
    elif args.command == "sample-user":
        manifest = json.loads((RUNTIME / "sample" / "manifest.json").read_text(encoding="utf-8"))
        print(manifest["users"][0])
    elif args.command == "request-train":
        event = {"schema_version": 1, "event_id": f"manual:{_now()}",
                 "type": "recommender.retrain.requested", "requested_at": _now(),
                 "source": "cli", "force": args.force}
        publish(producer(), REQUEST_TOPIC, "ensemble", event)
        LOG.info("Pedido manual publicado em %s", REQUEST_TOPIC)


if __name__ == "__main__":
    main()
