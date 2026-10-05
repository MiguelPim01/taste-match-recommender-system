"""Load test: a background thread that publishes interactions from random Yelp profiles at a steady rate."""

from __future__ import annotations

import logging
import random
import threading
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from tastematch_api.contracts import COMMENT, REVIEW, VIEW, EventKind, InteractionEvent, utc_now
from tastematch_api.kafka.producer import Publisher, PublishError
from tastematch_api.store import Restaurant, User


LOG = logging.getLogger(__name__)
router = APIRouter(prefix="/api/admin/load", tags=["painel"])

EVENTS_PER_SECOND = 20
# A forgotten tab would otherwise fill the topics for hours.
MAX_SECONDS = 600
KIND_WEIGHTS = {VIEW: 5, REVIEW: 3, COMMENT: 2}
STAR_WEIGHTS = {1: 1, 2: 1, 3: 2, 4: 3, 5: 3}
# English on purpose: training scores comments with VADER, which only reads English.
COMMENTS = [
    "Great food and friendly staff, will come back!",
    "Delicious and fresh, totally worth the visit.",
    "Decent place, nothing special but fine for a quick meal.",
    "Service was slow and the food arrived cold.",
    "Terrible experience, overpriced and bland.",
]


class LoadStatus(BaseModel):
    running: bool
    events_per_second: int
    max_seconds: float
    published: int
    failed: int
    started_at: str | None
    elapsed_s: float
    last_error: str | None


class LoadGenerator:
    """Publishes through the same Publisher as the app's requests, so each event goes through Kafka and the
    consumers like a real one. The event_id carries "load-" to tell synthetic events apart in the topics."""

    def __init__(self, engine: Engine, publisher: Publisher, events_per_second: int = EVENTS_PER_SECOND,
                 max_seconds: float = MAX_SECONDS):
        self._engine = engine
        self._publisher = publisher
        self._rate = events_per_second
        self._max_seconds = max_seconds
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._published = self._failed = 0
        self._started_at: str | None = None
        self._started = self._finished = 0.0
        self._last_error: str | None = None

    def start(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            with Session(self._engine) as session:
                users = list(session.scalars(select(User.id).where(User.origin == "yelp")))
                restaurants = list(session.scalars(select(Restaurant.id)))
            if not users or not restaurants:
                raise LookupError("Sem perfis do Yelp ou sem restaurantes no catálogo")
            self._published = self._failed = 0
            self._last_error = None
            self._started_at, self._started, self._finished = utc_now(), time.monotonic(), 0.0
            self._stop = threading.Event()
            self._thread = threading.Thread(target=self._run, args=(self._stop, users, restaurants),
                                            name="load-generator", daemon=True)
            self._thread.start()
        LOG.info("Carga iniciada: %d eventos por segundo em %d perfis e %d restaurantes",
                 self._rate, len(users), len(restaurants))

    def stop(self) -> None:
        with self._lock:
            thread = self._thread
            self._stop.set()
        if thread:
            thread.join(timeout=30)

    def status(self) -> LoadStatus:
        with self._lock:
            running = bool(self._thread and self._thread.is_alive())
            end = time.monotonic() if running else self._finished
            return LoadStatus(running=running, events_per_second=self._rate, max_seconds=self._max_seconds,
                              published=self._published, failed=self._failed, started_at=self._started_at,
                              elapsed_s=round(max(0.0, end - self._started), 1) if self._started_at else 0.0,
                              last_error=self._last_error)

    def _run(self, stop: threading.Event, users: list[str], restaurants: list[str]) -> None:
        """Each event has its due time; after a stall (Kafka slow or down) the schedule restarts instead of
        publishing the backlog in a burst."""
        begin, sent = time.monotonic(), 0
        while time.monotonic() - self._started < self._max_seconds:
            due = begin + sent / self._rate
            if stop.wait(max(0.0, due - time.monotonic())):
                break
            if time.monotonic() - due > 1:
                begin, sent = time.monotonic(), 0
            kind, event = _random_event(random.choice(users), random.choice(restaurants))
            try:
                self._publisher.publish(kind.topic, event.user_id, event.model_dump())
                with self._lock:
                    self._published += 1
            except PublishError as error:
                with self._lock:
                    self._failed += 1
                    self._last_error = str(error)
            sent += 1
        with self._lock:
            self._finished = time.monotonic()
        LOG.info("Carga encerrada: %d publicados, %d falharam", self._published, self._failed)


def _random_event(user_id: str, restaurant_id: str) -> tuple[EventKind, InteractionEvent]:
    kind = random.choices(list(KIND_WEIGHTS), weights=list(KIND_WEIGHTS.values()))[0]
    key = f"load-{uuid4().hex}"
    if kind is REVIEW:
        stars = random.choices(list(STAR_WEIGHTS), weights=list(STAR_WEIGHTS.values()))[0]
        return kind, kind.build(user_id, restaurant_id, key, stars=stars)
    if kind is COMMENT:
        return kind, kind.build(user_id, restaurant_id, key, text=random.choice(COMMENTS))
    return kind, kind.build(user_id, restaurant_id, key)


def _generator(request: Request) -> LoadGenerator:
    return request.app.state.load_generator


@router.get("")
def load_status(request: Request) -> LoadStatus:
    return _generator(request).status()


@router.post("", status_code=202)
def start_load(request: Request) -> LoadStatus:
    """Test tool: interactions from random Yelp profiles on random restaurants, until stopped or MAX_SECONDS."""
    generator = _generator(request)
    try:
        generator.start()
    except LookupError as error:
        raise HTTPException(409, str(error)) from error
    return generator.status()


@router.delete("")
def stop_load(request: Request) -> LoadStatus:
    generator = _generator(request)
    generator.stop()
    return generator.status()
