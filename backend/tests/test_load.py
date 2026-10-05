from tastematch_api.contracts import KINDS_BY_TOPIC
from tastematch_api.routes.load import LoadGenerator


def test_load_publishes_valid_events_from_yelp_profiles_until_stopped(client, publisher, eventually):
    client.app.state.load_generator = LoadGenerator(client.app.state.engine, publisher, events_per_second=200)

    started = client.post("/api/admin/load")

    assert started.status_code == 202 and started.json()["running"] is True
    assert eventually(lambda: client.get("/api/admin/load").json()["published"] >= 20)
    stopped = client.delete("/api/admin/load").json()
    assert stopped["running"] is False and stopped["failed"] == 0
    assert stopped["published"] == len(publisher.sent)
    for topic, key, payload in publisher.sent:
        event = KINDS_BY_TOPIC[topic].model.model_validate(payload)
        assert key == event.user_id and event.user_id in {"yelp-a", "yelp-b"}
        assert event.restaurant_id in {"r-pizza", "r-sushi"} and ":load-" in event.event_id
    assert eventually(lambda: sum(client.get("/api/dashboard").json()["totals"].values()) == len(publisher.sent))


def test_load_counts_failures_while_kafka_is_down(client, publisher, eventually):
    client.app.state.load_generator = LoadGenerator(client.app.state.engine, publisher, events_per_second=200)
    publisher.down = True

    client.post("/api/admin/load")

    status = eventually(lambda: (body := client.get("/api/admin/load").json())["failed"] >= 5 and body)
    client.delete("/api/admin/load")
    assert status["published"] == 0 and status["last_error"] == "brokers fora do ar"


def test_load_stops_by_itself_after_the_time_limit(client, publisher, eventually):
    client.app.state.load_generator = LoadGenerator(client.app.state.engine, publisher, events_per_second=200,
                                                    max_seconds=0.2)

    client.post("/api/admin/load")

    status = eventually(lambda: not (body := client.get("/api/admin/load").json())["running"] and body)
    assert status["published"] > 0 and status["elapsed_s"] < 1


def test_starting_twice_keeps_one_run(client, publisher):
    client.app.state.load_generator = LoadGenerator(client.app.state.engine, publisher, events_per_second=1)

    first = client.post("/api/admin/load").json()
    second = client.post("/api/admin/load").json()
    client.delete("/api/admin/load")

    assert first["started_at"] == second["started_at"]


def test_load_is_idle_by_default(client):
    assert client.get("/api/admin/load").json() == {
        "running": False, "events_per_second": 20, "max_seconds": 600, "published": 0, "failed": 0,
        "started_at": None, "elapsed_s": 0.0, "last_error": None,
    }
