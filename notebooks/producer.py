import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


DATA_DIR = Path(__file__).resolve().parent / "data"

CITIES = [
    ("Casablanca", "CAS", "GHT-Atlantique", 33.5731, -7.5898),
    ("Rabat", "RAB", "GHT-Atlantique", 34.0209, -6.8416),
    ("Marrakech", "MAR", "GHT-Sud", 31.6295, -7.9811),
    ("Tanger", "TAN", "GHT-Nord", 35.7595, -5.8340),
]

FACILITY_TYPES = (
    ["CHU"] + ["HOPITAL_REGIONAL"] * 3
    + ["CLINIQUE"] * 3 + ["CENTRE_SANTE"] * 3
)

DEPARTMENTS = ["Traumatologie", "Cardiologie", "Pédiatrie", "Médecine générale"]


def make_facilities(rng):
    facilities = []

    for city, city_code, group, latitude, longitude in CITIES:
        for number, facility_type in enumerate(FACILITY_TYPES, start=1):
            facilities.append({
                "facility_id": f"F-{len(facilities) + 1:03d}",
                "name": f"{city} - {facility_type} {number:02d}",
                "city": city,
                "hospital_group": group,
                "type": facility_type,
                "beds": rng.randint(20, 450),
                "latitude": round(latitude + rng.uniform(-0.05, 0.05), 6),
                "longitude": round(longitude + rng.uniform(-0.05, 0.05), 6),
                "city_code": city_code,
            })

    return facilities


def make_visit(visit_number, facilities, rng):
    facility = rng.choice(facilities)
    priority = rng.randint(1, 5)
    wait_minutes = rng.randint(5, 90)
    arrival = datetime(2026, 11, 15, tzinfo=timezone.utc) + timedelta(
        seconds=rng.randrange(7 * 24 * 3600)
    )
    transfer_to = None

    if rng.random() < 0.12:
        destinations = [
            other for other in facilities
            if other["facility_id"] != facility["facility_id"]
            and (
                other["hospital_group"] == facility["hospital_group"]
                or other["type"] == "CHU"
            )
        ]
        transfer_to = rng.choice(destinations)["facility_id"]

    common = {
        "visit_id": f"V-{visit_number:07d}",
        "patient_id": f"P-{rng.randint(1, 8_000):05d}",
        "facility_id": facility["facility_id"],
        "city": facility["city"],
        "department": rng.choice(DEPARTMENTS),
    }

    timeline = [
        ("ARRIVED", 0),
        ("TRIAGED", rng.randint(1, min(5, wait_minutes))),
        ("CARE_STARTED", wait_minutes),
        ("TRANSFERRED" if transfer_to else "DISCHARGED",
         wait_minutes + rng.randint(15, 180)),
    ]

    return [
        {
            **common,
            "status": status,
            "priority": None if status == "ARRIVED" else priority,
            "wait_minutes": wait_minutes if status == "CARE_STARTED" else None,
            "desk_id": (
                f"T-{facility['city_code']}-{rng.randint(1, 5):02d}"
                if status == "TRIAGED" else None
            ),
            "transfer_to": transfer_to if status == "TRANSFERRED" else None,
            "event_time": (
                (arrival + timedelta(minutes=minutes))
                .strftime("%Y-%m-%dT%H:%M:%SZ")
            ),
        }
        for status, minutes in timeline
    ]


def write_jsonl(path, rows):
    with path.open("w", encoding="utf-8") as output:
        for row in rows:
            output.write(json.dumps(row, ensure_ascii=False) + "\n")

def parse_event_time(event):
    return datetime.strptime(event["event_time"], "%Y-%m-%dT%H:%M:%SZ")


def replay_with_late_events(events, late_ratio, max_delay_minutes, rng):
    """Rejoue les événements dans l'ordre de event_time, mais retient environ
    late_ratio d'entre eux pour les émettre plus tard (retard de 1 à
    max_delay_minutes en temps d'événement), comme une tablette de triage
    hors réseau qui renvoie ses messages en différé."""
    import heapq

    delayed = []
    sequence = 0

    for event in events:
        current = parse_event_time(event)

        while delayed and delayed[0][0] <= current:
            _, _, late_event, delay = heapq.heappop(delayed)
            yield late_event, delay

        if rng.random() < late_ratio:
            delay = rng.randint(1, max_delay_minutes)
            release = current + timedelta(minutes=delay)
            heapq.heappush(delayed, (release, sequence, event, delay))
            sequence += 1
        else:
            yield event, 0

    while delayed:
        _, _, late_event, delay = heapq.heappop(delayed)
        yield late_event, delay


def publish_history(rate, limit, late_ratio, max_delay_minutes, seed, topic):
    from time import monotonic, sleep
    from kafka import KafkaProducer

    history_path = DATA_DIR / "urgences_history.jsonl"

    if not history_path.is_file():
        raise FileNotFoundError(
            f"{history_path} est introuvable. Lance d'abord le mode file."
        )

    producer = KafkaProducer(
        bootstrap_servers=["kafka:9092"],
        acks="all",
        enable_idempotence=True,
        value_serializer=lambda event: json.dumps(
            event, ensure_ascii=False
        ).encode("utf-8"),
    )

    rng = random.Random(seed)
    sent = 0
    late_sent = 0
    pending = []
    start = monotonic()

    def read_events():
        with history_path.open(encoding="utf-8") as source:
            for line in source:
                yield json.loads(line)

    try:
        stream = replay_with_late_events(
            read_events(), late_ratio, max_delay_minutes, rng
        )
        for event, delay in stream:
            if limit is not None and sent >= limit:
                break

            wait = start + sent / rate - monotonic()
            if wait > 0:
                sleep(wait)

            future = producer.send(
                topic,
                key=event["visit_id"].encode("utf-8"),
                value=event,
            )
            pending.append(future)
            sent += 1

            if delay:
                late_sent += 1
                print(
                    f"[RETARD] {event['visit_id']} {event['status']} "
                    f"event_time={event['event_time']} émis avec "
                    f"{delay} min de retard",
                    flush=True,
                )

            if len(pending) == rate:
                for message in pending:
                    message.get(timeout=120)
                pending.clear()
                if sent % (rate * 30) == 0:
                    print(f"{sent} événements envoyés", flush=True)

        for message in pending:
            message.get(timeout=120)
    finally:
        producer.close(timeout=30)

    print(f"{sent} événements confirmés par Kafka sur le topic {topic}")
    print(f"dont {late_sent} émis en retard ({late_sent / max(sent, 1):.1%})")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["file", "kafka"], required=True)
    parser.add_argument("--n", type=int, default=50_000)
    parser.add_argument("--rate", type=int, default=20)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--late-ratio", type=float, default=0.05)
    parser.add_argument("--max-delay", type=int, default=15,
                        help="retard maximal en minutes (temps d'événement)")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--topic", default="urgences")
    args = parser.parse_args()

    if args.mode == "kafka":
        if args.rate < 1:
            parser.error("--rate doit être au moins égal à 1")
        if args.limit is not None and args.limit < 1:
            parser.error("--limit doit être au moins égal à 1")
        if not 0 <= args.late_ratio < 1:
            parser.error("--late-ratio doit être compris entre 0 et 1")
        publish_history(
            args.rate, args.limit, args.late_ratio, args.max_delay, args.seed,
            args.topic,
        )
        return

    if args.n < 4:
        parser.error("--n doit être au moins égal à 4")

    rng = random.Random(42)
    facilities = make_facilities(rng)
    visit_count = (args.n - round(args.n * 0.02)) // 4
    events = [
        event
        for visit_number in range(1, visit_count + 1)
        for event in make_visit(visit_number, facilities, rng)
    ]
    duplicate_count = args.n - len(events)
    events.extend(rng.choices(events, k=duplicate_count))
    events.sort(key=lambda event: event["event_time"])

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    write_jsonl(
        DATA_DIR / "facilities.json",
        (
            {key: value for key, value in facility.items() if key != "city_code"}
            for facility in facilities
        ),
    )
    write_jsonl(DATA_DIR / "urgences_history.jsonl", events)

    print(f"Établissements : {len(facilities)}")
    print(f"Passages uniques : {visit_count}")
    print(f"Événements : {len(events)}")
    print(f"Doublons injectés : {duplicate_count}")
    print(f"Fichiers enregistrés dans : {DATA_DIR}")


if __name__ == "__main__":
    main()