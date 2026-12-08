import pandas as pd
import time
import json
import os
import threading
from kafka import KafkaProducer

matches_path = "Source data/matches.csv"
teams_path = "Source data/teams.csv"
events_path = "Source data/events.csv"

PROGRESS_FILE = "producer_progress.json"


def load_progress():
    if os.path.exists(PROGRESS_FILE):
        with open(PROGRESS_FILE, "r") as file:
            progress = json.load(file)
        return progress["last_completed_match_id"]
    return 0


def save_progress(match_id):
    progress = {"last_completed_match_id": int(match_id)}
    with open(PROGRESS_FILE, "w") as file:
        json.dump(progress, file, indent=4)


def send_teams(producer, teams_path, sorted_df, i, stop_event):
    if stop_event.is_set():
        return False

    df2 = pd.read_csv(teams_path)
    match_id_val = sorted_df.iloc[i]["match_id"]
    target_df2 = df2[df2["match_id"] == match_id_val]

    for _, row in target_df2.iterrows():
        if stop_event.is_set():
            return False

        producer.send("matches_raw", row.to_dict())

    print("Team sent to Kafka")
    print("################# game started!! wait 5 seconds #################")

    return not stop_event.wait(5)


def send_event(producer, events_path, sorted_df, i, stop_event):
    if stop_event.is_set():
        return False

    df3 = pd.read_csv(events_path)
    match_id_val = sorted_df.iloc[i]["match_id"]
    target_df3 = df3[df3["match_id"] == match_id_val]

    for _, row in target_df3.iterrows():
        if stop_event.is_set():
            return False

        producer.send("matches_raw", row.to_dict())
        print("Event sent to Kafka")
        print("################# wait 3 seconds #################")

        if stop_event.wait(3):
            return False

    return True


def send_info(producer, matches_path, teams_path, events_path, stop_event):
    df1 = pd.read_csv(matches_path)

    sorted_df = (
        df1.sort_values(by="match_id", ascending=True)
        .reset_index(drop=True)
    )

    last_completed_match_id = load_progress()

    sorted_df = sorted_df[
        sorted_df["match_id"] > last_completed_match_id
    ].reset_index(drop=True)

    print("Last Completed Match:", last_completed_match_id)
    print("Remaining Matches:", len(sorted_df))

    for i in range(len(sorted_df)):
        if stop_event.is_set():
            break

        match = sorted_df.iloc[i].to_dict()
        match_id_val = sorted_df.iloc[i]["match_id"]

        producer.send("matches_raw", match)
        print("Match sent to Kafka")

        teams_completed = send_teams(
            producer, teams_path, sorted_df, i, stop_event
        )

        if not teams_completed:
            print("Stop requested. Current match was not marked completed.")
            break

        events_completed = send_event(
            producer, events_path, sorted_df, i, stop_event
        )

        if not events_completed:
            print("Stop requested. Current match was not marked completed.")
            break

        # Ensure all messages for this match reached Kafka before saving progress.
        producer.flush()

        save_progress(match_id_val)
        print("Progress Saved:", match_id_val)

        print("################# match ended, wait 10 seconds #################")

        if stop_event.wait(10):
            break

    if stop_event.is_set():
        print("Producer stopped safely.")
    else:
        print("All remaining Matches sent successfully!")


def run_producer(stop_event):
    producer = None

    try:
        producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )

        send_info(
            producer,
            matches_path,
            teams_path,
            events_path,
            stop_event
        )

    finally:
        if producer is not None:
            print("Flushing remaining Kafka messages...")
            producer.flush()
            producer.close()
            print("Producer connection closed.")


if __name__ == "__main__":
    run_producer(threading.Event())