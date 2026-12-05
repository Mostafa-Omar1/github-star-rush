#!/usr/bin/env python3
"""Creates the NiFi flow for project 9 through the NiFi REST API (standard library only).

Run once against a local, empty NiFi:  python3 nifi/build_flow.py
Processors are created stopped; start the process group from the canvas.
"""
import json
import os
import time
import urllib.request

API = os.getenv("NIFI_API", "http://localhost:8080/nifi-api")
BROKERS = os.getenv("NIFI_KAFKA_BROKERS", "kafka:19092")
FIELDS = "event_id,event_type,repo,is_star,is_bot,created_at"


def call(method, path, body=None):
    request = urllib.request.Request(
        API + path, method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)


def new(component):
    return {"revision": {"version": 0}, "component": component}


def property_names(descriptors, wanted):
    """Maps the labels shown in the UI to the internal property names."""
    by_label = {d["displayName"]: name for name, d in descriptors.items()}
    return {by_label.get(label, label): value for label, value in wanted.items()}


def service(group, type_name, name, properties):
    types = call("GET", "/flow/controller-service-types")["controllerServiceTypes"]
    found = next(t for t in types if t["type"].endswith("." + type_name))
    entity = call("POST", f"/process-groups/{group}/controller-services",
                  new({"type": found["type"], "bundle": found["bundle"], "name": name}))
    component = entity["component"]
    entity = call("PUT", f"/controller-services/{entity['id']}", {
        "revision": entity["revision"],
        "component": {"id": entity["id"],
                      "properties": property_names(component["descriptors"], properties)}})
    return entity["id"]


def enable(service_id):
    for _ in range(30):
        entity = call("GET", f"/controller-services/{service_id}")
        if entity["component"]["validationStatus"] == "VALID":
            break
        time.sleep(1)
    call("PUT", f"/controller-services/{service_id}/run-status",
         {"revision": entity["revision"], "state": "ENABLED"})


class Flow:
    def __init__(self, group):
        self.group = group
        self.types = call("GET", "/flow/processor-types")["processorTypes"]
        self.processors = {}

    def add(self, name, type_name, x, y, properties, schedule=None):
        found = next(t for t in self.types if t["type"].endswith("." + type_name))
        entity = call("POST", f"/process-groups/{self.group}/processors", new({
            "type": found["type"], "bundle": found["bundle"], "name": name,
            "position": {"x": x, "y": y}}))
        config = {"properties": property_names(
            entity["component"]["config"]["descriptors"], properties)}
        if schedule:
            config["schedulingPeriod"] = schedule
        entity = call("PUT", f"/processors/{entity['id']}", {
            "revision": entity["revision"],
            "component": {"id": entity["id"], "config": config}})
        self.processors[name] = entity["id"]

    def connect(self, source, relationships, target):
        end = lambda n: {"id": self.processors[n], "groupId": self.group, "type": "PROCESSOR"}
        call("POST", f"/process-groups/{self.group}/connections", new({
            "source": end(source), "destination": end(target),
            "selectedRelationships": relationships}))

    def terminate_unused(self):
        connections = call("GET", f"/process-groups/{self.group}/connections")["connections"]
        for processor_id in self.processors.values():
            entity = call("GET", f"/processors/{processor_id}")
            used = {r for c in connections if c["component"]["source"]["id"] == processor_id
                    for r in c["component"]["selectedRelationships"]}
            unused = [r["name"] for r in entity["component"]["relationships"]
                      if r["name"] not in used]
            call("PUT", f"/processors/{processor_id}", {
                "revision": entity["revision"],
                "component": {"id": processor_id,
                              "config": {"autoTerminatedRelationships": unused}}})


def main():
    root = call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
    group = call("POST", f"/process-groups/{root}/process-groups", new({
        "name": "GitHub Star Rush and Bot Share", "position": {"x": 0, "y": 0}}))["id"]

    server = service(group, "DistributedMapCacheServer", "Dedup cache server", {"Port": "4557"})
    client = service(group, "DistributedMapCacheClientService", "Dedup cache client",
                     {"Server Hostname": "localhost", "Server Port": "4557"})
    enable(server)
    enable(client)

    flow = Flow(group)
    # 90 s keeps us under the unauthenticated limit of 60 requests per hour.
    flow.add("Poll GitHub events", "InvokeHTTP", 0, 0, {
        "HTTP Method": "GET",
        "HTTP URL": "https://api.github.com/events?per_page=100",
        "Accept": "application/vnd.github+json",
        "User-Agent": "nifi-star-rush-student-project",
    }, schedule="90 sec")
    # Fallback: drop saved responses into ./fallback and start this one instead.
    flow.add("Fallback saved response", "GetFile", 450, 0, {
        "Input Directory": "/data/fallback",
        "File Filter": r".*\.json",
        "Keep Source File": "true",
    }, schedule="90 sec")
    flow.add("Split events", "SplitJson", 0, 200, {"JsonPath Expression": "$[*]"})
    flow.add("Extract fields", "EvaluateJsonPath", 0, 400, {
        "Destination": "flowfile-attribute",
        "event_id": "$.id",
        "event_type": "$.type",
        "repo": "$.repo.name",
        "actor_login": "$.actor.login",
        "created_at": "$.created_at",
    })
    flow.add("Drop duplicates", "DetectDuplicate", 0, 600, {
        "Cache Entry Identifier": "${event_id}",
        "Distributed Cache Service": client,
        "Age Off Duration": "1 hours",
    })
    # Own rule: DeleteEvent is branch/tag cleanup, not interest in a repository.
    flow.add("Team filter", "RouteOnAttribute", 0, 800, {
        "keep": "${event_id:isEmpty():not():and(${repo:isEmpty():not()})"
                ":and(${event_type:equals('DeleteEvent'):not()})}",
    })
    flow.add("Count duplicates", "UpdateCounter", 450, 600,
             {"Counter Name": "dropped_duplicate", "Delta": "1"})
    flow.add("Count filtered out", "UpdateCounter", 450, 800,
             {"Counter Name": "dropped_by_team_rule", "Delta": "1"})
    flow.add("Count kept", "UpdateCounter", 0, 1000, {"Counter Name": "kept", "Delta": "1"})
    flow.add("Split stars", "RouteOnAttribute", 0, 1200,
             {"star": "${event_type:equals('WatchEvent')}"})
    flow.add("Mark star", "UpdateAttribute", -250, 1400, {"is_star": "true"})
    flow.add("Mark other", "UpdateAttribute", 250, 1400, {"is_star": "false"})
    flow.add("Flag bots", "RouteOnAttribute", 0, 1600,
             {"bot": "${actor_login:toLower():endsWith('[bot]')}"})
    flow.add("Mark bot", "UpdateAttribute", -250, 1800, {"is_bot": "true"})
    flow.add("Mark human", "UpdateAttribute", 250, 1800, {"is_bot": "false"})
    # Only these attributes go to Kafka: the actor login is left behind.
    flow.add("Build record", "AttributesToJSON", 0, 2000,
             {"Attributes List": FIELDS, "Destination": "flowfile-content"})
    flow.add("Publish to github-stars", "PublishKafka_2_6", 0, 2200, {
        "Kafka Brokers": BROKERS,
        "Topic Name": "github-stars",
        "Delivery Guarantee": "all",
        "Use Transactions": "false",
        # If Kafka cannot take a record, keep it queued and retry instead of dropping it.
        "Failure Strategy": "Rollback",
    })

    flow.connect("Poll GitHub events", ["Response"], "Split events")
    flow.connect("Fallback saved response", ["success"], "Split events")
    flow.connect("Split events", ["split"], "Extract fields")
    flow.connect("Extract fields", ["matched"], "Drop duplicates")
    flow.connect("Drop duplicates", ["non-duplicate"], "Team filter")
    flow.connect("Drop duplicates", ["duplicate"], "Count duplicates")
    flow.connect("Team filter", ["keep"], "Count kept")
    flow.connect("Team filter", ["unmatched"], "Count filtered out")
    flow.connect("Count kept", ["success"], "Split stars")
    flow.connect("Split stars", ["star"], "Mark star")
    flow.connect("Split stars", ["unmatched"], "Mark other")
    flow.connect("Mark star", ["success"], "Flag bots")
    flow.connect("Mark other", ["success"], "Flag bots")
    flow.connect("Flag bots", ["bot"], "Mark bot")
    flow.connect("Flag bots", ["unmatched"], "Mark human")
    flow.connect("Mark bot", ["success"], "Build record")
    flow.connect("Mark human", ["success"], "Build record")
    flow.connect("Build record", ["success"], "Publish to github-stars")
    flow.terminate_unused()
    print("Flow created. Open http://localhost:8080/nifi")


if __name__ == "__main__":
    main()
