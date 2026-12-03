"""Minimal NGSI-LD client for Orion-LD, with the workarounds for the findings of the federation demo.

Used by the Context Source Registry itself (reconciler, backfill) and re-exported to the demo's mock
blocks and tools (cognets_sim.ngsild), so that everything talks to the brokers the same way.

Every request carries the swarm's @context as a Link header, so every broker
expands the same short names to the same URIs.
"""

import datetime
import json
import time
import uuid

import requests

ENTITIES = "/ngsi-ld/v1/entities"
UPSERT = "/ngsi-ld/v1/entityOperations/upsert"
SUBSCRIPTIONS = "/ngsi-ld/v1/subscriptions"
REGISTRATIONS = "/ngsi-ld/v1/csourceRegistrations"
NOTIFY = "/ngsi-ld/ex/v1/notify"  # Orion-LD extension: a Notification in, a batch upsert of its "data" out


class BrokerError(Exception):
    def __init__(self, broker, msg, status=None):
        super().__init__(f"{broker}: {msg}")
        self.status = status


def now_iso():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_iso(ts):
    return datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))


def age_s(ts):
    if not ts:
        return None
    return (datetime.datetime.now(datetime.timezone.utc) - parse_iso(ts)).total_seconds()


def prop(value, observed_at=None):
    p = {"type": "Property", "value": value}
    if observed_at:
        p["observedAt"] = observed_at
    return p


def rel(obj):
    return {"type": "Relationship", "object": obj}


def val(entity, attr, default=None):
    """Read an attribute value from a normalized or a keyValues entity."""
    if entity is None or attr not in entity:
        return default
    a = entity[attr]
    if isinstance(a, list):  # multi-attribute; take the first instance
        a = a[0] if a else None
    if isinstance(a, dict) and a.get("type") in ("Property", "Relationship", "GeoProperty", "LanguageProperty"):
        return a.get("value", a.get("object", default))
    return a


def simplify(entity):
    """Normalized -> keyValues, client side (see finding F-A: options=keyValues is unreliable on federated merges)."""
    out = {"id": entity.get("id"), "type": entity.get("type")}
    for k, v in entity.items():
        if k not in ("id", "type", "@context"):
            out[k] = val(entity, k)
    return out


class Broker:
    def __init__(self, name, url, context_url, timeout=(1.0, 3.0)):
        self.name = name
        self.url = url.rstrip("/")
        self.context_url = context_url
        self.timeout = timeout
        self.session = requests.Session()

    # -- plumbing ------------------------------------------------------------------------------

    def _headers(self, body):
        h = {"Link": f'<{self.context_url}>; rel="http://www.w3.org/ns/json-ld#context"; type="application/ld+json"',
             "Accept": "application/json"}
        if body is not None:
            h["Content-Type"] = "application/json"
        return h

    def request(self, method, path, body=None, params=None, timeout=None):
        headers = self._headers(body)
        if method != "GET":
            # Orion-LD sends the notifications a write triggers on that request's connection
            # thread, after the response, waiting up to ~5 s for each receiver (hard-coded).
            # A keep-alive client would queue its NEXT request behind that wait whenever a copy
            # target hangs (finding F-K). Closing write connections keeps writers unaffected.
            headers["Connection"] = "close"
        try:
            return self.session.request(method, self.url + path, headers=headers,
                                        data=None if body is None else json.dumps(body),
                                        params=params, timeout=timeout or self.timeout)
        except requests.RequestException as e:
            raise BrokerError(self.name, f"unreachable ({e.__class__.__name__})") from None

    def _check(self, r, *ok):
        if r.status_code not in ok:
            raise BrokerError(self.name, f"HTTP {r.status_code}: {r.text[:300]}", r.status_code)
        return r

    def alive(self, timeout=(0.5, 0.8)):
        try:
            return self.request("GET", "/ngsi-ld/ex/v1/version", timeout=timeout).status_code == 200
        except BrokerError:
            return False

    # -- entities ------------------------------------------------------------------------------

    def upsert(self, entities, timeout=None):
        """Batch upsert in 'update' mode (merge attributes). Raises on any per-entity error."""
        r = self.request("POST", UPSERT, body=entities, params={"options": "update"}, timeout=timeout)
        self._check(r, 201, 204, 207)
        if r.status_code == 207:
            errors = r.json().get("errors", [])
            if errors:
                raise BrokerError(self.name, f"upsert errors: {errors}", 207)

    def get_entity(self, entity_id, local=False, timeout=None):
        params = {"local": "true"} if local else None
        r = self.request("GET", f"{ENTITIES}/{entity_id}", params=params, timeout=timeout)
        if r.status_code == 404:
            return None
        return self._check(r, 200).json()

    def query(self, types, local=False, q=None, limit=1000, timeout=None):
        """GET /entities?type=A,B,... - federated unless local=True. Always normalized."""
        params = {"type": ",".join(types) if isinstance(types, (list, tuple)) else types, "limit": str(limit)}
        if local:
            params["local"] = "true"
        if q:
            params["q"] = q
        r = self.request("GET", ENTITIES, params=params, timeout=timeout)
        return self._check(r, 200).json()

    def query_each(self, types, local=False, q=None, timeout=None):
        """One request per type, results concatenated.

        Use this for FEDERATED queries: Orion-LD forwards only one of the requested types
        per registration, so GET /entities?type=A,B through a registration that covers both
        A and B returns only one of them (finding F-J).
        """
        out = []
        for t in types:
            out += self.query([t], local=local, q=q, timeout=timeout)
        return out

    def delete_entity(self, entity_id, local=True):
        params = {"local": "true"} if local else None
        r = self.request("DELETE", f"{ENTITIES}/{entity_id}", params=params)
        self._check(r, 204, 404)

    def push_notification(self, entities, subscription_id="urn:ngsi-ld:Subscription:cognets:backfill"):
        """Deliver entities exactly as a copy subscription would: through Orion-LD's /ngsi-ld/ex/v1/notify."""
        for i in range(0, len(entities), 50):
            body = {"id": f"urn:ngsi-ld:Notification:{uuid.uuid4()}", "type": "Notification",
                    "subscriptionId": subscription_id, "notifiedAt": now_iso(), "data": entities[i:i + 50]}
            r = self.request("POST", NOTIFY, body=body)
            self._check(r, 200, 201, 204, 207)

    # -- subscriptions and registrations --------------------------------------------------------

    def list_subscriptions(self, prefix=""):
        r = self._check(self.request("GET", SUBSCRIPTIONS, params={"limit": "1000"}), 200)
        return [s for s in r.json() if s.get("id", "").startswith(prefix)]

    def get_subscription(self, sub_id):
        r = self.request("GET", f"{SUBSCRIPTIONS}/{sub_id}")
        return None if r.status_code == 404 else self._check(r, 200).json()

    def create_subscription(self, sub):
        r = self.request("POST", SUBSCRIPTIONS, body=sub)
        return self._check(r, 201, 409).status_code == 201

    def delete_subscription(self, sub_id):
        self._check(self.request("DELETE", f"{SUBSCRIPTIONS}/{sub_id}"), 204, 404)

    def patch_subscription(self, sub_id, body):
        self._check(self.request("PATCH", f"{SUBSCRIPTIONS}/{sub_id}", body=body), 204)

    def patch_registration(self, reg_id, body):
        self._check(self.request("PATCH", f"{REGISTRATIONS}/{reg_id}", body=body), 204)

    def uptime_s(self, timeout=(0.4, 0.6)):
        """Seconds since the broker process started (legacy GET /version), None if it does not answer.

        A value lower than expected means the broker was restarted (e.g. after a crash, finding F-N).
        """
        try:
            up = self.session.get(self.url + "/version", timeout=timeout).json()["uptime"]  # "0 d, 1 h, 2 m, 3 s"
        except (requests.RequestException, ValueError, KeyError):
            return None
        parts = {unit: value for value, unit in (p.split() for p in up.split(","))}
        return int(parts.get("d", 0)) * 86400 + int(parts.get("h", 0)) * 3600 + int(parts.get("m", 0)) * 60 + int(parts.get("s", 0))

    def list_registrations(self, prefix=""):
        r = self._check(self.request("GET", REGISTRATIONS, params={"limit": "1000"}), 200)
        return [g for g in r.json() if g.get("id", "").startswith(prefix)]

    def create_registration(self, reg):
        r = self.request("POST", REGISTRATIONS, body=reg)
        return self._check(r, 201, 409).status_code == 201

    def delete_registration(self, reg_id):
        self._check(self.request("DELETE", f"{REGISTRATIONS}/{reg_id}"), 204, 404)


def timed(fn, *args, **kwargs):
    """Run fn and return (result_or_exception, seconds)."""
    t0 = time.monotonic()
    try:
        res = fn(*args, **kwargs)
    except Exception as e:  # noqa: BLE001 - we report whatever happened
        res = e
    return res, time.monotonic() - t0
