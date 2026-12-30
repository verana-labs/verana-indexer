"""Edits the committed chain recordings from the shape of verana-node 8c248077 to the shape of 463be6d0.

Run: python3 -I test/fixtures/recordings/upgrade.py
Standard library only. Deterministic and idempotent: a file is rewritten only when its content changes.
"""

import base64
import collections
import copy
import datetime
import gzip
import hashlib
import io
import json
import pathlib
import re
import sys

FIXTURES = pathlib.Path(__file__).resolve().parent.parent
RECORDINGS = FIXTURES / "recordings"
V5 = FIXTURES / "v5"
BATCH = FIXTURES / "core" / "batch"

SETS = ["m0", "m2", "m3a", "m3b", "m4", "m5a1", "m5a2", "m5b", "m6", "m7", "m8", "m9"]
V5_FILES = ["seg1-cut.jsonl.gz", "seg1-gap.jsonl.gz", "seg2.jsonl.gz"]
VPR_ID = "vna-idx5-1"
VS_DEFAULTS = {"vs_max_published_credentials": "16", "vs_max_document_size": "1048576"}
CREATION_EVENTS = ("create_corporation", "create_ecosystem", "register_verifiable_service")
GENESIS_PAIR_MIN_INTERVAL = "1s"

notes = collections.Counter()


# ---- protobuf wire format ----


def read_varint(buf, i):
    value = shift = 0
    while True:
        byte = buf[i]
        i += 1
        value |= (byte & 127) << shift
        shift += 7
        if byte < 128:
            return value, i


def varint(value):
    out = bytearray()
    while value > 127:
        out.append(value & 127 | 128)
        value >>= 7
    out.append(value)
    return bytes(out)


def parse(buf):
    """[(number, wire type, value)] in the order of the wire."""
    out, i = [], 0
    while i < len(buf):
        key, i = read_varint(buf, i)
        number, wire = key >> 3, key & 7
        if wire == 0:
            value, i = read_varint(buf, i)
        elif wire == 2:
            size, i = read_varint(buf, i)
            value, i = buf[i : i + size], i + size
        elif wire in (1, 5):
            size = 8 if wire == 1 else 4
            value, i = buf[i : i + size], i + size
        else:
            raise ValueError(f"wire type {wire}")
        out.append((number, wire, value))
    return out


def build(fields):
    out = bytearray()
    for number, wire, value in fields:
        out += varint(number << 3 | wire)
        if wire == 0:
            out += varint(value)
        elif wire == 2:
            out += varint(len(value)) + value
        else:
            out += value
    return bytes(out)


def first(fields, number, default=None):
    return next((v for n, _, v in fields if n == number), default)


# ---- messages inside transactions and proposals ----


def upgrade_vs_params_msg(body):
    """(type url, bytes) of a vs MsgUpdateParams as the new node takes it."""
    fields = parse(body)
    keys = [v.decode() for n, _, v in fields if n == 3]
    params = parse(first(fields, 2, b""))
    if "ecosystem_creation_deposit" in keys:
        if len(keys) != 1:
            raise ValueError("a vs update naming keys of two modules")
        value = first(params, 2, 0)
        inner = [(1, 0, value)] if value else []
        out = [(1, 2, first(fields, 1)), (2, 2, build(inner)), (3, 2, b"ecosystem_creation_fee")]
        return "/verana.ec.v1.MsgUpdateParams", build(out)
    if "vs_account_fee_period" in keys:
        raise ValueError("no recording names vs_account_fee_period")
    params = [f for f in params if f[0] not in (2, 4)]
    out = []
    for n, w, v in fields:
        if n == 2:
            v = build(params)
        elif n == 3 and v == b"vs_registration_deposit":
            v = b"vs_creation_fee"
        out.append((n, w, v))
    return "/verana.vs.v1.MsgUpdateParams", build(out)


def upgrade_any(any_bytes, scales, pairs):
    fields = parse(any_bytes)
    url = first(fields, 1).decode()
    body = first(fields, 2, b"")
    new_url, new_body = url, body
    if url == "/verana.vs.v1.MsgUpdateParams":
        new_url, new_body = upgrade_vs_params_msg(body)
    elif url == "/verana.xr.v1.MsgGrantExchangeRateAuthorization":
        msg = parse(body)
        if str(first(msg, 2, 0)) in pairs and not first(msg, 5):
            interval = (5, 2, build([(1, 0, duration_seconds(GENESIS_PAIR_MIN_INTERVAL))]))
            msg = [f for f in msg if f[0] != 5]
            new_body = build(sorted([*msg, interval], key=lambda f: f[0]))
    elif url == "/verana.xr.v1.MsgUpdateExchangeRate":
        msg = parse(body)
        if first(msg, 5) is None:
            scale = scales.get(str(first(msg, 2, 0)), 0)
            msg = [f for f in msg if f[0] != 4]
            msg += ([(4, 0, scale)] if scale else []) + [(5, 0, 1)]
            new_body = build(msg)
    elif url == "/cosmos.group.v1.MsgSubmitProposal":
        new_body = build([(n, w, upgrade_any(v, scales, pairs) if n == 4 else v) for n, w, v in parse(body)])
    elif url == "/cosmos.authz.v1beta1.MsgExec":
        new_body = build([(n, w, upgrade_any(v, scales, pairs) if n == 2 else v) for n, w, v in parse(body)])
    if new_url == url and new_body == body:
        return any_bytes
    return build([(1, 2, new_url.encode())] + ([(2, 2, new_body)] if new_body else []))


def tx_messages(tx):
    body = first(parse(tx), 1, b"")
    out = []
    for number, _, value in parse(body):
        if number == 1:
            fields = parse(value)
            out.append((first(fields, 1).decode(), first(fields, 2, b"")))
    return out


def upgrade_tx(encoded, scales, pairs):
    tx = base64.b64decode(encoded)
    fields = parse(tx)
    out = []
    for n, w, v in fields:
        if n == 1:
            v = build([(n2, w2, upgrade_any(v2, scales, pairs) if n2 == 1 else v2) for n2, w2, v2 in parse(v)])
        out.append((n, w, v))
    new = build(out)
    return encoded if new == tx else base64.b64encode(new).decode()


# ---- proto JSON of messages in event attributes ----


def dumps_compact(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def upgrade_msg_json(event_type, attrs_module, text, scales, pairs):
    """The `msg` attribute as the new node prints it, and the module it now belongs to."""
    msg = json.loads(text)
    before = copy.deepcopy(msg)
    module = attrs_module
    if event_type == "update_module_parameters":
        keys, params = msg.get("keys", []), msg.get("params", {})
        if module == "vs" and keys == ["ecosystem_creation_deposit"]:
            module = "ec"
            msg = {
                "signer": msg["signer"],
                "params": {"ecosystem_creation_fee": params["ecosystem_creation_deposit"]},
                "keys": ["ecosystem_creation_fee"],
            }
        elif module == "vs" and "vs_registration_deposit" in params:
            msg["params"] = {
                "vs_creation_fee": params["vs_registration_deposit"],
                "vid_rotation_max_transition": params["vid_rotation_max_transition"],
                "vs_max_published_credentials": "0",
                "vs_max_document_size": "0",
            }
            msg["keys"] = ["vs_creation_fee" if k == "vs_registration_deposit" else k for k in keys]
        elif module == "gf":
            params.setdefault("gf_document_creation_fee", "0")
        elif module == "cs":
            params.setdefault("credential_schema_creation_fee", "0")
    elif event_type == "update_verifiable_service":
        msg.setdefault("reserved_vid", "")
        msg.setdefault("release_reserved_vid", False)
        msg.setdefault("clear_vs_account", False)
    elif event_type == "grant_exchange_rate_authorization":
        if str(msg.get("xr_id")) in pairs and msg.get("min_interval") in (None, "0s"):
            msg["min_interval"] = GENESIS_PAIR_MIN_INTERVAL
    elif event_type == "update_exchange_rate":
        msg.setdefault("rate_scale", scales.get(str(msg.get("id")), 0))
        msg.setdefault("rate_scale_set", True)
    return (text if msg == before else dumps_compact(msg)), module


# ---- state of one recording set ----


class State:
    def __init__(self):
        self.scales = {}
        self.rates = {}
        self.history = collections.defaultdict(list)  # xr id -> [(height, anchor_rate, anchor_epoch, rate)]
        self.gfd_ids = set()
        self.pairs = set()  # exchange rates of the genesis pair: a grant on one needs min_interval
        self.reserved = {}  # vs id -> the vid its last rotation left in reserve
        self.epoch_origin = None
        self.epoch_length = None

    def copy(self):
        return copy.deepcopy(self)

    def anchors_at(self, xr_id, height):
        found = [h for h in self.history[xr_id] if h[0] <= height]
        return found[-1][1:] if found else None


def seconds(rfc3339):
    base = rfc3339.split(".")[0].rstrip("Z")
    return int(datetime.datetime.fromisoformat(base).replace(tzinfo=datetime.timezone.utc).timestamp())


def duration_seconds(text):
    units = {"h": 3600, "m": 60, "s": 1}
    return int(sum(float(n) * units[u] for n, u in re.findall(r"([0-9.]+)([hms])", text)))


# ---- genesis and exported genesis ----


def upgrade_genesis(doc, state, seg_state):
    """Edits one genesis document; `state` then follows the blocks that start from it."""
    app = doc["app_state"]
    initial_height = int(doc.get("initial_height", 1))
    restart = initial_height > 1
    vs = app["vs"]["params"]
    if "vs_registration_deposit" in vs:
        app["ec"].setdefault("params", {})["ecosystem_creation_fee"] = vs.pop("ecosystem_creation_deposit")
        app["de"]["params"] = {"vs_account_fee_period": vs.pop("vs_account_fee_period")}
        app["vs"]["params"] = vs = {
            "vs_creation_fee": vs.pop("vs_registration_deposit"),
            "vid_rotation_max_transition": vs["vid_rotation_max_transition"],
        }
    for key, value in VS_DEFAULTS.items():
        vs.setdefault(key, value)
    app["co"].setdefault("params", {}).setdefault("corporation_creation_fee", "0")
    app["cs"].setdefault("params", {}).setdefault("credential_schema_creation_fee", "0")
    app["gf"].setdefault("params", {}).setdefault("gf_document_creation_fee", "0")
    app["di"].setdefault("params", {}).setdefault("digest_creation_fee", "0")
    ng = app["gf"].setdefault("network_governance", {})
    if not ng.get("vpr_id"):
        ng["vpr_id"] = VPR_ID
    for entry in app["vs"].get("verifiable_services", []):
        held = seg_state.reserved.get(str(entry["id"]), "") if seg_state else ""
        entry.setdefault("reserved_vid", held)
    for schema in app["cs"].get("credential_schemas", []):
        schema["json_schema"] = upgrade_ids(schema["json_schema"])

    ds = app.get("ds", {})
    ds.pop("seat_heights", None)
    for blocks in ds.get("validator_blocks", []):
        blocks.pop("seat_delay_blocks", None)

    td = app["td"]
    state.epoch_length = duration_seconds(td["params"]["epoch_length"])
    state.epoch_origin = seconds(td.get("epoch_origin") or doc["genesis_time"])
    for document in app["gf"].get("documents", []):
        state.gfd_ids.add(str(document["id"]))

    xr = app["xr"]
    for rate in xr.get("exchange_rates", []):
        xr_id = str(rate["id"])
        carried = seg_state.anchors_at(xr_id, initial_height - 1) if restart and seg_state else None
        if carried and carried[2] == str(rate["rate"]):
            anchor_rate, anchor_epoch = carried[0], carried[1]
        else:
            anchor_rate, anchor_epoch = str(rate["rate"]), carried[1] if carried else 0
        rate.setdefault("anchor_rate", anchor_rate)
        rate.setdefault("anchor_epoch", str(anchor_epoch))
        state.scales[xr_id] = int(rate.get("rate_scale", 0))
        state.rates[xr_id] = str(rate["rate"])
        state.history[xr_id].append((initial_height - 1, rate["anchor_rate"], int(rate["anchor_epoch"]), str(rate["rate"])))
        if rate.get("base_asset_type") == "FIAT" and rate.get("quote_asset") == "uvna":
            state.pairs.add(xr_id)
    for authz in xr.get("exchange_rate_authorizations", []):
        missing = authz.get("min_interval", "0s") == "0s"
        keep_missing = doc.get("_no_min_interval")
        if str(authz["xr_id"]) in state.pairs and missing and not keep_missing:
            authz["min_interval"] = GENESIS_PAIR_MIN_INTERVAL


def upgrade_ids(text):
    return re.sub(r"vpr:verana:vna-idx5-\d+:cs:", f"vpr:verana:{VPR_ID}:cs:", text)


# ---- blocks ----


def attribute(key, value, like):
    out = dict(like)
    out["key"], out["value"] = key, value
    return out


def insert_after(attrs, anchors, key, value):
    """Adds the attribute after the last of `anchors` present, in the order the node emits."""
    if any(a["key"] == key for a in attrs):
        return
    at = max((i for i, a in enumerate(attrs) if a["key"] in anchors), default=len(attrs) - 1)
    attrs.insert(at + 1, attribute(key, value, attrs[at]))


def upgrade_event(event, messages, state, height, block_time):
    kind, attrs = event["type"], event["attributes"]
    values = {a["key"]: a["value"] for a in attrs}
    index = int(values.get("msg_index", 0))
    msg = messages[index] if index < len(messages) else None

    # a rotation reserves the former vid; no recorded event releases it
    if kind in ("register_verifiable_service", "create_corporation") and values.get("vid") in state.reserved.values():
        notes[("taken", "reserved_vid")] += 1
    if kind == "rotate_verifiable_identifier":
        state.reserved[values["vs_id"]] = values["former"]

    for a in attrs:
        if a["key"] == "json_schema":
            a["value"] = upgrade_ids(a["value"])
        if kind in CREATION_EVENTS and a["key"] == "deposit":
            a["key"] = "creation_fee"
    values = {a["key"]: a["value"] for a in attrs}

    if "msg" in values and values.get("module"):
        text, module = upgrade_msg_json(kind, values["module"], values["msg"], state.scales, state.pairs)
        for a in attrs:
            if a["key"] == "msg":
                a["value"] = text
            elif a["key"] == "module":
                a["value"] = module

    if kind == "create_corporation" and values.get("creation_fee", "0") != "0" and msg:
        signer = first(parse(msg[1]), 1).decode()
        insert_after(attrs, ("creation_fee",), "funding_account", signer)
    elif kind == "create_credential_schema":
        insert_after(attrs, ("schema_id",), "creation_fee", "0")
    elif kind == "store_digest":
        insert_after(attrs, ("digest", "vs_id"), "creation_fee", "0")
    elif kind == "add_governance_framework_document":
        if values["gfd_id"] not in state.gfd_ids:
            insert_after(attrs, ("gfv_id", "gfd_id", "corporation_id"), "creation_fee", "0")
    elif kind == "pay_validator":
        attrs[:] = [a for a in attrs if a["key"] != "seat_delay_blocks"]
    elif kind == "create_exchange_rate":
        xr_id = values["xr_id"]
        created = json.loads(values["msg"])
        epoch = (block_time - state.epoch_origin) // state.epoch_length
        insert_after(attrs, ("xr_id",), "anchor_epoch", str(epoch))
        state.scales[xr_id] = int(created.get("rate_scale", 0))
        if created.get("base_asset_type") == "FIAT" and created.get("quote_asset") == "uvna":
            state.pairs.add(xr_id)
        state.rates[xr_id] = str(created["rate"])
        state.history[xr_id].append((height, str(created["rate"]), epoch, str(created["rate"])))
    elif kind == "update_exchange_rate":
        xr_id = values["xr_id"]
        rate = str(json.loads(values["msg"])["rate"] if "msg" in values else first(parse(msg[1]), 3, 0))
        epoch = (block_time - state.epoch_origin) // state.epoch_length
        previous = state.anchors_at(xr_id, height) or (state.rates[xr_id], epoch, state.rates[xr_id])
        anchor = previous[0] if previous[1] == epoch else state.rates[xr_id]
        anchor = next((a["value"] for a in attrs if a["key"] == "anchor_rate"), anchor)
        insert_after(attrs, ("xr_id",), "anchor_rate", anchor)
        insert_after(attrs, ("anchor_rate",), "anchor_epoch", str(epoch))
        state.rates[xr_id] = rate
        state.history[xr_id].append((height, anchor, epoch, rate))
    elif kind == "update_module_parameters" and "epoch_length" in values.get("msg", ""):
        update = json.loads(values["msg"])
        if "epoch_length" in update.get("keys", []):
            state.epoch_length = duration_seconds(update["params"]["epoch_length"])

    if "gfd_id" in values:
        state.gfd_ids.add(values["gfd_id"])


def data_hash(txs):
    """header.data_hash of a block: the CometBFT merkle root over the hashes of its transactions."""
    def root(leaves):
        if len(leaves) == 1:
            return hashlib.sha256(b"\x00" + leaves[0]).digest()
        k = 1
        while k * 2 < len(leaves):
            k *= 2
        return hashlib.sha256(b"\x01" + root(leaves[:k]) + root(leaves[k:])).digest()

    return root([hashlib.sha256(base64.b64decode(tx)).digest() for tx in txs]).hex().upper()


def upgrade_block(line, state):
    results = line["block_results"]
    results = results.get("result", results)
    block = line["block"].get("result", line["block"])
    block = block.get("block", block)
    height = int(block["header"]["height"])
    block_time = seconds(block["header"]["time"])
    txs = block["data"].get("txs") or []
    tx_results = results.get("txs_results") or []
    recorded = list(txs)
    for i, encoded in enumerate(txs):
        txs[i] = upgrade_tx(encoded, state.scales, state.pairs)
        code = tx_results[i].get("code", 0)
        messages = tx_messages(base64.b64decode(txs[i]))
        if code == 0:
            name_refused(messages)
        for event in tx_results[i].get("events") or []:
            if code == 0:
                if event["type"] == "rotate_verifiable_identifier":
                    notes[("rotate", event["type"])] += 1
                upgrade_event(event, messages, state, height, block_time)
    if txs != recorded and "data_hash" in block["header"]:
        block["header"]["data_hash"] = data_hash(txs)
    for event in results.get("finalize_block_events") or []:
        upgrade_event(event, [], state, height, block_time)


def name_refused(messages):
    """Counts successful messages that 463be6d0 would refuse; the block data stays."""
    for url, body in messages:
        if url == "/cosmos.authz.v1beta1.MsgExec":
            for number, _, value in parse(body):
                if number == 2:
                    inner = first(parse(value), 1).decode()
                    if inner.startswith("/verana."):
                        notes[("authz", inner.rsplit(".", 1)[-1])] += 1
        elif url == "/cosmos.group.v1.MsgSubmitProposal":
            inner = [parse(v) for n, _, v in parse(body) if n == 4]
            name_refused([(first(f, 1).decode(), first(f, 2, b"")) for f in inner])
        elif url == "/verana.vs.v1.MsgUpdateVerifiableService":
            fields = parse(body)
            if not any(n in (4, 5, 6, 7, 8) for n, _, _ in fields):
                notes[("clear", "MsgUpdateVerifiableService")] += 1
        elif url == "/verana.xr.v1.MsgCreateExchangeRate":
            if first(parse(body), 6, 0) < 10000:
                notes[("rate", "MsgCreateExchangeRate")] += 1


# ---- files ----


def go_escape(text):
    for char, escaped in (("<", "u003c"), (">", "u003e"), ("&", "u0026"), ("\u2028", "u2028"), ("\u2029", "u2029")):
        text = text.replace(char, "\\" + escaped)
    return text


def formatters():
    for indent, separators in ((None, (",", ":")), (None, (", ", ": ")), (2, None), (1, None)):
        for ascii_only in (False, True):
            for escape in (False, True):
                yield lambda o, i=indent, s=separators, a=ascii_only, e=escape: (
                    go_escape if e else (lambda t: t)
                )(json.dumps(o, indent=i, ensure_ascii=a, separators=s))


def biome(value, indent=0, lead=0):
    """JSON as the repository's formatter writes it: short arrays of scalars stay on one line."""
    pad, inner = "  " * indent, "  " * (indent + 1)
    if isinstance(value, dict) and value:
        rows = []
        for key, item in value.items():
            name = json.dumps(key, ensure_ascii=False) + ": "
            rows.append(inner + name + biome(item, indent + 1, len(name)))
        return "{\n" + ",\n".join(rows) + "\n" + pad + "}"
    if isinstance(value, list) and value:
        if not any(isinstance(v, (dict, list)) for v in value):
            line = "[" + ", ".join(json.dumps(v, ensure_ascii=False) for v in value) + "]"
            if len(pad) + lead + len(line) + 1 <= 120:
                return line
        rows = [inner + biome(v, indent + 1) for v in value]
        return "[\n" + ",\n".join(rows) + "\n" + pad + "]"
    return json.dumps(value, ensure_ascii=False)


def formatter_of(text, where, extra=()):
    value = json.loads(text)
    for fmt in (*formatters(), *extra):
        if fmt(value) == text:
            return fmt
    raise ValueError(f"{where}: no formatter reproduces the input")


def read(path):
    raw = path.read_bytes()
    return (gzip.decompress(raw) if path.suffix == ".gz" else raw).decode()


def write(path, text):
    data = text.encode()
    if path.suffix == ".gz":
        out = io.BytesIO()
        with gzip.GzipFile(filename="", mode="wb", fileobj=out, mtime=0, compresslevel=9) as stream:
            stream.write(data)
        data = out.getvalue()
    path.write_bytes(data)


def rewrite_document(path, edit, extra=()):
    text = read(path)
    body = text[:-1] if text.endswith("\n") else text
    value = json.loads(body)
    before = copy.deepcopy(value)
    edit(value)
    if value != before:
        fmt = formatter_of(body, path, extra)
        write(path, fmt(value) + text[len(body) :])


def rewrite_lines(path, state, seg_state):
    lines = read(path).split("\n")
    changed = False
    for i, text in enumerate(lines):
        if not text:
            continue
        line = json.loads(text)
        before = copy.deepcopy(line)
        if line.get("kind") == "block":
            upgrade_block(line, state)
        elif "genesis" in line:
            upgrade_genesis(line["genesis"], state, seg_state)
        if line != before:
            lines[i] = formatter_of(text, f"{path}:{i + 1}")(line)
            changed = True
    if changed:
        write(path, "\n".join(lines))


def export_edit(seg_state):
    def edit(doc):
        upgrade_genesis(doc, State(), seg_state)

    return edit


def synthetic_edit(path, seg_state):
    def edit(doc):
        # this file exists to carry an authorization without min_interval
        keep = "no-min-interval" in path.name
        if keep:
            doc["_no_min_interval"] = True
        upgrade_genesis(doc, State(), seg_state)
        doc.pop("_no_min_interval", None)

    return edit


def upgrade_set(folder):
    seg1 = State()
    seg1_file = folder / "seg1.jsonl.gz"
    if seg1_file.exists():
        rewrite_lines(seg1_file, seg1, None)
    for path in sorted(folder.glob("export-*.json")):
        rewrite_document(path, export_edit(seg1))
    seg2 = folder / "seg2.jsonl.gz"
    if seg2.exists():
        rewrite_lines(seg2, seg1.copy(), seg1)
    for path in sorted(folder.glob("*.jsonl.gz")):
        if path.name.startswith(("seg", "artifacts")):
            continue
        rewrite_lines(path, State(), None)
    for path in sorted((folder / "synthetic").glob("*.json.gz")):
        rewrite_document(path, synthetic_edit(path, seg1))
    for path in sorted((folder / "synthetic").glob("*.jsonl.gz")):
        header = json.loads(read(path).split("\n", 1)[0])
        restart = int(header.get("initial_height", 1)) > 1 or "genesis" not in header
        rewrite_lines(path, seg1.copy() if restart else State(), seg1)


def upgrade_v5():
    state = State()
    for name in V5_FILES:
        seg2 = name.startswith("seg2")
        rewrite_lines(V5 / name, state.copy() if seg2 else state, state if seg2 else None)


# ---- decoded values kept as JSON by the unit and db tests ----


def upgrade_decoded(value):
    if isinstance(value, list):
        for item in value:
            upgrade_decoded(item)
        return
    if not isinstance(value, dict):
        return
    params = value.get("params")
    if isinstance(params, dict) and "vsRegistrationDeposit" in params:
        value["params"] = {
            "vsCreationFee": params["vsRegistrationDeposit"],
            "vidRotationMaxTransition": params["vidRotationMaxTransition"],
        }
        value["keys"] = ["vs_creation_fee" if k == "vs_registration_deposit" else k for k in value["keys"]]
    attrs = value.get("attrs")
    if isinstance(attrs, dict):
        kind = value.get("type")
        if kind in CREATION_EVENTS and "deposit" in attrs:
            attrs = {("creation_fee" if k == "deposit" else k): v for k, v in attrs.items()}
        if kind == "store_digest":
            attrs.setdefault("creation_fee", "0")
        if kind == "update_module_parameters" and attrs.get("module") == "vs" and "msg" in attrs:
            attrs["msg"], _ = upgrade_msg_json(kind, "vs", attrs["msg"], {})
        value["attrs"] = attrs
    for item in value.values():
        upgrade_decoded(item)


def upgrade_json_fixtures():
    for path in [*sorted(BATCH.glob("*.json")), V5 / "module_params_events.json"]:
        if path.name != "event_table_sources.json":
            rewrite_document(path, upgrade_decoded, (biome,))


def fill_gap(folder):
    """A set recorded from the new node: append empty blocks where the first segment ends before the export."""
    seg1 = folder / "seg1.jsonl.gz"
    lines = read(seg1).rstrip("\n").split("\n")
    header = json.loads(read(folder / "seg2.jsonl.gz").split("\n", 1)[0])
    last = json.loads(lines[-1])
    first, to = int(last["height"]) + 1, int(header["initial_height"]) - 1
    if first > to:
        return
    start = seconds(last["block"]["block"]["header"]["time"])
    step = (seconds(header["genesis"]["genesis_time"]) - start) / (to - first + 2)
    for n, height in enumerate(range(first, to + 1), 1):
        block = json.loads(lines[-1])
        inner = block["block"]["block"]
        at = datetime.datetime.fromtimestamp(start + n * step, datetime.timezone.utc)
        block["height"] = height
        block["block_results"]["height"] = str(height)
        inner["header"]["height"] = str(height)
        inner["header"]["time"] = at.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        inner["last_commit"]["height"] = str(height - 1)
        lines.append(dumps_compact(block))
    write(seg1, "\n".join(lines) + "\n")


def source_note():
    def counted(kind):
        return sum(n for (k, _), n in notes.items() if k == kind)

    authz = ", ".join(f"{name} x{n}" for (k, name), n in sorted(notes.items()) if k == "authz")
    return f"""These files are edited recordings, not recordings of the current node.

Recorded from verana-node 8c248077 (pin of every set): m0, m2, m3a, m3b, m4, m5a1, m5a2, m5b, m6, m7, m8, m9,
their exported genesis files and synthetic files, ../v5/seg1-cut, seg1-gap and seg2 (cuts of an m0 run), and the
decoded values in ../v5/module_params_events.json and ../core/batch.
Then edited by upgrade.py to the shape of verana-node 463be6d0. Run it again after adding a file: it is idempotent.

What the script changes:
- genesis and exports: params of co, ec, de, di; vs params renamed (registration deposit to vs_creation_fee),
  moved (ecosystem deposit to ec ecosystem_creation_fee, fee period to de) and new (vs_max_published_credentials 16,
  vs_max_document_size 1048576); cs and gf creation fees; gf.network_governance.vpr_id {VPR_ID}; reserved_vid (in an
  exported genesis, the former vid of the entry's last rotation);
  anchor_rate and anchor_epoch of exchange rates; min_interval {GENESIS_PAIR_MIN_INTERVAL} on the authorization of the
  genesis exchange rate where it had none, in exports and in the grant message and attribute that made it; ds seat_heights and seat_delay_blocks removed.
- $id of credential schemas: always vpr:verana:{VPR_ID}:cs:<id>, also for those created after a restart.
- events: deposit renamed creation_fee on create_corporation, create_ecosystem and register_verifiable_service;
  funding_account on create_corporation with a fee; creation_fee "0" on create_credential_schema, store_digest and
  add_governance_framework_document when it creates the document; anchors on create_exchange_rate and
  update_exchange_rate; seat_delay_blocks removed from pay_validator; new default fields in msg attributes.
- messages: vs MsgUpdateParams under the new keys (an ecosystem_creation_deposit update is an ec MsgUpdateParams);
  rate_scale and rate_scale_set on MsgUpdateExchangeRate. The transaction hashes of these transactions change, and
  with them header.data_hash of their blocks.

Successful behaviour that 463be6d0 would refuse or do differently, kept as recorded:
- VPR messages through x/authz MsgExec (refused now): {authz}
- MsgRotateVerifiableIdentifier without an earlier reservation: {counted("rotate")}
- MsgUpdateVerifiableService that clears the VS account by omission: {counted("clear")}
- MsgCreateExchangeRate with a rate under 10000: {counted("rate")}
- an entry registered under a vid that another entry's rotation left in reserve: {counted("taken")}
- a first genesis whose vpr_id is not its chain id without the -<n> ending.
- m8 artifacts.jsonl.gz and ../v5/u2 are not edited. m8 expected.json.gz holds the answers of the replay itself: the recorded ones came from the
  resolver of verana-spec 3ce1f15, and each kind of difference was checked against 70385d7.

The set creation_fees was recorded from verana-node 463be6d0 and its recorded data is not edited. Blocks 1472 to 1522,
produced between the end of seg1 and the export, were not recorded: the script appends them to seg1 as empty blocks
with evenly spaced times, so that the export continues the indexed chain. node-answers holds the node's REST answers.
"""


def main():
    for name in SETS:
        upgrade_set(RECORDINGS / name)
    fill_gap(RECORDINGS / "creation_fees")
    # the v5 cuts repeat messages of m0, so they are counted once, with m0
    counted = notes.copy()
    upgrade_v5()
    upgrade_json_fixtures()
    notes.clear()
    notes.update(counted)
    note = source_note()
    path = RECORDINGS / "SOURCE"
    if not path.exists() or path.read_text() != note:
        path.write_text(note)


if __name__ == "__main__":
    sys.exit(main())
