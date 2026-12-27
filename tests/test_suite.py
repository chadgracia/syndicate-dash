"""
Canonical test suite for lambda_function.py (syndicate-dash).

Run with:  cd /home/user/syndicate-dash && python3 tests/test_suite.py

This is a single, hand-maintained, always-green regression suite. Per
CLAUDE.md convention: keep it green, extend it with each change, never
leave a known-failing check behind (delete or fix instead).

Style: each section is a self-contained fixture block (its own
people.json/deals.json/interest_people.json/companies.json shapes, its
own FakeS3/FakeDynamoTable, its own `lf.boto3` reassignment) followed by
a run of `check(label, cond)` assertions against real lambda_function.py
code paths (render_* page functions, and the small pure-Python helpers
they're built from). Sections are independent and run top-to-bottom;
each resets lf's module-level caches (_tenant_cache, _deals_cache,
_cache) before it needs its own fixture picked up.
"""
import json
import os
import re
import sys
import time
from datetime import datetime, timezone, timedelta

os.environ["ADMIN_KEY"] = "test-admin-key"
os.environ["IDENTITY_SECRET"] = "test-secret"
os.environ["HMAC_SECRET"] = "test-hmac-secret"
os.environ["TENANT_LINK_SECRET"] = "test-tenant-link-secret"
os.environ["FORM_HMAC_SECRET"] = "test-form-hmac-secret"
os.environ["PIPELINE_API_KEY"] = "pk"
os.environ["PIPELINE_APP_KEY"] = "ak"

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lambda_function as lf

lf.S3_VERSION_TTL_SECONDS = 0  # see reset_caches

ADMIN_KEY = "test-admin-key"


# ======================================================================
# Shared test harness
# ======================================================================

passed = 0
failed = 0


def check(label, cond):
    global passed, failed
    if cond:
        passed += 1
        print(f"PASS: {label}")
    else:
        failed += 1
        print(f"FAIL: {label}")


def reset_caches():
    lf._restore_log_cache.update({"by_deal": None, "loaded_at": 0.0})
    lf._tenant_cache["version"] = None
    lf._tenant_cache["by_email"] = None
    lf._deals_cache["version"] = None
    lf._deals_cache["deals"] = None
    lf._cache["version"] = None
    lf._cache["table"] = None
    lf._raised_cache["version"] = None
    lf._raised_cache["total"] = None
    # Closed-deals cache defaults to fresh-and-empty (never None/stale) so
    # the 800+ pre-existing tests never trigger an implicit live Pipeline
    # fetch just from calling get_deals_list() -- only the dedicated
    # closed-deals test section below deliberately sets this back to
    # None/stale to exercise the real fetch/cache/TTL logic.
    lf._closed_deals_cache["fetched_at"] = time.time()
    lf._closed_deals_cache["deals"] = []
    # Perf fixes 1-5: the request-scoped cache (memoized deals/people/
    # interest/companies lists, get_my_deals/get_my_matched_buy_deals/
    # company-stats results, per-key HEAD versions) and the singleton S3
    # client / Dynamo table binding all need to be cleared on every
    # fixture swap too -- otherwise a later use_fixture()'s fresh
    # FakeS3/FakeDynamoTable would never actually get exercised (the
    # singletons would still point at the PREVIOUS fixture's fakes, and
    # the request cache would still hold the previous fixture's parsed
    # data/results).
    lf._req_cache_reset()
    lf._s3_client_singleton["client"] = None
    lf._dynamo_table_singleton["table"] = None
    lf._dynamo_resource_singleton["r"] = None
    # Cross-request data caches (keyed on S3 version) and the HEAD reuse
    # window: tests mutate fixtures in place between requests, so every
    # request re-checks versions (TTL 0) unless a test opts in.
    lf._s3_version_cache.clear()
    lf._data_cache.clear()
    lf._people_cache.update({"version": None, "people": None, "by_id": None})
    lf._feature_agg_cache["value"] = None
    # Stranger approval gate: legacy fixtures run as already seeded (no
    # seed writes); the approvals section resets this to exercise the
    # grandfather seed itself.
    lf._approval_container.update(seeded=True, status={}, seed_failed_at=None)
    lf._attest_cache.update(ids=None, at=0.0, wall=None)
    lf._attest_records.clear()


class FakeBody:
    def __init__(self, data):
        self.data = data

    def read(self):
        return json.dumps(self.data).encode()


class FakeS3:
    """objs: {key: python-object-to-serve-as-json}. last_modified: optional
    {key: datetime} overrides for cache-invalidation tests; keys not
    present there just get "now" every call."""

    def __init__(self, objs, last_modified=None):
        self.objs = objs
        self.last_modified = last_modified or {}
        self.put_calls = []
        self.multipart_calls = []  # [{"key", "parts": [bytes, ...], "aborted": bool}], one per upload id
        self._multipart_uploads = {}
        self._next_upload_id = 1

    def get_object(self, Bucket, Key):
        # ContentLength included (real S3 always returns it) so the
        # perf report's byte-size logging (TIMING line, item 6) has
        # something real to read in tests.
        return {"Body": FakeBody(self.objs[Key]), "ContentLength": len(json.dumps(self.objs[Key])),
                "LastModified": self.last_modified.get(Key, datetime.now(timezone.utc))}

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        # Only the New Order attestations prefix is listable on the base
        # fake (empty unless a test seeds attestations/<id>.json); every
        # other prefix keeps the old "no LIST permission" behavior
        # (FakeS3List lists everything).
        if Prefix != lf.ATTEST_PREFIX:
            raise AttributeError("'FakeS3' object has no attribute 'list_objects_v2'")
        return {"Contents": [{"Key": k, "LastModified": datetime.now(timezone.utc)}
                             for k in sorted(self.objs) if k.startswith(Prefix)], "IsTruncated": False}

    def head_object(self, Bucket, Key):
        if Key not in self.objs:
            raise KeyError(f"NoSuchKey: {Key}")  # real S3: 404 on a missing key
        return {"LastModified": self.last_modified.get(Key, datetime.now(timezone.utc))}

    def put_object(self, Bucket, Key, Body, ContentType=None):
        # Body is the real code's already-encoded bytes (json.dumps(...)
        # .encode("utf-8")) -- decoded/re-parsed here so a get_object
        # right after a put_object in the same test sees it, matching
        # real S3's read-after-write behavior for a single-writer key.
        parsed = json.loads(Body.decode("utf-8") if isinstance(Body, bytes) else Body)
        self.objs[Key] = parsed
        if Key in self.last_modified:  # a pinned version moves on write, like a real ETag
            self.last_modified[Key] = datetime.now(timezone.utc)
        self.put_calls.append({"Key": Key, "ContentType": ContentType})

    # ── Multipart upload (see _write_closed_deals_cache_to_s3) ──────────
    # Real S3 requires every non-final part to be >=5MB; this fake
    # doesn't enforce that (tests use small fixtures well under the
    # threshold), it just assembles whatever parts arrive, in
    # PartNumber order, exactly like the real API does on complete.
    def create_multipart_upload(self, Bucket, Key, ContentType=None):
        upload_id = f"upload-{self._next_upload_id}"
        self._next_upload_id += 1
        self._multipart_uploads[upload_id] = {"key": Key, "parts": {}}
        self.multipart_calls.append({"key": Key, "upload_id": upload_id, "aborted": False})
        return {"UploadId": upload_id}

    def upload_part(self, Bucket, Key, UploadId, PartNumber, Body):
        self._multipart_uploads[UploadId]["parts"][PartNumber] = Body
        return {"ETag": f'"etag-{UploadId}-{PartNumber}"'}

    def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):
        parts_by_number = self._multipart_uploads[UploadId]["parts"]
        ordered = [parts_by_number[p["PartNumber"]] for p in MultipartUpload["Parts"]]
        body = b"".join(ordered)
        self.objs[Key] = json.loads(body.decode("utf-8"))
        del self._multipart_uploads[UploadId]

    def abort_multipart_upload(self, Bucket, Key, UploadId):
        self._multipart_uploads.pop(UploadId, None)
        for call in self.multipart_calls:
            if call["upload_id"] == UploadId:
                call["aborted"] = True
        return {}


def _extract_tenant_from_key_condition(expr):
    """Best-effort pull of the "tenant" partition-key value out of a
    boto3.dynamodb.conditions Key("tenant").eq(x) (possibly And-combined
    with a sort-key condition) expression, matching the shape the real
    code always builds. Falls back to None (no filtering) if the shape
    doesn't match, which is always safe here (tests use per-fixture
    tables scoped to specific tenants anyway)."""
    try:
        return expr._values[0]._values[1]
    except (AttributeError, IndexError):
        return None


class FakeDynamoTable:
    """One fake table implementation shared by every section: filters
    query() by the tenant partition key when present, and applies
    update_item's ExpressionAttributeValues back onto the matching item
    (status_override/override_at, milestones, next_steps, notes,
    notes_updated_at, follow_up, deadline_override/deadline_override_at)
    so a second read/write in the same test sees the merged result, the
    way real DynamoDB would."""

    def __init__(self, items=None):
        self.items = items if items is not None else []
        self.updates = []
        self.puts = []

    def query(self, **kwargs):
        items = self.items
        tenant_val = _extract_tenant_from_key_condition(kwargs.get("KeyConditionExpression"))
        if tenant_val is not None:
            items = [it for it in items if it.get("tenant") == tenant_val]
        return {"Items": items}

    def scan(self, **kwargs):
        """Whole-table Scan: segment 0 returns every item (the code
        re-filters by sk prefix), other segments nothing."""
        self.scan_calls = getattr(self, "scan_calls", 0) + 1
        return {"Items": list(self.items) if kwargs.get("Segment", 0) == 0 else []}

    def get_item(self, **kwargs):
        key = kwargs["Key"]
        item = next((i for i in self.items
                     if i.get("tenant") == key["tenant"] and i.get("sk") == key["sk"]), None)
        return {"Item": item} if item is not None else {}

    def update_item(self, **kwargs):
        """Generic SET/REMOVE simulation -- parses the actual
        UpdateExpression/ExpressionAttributeNames/Values rather than a
        hardcoded token->field table, so it works for every write path
        in lambda_function.py (real-deal intro updates, deal-stage
        overrides, manual intros, ...) without needing its own entry
        added here each time a new one is written."""
        self.updates.append(kwargs)
        key = kwargs["Key"]
        item = next((i for i in self.items
                     if i.get("tenant") == key["tenant"] and i.get("sk") == key["sk"]), None)
        if item is None:
            item = dict(key)
            self.items.append(item)
        vals = kwargs.get("ExpressionAttributeValues", {})
        names = kwargs.get("ExpressionAttributeNames", {})
        expr = kwargs.get("UpdateExpression", "")
        set_match = re.search(r"SET (.+?)(?:\s+REMOVE\s|$)", expr)
        if set_match:
            for assignment in set_match.group(1).split(","):
                assignment = assignment.strip()
                if not assignment or "=" not in assignment:
                    continue
                field_token, value_token = [p.strip() for p in assignment.split("=", 1)]
                field = names.get(field_token, field_token)
                if value_token in vals:
                    item[field] = vals[value_token]
        remove_match = re.search(r"REMOVE (.+)$", expr)
        if remove_match:
            for field in remove_match.group(1).split(","):
                field = names.get(field.strip(), field.strip())
                item.pop(field, None)
        return {}

    def put_item(self, **kwargs):
        item = kwargs.get("Item")
        self.puts.append(item)
        if item is not None and not str(item.get("sk", "")).startswith(("audit#", "feature#")):
            self.items = [it for it in self.items
                          if not (it.get("tenant") == item.get("tenant") and it.get("sk") == item.get("sk"))]
            self.items.append(item)
        elif item is not None and str(item.get("sk", "")).startswith("feature#"):
            self.items.append(item)
        return {}


class FakeDynamoResource:
    def __init__(self, table):
        self._table = table

    def Table(self, name):
        return self._table

    def batch_get_item(self, RequestItems):
        (name, req), = RequestItems.items()
        self._table.batch_calls = getattr(self._table, "batch_calls", 0) + 1
        want = {(k["tenant"], k["sk"]) for k in req["Keys"]}
        return {"Responses": {name: [i for i in self._table.items if (i.get("tenant"), i.get("sk")) in want]},
                "UnprocessedKeys": {}}


class FakeBoto3:
    """Assign as lf.boto3 = FakeBoto3 after setting FakeBoto3.S3/.TABLE
    (and, only for the one section that needs it, .SES)."""
    S3 = None
    TABLE = None
    SES = None

    @staticmethod
    def client(name, **kwargs):
        if name == "s3":
            return FakeBoto3.S3
        if name == "ses" and FakeBoto3.SES is not None:
            return FakeBoto3.SES
        raise AssertionError(f"unexpected boto3.client({name!r})")

    @staticmethod
    def resource(name, **kwargs):
        assert name == "dynamodb"
        return FakeDynamoResource(FakeBoto3.TABLE)


def use_fixture(objs, table_items=None, last_modified=None, ses=None):
    """Point lf.boto3 at a fresh FakeS3(objs)/FakeDynamoTable(table_items)
    pair and reset lf's module caches. Returns (fake_s3, fake_table) so a
    test can inspect writes or seed more S3 keys before rendering."""
    fake_s3 = FakeS3(objs, last_modified=last_modified)
    fake_table = FakeDynamoTable(items=table_items or [])
    FakeBoto3.S3 = fake_s3
    FakeBoto3.TABLE = fake_table
    FakeBoto3.SES = ses
    lf.boto3 = FakeBoto3
    reset_caches()
    return fake_s3, fake_table


AGREEMENT_YES = lf.AGENT_AGREEMENT_SELL_SIGNED_ID  # 6354277, sell-side signed (paperwork rule)
AGREEMENT_IN_PROCESS = next(iter(lf.AGENT_IN_PROCESS_OPTS))


def full_terms():
    return {lf.TICKET_MIN_FIELD: 100000, lf.MGMT_FEE_FIELD: 2, lf.CARRY_FIELD: 20, lf.SELLER_FEE_FIELD: 0}


def cf_sell(extra=None):
    cf = {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_SELL_ID]}
    if extra:
        cf.update(extra)
    return cf


def cf_status(option_id, extra=None):
    """Buy-side custom_fields, optionally with an Intro Status option id."""
    cf = {lf.DEAL_SIDE_FIELD: lf.DEAL_SIDE_BUY_ID}
    if option_id:
        cf[lf.INTRO_STATUS_FIELD] = [option_id]
    if extra:
        cf.update(extra)
    return cf


def tenant_cookie(email):
    return lf._make_identity_cookie(email).split(";")[0]


def _dc_cell(card, label):
    m = re.search(r'dc-label">' + re.escape(label) + r'(?:<button[^>]*class="dc-info".*?</button>'
                  r'<span class="dc-info-pop"[^>]*>[^<]*</span>)?</span><span class="dc-value">(.*?)</span></div>', card)
    return m.group(1) if m else None


def _dc_np_value(card):
    """The NET PRICE display value, inside the editor when one is present."""
    v = _dc_cell(card, "Net price")
    if v and 'class="dc-np"' in v:
        m = re.search(r'<span class="dc-np-value">(.*?)</span>', v)
        return m.group(1) if m else None
    return v


def _fees_cell(seller, mgmt, carry):
    return ('<span class="dc-fees">' + "".join(
        f'<span class="dc-fee"><span class="dc-fee-k">{k}</span> <span class="dc-fee-v">{v}</span></span>'
        for k, v in (("Seller", seller), ("Mgmt", mgmt), ("Carry", carry))) + '</span>')


def post_event(body_dict, cookies=None):
    return {"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
            "queryStringParameters": {"action": "update_intro"}, "cookies": cookies or [],
            "body": json.dumps(body_dict)}


def feature_event(body_dict, cookies=None):
    return {"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
            "queryStringParameters": {"action": "feature_request"}, "cookies": cookies or [],
            "body": json.dumps(body_dict)}


def row_for(page, deal_id):
    """Locate the <tr ...>...</tr> block carrying data-deal-id="<deal_id>".
    Returns None if the row isn't on the page at all (e.g. a pending row
    that carries no data-deal-id in tenant view)."""
    idx = page.find(f'data-deal-id="{deal_id}"')
    if idx == -1:
        return None
    start = page.rfind("<tr", 0, idx)
    end = page.find("</tr>", idx)
    return page[start:end]


def body_only(page):
    """Slice off <header> (the nav, including the My Deals quick-jump
    dropdown) so a string/count/split assertion against the page body
    below isn't confused by the dropdown legitimately repeating a
    company name, section label ("On Hold" etc.), or that also appears
    in the visible table."""
    idx = page.find('<div class="wrap">')
    return page[idx:] if idx != -1 else page


class FakeHTTPResponse:
    def __init__(self, status=200):
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return b"{}"


TODAY = datetime.now(timezone.utc)


def iso_dash(days):
    return (TODAY + timedelta(days=days)).strftime("%Y-%m-%d")


def iso_ts(days_ago):
    return (TODAY - timedelta(days=days_ago)).isoformat()


# ======================================================================
# SECTION: Tenant resolution & auto-enrollment
# ======================================================================
# A "tenant" is any person.json record linked (via person_ids/people on a
# deal) to at least one Sell-side deal in ANY stage; there is no static
# allow-list. _tenant_index()/_resolve_tenant() build/query that
# derivation, cached on people.json's S3 version.

people = {"people": [
    # Scalar "email" only
    {"id": 1, "full_name": "Alice Seller", "email": "alice@example.com", "custom_fields": {}},
    # "emails" list of plain strings
    {"id": 2, "full_name": "Bob Seller", "emails": ["bob@example.com", "bob.alt@example.com"], "custom_fields": {}},
    # "emails" list of dicts
    {"id": 3, "full_name": "Carol Seller", "emails": [{"address": "carol@example.com"}], "custom_fields": {}},
    # Has a Sell deal, but only in a Won stage -- still qualifies ("any stage")
    {"id": 4, "full_name": "Dave WonStage", "email": "dave@example.com", "custom_fields": {}},
    # No sell deal at all -- should NOT qualify
    {"id": 5, "full_name": "Eve NoSell", "email": "eve@example.com", "custom_fields": {}},
    # Only a Buy-side deal -- should NOT qualify
    {"id": 6, "full_name": "Frank BuyerOnly", "email": "frank@example.com", "custom_fields": {}},
    # Blocklisted despite qualifying
    {"id": 7, "full_name": "Grace Blocked", "email": "grace@example.com", "custom_fields": {}},
    # Michael, matches a TENANT_OVERRIDES name override
    {"id": 1307955474, "full_name": "Michael Raw Name", "email": "michael@nonpublic.io", "custom_fields": {}},
]}
interest = {"buy": {}}
deals_list = [
    {"id": 101, "company": {"name": "Alpha Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(), "person_ids": [1], "is_archived": False},
    {"id": 102, "company": {"name": "Beta Co"}, "deal_stage": {"id": lf.STAGE_HOLD},
     "custom_fields": cf_sell(), "person_ids": [2], "is_archived": False},
    {"id": 103, "company": {"name": "Gamma Co"}, "deal_stage": {"id": lf.OBSOLETE_STAGE_ID},
     "custom_fields": cf_sell(), "person_ids": [3], "is_archived": False},
    {"id": 104, "company": {"name": "Delta Co"}, "deal_stage": {"id": 111802},  # a WON stage id
     "custom_fields": cf_sell(), "person_ids": [4], "is_archived": False},
    {"id": 105, "company": {"name": "Zeta Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID]}, "person_ids": [6], "is_archived": False},
    {"id": 106, "company": {"name": "Eta Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(), "person_ids": [7], "is_archived": False},
    {"id": 107, "company": {"name": "Theta Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(), "person_ids": [1307955474], "is_archived": False},
]
deals_data = {"deals": deals_list}
lm = {"people.json": datetime(2026, 1, 1, tzinfo=timezone.utc),
      lf.PEOPLE_SLIM_KEY: datetime(2026, 1, 1, tzinfo=timezone.utc)}
fake_s3, _ = use_fixture({"people.json": people, "interest_people.json": interest, "deals.json": deals_data},
                          last_modified=lm)
lf.TENANT_BLOCKLIST = {"grace@example.com"}

idx = lf._tenant_index()
check("Alice (scalar email) auto-enrolled", "alice@example.com" in idx and idx["alice@example.com"]["person_id"] == 1)
check("Bob primary email auto-enrolled", "bob@example.com" in idx)
check("Bob's alt email ALSO maps to same person", idx.get("bob.alt@example.com", {}).get("person_id") == 2)
check("Carol (dict-shaped emails list) auto-enrolled", "carol@example.com" in idx)
check("Dave (Won-stage sell deal) still auto-enrolled -- any stage", "dave@example.com" in idx)
check("Eve (no sell deal at all) NOT enrolled", "eve@example.com" not in idx)
check("Frank (buy-side deal only) NOT enrolled", "frank@example.com" not in idx)
check("Grace blocklisted despite a qualifying deal", "grace@example.com" not in idx)
check("Michael's name is overridden via TENANT_OVERRIDES",
      idx.get("michael@nonpublic.io", {}).get("name") == "Michael Ferkol (NonPublic)")
check("Non-overridden tenant uses people.json's display name",
      idx.get("alice@example.com", {}).get("name") == "Alice Seller")

check("_resolve_tenant is case-insensitive", lf._resolve_tenant("ALICE@EXAMPLE.COM") is not None)
check("_resolve_tenant returns None for an unknown email", lf._resolve_tenant("nobody@example.com") is None)
check("_resolve_tenant returns None for an empty string", lf._resolve_tenant("") is None)
check("_resolve_tenant returns None for None", lf._resolve_tenant(None) is None)

# Cache keyed by the slim people index's version only (requests never
# read people.json once people-slim.json exists)
call_count = {"n": 0, "slim": 0}
orig_get_object = fake_s3.get_object
def counting_get_object(Bucket, Key):
    if Key == "people.json":
        call_count["n"] += 1
    if Key == lf.PEOPLE_SLIM_KEY:
        call_count["slim"] += 1
    return orig_get_object(Bucket, Key)
fake_s3.get_object = counting_get_object
lf._tenant_index()
lf._tenant_index()
check("tenant index stays cached across calls (same people version)", call_count["n"] == 0)
lm["people.json"] = datetime(2026, 1, 2, tzinfo=timezone.utc)
lf._req_cache_reset()
lf._tenant_index()
check("a newer people.json alone never triggers a full parse on the request path (stale slim served)",
      call_count["n"] == 0)
lm[lf.PEOPLE_SLIM_KEY] = datetime(2026, 1, 3, tzinfo=timezone.utc)
lf._req_cache_reset()
_slim_before = call_count["slim"]
lf._tenant_index()
check("tenant index recomputed once the slim people index's version changes",
      call_count["n"] == 0 and call_count["slim"] == _slim_before + 1)
fake_s3.get_object = orig_get_object

# lambda_handler-level: admin &view_as works for ANY qualifying email, not a fixed list
resp = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}},
                           "queryStringParameters": {"key": ADMIN_KEY, "view_as": "bob@example.com", "tab": "mydeals"}}, None)
check("admin view_as bob@example.com (never explicitly listed) -> 200", resp["statusCode"] == 200)
check("admin view_as bob -> renders Bob's name", "Bob Seller" in resp["body"])

resp2 = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}},
                            "queryStringParameters": {"key": ADMIN_KEY, "view_as": "eve@example.com", "tab": "mydeals"}}, None)
check("admin view_as eve (no sell deal) -> not-enabled page", "This dashboard is for sellers" in resp2["body"])

resp3 = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}},
                            "queryStringParameters": {"key": ADMIN_KEY, "view_as": "grace@example.com", "tab": "mydeals"}}, None)
check("admin view_as grace (blocklisted) -> not-enabled page", "This dashboard is for sellers" in resp3["body"])

# Regression guard for the "string person id in people.json" bug: a
# record whose "id" is a STRING (rather than int) must still auto-enroll
# and coerce cleanly into every downstream int-keyed comparison.
NATOLI_PID = 1307332972
NATOLI_EMAIL = "natoli@mangustacap.com"
people_natoli = {"people": [
    {"id": str(NATOLI_PID), "full_name": "Natoli", "email": NATOLI_EMAIL, "custom_fields": {}},
    {"id": 999, "full_name": "NoSellDeals", "email": "nosell@example.com", "custom_fields": {}},
]}
deal_natoli = {
    "id": 55312877, "company": {"name": "Mangusta Portfolio Co"},
    "deal_stage": {"id": lf.OBSOLETE_STAGE_ID},
    "custom_fields": {lf.DEAL_SIDE_FIELD: [5011675]},  # Sell Order
    "person_ids": [NATOLI_PID], "is_archived": True,
}
use_fixture({"people.json": people_natoli, "interest_people.json": {"buy": {}},
             "deals.json": {"deals": [deal_natoli]}})

idx_natoli = lf._tenant_index()
check("Natoli auto-enrolls despite a string-typed people.json id", NATOLI_EMAIL in idx_natoli)
check("Natoli's person_id is coerced to int for downstream comparisons",
      idx_natoli.get(NATOLI_EMAIL, {}).get("person_id") == NATOLI_PID
      and isinstance(idx_natoli.get(NATOLI_EMAIL, {}).get("person_id"), int))
check("Natoli gets her TENANT_OVERRIDES display name",
      idx_natoli.get(NATOLI_EMAIL, {}).get("name") == "Natoli (Mangusta Capital)")
check("a person with no sell deal at all is still correctly excluded", "nosell@example.com" not in idx_natoli)
check("_tenant_email_for_deal resolves Natoli's deal back to her email",
      lf._tenant_email_for_deal(deal_natoli) == NATOLI_EMAIL)

full_cookie = lf._make_identity_cookie(NATOLI_EMAIL)
resp_natoli = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}},
                                  "queryStringParameters": {"tab": "mydeals"},
                                  "cookies": [full_cookie.split(";")[0]]}, None)
check("lambda_handler: Natoli's SSO cookie gets 200 (not the not-enabled page)", resp_natoli["statusCode"] == 200)
check("lambda_handler: Natoli's name renders", "Natoli" in resp_natoli["body"])
check("lambda_handler: no 'not for sellers' message for a real tenant",
      "This dashboard is for sellers" not in resp_natoli["body"])

# not-enabled page: sell-order CTA
page_not_enabled = lf._message_page("Not enabled", lf.NOT_ENABLED_MESSAGE, show_sell_cta=True)
check("not-enabled page shows the sell CTA copy", "Have a block or shares to sell?" in page_not_enabled)
check("not-enabled page CTA link text", "Submit a sell order" in page_not_enabled)
check("CTA links a mailto to cgracia@rainmakersecurities.com", "mailto:cgracia@rainmakersecurities.com" in page_not_enabled)
check("CTA mailto subject is 'I want to sell'", "subject=I%20want%20to%20sell" in page_not_enabled)
check("CTA mailto body prompts for company/size/structure",
      "Company%2C%20approximate%20size%2C%20and%20structure" in page_not_enabled)

page_no_cta = lf._message_page("Access denied", "Sign in to view the Demand Board.", show_signin=True)
check("access-denied (unauthenticated) page does NOT show the sell CTA", "Submit a sell order" not in page_no_cta)

full_cookie2 = lf._make_identity_cookie("nosell@example.com")
resp_nosell = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}},
                                  "queryStringParameters": {"tab": "mydeals"},
                                  "cookies": [full_cookie2.split(";")[0]]}, None)
check("lambda_handler: a genuinely ineligible (unblocked) user gets the not-enabled page with the Add-position CTA",
      "Add your first position" in resp_nosell["body"] and "Submit a sell order" not in resp_nosell["body"]
      and "This dashboard is for sellers" in resp_nosell["body"])


# ======================================================================
# SECTION: ID-verification (CEF) nav badges + nav bar theme
# ======================================================================

badge_yes = lf._cef_badge_html(lf.CEF_YES_ID, "Bob")
badge_pending = lf._cef_badge_html(lf.CEF_PENDING_ID, "Bob")
badge_no = lf._cef_badge_html(lf.CEF_NO_ID, "Bob")
check("nav badge (Yes) says ID verified", "ID verified" in badge_yes)
check("nav badge (Yes) has no leftover CEF text", "CEF" not in badge_yes)
check("nav badge (Pending) says ID pending", "ID pending" in badge_pending)
check("nav badge (Pending) has no leftover CEF text", "CEF" not in badge_pending)
check("nav badge (No/missing) says 'FINRA-mandated ID requirements unmet'",
      "FINRA-mandated ID requirements unmet" in badge_no)
check("nav badge (No/missing) still links the CEF form", lf.CEF_FORM_URL in badge_no)
check("nav badge (No/missing) has no leftover CEF text", "CEF" not in badge_no)

box_html = lf._feature_box_html("bob@example.com", key=None)
check("feature box is unaffected by the CEF-badge rename", "feature-input" in box_html)

check("nav background is transparent (no fill)", "background: transparent;" in lf.NAV_CSS)
check("nav has a single thin bottom border in the page line color", "border-bottom: 1px solid var(--line);" in lf.NAV_CSS)
check("old 'Gracia Group' nav brand is gone (Overview tab replaced it)",
      ".gg-brand" not in lf.NAV_CSS and "gg-brand" not in lf._nav_html("overview", "X"))
check("active tab text uses the blue accent",
      re.search(r"\.gg-tab\.active \{[^}]*color: var\(--accent\);", lf.NAV_CSS) is not None)
check("admin badge stays a fixed high-contrast red (not palette-driven)",
      "background: #7a1f1f;" in lf.NAV_CSS and "color: #ffffff;" in lf.NAV_CSS)


# ======================================================================
# SECTION: My Deals — visibility state machine & Next Steps action chips
# ======================================================================
# _my_deal_visibility_state(deal, cef_state, is_held, is_won=False) is a
# strict, first-match-wins ladder: sold > terms_incomplete > held > live.
# Paperwork never decides it (it gates introductions, shown under Status). _my_deal_action_chip_html renders at
# most ONE chip per row by its own separate priority (overdue > terms >
# nudge > id_required > agreement_unsigned), with a tooltip naming any
# lower-priority candidates that also applied.

deal_no_id = {"custom_fields": cf_sell({lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES], **full_terms()})}
check("state: CEF not Yes/N/A no longer makes a deal not live",
      lf._my_deal_visibility_state(deal_no_id, lf.CEF_NO_ID, False) == "live")
check("state: CEF Pending + agreement signed + full terms -> live",
      lf._my_deal_visibility_state(deal_no_id, lf.CEF_PENDING_ID, False) == "live")

deal_agreement_unsigned = {"custom_fields": cf_sell({**full_terms()})}
check("state: agreement unset -> still live (paperwork gates intros only)",
      lf._my_deal_visibility_state(deal_agreement_unsigned, lf.CEF_YES_ID, False) == "live")
deal_in_process = {"custom_fields": cf_sell({lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_IN_PROCESS], **full_terms()})}
check("state: In-Process agreement -> still live",
      lf._my_deal_visibility_state(deal_in_process, lf.CEF_YES_ID, False) == "live")
check("paperwork: In-Process agreement still counts as missing",
      lf.PAPERWORK_AGREEMENT_MISSING in lf._coerce_paperwork(deal_in_process, lf.CEF_YES_ID)["missing"])
deal_buyside_only = {"custom_fields": cf_sell({lf.AGENT_AGREEMENT_FIELD: [6354274], **full_terms()})}
check("state: a BUY-side agreement (6354274) is in order even with no CEF",
      lf._my_deal_visibility_state(deal_buyside_only, lf.CEF_NO_ID, False) == "live")
check("state: CEF N/A satisfies the CEF half",
      lf._my_deal_visibility_state(deal_no_id, lf.CEF_NA_ID, False) == "live")

deal_no_terms = {"custom_fields": cf_sell({lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES]})}
check("state: no size, no fees -> terms_incomplete",
      lf._my_deal_visibility_state(deal_no_terms, lf.CEF_YES_ID, False) == "terms_incomplete")
deal_missing_one_fee = {"custom_fields": cf_sell({lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES],
                                                   lf.TICKET_MAX_FIELD: 500000,
                                                   lf.MGMT_FEE_FIELD: 2, lf.CARRY_FIELD: 20})}
check("state: seller fee missing (2 of 3 fees defined) -> terms_incomplete",
      lf._my_deal_visibility_state(deal_missing_one_fee, lf.CEF_YES_ID, False) == "terms_incomplete")
deal_zero_fees = {"custom_fields": cf_sell({lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES],
                                             lf.TICKET_MIN_FIELD: 100000,
                                             lf.MGMT_FEE_FIELD: 0, lf.CARRY_FIELD: 0, lf.SELLER_FEE_FIELD: 0})}
check("0.0 fee values count as DEFINED, not missing -> live",
      lf._my_deal_visibility_state(deal_zero_fees, lf.CEF_YES_ID, False) == "live")

deal_full = {"custom_fields": cf_sell({lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES], **full_terms()})}
check("state: is_held=True with full terms -> held", lf._my_deal_visibility_state(deal_full, lf.CEF_YES_ID, True) == "held")
check("state: everything satisfied, not held -> live", lf._my_deal_visibility_state(deal_full, lf.CEF_YES_ID, False) == "live")
check("is_won=True -> 'sold', even with nothing else set", lf._my_deal_visibility_state({}, None, False, is_won=True) == "sold")
check("is_won=True -> 'sold' even when is_held=True (never 'held')",
      lf._my_deal_visibility_state({}, None, True, is_won=True) == "sold")
check("is_won=False, everything unset -> falls through the normal ladder (not 'sold')",
      lf._my_deal_visibility_state({}, None, False, is_won=False) != "sold")

check("live badge exact text", lf._my_deal_visibility_badge_html(deal_full, lf.CEF_YES_ID, False)
      == '<span class="visibility-badge live">Live · shown to buyers</span>')
_id_badge = lf._my_deal_visibility_badge_html(deal_no_id, lf.CEF_NO_ID, False)
check("ID missing: Live pill plus amber 'ID needed before introductions' line to the engagement form",
      _id_badge.startswith('<span class="visibility-badge live">Live · shown to buyers</span>')
      and "Not live" not in _id_badge
      and f'<a class="paperwork-note needed" href="{lf.CEF_FORM_URL}" target="_blank" rel="noopener noreferrer">'
          'ID needed before introductions</a>' in _id_badge)
_agr_deal = {"id": 4242, "company": {"name": "Acme & Co"}, **deal_agreement_unsigned}
_agr_badge = lf._my_deal_visibility_badge_html(_agr_deal, lf.CEF_YES_ID, False)
check("agreement missing: Live pill plus amber 'No agent agreement — outreach OK, no introductions until signed' line",
      _agr_badge.startswith('<span class="visibility-badge live">Live · shown to buyers</span>')
      and 'class="paperwork-note needed"' in _agr_badge
      and "No agent agreement — outreach OK, no introductions until signed</a>" in _agr_badge and "ID needed" not in _agr_badge)
_mailto = lf._agent_agreement_mailto("Acme & Co", 4242)
check("agreement mailto: recipient, subject and body",
      _mailto == ("mailto:cgracia@rainmakersecurities.com?subject="
                  + lf.urllib.parse.quote("Agent agreement \u2014 Acme & Co (#4242)", safe="")
                  + "&body=" + lf.urllib.parse.quote("Hi Chad, please send the agent agreement for Acme & Co (#4242).", safe="")))
_mt = lf.urllib.parse.urlparse(_mailto)
_mq = lf.urllib.parse.parse_qs(_mt.query)
check("agreement mailto decodes to the exact subject/body",
      _mt.path == "cgracia@rainmakersecurities.com"
      and _mq["subject"] == ["Agent agreement \u2014 Acme & Co (#4242)"]
      and _mq["body"] == ["Hi Chad, please send the agent agreement for Acme & Co (#4242)."])
check("agreement line links that mailto (HTML-escaped)", f'href="{lf._esc(_mailto)}"' in _agr_badge)
_both_badge = lf._my_deal_visibility_badge_html(deal_agreement_unsigned, lf.CEF_NO_ID, False)
check("both missing: Live pill, ID line then agreement line",
      'class="visibility-badge live"' in _both_badge
      and 0 < _both_badge.find("ID needed before introductions")
      < _both_badge.find("No agent agreement — outreach OK, no introductions until signed"))
check("archived rows (show_paperwork=False) get no paperwork lines",
      lf._my_deal_visibility_badge_html(deal_agreement_unsigned, lf.CEF_NO_ID, False, show_paperwork=False)
      == '<span class="visibility-badge live">Live · shown to buyers</span>')
check("terms_incomplete badge exact text", lf._my_deal_visibility_badge_html(deal_no_terms, lf.CEF_YES_ID, False)
      == '<span class="visibility-badge terms-incomplete">Not live · awaiting deal terms</span>')
check("held badge exact text", lf._my_deal_visibility_badge_html(deal_full, lf.CEF_YES_ID, True)
      == '<span class="visibility-badge held">Held · not shown to buyers</span>')
check("sold badge exact text", lf._my_deal_visibility_badge_html({}, None, False, is_won=True)
      == '<span class="visibility-badge sold">Sold &#10003;</span>')
check("no 'CEF' wording in the Status badge",
      "CEF" not in lf._my_deal_visibility_badge_html(deal_no_id, lf.CEF_NO_ID, False))
_buyside_badge = lf._my_deal_visibility_badge_html(deal_buyside_only, lf.CEF_NO_ID, False)
check("buy-side agreement: Status shows Live plus a green 'Buy-side agreement' note",
      'class="visibility-badge live"' in _buyside_badge
      and '<span class="paperwork-note buy-side">&#10003; Buy-side agreement</span>' in _buyside_badge)

# Next Steps: "Extend deadline" is the only red chip; archived -> "Reopen".
# Paperwork is never a Next Steps chip (it lives under the Status pill).
chip = lf._my_deal_action_chip_html("1", "Co", True, True, "live", key=None, view_as=None)
check("in order + past deadline -> red 'Extend deadline ->' to the update form",
      'class="action-chip overdue"' in chip and "Extend deadline &rarr;" in chip
      and lf.DEAL_UPDATE_FORM_URL in chip)
check("overdue + stalled: both items render, Extend deadline before Nudge buyers",
      -1 < chip.find("Extend deadline") < chip.find("Nudge buyers"))

chip = lf._my_deal_action_chip_html("1", "Co", False, True, "terms_incomplete", key=None, view_as=None)
check("terms_incomplete beats nudge", 'class="action-chip terms"' in chip and "Provide deal terms" in chip)

chip = lf._my_deal_action_chip_html("1", "Co", False, True, "live", key=None, view_as=None)
check("nudge shown alone when nothing else applies", 'class="action-chip nudge"' in chip and "Nudge buyers" in chip)

_pw_row_chip = lf._my_deal_row_chip_html(deal_agreement_unsigned, "Co", "2020-01-01",
                                          {"stalled": False}, lf.CEF_NO_ID, "active", False)
check("paperwork missing: amber paperwork chips come first in Next Steps, then Extend deadline",
      'class="action-chip overdue"' in _pw_row_chip
      and -1 < _pw_row_chip.find("Agent agreement needed &rarr;") < _pw_row_chip.find("ID needed &rarr;")
      < _pw_row_chip.find("Extend deadline")
      and "ID required" not in _pw_row_chip)

check("archived (tenant) -> no Next Steps at all (closed deals are a read-only archive)",
      lf._my_deal_action_chip_html("1", "Co", True, True, "live", key=None, view_as=None, archived=True) == "")
chip = lf._my_deal_action_chip_html("1", "Co", True, True, "live", key=None, view_as=None, archived=True, admin=True)
check("archived (admin) -> only the red 'Reopen ->' chip, to the update form",
      chip.count("action-chip") == 1 and 'class="action-chip reopen"' in chip and "Reopen &rarr;" in chip
      and lf.DEAL_UPDATE_FORM_URL in chip)

chip = lf._my_deal_action_chip_html("1", "Co", False, False, "live", key=None, view_as=None)
check("nothing applies -> empty chip", chip == "")
_chip_css_page = lf.render_my_deals_page("Sella", deals=[], key=None, view_as=None)
check("only overdue/reopen/paperwork chips are red; Provide deal terms is amber",
      ".action-chip.overdue, .action-chip.reopen, .action-chip.paperwork {" in _chip_css_page
      and ".action-chip.nudge, .action-chip.terms, .action-chip.terms-nudge {" in _chip_css_page)

check("_my_deal_action_chip_html has no no_interest parameter (removed feature)",
      "no_interest" not in __import__("inspect").signature(lf._my_deal_action_chip_html).parameters)
check("no leftover 'no-interest'/'No interest' class or text reachable from the chip renderer",
      "no-interest" not in lf._my_deal_action_chip_html("1", "Co", True, True, "terms_incomplete", key=None, view_as=None))


# ======================================================================
# SECTION: My Deals — sections (Active/On Hold/Cancelled/Closed), Hold/
# Cancel/Reactivate, Deal-ID sub-line, theme
# ======================================================================

TENANT_EMAIL = "sella@example.com"
TENANT_PID = 1

ses_calls = []
class FakeSES:
    def send_email(self, **kwargs):
        ses_calls.append(kwargs)
        return {}

people = {"people": [{"id": TENANT_PID, "name": "Sella", "email": TENANT_EMAIL, "custom_fields": {
    lf.CEF_FIELD: [lf.CEF_YES_ID],
}}]}
interest = {"buy": {}}

deal_active = {"id": 101, "name": "Active Deal", "company": {"name": "Alpha Co"},
               "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
               "person_ids": [TENANT_PID], "updated_at": iso_dash(-1)}
deal_held = {"id": 102, "name": "Held Deal", "company": {"name": "Beta Co"},
             "deal_stage": {"id": lf.STAGE_HOLD}, "custom_fields": cf_sell(),
             "person_ids": [TENANT_PID], "updated_at": iso_dash(-1)}
# raw stage stays in the live whitelist (STAGE_MATCHED); the OBSOLETE
# resolution comes from a Dynamo stage_override, exactly like a
# same-session Cancel would produce.
deal_cancelled = {"id": 103, "name": "Cancelled Deal", "company": {"name": "Gamma Co"},
                   "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_sell(),
                   "person_ids": [TENANT_PID], "updated_at": iso_dash(-1)}
deals_list = [deal_active, deal_held, deal_cancelled]
s3_objs = {"people.json": people, "interest_people.json": interest, "deals.json": {"deals": deals_list}}
fake_s3, fake_table = use_fixture(s3_objs, table_items=[
    {"tenant": TENANT_EMAIL, "sk": "intro#103", "stage_override": lf.OBSOLETE_STAGE_ID, "stage_override_at": time.time()},
], ses=FakeSES())

deals = [d for d in deals_list if lf._is_live_sell_deal(d)]
page = lf.render_my_deals_page("Sella", deals=deals, key=None, view_as=None,
                                person_id=TENANT_PID, anon_key_email=TENANT_EMAIL)

check("no leftover 'Open Hold' text", "Open Hold" not in page)
check("no leftover request-chip text", "Cancel requests" not in page)
check("Active section present (Active Deal)", "Alpha Co" in page)
check("Held Deal row present", "Beta Co" in page)
check("Cancelled (Obsolete) Deal row present (via its company name)", "Gamma Co" in page)

# body_only: slice the nav (its My Deals dropdown also lists companies)
# off first. Hold now stays in the MAIN table; dead deals go to the
# collapsed Archived section below it.
page_body = body_only(page)
main_table = page_body.split('<details class="closed-out-section mydeals-archived">')[0]
archived_section = page_body.split('<details class="closed-out-section mydeals-archived">')[1]
row_held = row_for(page_body, "102") or ""
check("Held Deal sits in the main table (Hold is not archived)", "Beta Co" in main_table and "Beta Co" not in archived_section)
check("single action: every live row (Hold included) has exactly one Update button, no Hold/Cancel/Reactivate",
      (row_for(page_body, "101") or "").count("update-cancel-btn") == 1
      and (row_for(page_body, "102") or "").count("update-cancel-btn") == 1
      and "deal-stage-btn" not in main_table)
check("Obsolete deal only in the Archived section", "Gamma Co" in archived_section and "Gamma Co" not in main_table)
check("Archived section carries no stage actions and no Update link",
      "deal-stage-btn" not in archived_section.split("</details>")[0]
      and "update-cancel-btn" not in archived_section.split("</details>")[0])

page_admin = body_only(lf.render_my_deals_page("Admin", deals=deals, key=ADMIN_KEY, view_as=TENANT_EMAIL,
                                                person_id=TENANT_PID, anon_key_email=TENANT_EMAIL))
check("single action: admin view also shows one Update button on the held row",
      (row_for(page_admin, "102") or "").count("update-cancel-btn") == 1)

page_active_only = body_only(lf.render_my_deals_page("Sella", deals=[deal_active], key=None, view_as=None,
                                                      person_id=TENANT_PID, anon_key_email=TENANT_EMAIL))
check("Archived section omitted entirely when there are no dead deals", "Archived deals" not in page_active_only)

# Reactivate write path: a tenant can reactivate their own held deal
orig_read_identity = lf._read_identity_email
lf._read_identity_email = lambda event: TENANT_EMAIL
pipeline_calls = []
lf._pipeline_update_deal_stage = lambda deal_id, stage_id: (pipeline_calls.append((deal_id, stage_id)), (True, None))[1]

resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "102", "target": "reactivate"})})
check("reactivate write returns 200", resp["statusCode"] == 200)
check("reactivate writes STAGE_INQUIRY to Pipeline", pipeline_calls and pipeline_calls[-1] == ("102", lf.STAGE_INQUIRY))
check("reactivate sends a notification email", len(ses_calls) >= 1 and "Reactivate" in ses_calls[-1]["Message"]["Subject"]["Data"])

resp_bad = lf._handle_deal_stage({"body": json.dumps({"deal_id": "102", "target": "bogus"})})
check("an invalid target is rejected with 400", resp_bad["statusCode"] == 400)
lf._read_identity_email = orig_read_identity

# Theme spot-checks: light palette, no leftover dark literals
check("My Deals uses the light --bg token", "--bg: #f4f2ee;" in page)
check("My Deals uses the light --card token", "--card: #ffffff;" in page)
check("My Deals has no leftover dark-mode bg literal", "#14161a" not in page and "#1c1f26" not in page)

company_table_page = lf.render_page([{"company": "Alpha Co", "total": 1, "qp": 1, "accredited": 0,
                                       "unknown": 0, "sellers": 1, "ticket_min_sum": 0, "ticket_max_sum": 0,
                                       "ticket_plus": False, "ticket_count": 0, "latest_interest_ts": 0,
                                       "latest_interest_display": None}], "Sella", key=None, view_as=None,
                                     anon_key_email=TENANT_EMAIL, tenant_picker=False)
check("Demand Board uses the light --bg token", "--bg: #f4f2ee;" in company_table_page)
check("Demand Board has no leftover dark-mode literal", "#14161a" not in company_table_page)
check("Demand Board has no 'Help shape' feature box (Overview + My Deals only)",
      'id="feature-box"' not in company_table_page)
check("Demand Board renders the feature list container", "feature-section-heading" in company_table_page)
check("old mailto 'Request a feature' button is fully gone", "Request a feature" not in company_table_page)

demand_admin_agg = lf.render_page([], "Admin", key=ADMIN_KEY, view_as=None,
                                   anon_key_email="admin", tenant_picker=True)
check("Demand Board admin aggregate (no view_as) has no feature box either", 'id="feature-box"' not in demand_admin_agg)

msg_page = lf._message_page("Not enabled", lf.NOT_ENABLED_MESSAGE)
check("_message_page uses the light bg", "#f4f2ee" in msg_page)
check("_message_page has no leftover dark bg", "#14161a" not in msg_page)

# Item: Deal ID moved under the company name (own sub-line, not a
# standalone column), Size column removed entirely, header order.
head = page[page.find("<thead>"):page.find("</thead>")]
expected_order = ["Deal", "Status", "Interested buyers", "Active intros", "Deadline", "Next Steps"]
positions = [head.find(f">{h}<") for h in expected_order]
check("header columns present in the exact expected order", positions == sorted(positions) and all(p != -1 for p in positions))
check("Deal ID column header removed", "<th>Deal ID</th>" not in page)
check("Size column header removed", "<th>Size</th>" not in page)
check("no per-row Size cell helper left reachable", not hasattr(lf, "_my_deal_size_text"))

company_block = page[page.find('company">'):]
company_block = company_block[:company_block.find("</td>") + 5]
check("Deal-ID sub-line present under the company cell", 'class="deal-id-sub"' in company_block)
check("Deal-ID sub-line links the public deal URL, with #id text",
      f'#{deal_active["id"]}' in company_block and lf._deal_public_url(str(deal_active["id"])) in company_block)
check("copy-id button still present in the sub-line", 'class="copy-id"' in company_block)
check("no standalone deal-id table-cell class remains", 'td class="deal-id"' not in page)

check(".wrap is 1000px (matches sibling tabs)", ".wrap { max-width: 1000px; margin: 28px auto 0; }" in page)
check("no .table-scroll wrapper on My Deals (would break the sticky thead)", '<div class="table-scroll">' not in page)
check("sticky thead offset (top:0) present", "position: sticky;" in page and "top: 0;" in page)
check("actions-stack still renders (Update/Hold/Cancel stacked)", 'class="actions-stack"' in page)
check("action-chip column header is 'Next Steps'", "<th>Next Steps</th>" in page)
check("table uses table-layout:fixed", "table-layout: fixed;" in page)
check("num columns centered (Interested buyers/Active intros use the .num class)",
      '<th class="num">Interested buyers</th>' in page
      and '<th class="num" title="Buyers introduced and still in play -- not yet Won, Passed or Withdrawn">'
          'Active intros</th>' in page)
check("headers: DEAL and ACTIVE INTROS (old Company header gone)",
      "<th>Deal</th>" in page and "<th>Company</th>" not in page and ">Active intros</th>" in page)
check("deal-id-sub has a clear tap gap (margin-top)", "margin-top: 7px;" in page)

# _fmt_short_date
check("_fmt_short_date formats correctly", lf._fmt_short_date("2026-09-15") == "Sep 15, '26")
check("_fmt_short_date single-digit day, no leading zero", lf._fmt_short_date("2026-09-05") == "Sep 5, '26")
check("_fmt_short_date handles slash-format input", lf._fmt_short_date("2026/12/01") == "Dec 1, '26")
check("_fmt_short_date returns None for unparseable input", lf._fmt_short_date("not-a-date") is None)


# ======================================================================
# SECTION: My Deals — Won/Closed section, Lost -> Cancelled
# ======================================================================

LIVE_TERMS_CF = {
    lf.TICKET_MIN_FIELD: 1_000_000, lf.TICKET_MAX_FIELD: 5_000_000,
    lf.MGMT_FEE_FIELD: 2, lf.CARRY_FIELD: 20, lf.SELLER_FEE_FIELD: 4,
    lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES],
}
people = {"people": [{"id": TENANT_PID, "full_name": "Sella Seller", "email": TENANT_EMAIL,
                       "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}}]}
deals_list = [
    {"id": 601, "name": "Live Deal", "company": {"name": "Live Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(LIVE_TERMS_CF), "people": [{"id": TENANT_PID}], "is_archived": False, "updated_at": "2026-08-01T00:00:00Z"},
    {"id": 602, "name": "Held Deal", "company": {"name": "Held Co"}, "deal_stage": {"id": lf.STAGE_HOLD},
     "custom_fields": cf_sell(LIVE_TERMS_CF), "people": [{"id": TENANT_PID}], "is_archived": False, "updated_at": "2026-08-01T00:00:00Z"},
    {"id": 603, "name": "Obsolete Deal", "company": {"name": "Obsolete Co"}, "deal_stage": {"id": lf.OBSOLETE_STAGE_ID},
     "custom_fields": cf_sell(), "people": [{"id": TENANT_PID}], "is_archived": True, "updated_at": "2026-08-01T00:00:00Z"},
    {"id": 604, "name": "Lost Deal A", "company": {"name": "Lost Co A"}, "deal_stage": {"id": 111801},
     "custom_fields": cf_sell(), "people": [{"id": TENANT_PID}], "is_archived": True, "updated_at": "2026-08-01T00:00:00Z"},
    {"id": 605, "name": "Lost Deal B", "company": {"name": "Lost Co B"}, "deal_stage": {"id": 2379322},
     "custom_fields": cf_sell(), "people": [{"id": TENANT_PID}], "is_archived": True, "updated_at": "2026-08-01T00:00:00Z"},
    {"id": 606, "name": "Won Deal A", "company": {"name": "Won Co A"}, "deal_stage": {"id": 111802},
     "custom_fields": cf_sell({lf.TICKET_MIN_FIELD: 2_000_000, lf.TICKET_MAX_FIELD: 3_000_000}),
     "people": [{"id": TENANT_PID}], "is_archived": True, "updated_at": "2026-08-01T00:00:00Z"},
    {"id": 607, "name": "Won Deal B", "company": {"name": "Won Co B"}, "deal_stage": {"id": 2379321},
     "custom_fields": cf_sell(), "value": 4_500_000,
     "people": [{"id": TENANT_PID}], "is_archived": True, "updated_at": "2026-08-01T00:00:00Z"},
]
use_fixture({"people.json": people, "interest_people.json": {"buy": {}}, "deals.json": {"deals": deals_list}})
tenant_a = lf._resolve_tenant(TENANT_EMAIL)
assert tenant_a is not None

sell_deals = [d for d in lf.get_my_deals(TENANT_PID) if lf.DEAL_SIDE_SELL_ID in lf._deal_cf_option_ids(d, lf.DEAL_SIDE_FIELD)]
# body_only: same reason as above -- the nav dropdown now also lists
# these companies (Won Co A/B included), which would otherwise confuse
# the page.find("Won Co A")-to-end-of-page fallback slices below.
page = body_only(lf.render_my_deals_page("Sella Seller", deals=sell_deals, key=None, view_as=None,
                                          edit_mode=False, person_id=TENANT_PID, anon_key_email=TENANT_EMAIL))

check("Archived section: collapsed by default, counts all 5 dead deals (Obsolete + 2 Lost + 2 Won)",
      '<details class="closed-out-section mydeals-archived"><summary>Archived deals <span class="count">(5)</span></summary>'
      in page)

row_won_a = row_for(page, "606") or page[page.find("Won Co A"):]
check("Closed row: green 'Sold' badge", 'class="visibility-badge sold"' in row_won_a and "Sold" in row_won_a)
check("Closed (Won, archived) row: no Reopen chip (Reopen is Lost/Obsolete/Trade Broken only)",
      "Reopen" not in row_won_a and "action-chip" not in row_won_a)
_row_lost_reopen = row_for(page, "604") or ""
check("Lost (archived) row: no Reopen for tenants (read-only archive)", "Reopen" not in _row_lost_reopen
      and "action-chip" not in _row_lost_reopen)
check("Closed row: no Update/Hold/Cancel/Reactivate", 'data-target="hold"' not in row_won_a
      and 'data-target="cancel"' not in row_won_a and 'data-target="reactivate"' not in row_won_a
      and "update-cancel-btn" not in row_won_a)

check("Active table still shows the genuinely live deal", 'class="visibility-badge live"' in page)
check("Won Co A appears exactly once (only in Archived, not the main table too)", page.count("Won Co A") == 1)
check("Won Co B appears exactly once too", page.count("Won Co B") == 1)
check("summary strip shows '1 live' (won deals excluded from the live count)", "1 live" in page)
check("summary strip's pipeline total excludes the won deals' sizes",
      "$9.5M" not in page and "$10.5M" not in page)
check("summary strip 'Total closed' counts only ticket sizes -- Won Deal B's $4.5M native 'value' "
      "(our commission) is never a size, so the total is $3M",
      "Total closed" in page and "$3M" in page.split("Total closed")[1][:80] and "$7.5M" not in page)

row_lost_a = row_for(page, "604") or page[page.find("Lost Co A"):]
check("Lost Deal (111801) sits in Archived with no actions",
      "update-cancel-btn" not in row_lost_a and 'data-target="hold"' not in row_lost_a
      and 'data-target="cancel"' not in row_lost_a
      and page.find("Archived deals") < page.find("Lost Co A"))
check("neither Lost deal appears in the active table too", page.count("Lost Co A") == 1 and page.count("Lost Co B") == 1)


# ======================================================================
# SECTION: Company page — Deal Details deadline overrides, overdue chip,
# admin deadline write path
# ======================================================================
# _deal_card_html renders each of the tenant's own Sell deals in the
# Company page's "Deal Details" section; an overdue deadline (resolved
# through any Dynamo deadline_override) always gets a red-bordered card
# and an overdue chip, admin and tenant alike. Only an admin can write a
# new deadline (?action=update_intro), which PUTs to Pipeline in
# "YYYY/MM/DD" slash format BEFORE writing the Dynamo override, and
# aborts the whole write (no Dynamo touch) if that PUT fails.

past_date = iso_dash(-5)
future_date = iso_dash(30)
people = {"people": [{"id": TENANT_PID, "full_name": "Sella Seller", "email": TENANT_EMAIL, "custom_fields": {}}]}
deal_overdue = {"id": 900, "name": "Sell Deal Overdue", "company": {"name": "Delta Co"},
                "deal_stage": {"id": lf.STAGE_FIRM},
                "custom_fields": cf_sell({lf.DEADLINE_FIELD: past_date.replace("-", "/")}),
                "people": [{"id": TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
deal_no_deadline = {"id": 901, "name": "Sell Deal No Deadline", "company": {"name": "Delta Co"},
                     "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                     "people": [{"id": TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
deal_future = {"id": 902, "name": "Sell Deal Future", "company": {"name": "Delta Co"},
               "deal_stage": {"id": lf.STAGE_FIRM},
               "custom_fields": cf_sell({lf.DEADLINE_FIELD: future_date.replace("-", "/")}),
               "people": [{"id": TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
deals_list = [deal_overdue, deal_no_deadline, deal_future]
fake_s3, fake_table = use_fixture({"people.json": people, "interest_people.json": {"buy": {}},
                                    "deals.json": {"deals": deals_list}})
tenant_rec = lf._resolve_tenant(TENANT_EMAIL)
assert tenant_rec is not None

pipeline_calls = []
def fake_urlopen(req, timeout=15):
    pipeline_calls.append({"url": req.full_url, "data": json.loads(req.data.decode()) if req.data else None})
    return FakeHTTPResponse(200)
lf.urllib.request.urlopen = fake_urlopen

page_company = lf.render_company_page("Delta Co", "Sella Seller", tenant_rec, TENANT_EMAIL, "mydeals",
                                       key=None, view_as=None, edit_mode=False)
check("company page renders the tenant's overdue Sell deal", "Sell Deal Overdue" in page_company)
check("overdue card gets the 'deal-card overdue' class", 'class="deal-card overdue"' in page_company)
check("overdue mailto/update chip text present (tenant, read-only view)",
      "Deadline passed — update or cancel this deal" in page_company)
check("exactly one overdue chip on the page (only deal 900 is overdue)",
      page_company.count("Deadline passed — update or cancel this deal") == 1)
no_deadline_block = page_company.split("Sell Deal No Deadline")[1][:800]
check("a deal with no deadline at all gets no overdue chip nearby", "overdue" not in no_deadline_block)
future_block = page_company.split("Sell Deal Future")[1][:800]
check("a future deadline gets no overdue chip nearby", "overdue" not in future_block)
check("tenant (read-only) view: no ei-deadline input (that's edit-mode only)", 'class="ei-deadline"' not in page_company)

page_company_edit = lf.render_company_page("Delta Co", "Admin", tenant_rec, TENANT_EMAIL, "mydeals",
                                            key=ADMIN_KEY, view_as=TENANT_EMAIL, edit_mode=True)
check("admin edit mode: deadline input present", 'class="ei-deadline"' in page_company_edit)
check("admin edit mode: overdue chip text (non-link <div>, not the tenant mailto <a>)",
      '<div class="overdue-chip">Deadline passed — update or cancel this deal</div>' in page_company_edit)

# Admin deadline write: PUTs Pipeline in slash format, stores a Dynamo
# override, audits actor="admin"
pipeline_calls.clear()
resp = lf.lambda_handler(post_event({"key": ADMIN_KEY, "deal_id": "900", "deadline": "2026-12-25"}), None)
check("admin deadline write -> 200", resp["statusCode"] == 200)
check("admin deadline write makes exactly one Pipeline call", len(pipeline_calls) == 1)
check("admin deadline write sends the slash-format date to Pipeline",
      pipeline_calls and pipeline_calls[0]["data"]["deal"]["custom_fields"][lf.DEADLINE_FIELD] == "2026/12/25")
check("admin deadline write stores a Dynamo deadline_override",
      fake_table.updates and fake_table.updates[-1]["ExpressionAttributeValues"].get(":do") == "2026-12-25")
check("admin deadline write audits actor='admin'", fake_table.puts and fake_table.puts[-1].get("actor") == "admin")

# Pipeline failure aborts the whole write -- no Dynamo touch
def fake_urlopen_fail(req, timeout=15):
    raise lf.urllib.error.HTTPError(req.full_url, 502, "boom", {}, None)
lf.urllib.request.urlopen = fake_urlopen_fail
fake_table.updates.clear()
resp_fail = lf.lambda_handler(post_event({"key": ADMIN_KEY, "deal_id": "900", "deadline": "2026-12-26"}), None)
check("Pipeline 502 on deadline write -> 502", resp_fail["statusCode"] == 502)
check("no Dynamo write happens when the Pipeline PUT fails", len(fake_table.updates) == 0)
lf.urllib.request.urlopen = fake_urlopen

# --- Tenant deadline self-edit (Deal Details card)
check("tenant live card: DEADLINE cell carries the Edit link + hidden picker, page includes the script",
      'class="dc-dl-edit">Edit</a>' in page_company and '<span class="dc-dl-form" hidden>' in page_company
      and 'data-deal-id="900"' in page_company and "dc-dl-save" in lf.TENANT_DEADLINE_SCRIPT
      and lf.TENANT_DEADLINE_SCRIPT in page_company)
check("admin view (edit mode) has no tenant Edit link", 'class="dc-dl-edit"' not in page_company_edit)
_closed_card = lf._deal_card_html(dict(deal_future, deal_stage={"id": lf.OBSOLETE_STAGE_ID}), "Delta Co",
                                  tenant_deadline_edit=True)
_won_card = lf._deal_card_html(dict(deal_future, deal_stage={"id": next(iter(lf.WON_STAGE_IDS))}), "Delta Co",
                               tenant_deadline_edit=True)
check("closed deals: no Edit link", "dc-dl-edit" not in _closed_card and "dc-dl-edit" not in _won_card)

FakeBoto3.SES = FakeSES()
ses_calls.clear(); pipeline_calls.clear(); fake_table.updates.clear(); fake_table.puts.clear()
_new_dl = iso_dash(45)
_old_dl = lf._resolve_deal_deadline(deal_overdue, lf.get_intro_details(TENANT_EMAIL, expand_team=False)[0].get("900"))
check("fixture: deal 900's current resolved deadline is known before the tenant edit", bool(_old_dl))
resp_tenant = lf.lambda_handler(post_event({"deal_id": "900", "deadline": _new_dl},
                                            cookies=[tenant_cookie(TENANT_EMAIL)]), None)
_tbody = json.loads(resp_tenant["body"])
check("tenant can change their own live deal's deadline -> 200 with the new display",
      resp_tenant["statusCode"] == 200 and _tbody.get("deadline") == _new_dl and "dc-hint" not in _tbody.get("display", "x"))
check("tenant deadline save on an overdue deal returns overdue=False for a future date",
      _tbody.get("overdue") is False and 'class="deal-card overdue"' in page_company)
check("card script drops the overdue border + 'Deadline passed' chip in place when overdue is false",
      "res.d.overdue === false" in lf.TENANT_DEADLINE_SCRIPT
      and "card.classList.remove('overdue')" in lf.TENANT_DEADLINE_SCRIPT
      and "card.querySelector('.overdue-chip')" in lf.TENANT_DEADLINE_SCRIPT)
_now = lf.datetime(2026, 10, 5, 3, 0, tzinfo=lf.timezone.utc)
check("_deadline_is_overdue: today/future not overdue, yesterday (UTC) overdue, empty not overdue",
      not lf._deadline_is_overdue("2026-10-05", _now) and not lf._deadline_is_overdue("2026-10-20", _now)
      and lf._deadline_is_overdue("2026-10-04", _now) and not lf._deadline_is_overdue(None, _now))
check("tenant deadline write: ONE Pipeline PUT of only the deadline field, slash format",
      len(pipeline_calls) == 1
      and pipeline_calls[0]["data"]["deal"]["custom_fields"] == {lf.DEADLINE_FIELD: _new_dl.replace("-", "/")})
check("tenant deadline write: Dynamo override + audit with tenant email, old and new dates",
      fake_table.updates and fake_table.updates[-1]["ExpressionAttributeValues"].get(":do") == _new_dl
      and fake_table.puts and fake_table.puts[-1].get("actor") == TENANT_EMAIL
      and fake_table.puts[-1]["old"].get("deadline") == _old_dl
      and fake_table.puts[-1]["new"].get("deadline") == _new_dl)
_dl_mail = ses_calls[-1] if ses_calls else {}
_fmt = lambda iso: f"{lf._parse_dt(iso).strftime('%b')} {lf._parse_dt(iso).day}, {lf._parse_dt(iso).year}"
check("Chad is emailed '<tenant> changed <deal> deadline: <old> → <new>' (only cgracia@)",
      len(ses_calls) == 1 and _dl_mail["Destination"]["ToAddresses"] == ["cgracia@rainmakersecurities.com"]
      and f"{TENANT_EMAIL} changed Sell Deal Overdue deadline: {_fmt(_old_dl)} \u2192 {_fmt(_new_dl)}"
          in _dl_mail["Message"]["Body"]["Text"]["Data"])

pipeline_calls.clear(); ses_calls.clear()
resp_t_past = lf.lambda_handler(post_event({"deal_id": "900", "deadline": iso_dash(-3)},
                                           cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant deadline in the past -> 400, no Pipeline call, no email",
      resp_t_past["statusCode"] == 400 and not pipeline_calls and not ses_calls)
check("tenant deadline of today is allowed by the min-date rule",
      lf._tenant_deadline_min_date() <= lf.datetime.now(lf.timezone.utc).date())
for _extra in ({"next_steps": "x"}, {"notes": "x"}, {"exemption": "7200027"}, {"flag": "stalled"},
               {"status": "7207579"}, {"follow_up": iso_dash(5)}, {"share_loss_reason": True}, {"key": "nope"}):
    _r = lf.lambda_handler(post_event(dict({"deal_id": "900", "deadline": iso_dash(20)}, **_extra),
                                      cookies=[tenant_cookie(TENANT_EMAIL)]), None)
    check(f"tenant deadline request carrying {sorted(_extra)[0]!r} too -> 403, nothing written",
          _r["statusCode"] == 403 and not pipeline_calls)
resp_t_ex = lf.lambda_handler(post_event({"deal_id": "900", "exemption": "7200027"},
                                         cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant still can't write any other admin field (exemption) -> 403", resp_t_ex["statusCode"] == 403)

# Empty deadline -> "Set date"; admin Tenant view (impersonation) gets the link too
_nd_block = page_company.split("Sell Deal No Deadline")[1][:3000]
check("empty deadline: 'Not set' with a 'Set date' link (not 'Edit')",
      'class="dc-dl-edit">Set date</a>' in _nd_block and "Not set" in _nd_block)
page_company_tv = lf.render_company_page("Delta Co", "Admin", tenant_rec, TENANT_EMAIL, "mydeals",
                                         key=ADMIN_KEY, view_as=TENANT_EMAIL, edit_mode=False)
check("admin Tenant view shows the seller Edit link, carrying the key + previewed tenant, plus the script",
      'class="dc-dl-edit">Edit</a>' in page_company_tv
      and f'data-key="{ADMIN_KEY}" data-view-as="{TENANT_EMAIL}"' in page_company_tv
      and lf.TENANT_DEADLINE_SCRIPT in page_company_tv)
check("a real tenant page never carries data-key on the deadline editor",
      'data-key=' not in page_company.split('class="dc-dl"')[1][:300] if 'class="dc-dl"' in page_company else False)
check("deadline script sends key + view_as only when the editor carries data-key",
      "if (box.getAttribute('data-key'))" in lf.TENANT_DEADLINE_SCRIPT
      and "payload.view_as = box.getAttribute('data-view-as')" in lf.TENANT_DEADLINE_SCRIPT)

ses_calls.clear(); pipeline_calls.clear(); fake_table.updates.clear(); fake_table.puts.clear()
_imp_dl = iso_dash(60)
resp_imp = lf.lambda_handler(post_event({"key": ADMIN_KEY, "view_as": TENANT_EMAIL, "deal_id": "900",
                                         "deadline": _imp_dl}), None)
_imp_actor = f"cgracia@rainmakersecurities.com (as {TENANT_EMAIL})"
check("impersonated deadline save -> 200, Pipeline PUT, audit actor 'cgracia@… (as <tenant>)'",
      resp_imp["statusCode"] == 200 and len(pipeline_calls) == 1
      and fake_table.puts and fake_table.puts[-1].get("actor") == _imp_actor
      and fake_table.puts[-1]["new"].get("deadline") == _imp_dl)
check("impersonated deadline save sends NO email (only real seller sessions notify Chad)",
      len(ses_calls) == 0)
pipeline_calls.clear()
resp_imp_past = lf.lambda_handler(post_event({"key": ADMIN_KEY, "view_as": TENANT_EMAIL, "deal_id": "900",
                                              "deadline": iso_dash(-3)}), None)
check("impersonated save runs the tenant rules: past date -> 400, no Pipeline call",
      resp_imp_past["statusCode"] == 400 and not pipeline_calls)
resp_imp_extra = lf.lambda_handler(post_event({"key": ADMIN_KEY, "view_as": TENANT_EMAIL, "deal_id": "900",
                                               "deadline": iso_dash(20), "notes": "x"}), None)
resp_imp_nodl = lf.lambda_handler(post_event({"key": ADMIN_KEY, "view_as": TENANT_EMAIL, "deal_id": "900",
                                              "notes": "x"}), None)
resp_imp_unknown = lf.lambda_handler(post_event({"key": ADMIN_KEY, "view_as": "nobody@example.com",
                                                 "deal_id": "900", "deadline": iso_dash(20)}), None)
check("impersonated request: extra field, no deadline, or unknown tenant -> 403, nothing written",
      resp_imp_extra["statusCode"] == 403 and resp_imp_nodl["statusCode"] == 403
      and resp_imp_unknown["statusCode"] == 403 and not pipeline_calls)
resp_imp_badkey = lf.lambda_handler(post_event({"key": "wrong", "view_as": TENANT_EMAIL, "deal_id": "900",
                                                "deadline": iso_dash(20)}), None)
check("view_as with a wrong admin key gets no impersonation (no cookie -> 403)",
      resp_imp_badkey["statusCode"] == 403 and not pipeline_calls)

lf.urllib.request.urlopen = fake_urlopen_fail
fake_table.updates.clear(); fake_table.puts.clear(); ses_calls.clear()
resp_t_fail = lf.lambda_handler(post_event({"deal_id": "900", "deadline": iso_dash(50)},
                                           cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("Pipeline failure on a tenant deadline write -> 502, no Dynamo write, no audit, no email",
      resp_t_fail["statusCode"] == 502 and not fake_table.updates and not fake_table.puts and not ses_calls)
lf.urllib.request.urlopen = fake_urlopen
FakeBoto3.SES = None

# --- Deal Details EXEMPTION column (Fund Exemption 4006089) + admin selector
check("tenant card: EXEMPTION column right of DEADLINE, amber 'Not set' when empty, no old 'Exemption:' line",
      'dc-label">Deadline' in page_company
      and page_company.index('dc-label">Deadline') < page_company.index('dc-label">Exemption')
      and "Exemption: " not in page_company and 'class="ei-exemption"' not in page_company
      and page_company.split('dc-label">Exemption</span>')[1].startswith(
          '<span class="dc-value">' + lf.DC_NOT_SET_HTML))
_ex_cf = dict(deal_future["custom_fields"]); _ex_cf[lf.EXEMPTION_FIELD] = 7200028
_ex_card = lf._deal_card_html(dict(deal_future, custom_fields=_ex_cf), "Delta Co")
check("card: Fund Exemption 7200028 renders as the short '3(c)(7)' value",
      'dc-label">Exemption</span><span class="dc-value">3(c)(7)</span>' in _ex_card and "Exemption: " not in _ex_card)
_ex_edit = lf._deal_card_html(dict(deal_future, custom_fields=_ex_cf), "Delta Co", edit_mode=True)
check("admin edit mode: exemption selector sits in the column with the current option selected",
      'dc-label">Exemption</span><span class="dc-value"><select class="ei-exemption"' in _ex_edit
      and '<option value="7200028" selected>3(c)(7)</option>' in _ex_edit)
check("admin edit page includes the exemption selector + its change handler",
      'class="ei-exemption"' in page_company_edit and "saveField(el, 'exemption')" in page_company_edit)
check("override newer than Pipeline wins for the exemption",
      lf._resolve_deal_exemption(dict(deal_future, custom_fields=_ex_cf),
                                 {"exemption_override": 7200027, "exemption_override_at": 4102444800}) == 7200027
      and lf._resolve_deal_exemption(dict(deal_future, custom_fields=_ex_cf),
                                     {"exemption_override": 7200027, "exemption_override_at": 1}) == 7200028)
# --- Direct deals hide fund-only fields; Won cards get the green header
_dir_cf = cf_sell({lf.STRUCTURE_FIELD: [lf.DIRECT_STRUCTURE_ID], lf.LAYERS_FIELD: [7000229],
                   lf.TICKET_MAX_FIELD: 1000000, lf.EXEMPTION_FIELD: 7200028,
                   lf.DEADLINE_FIELD: future_date.replace("-", "/")})
_dir_live = dict(deal_future, custom_fields=_dir_cf)
_dir_live_card = lf._deal_card_html(_dir_live, "Delta Co")
_dir_live_edit = lf._deal_card_html(_dir_live, "Delta Co", edit_mode=True)
check("Direct live card: no Exemption/Fees/layers, keeps Size/valuation/Net/Deadline/Structure",
      all('dc-label">Exemption' not in c and 'dc-label">Fees' not in c and "dc-fees" not in c
          and "2-Layer" not in c and "3(c)" not in c and "ei-exemption" not in c
          and 'dc-label">Size' in c and 'dc-label">Net price' in c and 'dc-label">Deadline' in c
          and 'dc-label">Structure</span><span class="dc-value">Direct</span>' in c
          for c in (_dir_live_card, _dir_live_edit)))
check("Direct live card: blank fees/exemption never flag terms incomplete",
      lf._deal_terms_complete(_dir_live)
      and not {"Fund Exemption", "One-Time Fee", "Mgmt Fee", "Carry", "Number of Layers"}
      & set(lf._deal_terms_missing(_dir_live))
      and lf._my_deal_visibility_state(_dir_live, None, False) == "live"
      and "Provide deal terms" not in lf._my_deal_action_chip_html("902", "Delta Co", False, False, "live"))
_dir_won = dict(_dir_live, deal_stage={"id": 111802}, closed_time="2026/03/31 12:00:00 -0400")
_dir_won_card = lf._deal_card_html(_dir_won, "Delta Co")
check("Direct + Won card: no exemption, fees or deadline; green Won header replaces the grey stage",
      'dc-label">Exemption' not in _dir_won_card and 'dc-label">Fees' not in _dir_won_card
      and 'dc-label">Deadline' not in _dir_won_card and "Not set" not in _dir_won_card
      and '<div class="deal-card-won">&#10003; Won · Mar 31, 2026</div>' in _dir_won_card
      and "deal-card-stage" not in _dir_won_card and "dc-closed-label" not in _dir_won_card
      and "--won-green:" in page_company and ".deal-card-won {" in page_company
      and "prefers-color-scheme: dark" in page_company)
_fund_cf = cf_sell({lf.STRUCTURE_FIELD: [lf.SPV_STRUCTURE_ID], lf.LAYERS_FIELD: [7000229],
                    lf.TICKET_MAX_FIELD: 1000000})
_fund_live = dict(deal_future, custom_fields=_fund_cf)
_fund_card = lf._deal_card_html(_fund_live, "Delta Co")
check("Fund/SPV card unchanged: Exemption + Fees render with 'Not set' when blank",
      'dc-label">Exemption</span><span class="dc-value">' + lf.DC_NOT_SET_HTML in _fund_card
      and 'dc-label">Fees</span>' in _fund_card and _fund_card.count(lf.DC_NOT_SET_HTML) >= 4
      and "Fund · 2-Layer" in _fund_card and "deal-card-stage" in _fund_card
      and not lf._deal_terms_complete(_fund_live)
      and {"Fund Exemption", "One-Time Fee", "Mgmt Fee", "Carry"} <= set(lf._deal_terms_missing(_fund_live)))
_fund_won_card = lf._deal_card_html(dict(_fund_live, deal_stage={"id": 111802},
                                         closed_time="2026/03/31 12:00:00 -0400"), "Delta Co")
check("Fund + Won card: Exemption/Fees stay, Deadline dropped, green Won header",
      'dc-label">Exemption' in _fund_won_card and 'dc-label">Fees' in _fund_won_card
      and 'dc-label">Deadline' not in _fund_won_card and "deal-card-won" in _fund_won_card)
_lost_card = lf._deal_card_html(dict(_fund_live, deal_stage={"id": lf.OBSOLETE_STAGE_ID}), "Delta Co")
check("closed-down card unchanged: grey stage label, Deadline kept, no green Won header",
      "deal-card-stage" in _lost_card and 'dc-label">Deadline' in _lost_card and "deal-card-won" not in _lost_card)
pipeline_calls.clear(); fake_table.updates.clear()
resp_ex = lf.lambda_handler(post_event({"key": ADMIN_KEY, "deal_id": "900", "exemption": "7200027"}), None)
check("admin exemption write -> 200, one Pipeline PUT of the int option id, Dynamo override, admin audit",
      resp_ex["statusCode"] == 200 and len(pipeline_calls) == 1
      and pipeline_calls[0]["data"]["deal"]["custom_fields"][lf.EXEMPTION_FIELD] == 7200027
      and fake_table.updates and fake_table.updates[-1]["ExpressionAttributeValues"].get(":eo") == 7200027
      and fake_table.puts[-1].get("actor") == "admin")
pipeline_calls.clear()
resp_ex_bad = lf.lambda_handler(post_event({"key": ADMIN_KEY, "deal_id": "900", "exemption": "123"}), None)
check("admin exemption write with an unknown option -> 400, no Pipeline call",
      resp_ex_bad["statusCode"] == 400 and not pipeline_calls)
lf.urllib.request.urlopen = fake_urlopen_fail
fake_table.updates.clear()
resp_ex_fail = lf.lambda_handler(post_event({"key": ADMIN_KEY, "deal_id": "900", "exemption": "7200028"}), None)
check("Pipeline failure on exemption write -> 502, no Dynamo write",
      resp_ex_fail["statusCode"] == 502 and len(fake_table.updates) == 0)
lf.urllib.request.urlopen = fake_urlopen
resp_ex_tenant = lf.lambda_handler(post_event({"deal_id": "900", "exemption": "7200027"},
                                              cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant exemption write is rejected with 403", resp_ex_tenant["statusCode"] == 403)

# No auth at all -> 403
resp_noauth = lf.lambda_handler(post_event({"deal_id": "900", "next_steps": "x"}), None)
check("no admin key and no identity cookie -> 403", resp_noauth["statusCode"] == 403)

# A deal belonging to a different tenant is rejected for a tenant write
other_people = {"people": people["people"] + [{"id": 42, "full_name": "Other Tenant", "email": "other@example.com",
                                                "custom_fields": {}}]}
other_deal = {"id": 950, "name": "Other's Deal", "company": {"name": "Other Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
              "custom_fields": cf_sell(), "people": [{"id": 42}], "updated_at": "2026-08-01T00:00:00Z"}
use_fixture({"people.json": other_people, "interest_people.json": {"buy": {}},
             "deals.json": {"deals": deals_list + [other_deal]}})
resp_foreign = lf.lambda_handler(post_event({"deal_id": "900", "next_steps": "hack"},
                                             cookies=[tenant_cookie("other@example.com")]), None)
check("a tenant writing on a deal linked to a DIFFERENT tenant is rejected", resp_foreign["statusCode"] == 403)
pipeline_calls.clear()
resp_foreign_dl = lf.lambda_handler(post_event({"deal_id": "900", "deadline": iso_dash(20)},
                                                cookies=[tenant_cookie("other@example.com")]), None)
check("a tenant can't change ANOTHER tenant's deal deadline -> 403, no Pipeline call",
      resp_foreign_dl["statusCode"] == 403 and not pipeline_calls)
resp_imp_foreign = lf.lambda_handler(post_event({"key": ADMIN_KEY, "view_as": "other@example.com",
                                                 "deal_id": "900", "deadline": iso_dash(20)}), None)
check("impersonating a tenant who doesn't own the deal -> 403, no Pipeline call",
      resp_imp_foreign["statusCode"] == 403 and not pipeline_calls)


# ======================================================================
# SECTION: Pipeline is the source of truth — card overrides yield to
# Pipeline (deadline, exemption, deal stage, intro status)
# ======================================================================
# (1) Pipeline's real updated_at format must parse, so a later Pipeline
# edit beats an older override; (2) an override stops counting once the
# deal's source refreshed more than OVERRIDE_REFRESH_GRACE_SECONDS after it.

def _pl_ts(dt):
    """A datetime in Pipeline's real updated_at format, e.g. "2026/10/05 14:03:22 -0400"."""
    return dt.astimezone(timezone(timedelta(hours=-4))).strftime("%Y/%m/%d %H:%M:%S %z")

check("Pipeline's real timestamp format parses: '2026/10/05 14:03:22 -0400'",
      lf._parse_pipeline_ts("2026/10/05 14:03:22 -0400")
      == datetime(2026, 10, 5, 18, 3, 22, tzinfo=timezone.utc)
      and _pl_ts(datetime(2026, 10, 5, 18, 3, 22, tzinfo=timezone.utc)) == "2026/10/05 14:03:22 -0400")

SOT_PID = 31
SOT_EMAIL = "sot-seller@example.com"
_now_dt = datetime.now(timezone.utc)
_ov_at = (_now_dt - timedelta(hours=3)).timestamp()          # card save 3h ago
_pl_after = _pl_ts(_now_dt - timedelta(hours=1))             # Pipeline edited 1h ago (after the save)
_pl_before = _pl_ts(_now_dt - timedelta(hours=5))            # Pipeline last touched before the save
_sot_dl_pipeline = iso_dash(40)
_sot_override = {"deadline_override": iso_dash(10), "deadline_override_at": _ov_at,
                 "exemption_override": 7200028, "exemption_override_at": _ov_at,
                 "stage_override": lf.HOLD_STAGE_ID, "stage_override_at": _ov_at,
                 "status_override": 7207580, "override_at": _ov_at}

def _sot_deal(updated_at, deal_id=7701):
    return {"id": deal_id, "name": "SOT Deal", "company": {"name": "SOT Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
            "custom_fields": cf_sell({lf.DEADLINE_FIELD: _sot_dl_pipeline.replace("-", "/"),
                                      lf.EXEMPTION_FIELD: 7200027, lf.INTRO_STATUS_FIELD: [7207579]}),
            "people": [{"id": SOT_PID}], "updated_at": updated_at}

def _sot_resolved(deal, entry):
    return (lf._resolve_deal_deadline(deal, entry), lf._resolve_deal_exemption(deal, entry),
            lf._resolve_deal_stage(deal, entry), lf._resolve_intro_status(deal, entry)["id"])

_sot_pipeline_vals = (_sot_dl_pipeline, 7200027, lf.STAGE_FIRM, 7207579)
_sot_override_vals = (iso_dash(10), 7200028, lf.HOLD_STAGE_ID, 7207580)
lf._req_cache_reset()
check("override_is_current: Pipeline edited AFTER the save (real format) -> Pipeline wins",
      not lf._override_is_current(_sot_deal(_pl_after), _ov_at))
check("override_is_current: Pipeline last touched BEFORE the save, no refresh known -> override wins",
      lf._override_is_current(_sot_deal(_pl_before), _ov_at))
check("all four overlays show Pipeline's value when Pipeline was edited after the card save (real format)",
      _sot_resolved(_sot_deal(_pl_after), _sot_override) == _sot_pipeline_vals)
check("all four overlays still show the override before any later Pipeline edit or refresh",
      _sot_resolved(_sot_deal(_pl_before), _sot_override) == _sot_override_vals)

def _sot_fixture(deals_lm):
    _people = {"people": [{"id": SOT_PID, "full_name": "Sot Seller", "email": SOT_EMAIL, "custom_fields": {}}]}
    use_fixture({"people.json": _people, "interest_people.json": {"buy": {}},
                 "deals.json": {"deals": [_sot_deal(_pl_before)]}},
                last_modified={lf.DEALS_KEY: deals_lm})
    lf._req_cache_reset()
    return lf.get_deals_list()[0]

_d = _sot_fixture(_now_dt - timedelta(minutes=30))   # refreshed 2.5h after the save
check("deals.json refreshed well after the save -> all four overlays yield to Pipeline (even with an old updated_at)",
      _sot_resolved(_d, _sot_override) == _sot_pipeline_vals)
_d = _sot_fixture(datetime.fromtimestamp(_ov_at + 5 * 60, tz=timezone.utc))   # within the grace window
check("deals.json refreshed within the grace window after the save -> override still wins",
      _sot_resolved(_d, _sot_override) == _sot_override_vals)
_d = _sot_fixture(datetime.fromtimestamp(_ov_at - 60, tz=timezone.utc))      # snapshot older than the save
check("deals.json older than the save -> override wins",
      _sot_resolved(_d, _sot_override) == _sot_override_vals)

# Closed deals use the closed list's own last_updated
lf._req_cache_reset()
lf._closed_deals_cache["source_at"] = (_now_dt - timedelta(minutes=20)).timestamp()
_closed_times = lf._deal_source_times([], [{"id": 7702}])
check("closed deals take their refresh time from the closed list's last_updated",
      _closed_times.get("7702") == lf._closed_deals_cache["source_at"])
lf._req_cache["deal_source_at"] = _closed_times
check("closed deal refreshed after the grace -> Pipeline wins",
      not lf._override_is_current(_sot_deal(_pl_before, deal_id=7702), _ov_at))
lf._closed_deals_cache["source_at"] = None

# End to end: the Deal Details card shows Pipeline's deadline + exemption
_d = _sot_fixture(_now_dt - timedelta(minutes=30))
_card = lf._deal_card_html(_d, "SOT Co", _sot_override)
_pipe_dl = lf._parse_dt(_sot_dl_pipeline)
check("Deal Details card shows Pipeline's deadline and exemption once refreshed, not the stale override",
      f"{_pipe_dl.strftime('%b')} {_pipe_dl.day}, {_pipe_dl.year}" in _card
      and 'dc-label">Exemption</span><span class="dc-value">3(c)(1)</span>' in _card)
lf._req_cache_reset()
_card2 = lf._deal_card_html(_sot_deal(_pl_after), "SOT Co", _sot_override)
check("Deal Details card shows Pipeline's values when Pipeline's real-format updated_at is after the save",
      f"{_pipe_dl.strftime('%b')} {_pipe_dl.day}, {_pipe_dl.year}" in _card2 and "3(c)(1)</span>" in _card2)

# Other Pipeline updated_at readers use the same real format
_real = "2026/10/05 14:03:22 -0400"
_real_epoch = datetime(2026, 10, 5, 18, 3, 22, tzinfo=timezone.utc).timestamp()
check("intro last-update time reads Pipeline's real updated_at format",
      lf._intro_last_update_epoch({"updated_at": _real}, {}) == _real_epoch)

_tile_buyer = {"tier": "qp", "ticket_range": (None, None), "person_id": 99001, "iqf_pending": False}
_recent_real = _pl_ts(_now_dt - timedelta(days=30))
_old_real = _pl_ts(_now_dt - timedelta(days=500))
_tile_recent = lf._buyer_tile_html(dict(_tile_buyer, updated_at=_recent_real), "x@example.com")
_tile_admin = lf._buyer_tile_html(dict(_tile_buyer, updated_at=_old_real), "x@example.com", is_admin=True,
                                  buyer_name="Ann Buyer")
check("buyer tiles (tenant and admin) carry no activity dot at all",
      all("buyer-dot" not in t and "Active within 12 months" not in t and "No recent activity" not in t
          for t in (_tile_recent, _tile_admin))
      and "buyer-dot" not in open(lf.__file__).read())

use_fixture({"people.json": {"people": [{"id": 99002, "full_name": "Real Fmt", "email": "rf@example.com",
                                          "updated_at": "2026/09/14 09:30:00 -0400", "custom_fields": {}}]},
             "interest_people.json": {"buy": {"RealFmt Co": [99002]}}, "deals.json": {"deals": []}})
_rf_row = next((r for r in lf.get_company_table() if r["company"] == "RealFmt Co"), {})
check("Demand Board latest interest reads people's real updated_at format",
      _rf_row.get("latest_interest_display") == "Sep 2026"
      and _rf_row.get("latest_interest_ts") == int(datetime(2026, 9, 14, 13, 30, tzinfo=timezone.utc).timestamp()))

# ======================================================================
# SECTION: Deal Details — SPV valuation cell (custom_label_4009563, billions)
# ======================================================================
check("valuation parsing: B / M / lower-case / commas / $ -> whole dollars",
      lf._parse_valuation_input("4.2B") == 4_200_000_000 and lf._parse_valuation_input("$850M") == 850_000_000
      and lf._parse_valuation_input("850m") == 850_000_000
      and lf._parse_valuation_input("4,200,000,000") == 4_200_000_000
      and lf._parse_valuation_input(" $1.25 bn ") == 1_250_000_000)
check("valuation parsing: zero, negative, unparseable and sub-$1M rejected",
      all(lf._parse_valuation_input(v) is None for v in ("0", "-5B", "abc", "4.2X", "", None, "500k", "$0M", True)))
check("valuation display: $4.0B / $4.2B / $1.25B / $850M",
      [lf._fmt_valuation_billions(b) for b in (4.0, 4.2, 1.25, 0.85)] == ["$4.0B", "$4.2B", "$1.25B", "$850M"])

EV_EMAIL = "ev-seller@example.com"
EV_PID = 41
EV_OTHER_EMAIL = "ev-other@example.com"
EV_OTHER_PID = 42
_ev_people = {"people": [
    {"id": EV_PID, "full_name": "Eve Seller", "email": EV_EMAIL, "custom_fields": {}},
    {"id": EV_OTHER_PID, "full_name": "Otto Seller", "email": EV_OTHER_EMAIL, "custom_fields": {}}]}

def _ev_deal(deal_id, name, extra, pid=EV_PID, stage=None):
    return {"id": deal_id, "name": name, "company": {"name": "EV Co"},
            "deal_stage": {"id": stage or lf.STAGE_FIRM}, "custom_fields": cf_sell(extra),
            "people": [{"id": pid}], "updated_at": "2026/08/01 09:00:00 -0400"}

ev_fund = _ev_deal(8801, "EV Fund Deal", {lf.STRUCTURE_FIELD: [lf.SPV_STRUCTURE_ID], lf.EST_VAL_FIELD: 4.0,
                                          lf.NET_FIELD: 30})
ev_direct = _ev_deal(8802, "EV Direct Deal", {lf.STRUCTURE_FIELD: [6250090], lf.NET_FIELD: 30})
ev_newalloc = _ev_deal(8803, "EV New Alloc", {lf.STRUCTURE_FIELD: [lf.SPV_STRUCTURE_ID],
                                              lf.SELLER_ROLE_FIELD: [lf.SR_NEW_ALLOCATION_ID]})
ev_unknown = _ev_deal(8804, "EV Unknown", {lf.STRUCTURE_FIELD: [lf.SPV_STRUCTURE_ID], lf.EST_VAL_FIELD: 0})
ev_foreign = _ev_deal(8805, "EV Foreign Fund", {lf.STRUCTURE_FIELD: [lf.SPV_STRUCTURE_ID], lf.EST_VAL_FIELD: 2.0},
                      pid=EV_OTHER_PID)
ev_closed = _ev_deal(8806, "EV Closed Fund", {lf.STRUCTURE_FIELD: [lf.SPV_STRUCTURE_ID], lf.EST_VAL_FIELD: 1.0},
                     stage=lf.OBSOLETE_STAGE_ID)
_ev_fake_s3, ev_table = use_fixture({"people.json": _ev_people, "interest_people.json": {"buy": {}},
                                     "deals.json": {"deals": [ev_fund, ev_direct, ev_newalloc, ev_unknown, ev_foreign]}},
                                    ses=FakeSES())
lf._closed_deals_cache["deals"] = [ev_closed]

_c_fund = lf._deal_card_html(ev_fund, "EV Co", tenant_deadline_edit=True)
_c_direct = lf._deal_card_html(ev_direct, "EV Co", tenant_deadline_edit=True)
_c_new = lf._deal_card_html(ev_newalloc, "EV Co", tenant_deadline_edit=True)
_c_unk = lf._deal_card_html(ev_unknown, "EV Co", tenant_deadline_edit=True)
check("Fund deal: EST. VALUATION cell with $4.0B and Edit link, NO '/ sh' line",
      'dc-label">Est. valuation</span>' in _c_fund and '<span class="dc-ev-value">$4.0B</span>' in _c_fund
      and "/ sh" not in _c_fund and "dc-sub" not in _c_fund and 'class="dc-ev-edit">Edit</a>' in _c_fund
      and 'dc-label">Net</span>' not in _c_fund)
_c_direct_set = lf._deal_card_html(dict(ev_direct, custom_fields=dict(ev_direct["custom_fields"],
                                                                      **{lf.EST_VAL_FIELD: 1.25})),
                                   "EV Co", tenant_deadline_edit=True)
check("Direct deal: second cell is EST. VALUATION 'Not provided' + 'Set value' when blank, no NET cell",
      'dc-label">Est. valuation</span>' in _c_direct
      and '<span class="dc-ev-value"><span class="dc-not-set">Not provided</span></span>' in _c_direct
      and 'class="dc-ev-edit">Set value</a>' in _c_direct
      and 'dc-label">Net</span>' not in _c_direct and "/ sh" not in _c_direct)
check("Direct deal with a valuation: '$1.25B' + Edit, net only in the NET PRICE cell",
      '<span class="dc-ev-value">$1.25B</span><a href="#" class="dc-ev-edit">Edit</a>' in _c_direct_set
      and 'dc-label">Net</span>' not in _c_direct_set and _dc_np_value(_c_direct_set) == "$30.00"
      and "$30<" not in _c_direct_set.replace("$30.00", ""))
check("New allocation Fund deal: 'PRE-MONEY VALUATION' label; unset -> amber 'Not provided' + 'Set value'",
      'dc-label">Pre-money valuation</span>' in _c_new
      and '<span class="dc-not-set">Not provided</span>' in _c_new.split("dc-price")[1][:600]
      and 'class="dc-ev-edit">Set value</a>' in _c_new)
check("stored 0 (seller ticked Unknown) -> amber 'Unknown' + 'Set value'",
      '<span class="dc-not-set">Unknown</span>' in _c_unk and 'class="dc-ev-edit">Set value</a>' in _c_unk)
_c_admin = lf._deal_card_html(ev_fund, "EV Co", edit_mode=True)
check("admin edit mode: valuation input sits in the cell (saves on change), no tenant editor",
      'class="ei-est-val" data-deal-id="8801" data-field="est_valuation" value="$4.0B"' in _c_admin
      and "dc-ev-edit" not in _c_admin)
_ev_src = open(lf.__file__).read()
check("grid CSS: 4 equal columns; labels never wrap; 2 columns below 640px or when the card is too narrow",
      "grid-template-columns: repeat(4, minmax(0, 1fr));" in _ev_src
      and "white-space: nowrap;" in _ev_src.split(".dc-label {{")[1][:300]
      and "@media (max-width: 640px) {{\n    .deal-card-metrics {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}" in _ev_src
      and "@container (max-width: 527px)" in _ev_src)

_ev_tenant = lf._resolve_tenant(EV_EMAIL)
_ev_page = lf.render_company_page("EV Co", "Eve Seller", _ev_tenant, EV_EMAIL, "mydeals",
                                  key=None, view_as=None, edit_mode=False)
check("tenant company page carries the valuation editor + its script",
      'class="dc-ev-edit"' in _ev_page and lf.TENANT_EST_VAL_SCRIPT in _ev_page)

ev_pipeline = []
def _ev_urlopen(req, timeout=15):
    ev_pipeline.append({"url": req.full_url, "data": json.loads(req.data.decode()) if req.data else None})
    return FakeHTTPResponse(200)
def _ev_urlopen_fail(req, timeout=15):
    raise lf.urllib.error.HTTPError(req.full_url, 502, "boom", {}, None)
lf.urllib.request.urlopen = _ev_urlopen

def _ev_post(body, email=EV_EMAIL):
    return lf.lambda_handler(post_event(body, cookies=[tenant_cookie(email)] if email else []), None)

ses_calls.clear()
_r = _ev_post({"deal_id": "8801", "est_valuation": "4.2B"})
check("tenant can edit their own Fund deal's valuation -> 200 with the new display",
      _r["statusCode"] == 200 and json.loads(_r["body"]).get("display") == "$4.2B")
check("valuation save: ONE Pipeline PUT of only the valuation field, in billions",
      len(ev_pipeline) == 1 and ev_pipeline[0]["data"]["deal"]["custom_fields"] == {lf.EST_VAL_FIELD: 4.2})
check("valuation save: Dynamo override + audit (tenant email, old 4.0 -> new 4.2)",
      ev_table.updates and ev_table.updates[-1]["ExpressionAttributeValues"].get(":evo") == lf.Decimal("4.2")
      and ev_table.puts[-1].get("actor") == EV_EMAIL
      and ev_table.puts[-1]["old"].get("est_valuation") == lf.Decimal("4.0")
      and ev_table.puts[-1]["new"].get("est_valuation") == lf.Decimal("4.2"))
check("real seller save emails cgracia@: '<email> changed <deal> est. valuation: $4.0B → $4.2B'",
      len(ses_calls) == 1 and ses_calls[-1]["Destination"]["ToAddresses"] == ["cgracia@rainmakersecurities.com"]
      and f"{EV_EMAIL} changed EV Fund Deal est. valuation: $4.0B \u2192 $4.2B"
          in ses_calls[-1]["Message"]["Body"]["Text"]["Data"])

for _bad in ("0", "-5B", "abc", "500k"):
    ev_pipeline.clear()
    _r = _ev_post({"deal_id": "8801", "est_valuation": _bad})
    check(f"invalid valuation {_bad!r} -> 400, no Pipeline call", _r["statusCode"] == 400 and not ev_pipeline)

ev_pipeline.clear(); ses_calls.clear()
_r_dir = _ev_post({"deal_id": "8802", "est_valuation": "4.2B"})
check("tenant valuation edit works on a Direct (non-Fund) deal too -> 200, PUT 4.2",
      _r_dir["statusCode"] == 200 and ev_pipeline[-1]["data"]["deal"]["custom_fields"] == {lf.EST_VAL_FIELD: 4.2})
ev_pipeline.clear(); ses_calls.clear()
_r_closed = _ev_post({"deal_id": "8806", "est_valuation": "4.2B"})
_r_foreign = _ev_post({"deal_id": "8805", "est_valuation": "4.2B"})
check("tenant valuation edit refused on a closed deal (409) and another tenant's deal (403)",
      _r_closed["statusCode"] == 409 and _r_foreign["statusCode"] == 403
      and not ev_pipeline and not ses_calls)
for _extra in ({"deadline": iso_dash(20)}, {"notes": "x"}, {"exemption": "7200027"}, {"next_steps": "x"}):
    _r = _ev_post(dict({"deal_id": "8801", "est_valuation": "4.2B"}, **_extra))
    check(f"tenant valuation request carrying {sorted(_extra)[0]!r} too -> 403, nothing written",
          _r["statusCode"] == 403 and not ev_pipeline)

ses_calls.clear(); ev_table.puts.clear()
_r_imp = lf.lambda_handler(post_event({"key": ADMIN_KEY, "view_as": EV_EMAIL, "deal_id": "8801",
                                       "est_valuation": "$4.5B"}), None)
check("impersonated valuation save -> 200, audited as 'cgracia@… (as <tenant>)', NO email",
      _r_imp["statusCode"] == 200 and ev_table.puts[-1].get("actor") == f"cgracia@rainmakersecurities.com (as {EV_EMAIL})"
      and not ses_calls)
_r_imp_dir = lf.lambda_handler(post_event({"key": ADMIN_KEY, "view_as": EV_EMAIL, "deal_id": "8802",
                                           "est_valuation": "4.5B"}), None)
check("impersonated valuation save on a Direct deal -> 200 (valuation applies to every structure)",
      _r_imp_dir["statusCode"] == 200)
ev_pipeline.clear(); ses_calls.clear()
_r_adm = lf.lambda_handler(post_event({"key": ADMIN_KEY, "deal_id": "8802", "est_valuation": "850m"}), None)
check("Admin view save on a Direct deal -> 200, Pipeline PUT 0.85, actor admin, NO email",
      _r_adm["statusCode"] == 200 and ev_pipeline[-1]["data"]["deal"]["custom_fields"] == {lf.EST_VAL_FIELD: 0.85}
      and ev_table.puts[-1].get("actor") == "admin" and not ses_calls)

lf.urllib.request.urlopen = _ev_urlopen_fail
ev_table.updates.clear(); ev_table.puts.clear(); ses_calls.clear()
_r_fail = _ev_post({"deal_id": "8801", "est_valuation": "5B"})
check("Pipeline failure on a valuation save -> 502, no Dynamo write, no audit, no email",
      _r_fail["statusCode"] == 502 and not ev_table.updates and not ev_table.puts and not ses_calls)
lf.urllib.request.urlopen = _ev_urlopen

lf._req_cache_reset()
_ev_ov = {"est_val_override": lf.Decimal("4.2"), "est_val_override_at": (_now_dt - timedelta(hours=3)).timestamp()}
check("valuation override wins until Pipeline moves on",
      lf._resolve_deal_est_val(dict(ev_fund, updated_at=_pl_ts(_now_dt - timedelta(hours=5))), _ev_ov) == 4.2)
check("a Pipeline edit after the card save wins (real format '2026/10/05 14:03:22 -0400' style)",
      lf._resolve_deal_est_val(dict(ev_fund, updated_at=_pl_ts(_now_dt - timedelta(hours=1))), _ev_ov) == 4.0
      and lf._override_is_current({"id": 1, "updated_at": "2026/10/05 14:03:22 -0400"},
                                  datetime(2026, 10, 5, 17, 0, tzinfo=timezone.utc).timestamp()) is False)

# ======================================================================
# SECTION: Deal Details — NET PRICE edit (Sell only; PUT clears gross)
# ======================================================================
check("net price parsing: dollars with up to 2 decimals, $ and commas ok",
      lf._parse_net_price_input("110.25") == 110.25 and lf._parse_net_price_input("$1,250") == 1250.0
      and lf._parse_net_price_input(" 30 ") == 30.0 and lf._parse_net_price_input(".5") == 0.5)
check("net price parsing: zero, negative, >2 decimals, words, blank rejected",
      all(lf._parse_net_price_input(v) is None
          for v in ("0", "0.00", "-5", "110.255", "abc", "", None, "4.2B", "1e3", True, "$")))

np_sell = _ev_deal(8811, "NP Sell Deal", {lf.STRUCTURE_FIELD: [6250090], lf.NET_FIELD: 30, lf.GROSS_FIELD: 31.5})
np_buy = dict(_ev_deal(8812, "NP Buy Deal", {}),
              custom_fields={lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID], lf.GROSS_FIELD: 31.5, lf.NET_FIELD: 30})
np_foreign = _ev_deal(8813, "NP Foreign Deal", {lf.NET_FIELD: 12}, pid=EV_OTHER_PID)
_np_s3, np_table = use_fixture({"people.json": _ev_people, "interest_people.json": {"buy": {}},
                                "deals.json": {"deals": [np_sell, np_buy, np_foreign]}}, ses=FakeSES())

_np_c_sell = lf._deal_card_html(np_sell, "EV Co", tenant_deadline_edit=True)
_np_c_buy = lf._deal_card_html(np_buy, "EV Co", tenant_deadline_edit=True)
_np_c_admin = lf._deal_card_html(np_sell, "EV Co", edit_mode=True, admin_key=ADMIN_KEY)
_np_c_ro = lf._deal_card_html(np_sell, "EV Co")
check("net price: Sell deal card shows the ⓘ popover (exact copy) and an Edit link under $30.00",
      'class="dc-info"' in _np_c_sell and lf._esc(lf.NET_PRICE_INFO_TEXT) in _np_c_sell
      and '<span class="dc-np-value">$30.00</span><a href="#" class="dc-np-edit">Edit</a>' in _np_c_sell
      and lf.NET_PRICE_INFO_TEXT == ("Net price is the price per share (or unit) the seller receives. For a new "
                                     "allocation, this should match the round's price per share. It never includes "
                                     "one-time fees, upfront management fees, or broker commissions — those are "
                                     "handled separately."))
check("net price: the edit form repeats the popover copy above the input",
      f'<span class="dc-np-help">{lf._esc(lf.NET_PRICE_INFO_TEXT)}</span><input type="text" class="dc-np-input"'
      in _np_c_sell)
check("net price: Buy deal GROSS PRICE is read-only -- no Edit link, no ⓘ",
      _dc_cell(_np_c_buy, "Gross price") == "$31.50" and "dc-np" not in _np_c_buy and "dc-info" not in _np_c_buy)
check("net price: Admin view card carries the editor with the admin key (no view_as)",
      f'class="dc-np" data-deal-id="8811" data-key="{ADMIN_KEY}">' in _np_c_admin)
check("net price: no Edit link outside an editing context (ⓘ still shown)",
      "dc-np-edit" not in _np_c_ro and 'class="dc-info"' in _np_c_ro)
_np_page = lf.render_company_page("EV Co", "Eve Seller", lf._resolve_tenant(EV_EMAIL), EV_EMAIL, "mydeals",
                                  key=None, view_as=None, edit_mode=False)
check("tenant company page carries the net price editor + its script once",
      'class="dc-np-edit"' in _np_page and _np_page.count(lf.TENANT_NET_PRICE_SCRIPT) == 1)
check("net price script: empty submit does nothing; invalid input shows the friendly message",
      "if (!raw) { return; }" in lf.TENANT_NET_PRICE_SCRIPT
      and json.dumps(lf.NET_PRICE_INVALID_MSG) in lf.TENANT_NET_PRICE_SCRIPT)

ev_pipeline.clear(); ses_calls.clear(); np_table.updates.clear(); np_table.puts.clear()
lf.urllib.request.urlopen = _ev_urlopen
_r = _ev_post({"deal_id": "8811", "net_price": "$32.75"})
_rb = json.loads(_r["body"])
check("tenant net price save -> 200 with the new display",
      _r["statusCode"] == 200 and _rb.get("display") == "$32.75" and _rb.get("net_price") == 32.75)
check("net price save: ONE Pipeline PUT with Net = new value AND Gross cleared (null), nothing else",
      len(ev_pipeline) == 1 and "/deals/8811.json" in ev_pipeline[0]["url"]
      and ev_pipeline[0]["data"] == {"deal": {"custom_fields": {lf.NET_FIELD: 32.75, lf.GROSS_FIELD: None}}})
check("net price save: Dynamo override + audit (tenant actor, old net 30, new net 32.75, old gross 31.5 cleared)",
      bool(np_table.updates) and np_table.updates[-1]["ExpressionAttributeValues"].get(":npo") == lf.Decimal("32.75")
      and np_table.puts[-1].get("actor") == EV_EMAIL
      and np_table.puts[-1]["old"].get("net_price") == lf.Decimal("30.0")
      and np_table.puts[-1]["old"].get("gross_price") == lf.Decimal("31.5")
      and np_table.puts[-1]["new"].get("net_price") == lf.Decimal("32.75")
      and np_table.puts[-1]["new"].get("gross_cleared") is True and bool(np_table.puts[-1]["new"].get("at")))
_np_mail = ses_calls[-1] if ses_calls else {}
_np_body = _np_mail.get("Message", {}).get("Body", {}).get("Text", {}).get("Data", "")
check("net price save emails Chad: subject 'Net price changed: <Company> <deal_id>', old → new, cleared gross, actor, link",
      len(ses_calls) == 1 and _np_mail["Destination"]["ToAddresses"] == ["cgracia@rainmakersecurities.com"]
      and _np_mail["Message"]["Subject"]["Data"] == "Net price changed: EV Co 8811"
      and "$30.00 → $32.75" in _np_body and "was $31.50" in _np_body and EV_EMAIL in _np_body
      and "https://app.pipelinecrm.com/deals/8811" in _np_body)

_np_ov = {"net_override": lf.Decimal("32.75"), "net_override_at": time.time() - 60}
lf._req_cache_reset()
_np_after = lf._deal_card_html(dict(np_sell, updated_at=_pl_ts(_now_dt - timedelta(hours=2))), "EV Co", _np_ov,
                               tenant_deadline_edit=True)
check("after saving, the card shows the new net (override bridges until Pipeline catches up)",
      _dc_np_value(_np_after) == "$32.75" and 'value="32.75"' in _np_after)
_np_spv_after = lf._deal_card_html(dict(np_sell, updated_at=_pl_ts(_now_dt - timedelta(hours=2)),
                                        custom_fields=dict(np_sell["custom_fields"],
                                                           **{lf.STRUCTURE_FIELD: [lf.SPV_STRUCTURE_ID]})),
                                   "EV Co", _np_ov, tenant_deadline_edit=True)
check("a net save shows ONLY in the NET PRICE cell: no second-cell NET, no '/ sh' line (Direct and SPV)",
      all(c.count("$32.75") == 1 and 'dc-label">Net</span>' not in c and "/ sh" not in c
          and _dc_np_value(c) == "$32.75" for c in (_np_after, _np_spv_after)))
check("net override blanks gross until Pipeline catches up; a later Pipeline edit wins",
      lf._resolve_deal_gross(dict(np_sell, updated_at=_pl_ts(_now_dt - timedelta(hours=2))), _np_ov) is None
      and lf._resolve_deal_net(dict(np_sell, updated_at=_pl_ts(_now_dt + timedelta(hours=1))), _np_ov) == 30.0)

for _bad in ("0", "-3", "abc", "12.345", ""):
    ev_pipeline.clear(); np_table.updates.clear(); ses_calls.clear()
    _r = _ev_post({"deal_id": "8811", "net_price": _bad})
    check(f"invalid net price {_bad!r} -> 400 with the friendly message, nothing written",
          _r["statusCode"] == 400 and json.loads(_r["body"]).get("error") == lf.NET_PRICE_INVALID_MSG
          and not ev_pipeline and not np_table.updates and not ses_calls)

ev_pipeline.clear(); ses_calls.clear(); np_table.updates.clear(); np_table.puts.clear()
_r_np_buy = _ev_post({"deal_id": "8812", "net_price": "40"})
_r_np_foreign = _ev_post({"deal_id": "8813", "net_price": "40"})
_r_np_extra = _ev_post({"deal_id": "8811", "net_price": "40", "notes": "x"})
_r_np_adm_buy = lf.lambda_handler(post_event({"key": ADMIN_KEY, "deal_id": "8812", "net_price": "40"}), None)
check("net price refused: Buy deal (403), non-firm tenant (403), extra keys (403), admin on a Buy deal (403)",
      _r_np_buy["statusCode"] == 403 and _r_np_foreign["statusCode"] == 403 and _r_np_extra["statusCode"] == 403
      and _r_np_adm_buy["statusCode"] == 403 and not ev_pipeline and not np_table.updates and not ses_calls)

_r_np_imp = lf.lambda_handler(post_event({"key": ADMIN_KEY, "view_as": EV_EMAIL, "deal_id": "8811",
                                          "net_price": "33"}), None)
check("admin Tenant view net save -> 200, PUT clears gross, audited as 'cgracia@… (as <tenant>)', NO email",
      _r_np_imp["statusCode"] == 200
      and len(ev_pipeline) == 1
      and ev_pipeline[-1]["data"]["deal"]["custom_fields"] == {lf.NET_FIELD: 33.0, lf.GROSS_FIELD: None}
      and np_table.puts[-1].get("actor") == f"cgracia@rainmakersecurities.com (as {EV_EMAIL})"
      and np_table.puts[-1]["new"].get("net_price") == lf.Decimal("33.0")
      and not ses_calls)
ses_calls.clear(); ev_pipeline.clear()
_r_np_adm = lf.lambda_handler(post_event({"key": ADMIN_KEY, "deal_id": "8811", "net_price": "34.1"}), None)
check("Admin view net save -> 200, actor admin, PUT clears gross, audit written, NO email",
      _r_np_adm["statusCode"] == 200 and np_table.puts[-1].get("actor") == "admin"
      and len(ev_pipeline) == 1
      and ev_pipeline[-1]["data"]["deal"]["custom_fields"] == {lf.NET_FIELD: 34.1, lf.GROSS_FIELD: None}
      and np_table.puts[-1]["new"].get("net_price") == lf.Decimal("34.1")
      and not ses_calls)
ses_calls.clear(); ev_pipeline.clear()
_r_np_ten2 = _ev_post({"deal_id": "8811", "net_price": "34.5"})
check("tenant net save after admin saves still emails Chad (every real seller change)",
      _r_np_ten2["statusCode"] == 200 and len(ev_pipeline) == 1 and len(ses_calls) == 1
      and np_table.puts[-1].get("actor") == EV_EMAIL)

lf.urllib.request.urlopen = _ev_urlopen_fail
np_table.updates.clear(); np_table.puts.clear(); ses_calls.clear()
_r_np_fail = _ev_post({"deal_id": "8811", "net_price": "35"})
check("Pipeline failure on a net price save -> 502 error, NO Dynamo write, no audit, no email",
      _r_np_fail["statusCode"] == 502
      and "Could not save the net price" in json.loads(_r_np_fail["body"]).get("error", "")
      and not np_table.updates and not np_table.puts and not ses_calls)
lf.urllib.request.urlopen = _ev_urlopen
FakeBoto3.SES = None

# ======================================================================
# SECTION: Active Intros — layout, status restrictions, sort/grouping,
# pending note, empty state
# ======================================================================

people = {"people": [
    {"id": TENANT_PID, "full_name": "Sella Seller", "email": TENANT_EMAIL, "custom_fields": {}},
    {"id": 2, "name": "Alice Buyer", "company_name": "Alice Capital LLC", "country": "USA",
     "email": "alice@acmecap.com", "website": "acmecap.com", "linked_in": "linkedin.com/in/alicebuyer",
     "won_deals_total": 3, "custom_fields": {}},
    {"id": 3, "name": "Bob Natural", "email": "bob@example.com", "custom_fields": {}},
    {"id": 4, "name": "Carol Coinvest", "email": "carol@example.com", "custom_fields": {}},
]}
deal_pending = {"id": 801, "name": "Pending Deal", "company": {"name": "Zeta Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                "custom_fields": cf_status(7207578), "people": [{"id": TENANT_PID}, {"id": 2}], "updated_at": "2026-08-01T00:00:00Z"}
deal_introduced = {"id": 802, "name": "Introduced Deal", "company": {"name": "Alpha Industries"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                    "custom_fields": cf_status(7207579), "people": [{"id": TENANT_PID}, {"id": 2}], "updated_at": "2026-08-02T00:00:00Z"}
deal_stalled = {"id": 803, "name": "Stalled Deal", "company": {"name": "Beta Holdings"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                "custom_fields": cf_status(7207584), "people": [{"id": TENANT_PID}, {"id": 3}], "updated_at": "2026-08-03T00:00:00Z"}
deal_gamma_a = {"id": 804, "name": "Gamma Deal A", "company": {"name": "Gamma Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                "custom_fields": cf_status(7207579), "people": [{"id": TENANT_PID}, {"id": 3}], "updated_at": "2026-08-04T00:00:00Z"}
deal_gamma_b = {"id": 805, "name": "Gamma Deal B", "company": {"name": "Gamma Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                "custom_fields": cf_status(7207583), "people": [{"id": TENANT_PID}, {"id": 4}], "updated_at": "2026-08-05T00:00:00Z"}
deal_passed = {"id": 806, "name": "Passed Deal", "company": {"name": "Delta Corp"}, "deal_stage": {"id": lf.STAGE_MATCHED},
               "custom_fields": cf_status(7207585), "people": [{"id": TENANT_PID}, {"id": 2}], "updated_at": "2026-08-06T00:00:00Z"}
deal_own_sell = {"id": 900, "name": "Sella's Own Deal", "company": {"name": "Sella HoldCo"}, "deal_stage": {"id": lf.STAGE_FIRM},
                 "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_SELL_ID]}, "people": [{"id": TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
deals_list = [deal_pending, deal_introduced, deal_stalled, deal_gamma_a, deal_gamma_b, deal_passed, deal_own_sell]
s3_objs = {lf.PEOPLE_KEY: people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_list}}
use_fixture(s3_objs, table_items=[
    {"tenant": TENANT_EMAIL, "sk": "intro#802", "notes": "Send updated deck", "milestones": {}},
    {"tenant": TENANT_EMAIL, "sk": "intro#803", "milestones": {"NDA": 1}},  # exit status needs real progress evidence to stay disclosed
    {"tenant": TENANT_EMAIL, "sk": "intro#804", "notes": "Awaiting VDR access", "milestones": {}},
])
tenant_rec = lf._resolve_tenant(TENANT_EMAIL)
assert tenant_rec is not None

page = lf.render_intros_page("Sella Seller", tenant=tenant_rec, tenant_email=TENANT_EMAIL,
                              key=None, view_as=None, edit_mode=False)

head = page[page.find("<thead>"):page.find("</thead>")]
# Scoped to the main Buyers table only: deal_passed (806, Matched stage,
# Intro Status Passed) now correctly renders in the "Closed out" section
# below (see the status-based-exit bug fix), which carries its own
# second <colgroup> -- counting the whole page would see 12, not 6.
main_table_section = (page[:page.find('<details class="closed-out-section intros-completed">')]
                       if '<details class="closed-out-section intros-completed">' in page else page)
check("colgroup has exactly 6 columns (no Follow-up column)", main_table_section.count("<col ") == 6)
check("no Deal column header", ">Deal<" not in head)
check("Company/Buyer/Investor Type/Size/Status/Notes header order",
      [head.find(f">{h}<") for h in ["Company", "Buyer", "Investor Type", "Size", "Status", "Notes"]]
      == sorted(head.find(f">{h}<") for h in ["Company", "Buyer", "Investor Type", "Size", "Status", "Notes"]))
check("Status column tooltip present", 'title="Where this introduction stands"' in head)
check("Size column centered via the .num class", '<th class="num">Size</th>' in head)
check("table uses table-layout:fixed", "table-layout: fixed;" in page)
check("no table-scroll wrapper", '<div class="table-scroll">' not in page)

check("summary strip renders with the expected counts/wording",
      "in motion" in page and "stalled" in page and "pending introduction" in page)
check("summary hint line present", "Update statuses as buyers progress" in page)
check("feature box present", "feature" in page.lower())
check("Feature requests heading present", "Feature requests" in page)

# _intro_status_select_html (the old 10-option dropdown) was retired by
# the company-page parity refactor -- its one remaining caller
# (_matched_buyer_row_edit_html) is gone, replaced by the same milestone
# checkboxes + flags-only select Active Intros always used. Tenant-vs-
# admin status control is now purely _flag_select_html's admin_controls
# bool; TENANT_ALLOWED_STATUS_IDS itself is still live server-side (see
# _handle_update_intro's status-field validation, kept for API
# completeness) -- see the tenant-flag-options checks elsewhere in this
# suite for its client-facing equivalent.
check("TENANT_ALLOWED_STATUS_IDS is still defined and used server-side",
      hasattr(lf, "TENANT_ALLOWED_STATUS_IDS") and 7207578 not in lf.TENANT_ALLOWED_STATUS_IDS)

check("notes placeholder is the fixed 'Add a note…' text", "Add a note…" in page)
check("a Passed (dead/exit) row has no editable data-deal-id markup", 'data-deal-id="806"' not in page)
# Bug fix regression guard: deal_passed (806) sits at STAGE_MATCHED (a
# live, matched-or-later stage) with Intro Status explicitly Passed --
# an exit expressed via status, not a Pipeline stage move. It must
# render in "Closed out" (same as a stage-based Lost/Obsolete exit),
# never nowhere and never still in Introduced with live controls.
check("exit-via-status-on-live-stage: Delta Corp (806, Matched+Passed) is NOT in Introduced/Pending",
      "Delta Corp" not in page[:page.find('<details class="closed-out-section intros-completed">')]
      if '<details class="closed-out-section intros-completed">' in page else False)
check("exit-via-status-on-live-stage: Delta Corp (806) DOES render, in Closed out",
      "Delta Corp" in page and '<details class="closed-out-section intros-completed">' in page
      and "Delta Corp" in page[page.find('<details class="closed-out-section intros-completed">'):])
check("exit-via-status-on-live-stage: 806 has no milestone evidence, but the deal itself (Buy-tagged, "
      "linking the tenant, at a live matched-or-later stage) is evidence an introduction happened -> "
      "discloses ('Alice Buyer' named, not an anonymized code)",
      "Alice Buyer" in page[page.find('<details class="closed-out-section intros-completed">'):])
check("exit-via-status-on-live-stage: the Closed out chip reads 'Lost' (via _deal_exit_outcome_name's status "
      "fallback, display-renamed from Passed)",
      '<span class="status-chip exit">Lost</span>' in page[page.find('<details class="closed-out-section intros-completed">'):])

intro_section = page[page.find(">Active ("):page.find('<details class="closed-out-section intros-completed">')]
pos_beta = intro_section.find("Beta Holdings")
pos_gamma = intro_section.find("Gamma Co")
check("Stalled (Beta Holdings) sorts ahead of non-stalled rows", 0 <= pos_beta < pos_gamma)
# Company repeat-suppression removed (fix #1): Gamma Co has two rows
# (804, 805) in the Introduced table -- both now render the full company
# cell, no blank "grouped-row" follow-on row.
check("no leftover 'grouped-row' class anywhere on the page", "grouped-row" not in page)
check("both of Gamma Co's rows render the full company link (repeat-suppression removed)",
      intro_section.count(">Gamma Co<") == 2)

check("pending-introductions explanatory note present", "We're preparing these introductions" in page)
check("Pending header present (801 is Matched-only)", ">Pending (" in page)


# ======================================================================
# SECTION: Active Intros -- company repeat-suppression removed (fix #1)
# ======================================================================
# A tenant with a real Sell deal on file for the repeated company, so
# _company_update_link_html actually renders something on BOTH rows,
# not just the company link/via-chip.

REPEAT_TENANT_PID = 701001
REPEAT_BUYER_A_PID = 701002
REPEAT_BUYER_B_PID = 701003

people_repeat = {"people": [
    {"id": REPEAT_TENANT_PID, "full_name": "Rhea Repeat", "email": "rhea@example.com", "custom_fields": {}},
    {"id": REPEAT_BUYER_A_PID, "full_name": "Buyer A", "email": "a@example.com", "custom_fields": {}},
    {"id": REPEAT_BUYER_B_PID, "full_name": "Buyer B", "email": "b@example.com", "custom_fields": {}},
]}
deal_repeat_sell = {"id": 940001, "name": "Repeat Co Sell", "company": {"name": "Repeat Co"},
                     "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                     "people": [{"id": REPEAT_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
deal_repeat_a = {"id": 940002, "name": "Repeat Buy A", "company": {"name": "Repeat Co"},
                 "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207579),
                 "people": [{"id": REPEAT_TENANT_PID}, {"id": REPEAT_BUYER_A_PID}],
                 "updated_at": "2026-08-02T00:00:00Z"}
deal_repeat_b = {"id": 940003, "name": "Repeat Buy B", "company": {"name": "Repeat Co"},
                 "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207583),
                 "people": [{"id": REPEAT_TENANT_PID}, {"id": REPEAT_BUYER_B_PID}],
                 "updated_at": "2026-08-03T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_repeat, lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [deal_repeat_sell, deal_repeat_a, deal_repeat_b]}})
repeat_tenant = lf._resolve_tenant("rhea@example.com")
assert repeat_tenant is not None

page_repeat_full = lf.render_intros_page("Rhea Repeat", tenant=repeat_tenant, tenant_email="rhea@example.com",
                                          key=None, view_as=None, edit_mode=False)
# body_only: the nav's own My Deals quick-jump dropdown also legitimately
# names "Repeat Co" once (its badge count) -- strip it so counts below
# are scoped to the actual Buyers table rows.
page_repeat = body_only(page_repeat_full)
check("Active Intros: no 'grouped-row' class left in the page CSS/markup", "grouped-row" not in page_repeat_full)
check("Active Intros: both same-company rows render the full company link (2 occurrences)",
      page_repeat.count(">Repeat Co<") == 2)
check("Active Intros: both same-company rows also render the shared deal action (2 occurrences)",
      page_repeat.count('<div class="company-update-link">') == 2
      and page_repeat.count('class="update-cancel-btn stacked"') == 2)

admin_page_repeat = body_only(lf.render_intros_page(
    "Rhea Repeat", tenant=repeat_tenant, tenant_email="rhea@example.com",
    key=ADMIN_KEY, view_as="rhea@example.com", edit_mode=True))
check("Admin Active Intros: repeat-suppression is gone for admin too (both rows show the company)",
      admin_page_repeat.count(">Repeat Co<") == 2)
check("Admin Active Intros: '+ Add buyer' still appears once per company group (untouched admin behavior)",
      admin_page_repeat.count('data-company="Repeat Co"') == 1)

# --- Active Intros layout: ACTIONS column + full-cell company link ------
def _intro_rows(page):
    tbody = page[page.find("<tbody>"):]
    return [r for r in re.findall(r"<tr[^>]*>(.*?)</tr>", tbody, re.S) if "<td" in r and "colspan=" not in r]


def _row_cells(row):
    return re.findall(r"<td[^>]*>.*?</td>", row, re.S)


_lay_rows = [r for r in _intro_rows(page_repeat) if "Repeat Co" in r]
check("Active Intros layout: header has 7 columns, the last an (unlabelled) right-aligned actions header",
      '<th>Notes</th><th class="intro-actions"></th>' in page_repeat
      and f'<col class="col-actions" style="width:{lf.ACTION_COL_PX}px">' in page_repeat)
check("Active Intros layout: every intros row has 7 cells",
      len(_lay_rows) == 2 and all(len(_row_cells(r)) == 7 for r in _lay_rows))
check("Active Intros layout: the stacked action box renders in the LAST cell, never in the company cell",
      all(_row_cells(r)[-1].startswith('<td class="intro-actions">')
          and '<div class="company-update-link">' in _row_cells(r)[-1]
          and 'class="update-cancel-btn stacked"' in _row_cells(r)[-1]
          and "company-update-link" not in _row_cells(r)[0] for r in _lay_rows))
check("Active Intros layout: the company cell is ONE full-cell link to the company page (?company=)",
      all(re.fullmatch(r'<td class="company company-link-cell"><a class="company-cell-link" '
                       r'href="\?company=Repeat%20Co&ref=intros"><span class="company-cell-name">Repeat Co</span></a></td>',
                       _row_cells(r)[0]) for r in _lay_rows))
check("Active Intros layout CSS: company link is display-block-ish full cell with padding, pointer and hover",
      "td.company-link-cell { padding: 0; height: 1px; }" in page_repeat_full
      and "padding: 11px 16px; border-bottom: none; cursor: pointer;" in page_repeat_full
      and "a.company-cell-link:hover { background:" in page_repeat_full
      and "th.intro-actions, td.intro-actions { text-align: right;" in page_repeat_full)
check("Active Intros layout: nothing else is navigation -- only one <a> per row outside buyer links, and "
      "the Notes textarea / status controls sit outside any link",
      all(r.count('class="company-cell-link"') == 1 for r in _lay_rows)
      and all('<textarea class="ei-notes"' in _row_cells(r)[5] and "<a " not in _row_cells(r)[5]
              and 'class="ei-milestone"' in _row_cells(r)[4] and "<a " not in _row_cells(r)[4]
              for r in _lay_rows))
_lay_admin_rows = [r for r in _intro_rows(admin_page_repeat) if "Repeat Co" in r]
check("Admin Active Intros layout: action box in the last cell; '+ Add buyer' stays in the company cell, "
      "outside the link",
      len(_lay_admin_rows) == 2 and all(len(_row_cells(r)) == 7 for r in _lay_admin_rows)
      and all("company-update-link" in _row_cells(r)[-1] and "company-update-link" not in _row_cells(r)[0]
              for r in _lay_admin_rows)
      and sum('</a><button type="button" class="ab-row-trigger"' in _row_cells(r)[0] for r in _lay_admin_rows) == 1)

# Empty state -- a tenant auto-enrolled via their own Sell deal, but with
# no Buy-side matches at all.
people_empty = {"people": [{"id": 99, "full_name": "Empty Tenant", "email": "empty@example.com", "custom_fields": {}}]}
deals_empty = {"deals": [
    {"id": 901, "name": "Empty Tenant's Own Deal", "company": {"name": "Empty HoldCo"},
     "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_SELL_ID]},
     "people": [{"id": 99}], "updated_at": "2026-08-01T00:00:00Z"},
]}
use_fixture({lf.PEOPLE_KEY: people_empty, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: deals_empty})
empty_tenant_rec = lf._resolve_tenant("empty@example.com")
assert empty_tenant_rec is not None
page_empty = lf.render_intros_page("Empty Tenant", tenant=empty_tenant_rec, tenant_email="empty@example.com",
                                    key=None, view_as=None, edit_mode=False)
check("empty state message present", "No introductions yet" in page_empty)
check("empty state links back to My Deals", "tab=mydeals" in page_empty)
check("empty state does not render a table", "<table>" not in page_empty)

# Server-side status write enforcement
use_fixture(s3_objs, table_items=[
    {"tenant": TENANT_EMAIL, "sk": "intro#802", "notes": "Send updated deck", "milestones": {}},
    {"tenant": TENANT_EMAIL, "sk": "intro#803", "milestones": {"NDA": 1}},
    {"tenant": TENANT_EMAIL, "sk": "intro#804", "notes": "Awaiting VDR access", "milestones": {}},
])
lf.urllib.request.urlopen = fake_urlopen

resp = lf.lambda_handler(post_event({"deal_id": "802", "status": "7207584"}, cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant CAN set Stalled on an Introduced (disclosed) row -> 200", resp["statusCode"] == 200)
resp2 = lf.lambda_handler(post_event({"deal_id": "802", "status": "7207578"}, cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant CANNOT set Matched -> 403", resp2["statusCode"] == 403)
resp3 = lf.lambda_handler(post_event({"deal_id": "802", "status": "7207586"}, cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant CANNOT set Withdrawn -> 403", resp3["statusCode"] == 403)
resp4 = lf.lambda_handler(post_event({"deal_id": "801", "status": "7207580"}, cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant CANNOT set status on a non-disclosed (Matched-only) row -> 403", resp4["statusCode"] == 403)
resp5 = lf.lambda_handler(post_event({"deal_id": "801", "status": "7207578", "key": ADMIN_KEY}), None)
check("admin CAN set Matched via key -> 200", resp5["statusCode"] == 200)


# ======================================================================
# SECTION: Active Intros — milestone checkboxes, flag select, status-chip
# rendering, and the write path behind both
# ======================================================================
# Turn 17 replaced the old raw-status dropdown with four checkboxes (NDA/
# VDR/Sub Docs/Wired -- "add-only", never backfilled) plus a compact
# flag select (none/stalled/passed/withdrawn/closed) that never touches
# the milestones map. Status derives from the checked set
# (_derive_status_from_checked) unless a flag overrides it.

def resolved_for(name, sid, is_exit=False):
    return {"id": sid, "name": name, "is_exit": is_exit, "disclosed": True}

stalled_r = resolved_for("Stalled", lf.INTRO_STATUS_STALLED_ID, is_exit=True)
passed_r = resolved_for("Passed", lf.INTRO_STATUS_PASSED_ID, is_exit=True)
withdrawn_r = resolved_for("Withdrawn", lf.INTRO_STATUS_WITHDRAWN_ID, is_exit=True)
closed_r = resolved_for("Closed", lf.INTRO_STATUS_CLOSED_ID, is_exit=False)
introduced_r = resolved_for("Introduced", 7207579, is_exit=False)
wired_r = resolved_for("Wired", 7207583, is_exit=False)

# Editable (disabled=False): the select alone carries the state, no chip.
html = lf._status_milestones_column_html(stalled_r, "1", {}, admin_controls=False, disabled=False)
check("editable Stalled: no status-chip rendered", "status-chip" not in html)
check("editable Stalled: select carries the flag-stalled class", 'class="ei-flag flag-stalled"' in html)
html2 = lf._status_milestones_column_html(passed_r, "2", {}, admin_controls=False, disabled=False)
check("editable Passed: no status-chip rendered", "status-chip" not in html2)
check("editable Passed: select carries the flag-exit class", 'class="ei-flag flag-exit"' in html2)
html3 = lf._status_milestones_column_html(withdrawn_r, "3", {}, admin_controls=True, disabled=False)
check("editable (admin) Withdrawn: no status-chip rendered", "status-chip" not in html3)
html4 = lf._status_milestones_column_html(introduced_r, "4", {}, admin_controls=False, disabled=False)
check("editable Introduced (no flag): plain select class, no chip",
      "status-chip" not in html4 and 'class="ei-flag"' in html4)
html5 = lf._status_milestones_column_html(wired_r, "5", {}, admin_controls=False, disabled=False)
check("editable Wired: 'awaiting confirmation' note still present", "Awaiting our confirmation" in html5)
check("editable Wired: no chip", "status-chip" not in html5)

# Read-only (disabled=True): both the chip AND the select render.
html6 = lf._status_milestones_column_html(closed_r, "6", {}, admin_controls=False, disabled=True)
check("disabled Closed (tenant-locked): status-chip present", 'class="status-chip closed">Won<' in html6)
check("disabled Closed: select still present, disabled", '<select class="ei-flag"' in html6 and " disabled" in html6)
html7 = lf._status_milestones_column_html(stalled_r, "7", {}, admin_controls=False, disabled=True)
check("disabled Stalled: status-chip present", 'class="status-chip stalled">Stalled<' in html7)
check("disabled Stalled: select still carries flag-stalled styling too", 'class="ei-flag flag-stalled"' in html7)
html8 = lf._status_milestones_column_html(stalled_r, "8", {}, admin_controls=True, disabled=False)
check("admin edit mode is never disabled in real usage -> no chip", "status-chip" not in html8)

# Checkbox label rename: "Sub Docs" -> "Docs Sent" for display, data key unchanged.
check("MILESTONE_STEP_LABELS renames Sub Docs -> Docs Sent for display",
      lf.MILESTONE_STEP_LABELS.get("Sub Docs") == "Docs Sent")
check("internal step key is still 'Sub Docs' (data compatibility)", "Sub Docs" in lf.CHECKBOX_MILESTONE_STEPS)
cb_html = lf._milestone_checkboxes_html("1", {"Sub Docs": 123})
check("checkbox label text reads 'Docs Sent'", "Docs Sent" in cb_html)
check("checkbox value= attribute is still the internal 'Sub Docs' key", 'value="Sub Docs"' in cb_html)
check("a pre-existing 'Sub Docs' milestone entry still shows checked",
      re.search(r'value="Sub Docs"[^>]*checked', cb_html) is not None)

# Flag select is flags-only for every viewer -- never a milestone option.
tenant_select = lf._flag_select_html("1", introduced_r, admin_controls=False)
admin_select = lf._flag_select_html("1", introduced_r, admin_controls=True)
for html_sel, who in [(tenant_select, "tenant"), (admin_select, "admin")]:
    for milestone_id in (7207578, 7207579, 7207580, 7207581, 7207582, 7207583):
        check(f"{who} flag select has NO milestone option {milestone_id}", f'value="{milestone_id}"' not in html_sel)

# ---- Full-page render: checkbox state, backfill guard, flag-locked Closed rows ----
people = {"people": [
    {"id": TENANT_PID, "full_name": "Sella Seller", "email": TENANT_EMAIL, "custom_fields": {}},
    {"id": 2, "name": "Alice Buyer", "email": "alice@example.com", "custom_fields": {}},
    {"id": 3, "name": "Bob Buyer", "email": "bob@example.com", "custom_fields": {}},
]}
deal_i802 = {"id": 802, "name": "Alpha Deal", "company": {"name": "Alpha Industries"}, "deal_stage": {"id": lf.STAGE_MATCHED},
             "custom_fields": cf_status(7207579), "people": [{"id": TENANT_PID}, {"id": 2}], "updated_at": "2026-08-02T00:00:00Z"}
deal_i803 = {"id": 803, "name": "Beta Deal", "company": {"name": "Beta Holdings"}, "deal_stage": {"id": lf.STAGE_MATCHED},
             "custom_fields": cf_status(7207583), "people": [{"id": TENANT_PID}, {"id": 3}], "updated_at": "2026-08-03T00:00:00Z"}
deal_i804 = {"id": 804, "name": "Gamma Deal", "company": {"name": "Gamma Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
             "custom_fields": cf_status(7207587), "people": [{"id": TENANT_PID}, {"id": 2}], "updated_at": "2026-08-04T00:00:00Z"}
deal_i805 = {"id": 805, "name": "Delta Deal", "company": {"name": "Delta Corp"}, "deal_stage": {"id": lf.STAGE_MATCHED},
             "custom_fields": cf_status(7207578), "people": [{"id": TENANT_PID}, {"id": 3}], "updated_at": "2026-08-05T00:00:00Z"}
deals_list = [deal_i802, deal_i803, deal_i804, deal_own_sell]
s3_objs = {lf.PEOPLE_KEY: people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_list + [deal_i805]}}
_, fake_table = use_fixture(s3_objs, table_items=[
    {"tenant": TENANT_EMAIL, "sk": "intro#803", "milestones": {"NDA": 1750000000}},
    {"tenant": TENANT_EMAIL, "sk": "intro#804",
     "milestones": {"NDA": 1750000000, "VDR": 1750000100, "Sub Docs": 1750000200, "Wired": 1750000300}},
])
tenant_rec = lf._resolve_tenant(TENANT_EMAIL)
assert tenant_rec is not None

page_tenant = lf.render_intros_page("Sella Seller", tenant=tenant_rec, tenant_email=TENANT_EMAIL,
                                     key=None, view_as=None, edit_mode=False)
page_admin = lf.render_intros_page("Sella Seller", tenant=tenant_rec, tenant_email=TENANT_EMAIL,
                                    key=ADMIN_KEY, view_as=TENANT_EMAIL, edit_mode=True)

check("no old .ei-status dropdown left on Active Intros (fully replaced)", '<select class="ei-status"' not in page_tenant)
check("milestone checkboxes present (.ei-milestone)", 'class="ei-milestone"' in page_tenant)
check("all four labeled steps (NDA/VDR/Sub Docs/Wired) present", all(s in page_tenant for s in ["NDA", "VDR", "Sub Docs", "Wired"]))

def checkbox_states(row):
    return {m.group(1): ("checked" in m.group(0)) for m in
            re.finditer(r'<input type="checkbox" class="ei-milestone"[^>]*value="([^"]+)"[^>]*>', row)}

row802 = row_for(page_tenant, "802")
states802 = checkbox_states(row802)
check("802 (Introduced, nothing recorded): all four boxes unchecked", not any(states802.values()))
check("802 flag select shows None selected", '<option value="none" selected>None</option>' in row802)

row803 = row_for(page_tenant, "803")
states803 = checkbox_states(row803)
check("803 (Wired, only NDA explicitly stored): ONLY NDA checked -- proves no backfill",
      states803 == {"NDA": True, "VDR": False, "Sub Docs": False, "Wired": False})
check("803 shows the Wired-not-Closed 'awaiting confirmation' note", "Awaiting our confirmation" in row803)

# Bug fix (Closed intros render in "Closed out", not locked in place in
# Introduced): 804 (Gamma Co, Intro Status Closed) no longer carries any
# data-deal-id markup in the normal table at all -- same convention as a
# Passed/Withdrawn row -- it's in the Closed out section instead, named
# (disclosed -- Closed is never Matched) with the positive green chip,
# nothing left to edit for tenant OR admin.
check("804 no longer has milestone checkbox markup in the normal table (tenant)",
      'class="ei-milestone" data-deal-id="804"' not in page_tenant)
check("804 no longer has milestone checkbox markup in the normal table (admin)",
      'class="ei-milestone" data-deal-id="804"' not in page_admin)
closed_out_tenant = page_tenant[page_tenant.find('<details class="closed-out-section intros-completed">'):]
closed_out_admin = page_admin[page_admin.find('<details class="closed-out-section intros-completed">'):]
check("804 (Closed) IS in Closed out (tenant), named since Closed is always disclosed",
      "Gamma Co" in closed_out_tenant and "Alice Buyer" in closed_out_tenant)
check("804's Closed out chip is the positive green 'Won' one, not the red Lost styling",
      '<span class="status-chip closed">Won</span>' in closed_out_tenant)
check("804 (Closed) IS in Closed out (admin edit mode too)",
      "Gamma Co" in closed_out_admin and '<span class="status-chip closed">Won</span>' in closed_out_admin)

check("805 (Matched/pending) has no checkbox markup", 'class="ei-milestone" data-deal-id="805"' not in page_tenant)
check("805 is listed in the Pending section", ">Pending (" in page_tenant)

# ---- Write path: checkbox toggle, uncheck-a-middle-step, Closed-lock, flags ----
pipeline_calls = []
def fake_urlopen2(req, timeout=15):
    pipeline_calls.append({"url": req.full_url, "data": json.loads(req.data.decode()) if req.data else None})
    return FakeHTTPResponse(200)
lf.urllib.request.urlopen = fake_urlopen2

resp = lf.lambda_handler(post_event({"deal_id": "802", "milestone_step": "VDR", "milestone_checked": True},
                                     cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant checks VDR on 802 -> 200", resp["statusCode"] == 200)
last = fake_table.updates[-1]
ms = last["ExpressionAttributeValues"].get(":ms")
check("milestones map now has exactly VDR", ms is not None and set(ms.keys()) == {"VDR"})
check("derived Pipeline status = VDR (7207581)",
      pipeline_calls[-1]["data"]["deal"]["custom_fields"][lf.INTRO_STATUS_FIELD] == 7207581)

resp2 = lf.lambda_handler(post_event({"deal_id": "804", "milestone_step": "NDA", "milestone_checked": False,
                                       "key": ADMIN_KEY}), None)
check("admin unchecks NDA on 804 (Closed row) -> 200", resp2["statusCode"] == 200)
last2 = fake_table.updates[-1]
ms2 = last2["ExpressionAttributeValues"].get(":ms")
check("NDA removed, VDR/Sub Docs/Wired remain", ms2 is not None and set(ms2.keys()) == {"VDR", "Sub Docs", "Wired"})
check("admin checkbox edit on a Closed row does NOT touch status_override", ":so" not in last2["ExpressionAttributeValues"])
check("no Pipeline status PUT fired for the Closed-row admin checkbox edit",
      len([c for c in pipeline_calls if "deals/804" in c["url"]]) == 0)

resp3 = lf.lambda_handler(post_event({"deal_id": "804", "milestone_step": "Wired", "milestone_checked": False},
                                      cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant checkbox toggle on a Closed row (804) -> 403", resp3["statusCode"] == 403)

resp4 = lf.lambda_handler(post_event({"deal_id": "802", "flag": "stalled"}, cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant sets flag=stalled on 802 -> 200", resp4["statusCode"] == 200)
last4 = fake_table.updates[-1]
check("flag write does NOT touch milestones", ":ms" not in last4["ExpressionAttributeValues"])
check("flag write DOES set status_override to the Stalled id",
      last4["ExpressionAttributeValues"].get(":so") == lf.INTRO_STATUS_STALLED_ID)

resp5 = lf.lambda_handler(post_event({"deal_id": "802", "flag": "closed"}, cookies=[tenant_cookie(TENANT_EMAIL)]), None)
check("tenant flag=closed -> 403 (admin-only)", resp5["statusCode"] == 403)
resp6 = lf.lambda_handler(post_event({"deal_id": "802", "flag": "closed", "key": ADMIN_KEY}), None)
check("admin flag=closed on 802 -> 200", resp6["statusCode"] == 200)
last6 = fake_table.updates[-1]
check("admin Closed-flag write does NOT touch milestones", ":ms" not in last6["ExpressionAttributeValues"])
check("admin Closed-flag write sets status to 7207587", last6["ExpressionAttributeValues"].get(":so") == 7207587)

resp7 = lf.lambda_handler(post_event({"deal_id": "802", "flag": "none", "key": ADMIN_KEY}), None)
check("admin flag=none on 802 -> 200", resp7["statusCode"] == 200)
last7 = fake_table.updates[-1]
check("flag=none does NOT touch milestones", ":ms" not in last7["ExpressionAttributeValues"])
check("flag=none re-derives status from the checked set (VDR -> 7207581)",
      last7["ExpressionAttributeValues"].get(":so") == 7207581)

resp8 = lf.lambda_handler(post_event({"deal_id": "802", "milestone_step": "VDR", "milestone_checked": True,
                                       "flag": "stalled", "key": ADMIN_KEY}), None)
check("both milestone_step and flag in one request -> 400", resp8["statusCode"] == 400)
resp9 = lf.lambda_handler(post_event({"deal_id": "802", "milestone_step": "NotAStep", "milestone_checked": True,
                                       "key": ADMIN_KEY}), None)
check("an invalid milestone_step -> 400", resp9["statusCode"] == 400)


# ======================================================================
# SECTION: Active Intros — Notes (replaces Next Steps), buyer Notes
# Ledger, per-page feature requests
# ======================================================================

TENANT_A_EMAIL = "sella@example.com"
TENANT_A_PID = 1
TENANT_B_EMAIL = "tabor@example.com"
TENANT_B_PID = 8

people = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": TENANT_B_PID, "full_name": "Tabor Seller", "email": TENANT_B_EMAIL, "custom_fields": {}},
    {"id": 2, "name": "Alice Buyer", "email": "alice@example.com", "custom_fields": {},
     "mobile": "+971585629481", "phone": "+12125550142", "home_phone": "+15555550199"},
]}
deal_802 = {"id": 802, "name": "Alpha Deal", "company": {"name": "Alpha Industries"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-02T00:00:00Z"}
deal_803 = {"id": 803, "name": "Beta Deal", "company": {"name": "Beta Holdings"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207580), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-03T00:00:00Z"}
deal_804 = {"id": 804, "name": "Gamma Deal", "company": {"name": "Gamma Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_B_PID}, {"id": 2}], "updated_at": "2026-08-04T00:00:00Z"}
deal_805 = {"id": 805, "name": "Delta Deal", "company": {"name": "Delta Corp"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207578), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-05T00:00:00Z"}
deal_900a = {"id": 900, "name": "Sella's Own Deal", "company": {"name": "Sella HoldCo"}, "deal_stage": {"id": lf.STAGE_FIRM},
             "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_SELL_ID]}, "people": [{"id": TENANT_A_PID}], "updated_at": "2026-08-01T00:00:00Z"}
deal_901b = {"id": 901, "name": "Tabor's Own Deal", "company": {"name": "Tabor HoldCo"}, "deal_stage": {"id": lf.STAGE_FIRM},
             "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_SELL_ID]}, "people": [{"id": TENANT_B_PID}], "updated_at": "2026-08-01T00:00:00Z"}
deals_list = [deal_802, deal_803, deal_804, deal_805, deal_900a, deal_901b]
s3_objs = {lf.PEOPLE_KEY: people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_list}}
_, fake_table = use_fixture(s3_objs, table_items=[
    {"tenant": TENANT_A_EMAIL, "sk": "intro#802", "next_steps": "Legacy action item", "milestones": {"Sub Docs": 1750000000}},
    {"tenant": TENANT_A_EMAIL, "sk": "intro#803", "notes": "Great call yesterday", "milestones": {}},
    {"tenant": TENANT_B_EMAIL, "sk": "intro#804", "notes": "Following up next week", "milestones": {}},
])
tenant_a = lf._resolve_tenant(TENANT_A_EMAIL)
tenant_b = lf._resolve_tenant(TENANT_B_EMAIL)
assert tenant_a is not None and tenant_b is not None

page_a = lf.render_intros_page("Sella Seller", tenant=tenant_a, tenant_email=TENANT_A_EMAIL,
                                key=None, view_as=None, edit_mode=False)
check("head row shows 'Notes' (not 'Next Steps')", ">Notes</th>" in page_a and "<th>Next Steps</th>" not in page_a)
check("no ei-next-steps input element remains on Active Intros", 'class="ei-next-steps"' not in page_a)
check("Notes placeholder is the fixed 'Add a note…' (no per-row suggestion)", 'placeholder="Add a note…"' in page_a)

row802 = row_for(page_a, "802")
check("802 (legacy next_steps, no notes): shows the legacy text as the initial Notes value",
      ">Legacy action item</textarea>" in row802)
row803 = row_for(page_a, "803")
check("803 (explicit notes already set): shows the real notes value", ">Great call yesterday</textarea>" in row803)

lf.urllib.request.urlopen = fake_urlopen2
resp = lf.lambda_handler(post_event({"deal_id": "802", "notes": "Tenant-authored note"},
                                     cookies=[tenant_cookie(TENANT_A_EMAIL)]), None)
check("tenant CAN write notes on a disclosed row -> 200", resp["statusCode"] == 200)
last = fake_table.updates[-1]
check("the notes write actually set the notes field", last["ExpressionAttributeValues"].get(":no") == "Tenant-authored note")

resp2 = lf.lambda_handler(post_event({"deal_id": "805", "notes": "Should be blocked"},
                                      cookies=[tenant_cookie(TENANT_A_EMAIL)]), None)
check("tenant CANNOT write notes on a non-disclosed (Matched-only) row -> 403", resp2["statusCode"] == 403)
resp3 = lf.lambda_handler(post_event({"deal_id": "802", "deadline": (datetime.now(timezone.utc) + timedelta(days=30)).strftime("%Y-%m-%d")}, cookies=[tenant_cookie(TENANT_A_EMAIL)]), None)
check("tenant still CANNOT write a deadline -> 403 (unchanged)", resp3["statusCode"] == 403)

def _hist_texts(buyer_id, tenant, email, edit_mode):
    return [e["text"] for e, _owner in lf._buyer_note_history_entries(buyer_id, tenant, email, edit_mode)]

hist_a = _hist_texts(2, tenant_a, TENANT_A_EMAIL, False)
check("tenant A history: the new deal note is an entry", "Tenant-authored note" in hist_a)
check("tenant A history: the legacy next_steps value on 802 was kept as an earlier entry (nothing lost)",
      "Legacy action item" in hist_a)
check("tenant A history: 803's legacy note migrated in", "Great call yesterday" in hist_a)
check("tenant A history: tenant B's 804 note is NOT visible", "Following up next week" not in hist_a)
item_802 = next(i for i in fake_table.items if i["tenant"] == TENANT_A_EMAIL and i["sk"] == "intro#802")
check("802 notes_history: legacy seed first, then the tenant's entry, with author fields",
      [e["text"] for e in item_802["notes_history"]] == ["Legacy action item", "Tenant-authored note"]
      and item_802["notes_history"][1]["author_email"] == TENANT_A_EMAIL
      and item_802["notes_history"][1]["author_name"] == "Sella Seller"
      and item_802["notes_history"][1]["type"] == "deal" and item_802["notes_history"][1]["deal_id"] == "802"
      and item_802["notes_history"][1]["company"] == "Alpha Industries")
check("802: notes still mirrors the latest text (Active Intros column unchanged)", item_802["notes"] == "Tenant-authored note")

hist_b = _hist_texts(2, tenant_b, TENANT_B_EMAIL, False)
check("tenant B history: their own 804 note shown", "Following up next week" in hist_b)
check("tenant B history: none of tenant A's notes shown",
      not any(t in hist_b for t in ("Tenant-authored note", "Legacy action item", "Great call yesterday")))

hist_admin_pairs = lf._buyer_note_history_entries(2, tenant_a, TENANT_A_EMAIL, True)
hist_admin = [e["text"] for e, _o in hist_admin_pairs]
check("admin history: every tenant's notes shown",
      all(t in hist_admin for t in ("Tenant-authored note", "Great call yesterday", "Following up next week")))
admin_hist_html = lf._buyer_notes_history_html(hist_admin_pairs, True)
check("admin history card labels rows with the owning tenant", "Sella Seller" in admin_hist_html
      and "Tabor Seller" in admin_hist_html)
check("no notes about a buyer -> Notes history card hidden entirely",
      lf._buyer_notes_history_html(lf._buyer_note_history_entries(999, tenant_a, TENANT_A_EMAIL, False), False) == "")

page_buyer_full = lf.render_buyer_page(2, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("full-access buyer page includes the Notes history card", ">Notes history</h2>" in page_buyer_full)
check("full-access buyer page: deal-note input per disclosed intro",
      ">Deal notes: Alpha Industries</h2>" in page_buyer_full and ">Deal notes: Beta Holdings</h2>" in page_buyer_full)
check("full-access buyer page: no deal-note input for the undisclosed 805", "Deal notes: Delta Corp" not in page_buyer_full)
check("full-access buyer page: person-note input titled with the first name", ">Your notes on Alice</h2>" in page_buyer_full)
check("full-access buyer page includes the note save script", "?action=' + action" in page_buyer_full)

check("buyer page phones: introduced tenant sees mobile + work as tel: links",
      'Mobile <a href="tel:+971585629481">+971585629481</a>' in page_buyer_full
      and 'Work <a href="tel:+12125550142">+12125550142</a>' in page_buyer_full)
check("buyer page phones: home phone never rendered (tenant)", "15555550199" not in page_buyer_full)
_page_buyer_admin_ph = lf.render_buyer_page(2, "Admin", tenant_a, TENANT_A_EMAIL, key=ADMIN_KEY, view_as=None,
                                            edit_mode=True)
check("buyer page phones: Admin view shows mobile + work, never home",
      'href="tel:+971585629481"' in _page_buyer_admin_ph and 'href="tel:+12125550142"' in _page_buyer_admin_ph
      and "15555550199" not in _page_buyer_admin_ph)
_orig_disclosed = lf._tenant_has_disclosed_deal_with
lf._tenant_has_disclosed_deal_with = lambda *a: False
try:
    _page_buyer_matched = lf.render_buyer_page(2, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None,
                                               edit_mode=False)
finally:
    lf._tenant_has_disclosed_deal_with = _orig_disclosed
check("buyer page phones: no Introduced-or-later deal -> no phone anywhere",
      "tel:" not in _page_buyer_matched and "585629481" not in _page_buyer_matched
      and "2125550142" not in _page_buyer_matched)
# Live Pipeline person keys (person 1309687264): Work Phone = "phone", Mobile = "mobile",
# Home = "home_phone"; there is no "work_phone".
_ph_rec = {"id": 2, "name": "Alice Buyer", "custom_fields": {}, "mobile": "+971585629481",
           "phone": "+442079460958", "home_phone": "+15555550199",
           "phones": ["+15555550199"], "work_phone": "+19999999999"}
check("header: phones hidden unless show_phones is passed",
      "tel:" not in lf._buyer_header_html(_ph_rec, None))
_ph_hdr = lf._buyer_header_html(_ph_rec, None, show_phones=True)
check("header: Work = phone, Mobile = mobile; home_phone / phones list / work_phone never read",
      'Mobile <a href="tel:+971585629481">' in _ph_hdr and 'Work <a href="tel:+442079460958">' in _ph_hdr
      and "15555550199" not in _ph_hdr and "19999999999" not in _ph_hdr)
check("slim people index keeps phone + mobile, drops phones / work_phone, never home_phone",
      {"phone", "mobile"} <= set(lf.PEOPLE_SLIM_FIELDS)
      and not ({"phones", "work_phone", "home_phone"} & set(lf.PEOPLE_SLIM_FIELDS)))
check("header: work phone equal to mobile shown once",
      lf._buyer_header_html({"id": 2, "custom_fields": {}, "mobile": "+1 212 555 0142", "phone": "+12125550142"},
                            None, show_phones=True).count("tel:") == 1)
check("deal team: home phone only -> no phone rendered",
      "tel:" not in lf._deal_team_member_html({"id": 2, "name": "Alice Buyer", "home_phone": "+15555550199",
                                               "phones": [{"number": "+15555550199"}]})
      and "15555550199" not in lf._deal_team_member_html({"id": 2, "name": "Alice Buyer",
                                                          "home_phone": "+15555550199",
                                                          "phones": ["+15555550199"]}))
_dt_line = lf._deal_team_member_html(_ph_rec)
check("deal team: mobile + work tel: links like the header, never home",
      'Mobile <a href="tel:+971585629481">' in _dt_line and 'Work <a href="tel:+442079460958">' in _dt_line
      and "15555550199" not in _dt_line)
check("header: home phone alone -> no phone at all",
      "tel:" not in lf._buyer_header_html({"id": 2, "custom_fields": {}, "home_phone": "+15555550199"},
                                          None, show_phones=True))

page_buyer_anon = lf.render_buyer_page(3, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("anonymized (no disclosed deal) buyer page has no Notes section", ">Notes</h2>" not in page_buyer_anon)
check("anonymized buyer page has no edit script at all", "saveField" not in page_buyer_anon)

# ---- Per-page feature requests ----
def all_of(bucket_tuple):
    data, err = bucket_tuple
    assert not err
    return data["open"] + data["done"]

fake_table.items.append({"tenant": TENANT_A_EMAIL, "sk": "feature#1000000000001",
                          "text": "Add dark mode to intros", "submitted_by": TENANT_A_EMAIL,
                          "created_at": datetime.now(timezone.utc).isoformat(), "done": False, "page": "intros"})
fake_table.items.append({"tenant": TENANT_A_EMAIL, "sk": "feature#1000000000002",
                          "text": "Better company search", "submitted_by": TENANT_A_EMAIL,
                          "created_at": datetime.now(timezone.utc).isoformat(), "done": False, "page": "company"})
fake_table.items.append({"tenant": TENANT_A_EMAIL, "sk": "feature#1000000000003",
                          "text": "Legacy item, no page attribute", "submitted_by": TENANT_A_EMAIL,
                          "created_at": datetime.now(timezone.utc).isoformat(), "done": False})

intros_items = all_of(lf.get_feature_requests(TENANT_A_EMAIL, page="intros"))
check("get_feature_requests(page='intros') returns only the intros item",
      any(i["text"] == "Add dark mode to intros" for i in intros_items)
      and not any(i["text"] == "Better company search" for i in intros_items))
company_items = all_of(lf.get_feature_requests(TENANT_A_EMAIL, page="company"))
check("get_feature_requests(page='company') returns only the company item",
      any(i["text"] == "Better company search" for i in company_items)
      and not any(i["text"] == "Add dark mode to intros" for i in company_items))
my_deals_items = all_of(lf.get_feature_requests(TENANT_A_EMAIL, page="my-deals"))
check("an untagged legacy item (no 'page' attribute) falls back to my-deals",
      any(i["text"] == "Legacy item, no page attribute" for i in my_deals_items))
all_items = all_of(lf.get_feature_requests(TENANT_A_EMAIL))
check("get_feature_requests with no page arg is unfiltered (admin aggregate path)", len(all_items) >= 3)

resp_feat = lf.lambda_handler(feature_event(
    {"key": TENANT_A_EMAIL, "tenant": TENANT_A_EMAIL, "text": "Demand board filter", "page": "demand"},
    cookies=[tenant_cookie(TENANT_A_EMAIL)]), None)
check("POST feature_request with page='demand' -> 200", resp_feat["statusCode"] == 200)
demand_items = all_of(lf.get_feature_requests(TENANT_A_EMAIL, page="demand"))
check("a submitted item lands under its own page", any(i["text"] == "Demand board filter" for i in demand_items))

resp_feat_bad = lf.lambda_handler(feature_event(
    {"key": TENANT_A_EMAIL, "tenant": TENANT_A_EMAIL, "text": "No page given", "page": "not-a-real-page"},
    cookies=[tenant_cookie(TENANT_A_EMAIL)]), None)
check("POST feature_request with an invalid page -> 200", resp_feat_bad["statusCode"] == 200)
fallback_items = all_of(lf.get_feature_requests(TENANT_A_EMAIL, page="my-deals"))
check("an invalid/unrecognized page value falls back to my-deals",
      any(i["text"] == "No page given" for i in fallback_items))

agg_data, agg_err = lf.get_feature_requests(TENANT_A_EMAIL)
tenant_names = {TENANT_A_EMAIL: "Sella Seller"}
agg_open = [dict(it, tenant=TENANT_A_EMAIL) for it in agg_data["open"]]
agg_done = [dict(it, tenant=TENANT_A_EMAIL) for it in agg_data["done"]]
agg_html = lf._feature_requests_list_html(agg_open, agg_done, show_tenant=True, tenant_names=tenant_names, show_page=True)
check("admin aggregate list renders page-label pills", 'class="feature-page-tag"' in agg_html)
check("admin aggregate list shows the Active Intros page label", "Active Intros" in agg_html)
check("admin aggregate list shows the Company page label", "Company" in agg_html)

section_box, section_list = lf._feature_section_html(False, TENANT_A_EMAIL, key=None, page="intros")
section_intros = section_box + section_list
check("_feature_section_html(page='intros') box only shows intros items",
      "Add dark mode to intros" in section_intros and "Better company search" not in section_intros)

# ---- Buyer-link affordance ("profile ->") shared by Active Intros and Company page ----
alice_primary = {"id": 2, "name": "Alice Buyer", "custom_fields": {}}
empty_firm_won_index = {"by_company_id": set(), "by_company_name": set()}
cell_html = lf._intro_buyer_cell_html(alice_primary, None, 0, empty_firm_won_index, key=None, view_as=None)
check("Active Intros buyer cell: link carries the buyer-link class", 'class="buyer-link"' in cell_html)
check("Active Intros buyer cell: 'profile ->' suffix present", "profile" in cell_html and "buyer-link-suffix" in cell_html)

name_cell_html = lf._buyer_name_cell_html(alice_primary, None, 0, show_contact=False, link=True, key=None, view_as=None)
_nc_contact = lf._buyer_name_cell_html({"id": 2, "name": "Alice Buyer", "email": "alice@example.com",
                                        "custom_fields": {}, "mobile": "+971585629481", "phone": "+12125550142",
                                        "home_phone": "+15555550199", "phones": ["+15555550199"]},
                                       None, 0, show_contact=True)
check("buyer table contact line: email + Mobile (mobile) + Work (phone) tel: links",
      'Mobile <a href="tel:+971585629481">' in _nc_contact and 'Work <a href="tel:+12125550142">' in _nc_contact
      and "alice@example.com" in _nc_contact)
check("buyer table contact line: never home_phone or the phones list",
      "15555550199" not in _nc_contact
      and "15555550199" not in lf._buyer_name_cell_html({"id": 2, "name": "A", "custom_fields": {},
                                                         "home_phone": "+15555550199",
                                                         "phones": [{"number": "+15555550199"}]},
                                                        None, 0, show_contact=True))
check("Company page buyer-name cell: link carries the buyer-link class", 'class="buyer-link"' in name_cell_html)
check("Company page buyer-name cell: 'profile ->' suffix present",
      "profile" in name_cell_html and "buyer-link-suffix" in name_cell_html)


# ======================================================================
# SECTION: Buyer page — disclosure gating, primary-buyer selection
# ======================================================================
# A buyer's dedicated ?buyer=<id> page shows the real name/contact/notes
# only when at least one deal links this tenant and that buyer at
# Introduced-or-later; otherwise it's the anonymized card (a stable
# per-tenant "Buyer <code>" alias). Admin edit mode always gets full
# access, disclosed or not.

people = {"people": [
    {"id": TENANT_PID, "full_name": "Sella Seller", "email": TENANT_EMAIL, "custom_fields": {}},
    {"id": 2, "name": "Alice Buyer", "email": "alice@example.com", "custom_fields": {}},
    {"id": 4, "name": "Carol Buyer", "email": "carol@example.com", "custom_fields": {}},
    {"id": 5, "name": "Dave Buyer", "email": "dave@example.com", "custom_fields": {}},
    {"id": 7, "name": "Frank Buyer", "email": "frank@example.com", "custom_fields": {}},
]}
deal_disc_802 = {"id": 802, "name": "Alpha Deal", "company": {"name": "Alpha Industries"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                 "custom_fields": cf_status(7207579), "people": [{"id": TENANT_PID}, {"id": 2}, {"id": 4}], "updated_at": "2026-08-02T00:00:00Z"}
deal_disc_805 = {"id": 805, "name": "Delta Deal", "company": {"name": "Delta Corp"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                 "custom_fields": cf_status(7207578), "people": [{"id": TENANT_PID}, {"id": 7}], "updated_at": "2026-08-05T00:00:00Z"}
deals_list = [deal_disc_802, deal_disc_805, deal_own_sell]
use_fixture({lf.PEOPLE_KEY: people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_list}})
tenant_rec = lf._resolve_tenant(TENANT_EMAIL)
assert tenant_rec is not None

page_buyer2 = lf.render_buyer_page("2", "Sella Seller", tenant_rec, TENANT_EMAIL, key=None, view_as=None, edit_mode=False)
check("disclosed buyer (2, via 802): full profile shows the real name", "Alice Buyer" in page_buyer2)
check("disclosed buyer full profile shows a mailto", "mailto:alice@example.com" in page_buyer2)
check("disclosed buyer full profile has no anonymized-card note", "Identity available after introduction" not in page_buyer2)
check("disclosed buyer full page: no tier-badge markup for an unknown tier", 'class="tier-badge' not in page_buyer2)

page_buyer7 = lf.render_buyer_page("7", "Sella Seller", tenant_rec, TENANT_EMAIL, key=None, view_as=None, edit_mode=False)
check("buyer 7 (only ever Matched/pending): anonymized card, no real name", "Frank Buyer" not in page_buyer7)
check("buyer 7 anonymized card shows the 'available after introduction' note",
      "Identity available after introduction" in page_buyer7)
code7 = lf._anon_buyer_code(TENANT_EMAIL, 7)
check("buyer 7 anonymized card shows the stable anon buyer code", f"Buyer {code7}" in page_buyer7)
check("buyer 7 anonymized page: no tier-badge markup either", 'class="tier-badge' not in page_buyer7)

page_buyer7_admin = lf.render_buyer_page("7", "Sella Seller", tenant_rec, TENANT_EMAIL, key=ADMIN_KEY,
                                          view_as=TENANT_EMAIL, edit_mode=True)
check("admin edit mode: buyer 7's full profile shown despite no disclosed deal", "Frank Buyer" in page_buyer7_admin)

page_buyer_missing = lf.render_buyer_page("99999", "Sella Seller", tenant_rec, TENANT_EMAIL, key=None,
                                           view_as=None, edit_mode=False)
check("a nonexistent buyer id renders the not-found placeholder", "Buyer not found" in page_buyer_missing)


# ======================================================================
# SECTION: Buyer page — Identity/Capacity/closer chip/Process signals/
# Track with you/Notes Ledger, and the matching closed-dot on Active Intros
# ======================================================================

alice_cf = {
    lf.TRANSACTOR_TYPE_FIELD: [lf.NATURAL_PERSON_ID],
    lf.TICKET_SIZE_FIELD: [5014555],  # 1,000,000 - 5,000,000
    lf.IQF_FIELD: [next(iter(lf.IQF_OK_IDS))],
    lf.CEF_FIELD: [lf.CEF_YES_ID],
    lf.ACCEPTS_FIELD: [7177773, 7177775],  # SPV, Fees
}
people = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": TENANT_B_PID, "full_name": "Tabor Seller", "email": TENANT_B_EMAIL, "custom_fields": {}},
    {"id": 2, "name": "Alice Buyer", "email": "alice@example.com", "title": "Managing Partner",
     "company_name": "Alice Capital", "website": "alicecapital.com", "linked_in_url": "linkedin.com/in/alice",
     "work_city": "Austin", "work_country": "USA", "company_id": 9001, "won_deals_total": 2, "custom_fields": alice_cf},
    # Bob: his OWN won_deals_total is 0, but a colleague at the SAME company_id has won -> FIRM closer.
    {"id": 3, "name": "Bob Buyer", "email": "bob@example.com", "company_id": 9002,
     "won_deals_total": 0, "custom_fields": {}},
    {"id": 30, "name": "Bob's Colleague", "email": "colleague@example.com", "company_id": 9002,
     "won_deals_total": 1, "custom_fields": {}},
    # Carla: no company_id at all, but a colleague sharing her exact company_name has won -> FIRM closer via fallback.
    {"id": 4, "name": "Carla Buyer", "email": "carla@example.com", "company_name": "Carla Holdings",
     "won_deals_total": 0, "custom_fields": {}},
    {"id": 40, "name": "Carla's Colleague", "email": "carla2@example.com", "company_name": "Carla Holdings",
     "won_deals_total": 5, "custom_fields": {}},
    # Dana: nobody has won anything -> no closer chip/dot at all.
    {"id": 5, "name": "Dana Buyer", "email": "dana@example.com", "company_id": 9005, "won_deals_total": 0, "custom_fields": {}},
    # Erin: linked to no deal at all -- the Notes Ledger's true empty state (admin-only reachable).
    {"id": 6, "name": "Erin Buyer", "email": "erin@example.com", "company_id": 9006, "won_deals_total": 0, "custom_fields": {}},
]}
deal_802 = {"id": 802, "name": "Alpha Deal", "company": {"name": "Alpha Industries"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-02T00:00:00Z"}
deal_803 = {"id": 803, "name": "Beta Deal", "company": {"name": "Beta Holdings"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207580), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-03T00:00:00Z"}
deal_804 = {"id": 804, "name": "Gamma Deal", "company": {"name": "Gamma Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207578), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-04T00:00:00Z"}
deal_805 = {"id": 805, "name": "Delta Deal", "company": {"name": "Delta LLC"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_B_PID}, {"id": 2}], "updated_at": "2026-08-05T00:00:00Z"}
deal_806 = {"id": 806, "name": "Echo Deal", "company": {"name": "Echo Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 3}], "updated_at": "2026-08-06T00:00:00Z"}
deal_807 = {"id": 807, "name": "Foxtrot Deal", "company": {"name": "Foxtrot Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 4}], "updated_at": "2026-08-07T00:00:00Z"}
deal_808 = {"id": 808, "name": "Golf Deal", "company": {"name": "Golf Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 5}], "updated_at": "2026-08-08T00:00:00Z"}
deals_list = [deal_802, deal_803, deal_804, deal_805, deal_806, deal_807, deal_808, deal_900a, deal_901b]
_, fake_table = use_fixture({lf.PEOPLE_KEY: people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_list}},
                             table_items=[
    {"tenant": TENANT_A_EMAIL, "sk": "intro#802", "notes": "Chasing signature", "notes_updated_at": 1750000000, "milestones": {"NDA": 1}},
    {"tenant": TENANT_A_EMAIL, "sk": "intro#803", "notes": "Great call yesterday", "milestones": {}},
    {"tenant": TENANT_B_EMAIL, "sk": "intro#805", "notes": "Following up next week", "milestones": {}},
])
tenant_a = lf._resolve_tenant(TENANT_A_EMAIL)
tenant_b = lf._resolve_tenant(TENANT_B_EMAIL)
assert tenant_a is not None and tenant_b is not None

page_alice = lf.render_buyer_page(2, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Identity: name present", "Alice Buyer" in page_alice)
check("Identity: title/position present", "Managing Partner" in page_alice)
check("Identity: natural person -> no firm/company line despite company_name being set",
      "Alice Capital" not in page_alice)
check("Identity: city + country present", "Austin" in page_alice and "USA" in page_alice)
check("Identity: email present as a mailto link", 'href="mailto:alice@example.com"' in page_alice)

check("Capacity: tier badge present (IQF-OK -> Accredited)", 'class="tier-badge tier-accredited"' in page_alice)
check("Capacity: ticket range present", "$1.0M" in page_alice or "$1M" in page_alice)
check("Capacity: ID verified chip present (CEF Yes)", 'class="id-verified-chip">ID verified</span>' in page_alice)
check("Closer chip: person_won -> 'Proven closer with Rainmaker'", "Proven closer with Rainmaker" in page_alice)
check("Closer chip: firm text NOT also shown for a person closer", "Firm has closed with Rainmaker" not in page_alice)

page_bob = lf.render_buyer_page(3, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Closer chip: firm_won via company_id match -> 'Firm has closed with Rainmaker'",
      "Firm has closed with Rainmaker" in page_bob)
check("Closer chip: person text NOT also shown for a firm-only closer", "Proven closer with Rainmaker" not in page_bob)
check("Capacity: ID verified chip absent when CEF is unset", 'class="id-verified-chip"' not in page_bob)

page_carla = lf.render_buyer_page(4, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Closer chip: firm_won via company_name fallback (no company_id on Carla's own record)",
      "Firm has closed with Rainmaker" in page_carla)

page_dana = lf.render_buyer_page(5, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Closer chip: no chip at all when nobody has won", "Proven closer" not in page_dana and "Firm has closed" not in page_dana)

# Item 3: "Process signals" (Accepts chips + IQF "Qualification on file"
# line) removed entirely from the buyer page, even for a buyer (Alice)
# whose fixture still carries ACCEPTS_FIELD/IQF_FIELD values -- the
# underlying field constants stay in the file (ACCEPTS_FIELD, IQF_FIELD,
# ACCEPTS_LABELS), only the rendering is gone.
check("Process signals card heading removed entirely (Alice, who has Accepts+IQF data)",
      "Process signals" not in page_alice)
check("Process signals: no Accepts chip renders even though Alice's fixture sets ACCEPTS_FIELD",
      "Accepts:" not in page_alice)
check("Process signals: no IQF chip renders even though Alice is IQF-OK",
      "Qualification on file" not in page_alice)

check("Deals with you: heading present (old 'Track with you' gone)",
      "Deals with you" in page_alice and "Track with you" not in page_alice)
check("Track with you: Alpha Industries (disclosed) shown", "Alpha Industries" in page_alice)
check("Track with you: Beta Holdings (disclosed) shown", "Beta Holdings" in page_alice)
check("Track with you: Gamma Co (pending/non-disclosed) NOT shown", "Gamma Co" not in page_alice)
check("Deals with you: no milestone checkboxes on the buyer page",
      'class="ei-milestone' not in page_alice)
check("Deals with you: each row links to the company on Active Intros",
      'class="track-row-head track-row-link" href="?company=Alpha%20Industries&ref=intros"' in page_alice)

page_alice_admin = lf.render_buyer_page(2, "Admin", tenant_a, TENANT_A_EMAIL, key=ADMIN_KEY, view_as=None, edit_mode=True)
check("admin edit mode: Sella Seller's tenant label present", "Sella Seller" in page_alice_admin)
check("admin edit mode: Tabor Seller's tenant label present", "Tabor Seller" in page_alice_admin)
check("admin edit mode: Gamma Co (pending) IS shown (admin sees pending too)", "Gamma Co" in page_alice_admin)
check("admin edit mode: Delta LLC (tenant B's deal) shown", "Delta LLC" in page_alice_admin)

check("Notes history: heading present", ">Notes history</h2" in page_alice)
check("Notes history: 802's legacy note shown as a history row", ">Chasing signature</div>" in page_alice)
check("Notes history: 803's legacy note shown", ">Great call yesterday</div>" in page_alice)
check("Notes history: 802's row dated from its stored notes_updated_at (1750000000 -> Jun 15, 2025)",
      "Jun 15, 2025" in page_alice)

page_nodeals_admin = lf.render_buyer_page(6, "Admin", tenant_a, TENANT_A_EMAIL, key=ADMIN_KEY, view_as=None, edit_mode=True)
check("Notes history card hidden when there are no entries", ">Notes history</h2" not in page_nodeals_admin)
check("admin notes history: tenant B's note (805) shown too", "Following up next week" in page_alice_admin)
check("admin deal-note inputs labeled by company then tenant", ">Deal notes: Delta LLC · Tabor Seller</h2>" in page_alice_admin)

lf.urllib.request.urlopen = fake_urlopen2
resp = lf.lambda_handler(post_event({"deal_id": "802", "notes": "Updated note"}, cookies=[tenant_cookie(TENANT_A_EMAIL)]), None)
check("notes write -> 200", resp["statusCode"] == 200)
last = fake_table.updates[-1]
check("notes_updated_at written alongside notes", ":nua" in last["ExpressionAttributeValues"])
check("notes value written correctly", last["ExpressionAttributeValues"].get(":no") == "Updated note")

page_intros = lf.render_intros_page("Sella Seller", tenant=tenant_a, tenant_email=TENANT_A_EMAIL,
                                     key=None, view_as=None, edit_mode=False)
row_802 = row_for(page_intros, "802")
check("Active Intros closed-dot: person-closer tooltip matches the chip text",
      'title="Proven closer with Rainmaker"' in row_802)
row_806 = row_for(page_intros, "806")
check("Active Intros closed-dot: firm-closer tooltip matches the chip text",
      'title="Firm has closed with Rainmaker"' in row_806)
row_808 = row_for(page_intros, "808")
check("Active Intros closed-dot: no dot at all when there's no closer", 'class="closed-dot"' not in row_808)

page_anon = lf.render_buyer_page(5, "Tabor Seller", tenant_b, TENANT_B_EMAIL, key=None, view_as=None, edit_mode=False)
check("anonymized card (viewed by a tenant with no disclosed deal): the old shape, unchanged",
      "Identity available after introduction." in page_anon and "Dana Buyer" not in page_anon)
check("anonymized card leaks no Track with you / Notes sections",
      "Track with you" not in page_anon and ">Notes</h2" not in page_anon)


# ======================================================================
# SECTION: Buyer page — single header card, two-column layout, About the
# firm (companies.json), Track with you checkboxes-only
# ======================================================================

LONG_DESC = " ".join(f"word{i}" for i in range(80))  # 80 words -> needs the "more" expander

alice_cf2 = {
    lf.TRANSACTOR_TYPE_FIELD: [6484811],  # Family Office -- entity, has a firm
    lf.TICKET_SIZE_FIELD: [5014555],
    lf.IQF_FIELD: list(lf.IQF_OK_IDS)[:1],
    lf.CEF_FIELD: [lf.CEF_YES_ID],
}
bob_cf2 = {lf.TRANSACTOR_TYPE_FIELD: [6484811]}
natural_cf2 = {lf.TRANSACTOR_TYPE_FIELD: [lf.NATURAL_PERSON_ID]}

people = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    # Alice: entity buyer, company_id 9001 -- HAS a companies.json record.
    {"id": 2, "name": "Alice Buyer", "email": "alice@example.com", "title": "Managing Partner",
     "company_name": "Alice Capital", "company_id": 9001, "won_deals_total": 0, "custom_fields": alice_cf2},
    # Bob: entity buyer, company_id 9002 -- NO matching companies.json record.
    {"id": 3, "name": "Bob Buyer", "email": "bob@example.com", "company_name": "Bob Holdings",
     "company_id": 9002, "won_deals_total": 0, "custom_fields": bob_cf2},
    # Nadia: natural person -- no firm at all, About-firm never attempted.
    {"id": 9, "name": "Nadia Buyer", "email": "nadia@example.com", "company_name": "Should Never Show",
     "company_id": 9009, "won_deals_total": 0, "custom_fields": natural_cf2},
]}
deal_802 = {"id": 802, "name": "Alpha Deal", "company": {"name": "Alpha Industries"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-02T00:00:00Z"}
deal_803 = {"id": 803, "name": "Beta Deal", "company": {"name": "Beta Holdings"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207584), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-03T00:00:00Z"}  # Stalled
deal_806 = {"id": 806, "name": "Echo Deal", "company": {"name": "Echo Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 3}], "updated_at": "2026-08-06T00:00:00Z"}
deal_809 = {"id": 809, "name": "Hotel Deal", "company": {"name": "Hotel Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 9}], "updated_at": "2026-08-09T00:00:00Z"}
deals_list = [deal_802, deal_803, deal_806, deal_809, deal_900a]
companies = {"companies": [
    {"id": 9001, "name": "Alice Capital", "city": "Austin", "country": "USA", "founded_year": 2015,
     "description": LONG_DESC, "custom_fields": {lf.COMPANY_PITCHBOOK_FIELD: "pitchbook.com/profile/alice-capital",
                                         lf.COMPANY_LEGAL_NAME_FIELD: ["  Alice Capital LLC  "],
                                         lf.COMPANY_CRUNCHBASE_FIELD: "crunchbase.com/organization/alice-capital",
                                         "custom_label_3803741": "TAXID-98-7654321",
                                         "custom_label_3985424": "SECRET BENEFICIAL OWNER"}},
    # No entry at all for company_id 9002 (Bob) -- tests graceful omission.
]}
use_fixture({lf.PEOPLE_KEY: people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_list},
             lf.COMPANIES_KEY: companies}, table_items=[
    {"tenant": TENANT_A_EMAIL, "sk": "intro#802", "notes": "Chasing signature", "milestones": {"NDA": 1}},
    # An exit status (Stalled) discloses only with real evidence of prior progress -- the NDA
    # milestone here represents genuine progress before stalling.
    {"tenant": TENANT_A_EMAIL, "sk": "intro#803", "milestones": {"NDA": 1}},
])
tenant_a = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_a is not None

page_alice = lf.render_buyer_page(2, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("single header card present", 'class="card buyer-header"' in page_alice)
check("no separate 'Capacity' heading/card anymore (folded into the header)",
      '<h2 class="buyer-section-heading">Capacity</h2>' not in page_alice)
check("two-column layout wrapper present", 'class="buyer-columns"' in page_alice)
check("left column present", 'class="buyer-col-left"' in page_alice)
check("right column present", 'class="buyer-col-right"' in page_alice)

left_html = page_alice.split('class="buyer-col-left"')[1].split('class="buyer-col-right"')[0]
right_html = page_alice.split('class="buyer-col-right"')[1]
check("About the firm card is in the LEFT column", "About Alice Capital" in left_html)
check("Process signals card is gone entirely, not just moved (left column no longer carries it)",
      "Process signals" not in left_html)
check("Deals with you card is in the RIGHT column", "Deals with you" in right_html)
check("note input cards are in the RIGHT column", ">Deal notes: Alpha Industries</h2>" in right_html
      and "Your notes on Alice" in right_html)

header_html = page_alice.split('class="card buyer-header"')[1].split('class="buyer-columns"')[0]
check("header: name present", "Alice Buyer" in header_html)
check("header: title present in line 1", "Managing Partner" in header_html)
check("header: firm name present in line 1", "Alice Capital" in header_html)
check("header: tier/ticket/transactor chip row present", 'class="buyer-header-chips"' in header_html)
check("header: ticket-range chip present", "$1M" in header_html or "$1.0M" in header_html)
check("header: transactor-type chip present", "Family Office" in header_html)
check("header: badges (right-aligned block) present", 'class="buyer-header-badges"' in header_html)
check("header: ID verified chip present (CEF Yes)", 'class="id-verified-chip"' in header_html)

check("About card: address (city/country) shown", "Austin, USA" in page_alice)
check("About card: founded year shown", "Founded 2015" in page_alice)
check("About card: PitchBook link shown", "PitchBook profile" in page_alice and "pitchbook.com" in page_alice)
check("About card: Legal name row shown to a tenant (first list item, trimmed)",
      '<div class="buyer-page-row">Legal name: Alice Capital LLC</div>' in page_alice)
check("About card: Crunchbase link (https:// added) right after PitchBook",
      'href="https://crunchbase.com/organization/alice-capital"' in page_alice and "Crunchbase profile &rarr;" in page_alice
      and page_alice.find("PitchBook profile") < page_alice.find("Crunchbase profile"))
check("About card: Legal name sits above the address/Founded rows",
      page_alice.find("Legal name:") < page_alice.find("Founded 2015"))
check("About card: Entity Tax ID and Beneficial Owner never in tenant HTML",
      "TAXID-98-7654321" not in page_alice and "SECRET BENEFICIAL OWNER" not in page_alice
      and "custom_label_3803741" not in page_alice and "custom_label_3985424" not in page_alice)
check("About card: live Pipeline Summary (description fallback) shown to a tenant, no internal label",
      "word0" in page_alice and "word79" in page_alice and "Internal Summary" not in page_alice
      and "Hidden from sellers" not in page_alice)

page_alice_admin = lf.render_buyer_page(2, "Admin", tenant_a, TENANT_A_EMAIL, key=ADMIN_KEY, view_as=None, edit_mode=True)
check("admin: same Summary text, no hidden flag for clean text",
      "word79" in page_alice_admin and "Hidden from sellers" not in page_alice_admin)

_firm_rec = {"id": 7001, "summary": "Line one.\nLine <two>.", "description": "Old desc",
             "address_1": "1 Main St", "address_2": "Suite 5", "city": "Austin", "postal_code": "78701",
             "country": "USA", "phone1": "+1 512 555 0100", "web_url": "acme.example.com",
             "custom_fields": {lf.COMPANY_LEGAL_NAME_FIELD: "Acme LLC", lf.COMPANY_PITCHBOOK_FIELD: "pitchbook.com/a",
                               lf.COMPANY_CRUNCHBASE_FIELD: "crunchbase.com/a",
                               "custom_label_3803741": "TAXID-11-2222222", "custom_label_3985424": "BENEFICIAL OWNER X"},
             "founded_year": 2001}
_firm_t = lf._buyer_about_firm_html("Acme", _firm_rec, False)
check("About card: Summary wins over description, one <p> per line, escaped",
      '<p class="firm-description">Line one.</p><p class="firm-description">Line &lt;two&gt;.</p>' in _firm_t
      and "Old desc" not in _firm_t)
check("About card: row order Summary, Legal name, address, phone, website, Founded, PitchBook, Crunchbase",
      _firm_t.index("Line one.") < _firm_t.index("Legal name: Acme LLC")
      < _firm_t.index("1 Main St, Suite 5, Austin, 78701, USA") < _firm_t.index("+1 512 555 0100")
      < _firm_t.index('href="https://acme.example.com"') < _firm_t.index("Founded 2001")
      < _firm_t.index("PitchBook profile") < _firm_t.index('href="https://crunchbase.com/a"'))
_firm_t2d3 = lf._buyer_about_firm_html("T2D3 Ventures", {
    "id": 138490920, "address": "POST BOX 9305", "address1": "PO Box 1", "zip": "POST BOX 9305", "state": "Dubai",
    "address_1": "2210 Peninsula Five, Business Bay", "city": "Dubai", "postal_code": "00000",
    "country": "United Arab Emirates", "custom_fields": {}}, False)
check("About card: address = address_1, address_2, city, postal_code, country only",
      '<div class="buyer-page-row">2210 Peninsula Five, Business Bay, Dubai, 00000, United Arab Emirates</div>'
      in _firm_t2d3 and "POST BOX" not in _firm_t2d3 and "PO Box 1" not in _firm_t2d3)
_firm_li = lf._buyer_about_firm_html("T2D3 Ventures", {
    "id": 138490920, "web": "t2d3.capital", "linked_in_url": "linkedin.com/company/t2d3",
    "twitter_url": "x.com/t2d3", "facebook_url": "facebook.com/t2d3",
    "custom_fields": {lf.COMPANY_PITCHBOOK_FIELD: "pitchbook.com/profiles/t2d3",
                      "custom_label_3064297": "crunchbase.com/organization/t2d3",
                      "custom_label_3769275": "T2D3 Capital Ltd"}}, False)
check("About card: LinkedIn from linked_in_url next to website (web), PitchBook, Crunchbase (3064297)",
      'href="https://linkedin.com/company/t2d3"' in _firm_li and 'href="https://t2d3.capital"' in _firm_li
      and 'href="https://pitchbook.com/profiles/t2d3"' in _firm_li
      and 'href="https://crunchbase.com/organization/t2d3"' in _firm_li
      and "Legal name: T2D3 Capital Ltd" in _firm_li)
check("About card: empty linked_in_url -> no LinkedIn link",
      "LinkedIn" not in lf._buyer_about_firm_html("X", {"id": 1, "city": "Dubai", "linked_in_url": "  ",
                                                         "custom_fields": {}}, False))
check("About card: only non-empty links render",
      "href" not in lf._buyer_about_firm_html("X", {"id": 1, "city": "Dubai", "web_url": " ",
                                                    "custom_fields": {lf.COMPANY_PITCHBOOK_FIELD: "",
                                                                      lf.COMPANY_CRUNCHBASE_FIELD: None}}, False))
check("About card: Entity Tax ID / Beneficial Owner never rendered",
      "TAXID-11-2222222" not in _firm_t and "BENEFICIAL OWNER X" not in _firm_t
      and "TAXID-11-2222222" not in lf._buyer_about_firm_html("Acme", _firm_rec, True))
check("About card: description used when Summary is empty",
      "Old desc" in lf._buyer_about_firm_html("Acme", dict(_firm_rec, summary=""), False))
_internal_samples = ["Chad met them in 2023.", "Rainmaker client", "see app.pipelinecrm.com/x", "Inactive fund",
                     "*** flagged", "Possible fraud. Beware", "Sketchy group", "Unprofessional on calls",
                     "Do not invest alongside", "I think they are slow", "We spoke last week",
                     "Ask Kirat", "I advise the CEO", "my family office", "***INACTIVE", "Reference from EquityZen"]
check("guard: every listed internal marker trips _summary_looks_internal",
      all(lf._summary_looks_internal(t) for t in _internal_samples)
      or print("missed:", [t for t in _internal_samples if not lf._summary_looks_internal(t)]))
_public_samples = ["Fund I, II", "BMW i Ventures", "i.e. growth equity", "EquityZen is a marketplace.",
                   "founded by Chad Boeding", "avoids public attention"]
check("guard: public phrasing (Roman numerals, 'i', i.e., EquityZen, a founder named Chad, 'avoids') is NOT hidden",
      not any(lf._summary_looks_internal(t) for t in _public_samples)
      or print("false hides:", [t for t in _public_samples if lf._summary_looks_internal(t)]))
check("guard: a normal public description passes",
      not lf._summary_looks_internal("Acme Ventures is a growth-stage fund investing in AI and space."))
_firm_int = dict(_firm_rec, summary="Chad says avoid. Sketchy.")
_firm_int_t = lf._buyer_about_firm_html("Acme", _firm_int, False)
_firm_int_a = lf._buyer_about_firm_html("Acme", _firm_int, True)
check("guard: internal-looking Summary hidden from tenants (other rows still shown)",
      "Chad says" not in _firm_int_t and "firm-description" not in _firm_int_t and "Old desc" not in _firm_int_t
      and "Hidden from sellers" not in _firm_int_t and "Legal name: Acme LLC" in _firm_int_t)
check("guard: Admin view shows the text plus the red hidden-from-sellers line",
      "Chad says avoid. Sketchy." in _firm_int_a
      and '<div class="firm-internal-flag">Hidden from sellers — looks internal. Edit the Summary in Pipeline.</div>'
      in _firm_int_a)

# --- Firm card inline editor (Admin view) + ?action=save_company
_ce_companies = {"companies": [{"id": 7101, "name": "Edit Co", "summary": "Old public text.",
                                "custom_fields": {lf.COMPANY_LEGAL_NAME_FIELD: "Edit Co LLC"}}]}
_ce_s3, _ce_table = use_fixture({lf.PEOPLE_KEY: {"people": []}, lf.INTEREST_KEY: {"buy": {}},
                                 lf.DEALS_KEY: {"deals": []}, lf.COMPANIES_KEY: _ce_companies},
                                last_modified={lf.COMPANIES_KEY: datetime.now(timezone.utc) - timedelta(minutes=30)})
_ce_rec = lf._companies_list()[0]
_ce_calls = []
_ce_fail = {"on": False}

def _ce_urlopen(req, timeout=15):
    _ce_calls.append((req.get_method(), req.full_url.split("/api/v3")[1].split("?")[0], json.loads(req.data.decode())))
    if _ce_fail["on"]:
        raise lf.urllib.error.HTTPError(req.full_url, 500, "boom", {}, None)
    return FakeHTTPResponse(200)

def _ce_post(body):
    return lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": {"action": "save_company"}, "body": json.dumps(body)}, None)

_ce_saved_urlopen = lf.urllib.request.urlopen
lf.urllib.request.urlopen = _ce_urlopen
try:
    _ce_admin_html = lf._buyer_about_firm_html("Edit Co", _ce_rec, True, key=ADMIN_KEY)
    check("firm editor: Admin view (edit_mode + key) shows Summary textarea + Legal name input",
          'id="company-edit-summary" data-company-id="7101"' in _ce_admin_html
          and 'id="company-edit-legal"' in _ce_admin_html and 'value="Edit Co LLC"' in _ce_admin_html)
    check("firm editor: tenants and admin Tenant view never get it",
          "company-edit" not in lf._buyer_about_firm_html("Edit Co", _ce_rec, False, key=None)
          and "company-edit" not in lf._buyer_about_firm_html("Edit Co", _ce_rec, False, key=ADMIN_KEY))
    check("save_company: wrong key -> 403, nothing sent",
          _ce_post({"key": "nope", "company_id": "7101", "summary": "x", "legal_name": "y"})["statusCode"] == 403
          and _ce_calls == [])
    _ce_fail["on"] = True
    _ce_bad = _ce_post({"key": ADMIN_KEY, "company_id": "7101", "summary": "New text.", "legal_name": "Edit Co LLC"})
    check("save_company: Pipeline failure -> 502 with the error, nothing written to Dynamo",
          _ce_bad["statusCode"] == 502 and "Pipeline" in json.loads(_ce_bad["body"])["error"]
          and _ce_table.puts == [])
    _ce_fail["on"] = False
    _ce_calls.clear()
    _ce_ok = _ce_post({"key": ADMIN_KEY, "company_id": "7101", "summary": "New public text.", "legal_name": "Edit Co LLC"})
    check("save_company: Pipeline PUT first with only the changed field (description)",
          _ce_ok["statusCode"] == 200
          and _ce_calls == [("PUT", "/companies/7101.json", {"company": {"description": "New public text."}})])
    check("save_company: then Dynamo overlay + audit item",
          any(it.get("tenant") == "__company_text__" and it.get("sk") == "company#7101"
              and it.get("summary") == "New public text." for it in _ce_table.items)
          and any(str(it.get("sk", "")).startswith("audit#company#7101#") for it in _ce_table.puts))
    _ce_now = lf._buyer_about_firm_html("Edit Co", _ce_rec, False)
    check("overlay: saved text shows immediately to tenants (newer than the snapshot)",
          "New public text." in _ce_now and "Old public text." not in _ce_now)
    _ce_snap_old = lf._s3_last_modified[lf.COMPANIES_KEY]
    lf._s3_last_modified[lf.COMPANIES_KEY] = datetime.now(timezone.utc) + timedelta(minutes=5)
    _ce_later = lf._buyer_about_firm_html("Edit Co", _ce_rec, False)
    lf._s3_last_modified[lf.COMPANIES_KEY] = _ce_snap_old
    check("overlay: a newer companies.json snapshot wins (Pipeline value shown)",
          "Old public text." in _ce_later and "New public text." not in _ce_later)
    _ce_calls.clear()
    _ce_post({"key": ADMIN_KEY, "company_id": "7101", "summary": "New public text.", "legal_name": "Edit Co Holdings LLC"})
    check("save_company: legal-name-only change PUTs only custom_label_3769275",
          _ce_calls == [("PUT", "/companies/7101.json",
                         {"company": {"custom_fields": {lf.COMPANY_LEGAL_NAME_FIELD: "Edit Co Holdings LLC"}}})])
    _ce_post({"key": ADMIN_KEY, "company_id": "7101", "summary": "Chad met them in May.", "legal_name": "Edit Co Holdings LLC"})
    check("save_company: internal-looking text is hidden from tenants and flagged for admin after save",
          "Chad met" not in lf._buyer_about_firm_html("Edit Co", _ce_rec, False)
          and "Hidden from sellers" in lf._buyer_about_firm_html("Edit Co", _ce_rec, True, key=ADMIN_KEY))
finally:
    lf.urllib.request.urlopen = _ce_saved_urlopen
    lf._s3_last_modified.pop(lf.COMPANIES_KEY, None)


ABOUT_HEADING_RE = re.compile(r'<h2 class="buyer-section-heading">About\b')
page_bob = lf.render_buyer_page(3, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("About card omitted entirely when the firm isn't in companies.json", ABOUT_HEADING_RE.search(page_bob) is None)
check("Process signals card omitted when neither Accepts nor IQF is set (Bob)",
      '<h2 class="buyer-section-heading">Process signals</h2>' not in page_bob)

page_nadia = lf.render_buyer_page(9, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("natural-person buyer: no firm line in the header", "Should Never Show" not in page_nadia)
check("natural-person buyer: no About-the-firm card at all", ABOUT_HEADING_RE.search(page_nadia) is None)

check("Deals with you: no milestone checkboxes", 'class="ei-milestones"' not in right_html)
check("Deals with you: NO editable/disabled flag <select> anymore (chip only)",
      "<select" not in right_html.split("Notes")[0])
check("Track with you: a Stalled deal (803) shows a Stalled status chip", 'class="status-chip stalled"' in right_html)
check("Track with you: an in-progress deal (802) shows a plain status pill", 'class="status-pill"' in right_html)


# ======================================================================
# SECTION: Matched-or-later buy-deal stage set (which raw Pipeline stages
# count as a "real" introduction at all)
# ======================================================================

EXPECTED_MATCHED_OR_LATER = {2381534, 2517909, 2533998, 2381535, 2388323, 2456153, 2426790, 2447751, 111802, 2379321}
check("MATCHED_OR_LATER_STAGE_IDS matches the verified set exactly", lf.MATCHED_OR_LATER_STAGE_IDS == EXPECTED_MATCHED_OR_LATER)
check("Firm (111800) is deliberately excluded", lf.STAGE_FIRM not in lf.MATCHED_OR_LATER_STAGE_IDS)
check("Inquiry (2109142) excluded", 2109142 not in lf.MATCHED_OR_LATER_STAGE_IDS)
check("Hold (2094373) excluded", 2094373 not in lf.MATCHED_OR_LATER_STAGE_IDS)
check("Trade Broken (2486672) excluded", 2486672 not in lf.MATCHED_OR_LATER_STAGE_IDS)
check("Obsolete (2348038) excluded", 2348038 not in lf.MATCHED_OR_LATER_STAGE_IDS)
check("Lost (111801) excluded", 111801 not in lf.MATCHED_OR_LATER_STAGE_IDS)
check("Lost (2379322) excluded", 2379322 not in lf.MATCHED_OR_LATER_STAGE_IDS)
check("new stage constants match their documented ids",
      lf.STAGE_INVOICED == 2456153 and lf.STAGE_ROFR == 2426790 and lf.STAGE_BLOCKED == 2447751)
check("WON_STAGE_IDS is a subset of MATCHED_OR_LATER_STAGE_IDS (reused, not re-declared)",
      lf.WON_STAGE_IDS <= lf.MATCHED_OR_LATER_STAGE_IDS)
check("_deal_stage_id reads the nested deal_stage.id object shape", lf._deal_stage_id({"deal_stage": {"id": 2381534}}) == 2381534)
check("_deal_stage_id falls back to a flat deal_stage_id scalar", lf._deal_stage_id({"deal_stage_id": 2381534}) == 2381534)
check("_deal_stage_id returns None when neither shape is present", lf._deal_stage_id({}) is None)

STAGE_DEALS = {
    "Matched (kept)": (701, lf.STAGE_MATCHED, True),
    "Firm (excluded)": (702, lf.STAGE_FIRM, False),
    "Confirm (kept)": (703, lf.STAGE_CONFIRM, True),
    "LOI Signed (kept)": (704, lf.STAGE_LOI_SIGNED, True),
    "Transfer Notice (kept)": (705, lf.STAGE_TRANSFER_NOTICE, True),
    "SPA Signed (kept)": (706, lf.STAGE_SPA_SIGNED, True),
    "Invoiced (kept)": (707, lf.STAGE_INVOICED, True),
    "ROFR'd (kept)": (708, lf.STAGE_ROFR, True),
    "Blocked (kept)": (709, lf.STAGE_BLOCKED, True),
    "Won Deal (kept)": (710, 111802, True),
    "Won (kept)": (711, 2379321, True),
    "Inquiry (excluded)": (712, 2109142, False),
    "Hold (excluded)": (713, 2094373, False),
    "Trade Broken (excluded)": (714, 2486672, False),
    "Obsolete (excluded)": (715, 2348038, False),
    "Lost/111801 (excluded)": (716, 111801, False),
    "Lost/2379322 (excluded)": (717, 2379322, False),
}
deals_list = [deal_900a]
for label, (deal_id, stage_id, _) in STAGE_DEALS.items():
    deals_list.append({"id": deal_id, "name": label, "company": {"name": f"Co {deal_id}"},
                        "deal_stage": {"id": stage_id, "name": "whatever"},
                        # Pre-match stages carry Matched: Introduced+ there now qualifies by design.
                        "custom_fields": cf_status(7207578 if stage_id in lf.PRE_MATCH_STAGE_IDS else 7207579),
                        "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-01T00:00:00Z"})
people = {"people": [{"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
                      {"id": 2, "name": "Alice Buyer", "email": "alice@example.com", "custom_fields": {}}]}
# Bug fix fixture: Intro Status Closed at a totally unmapped/unrecognized
# stage id (not in MATCHED_OR_LATER_STAGE_IDS, not a dead stage either) --
# the actual hypothesized real-world trigger (Panthalassa): a deal whose
# stage never lands on one of the two ids this file recognizes as Won,
# but whose Intro Status field IS explicitly Closed. Before the fix this
# was invisible to get_my_matched_buy_deals (and everywhere downstream of
# it) while still correctly counting toward the desk-wide Raised total.
deals_list.append({"id": 718, "name": "Unmapped stage + Closed status (kept, bug fix)",
                    "company": {"name": "Co 718"}, "deal_stage": {"id": 9999999, "name": "whatever"},
                    "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID),
                    "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-01T00:00:00Z"})
use_fixture({lf.PEOPLE_KEY: people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_list}})
tenant_a = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_a is not None

matched = lf.get_my_matched_buy_deals(TENANT_A_PID)
matched_ids = {d["id"] for d in matched}
for label, (deal_id, stage_id, should_be_included) in STAGE_DEALS.items():
    check(f"get_my_matched_buy_deals: {label} -> {'included' if should_be_included else 'excluded'}",
          (deal_id in matched_ids) == should_be_included)
check("get_my_matched_buy_deals: Closed status at an unmapped stage id -> included (the bug fix)",
      718 in matched_ids)

page_intros = lf.render_intros_page("Sella Seller", tenant=tenant_a, tenant_email=TENANT_A_EMAIL,
                                     key=None, view_as=None, edit_mode=False)
check("Active Intros: a Firm-stage deal (702) never appears at all", ">Co 702<" not in page_intros)
check("Active Intros: an Invoiced-stage deal (707) does appear", ">Co 707<" in page_intros)
check("Active Intros: the unmapped-stage Closed deal (718) appears, named (Closed is always disclosed)",
      "Co 718" in page_intros and "Alice Buyer" in page_intros)

page_buyer = lf.render_buyer_page(2, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Buyer page Track With You: Firm-stage deal excluded", ">Co 702<" not in page_buyer)
check("Buyer page Track With You: Won-stage deal (711) included", ">Co 711<" in page_buyer)
check("Buyer page Track With You: unmapped-stage Closed deal (718) included", ">Co 718<" in page_buyer)

# --- Direct unit tests for the predicate itself ---
check("_is_matched_or_later_buy_deal: Closed status at an ordinary Matched stage -> True (unchanged)",
      lf._is_matched_or_later_buy_deal({"deal_stage": {"id": lf.STAGE_MATCHED},
                                         "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID)}))
check("_is_matched_or_later_buy_deal: Closed status at a totally unmapped/unrecognized stage id -> True (the bug fix)",
      lf._is_matched_or_later_buy_deal({"deal_stage": {"id": 9999999},
                                         "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID)}))
check("_is_matched_or_later_buy_deal: Closed status even at a dead stage (Lost) -> True (Closed status wins)",
      lf._is_matched_or_later_buy_deal({"deal_stage": {"id": 111801},
                                         "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID)}))
check("_is_matched_or_later_buy_deal: Closed status but Sell-tagged -> False (side gate still applies)",
      not lf._is_matched_or_later_buy_deal({"deal_stage": {"id": 9999999},
                                             "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_SELL_ID],
                                                                lf.INTRO_STATUS_FIELD: [lf.INTRO_STATUS_CLOSED_ID]}}))
check("_is_matched_or_later_buy_deal: no Closed status, unmapped stage -> False (unchanged)",
      not lf._is_matched_or_later_buy_deal({"deal_stage": {"id": 9999999}, "custom_fields": cf_status(7207579)}))

def _pm_deal(stage, status, side=None):
    cf = {lf.DEAL_SIDE_FIELD: [side or lf.DEAL_SIDE_BUY_ID]}
    if status is not None:
        cf[lf.INTRO_STATUS_FIELD] = [status]
    return {"deal_stage": {"id": stage}, "custom_fields": cf}

check("_is_matched_or_later_buy_deal: Firm-stage Buy deal with Introduced -> True",
      lf._is_matched_or_later_buy_deal(_pm_deal(lf.STAGE_FIRM, 7207579)))
check("_is_matched_or_later_buy_deal: Firm-stage Buy deal with blank status -> False",
      not lf._is_matched_or_later_buy_deal(_pm_deal(lf.STAGE_FIRM, None)))
check("_is_matched_or_later_buy_deal: Inquiry-stage Buy deal with Matched status -> False",
      not lf._is_matched_or_later_buy_deal(_pm_deal(lf.STAGE_INQUIRY, 7207578)))
check("_is_matched_or_later_buy_deal: Hold-stage Buy deal with NDA -> True",
      lf._is_matched_or_later_buy_deal(_pm_deal(lf.STAGE_HOLD, 7207580)))
check("_is_matched_or_later_buy_deal: Firm-stage Sell deal with Introduced -> False",
      not lf._is_matched_or_later_buy_deal(_pm_deal(lf.STAGE_FIRM, 7207579, lf.DEAL_SIDE_SELL_ID)))


# ======================================================================
# SECTION: Closed-out buy deals (Lost/Trade Broken/Obsolete) — disclosure
# gate and rendering across Active Intros / Company page / Buyer page
# ======================================================================

def cf_buy(status_option_id=None):
    return cf_status(status_option_id)

check("STAGE_TRADE_BROKEN == 2486672", lf.STAGE_TRADE_BROKEN == 2486672)
check("_closed_out_outcome_name: Lost (111801) -> Passed", lf._closed_out_outcome_name(111801) == "Passed")
check("_closed_out_outcome_name: Lost (2379322) -> Passed", lf._closed_out_outcome_name(2379322) == "Passed")
check("_closed_out_outcome_name: Trade Broken -> Passed", lf._closed_out_outcome_name(lf.STAGE_TRADE_BROKEN) == "Passed")
check("_closed_out_outcome_name: Obsolete -> Withdrawn", lf._closed_out_outcome_name(lf.OBSOLETE_STAGE_ID) == "Withdrawn")
check("_closed_out_outcome_name: Matched -> None (not closed out)", lf._closed_out_outcome_name(lf.STAGE_MATCHED) is None)
check("_closed_out_outcome_name: Won -> None", lf._closed_out_outcome_name(111802) is None)
check("_closed_out_outcome_name: None stage -> None", lf._closed_out_outcome_name(None) is None)

# _deal_exit_outcome_name: the composite resolver the bug fix adds --
# stage-derived first, falling back to the deal's own RAW Intro Status
# field for an exit expressed via status on an otherwise live stage.
check("_deal_exit_outcome_name: stage-based Lost -> Passed (unchanged)",
      lf._deal_exit_outcome_name({"deal_stage": {"id": 111801}, "custom_fields": {}}) == "Passed")
check("_deal_exit_outcome_name: stage-based Obsolete -> Withdrawn (unchanged)",
      lf._deal_exit_outcome_name({"deal_stage": {"id": lf.OBSOLETE_STAGE_ID}, "custom_fields": {}}) == "Withdrawn")
check("_deal_exit_outcome_name: Matched stage + raw status Passed -> 'Passed' (the bug fix)",
      lf._deal_exit_outcome_name({"deal_stage": {"id": lf.STAGE_MATCHED},
                                   "custom_fields": cf_status(7207585)}) == "Passed")
check("_deal_exit_outcome_name: LOI Signed stage + raw status Withdrawn -> 'Withdrawn'",
      lf._deal_exit_outcome_name({"deal_stage": {"id": lf.STAGE_LOI_SIGNED},
                                   "custom_fields": cf_status(7207586)}) == "Withdrawn")
check("_deal_exit_outcome_name: Matched stage + raw status Stalled -> None (Stalled never a Closed-out outcome)",
      lf._deal_exit_outcome_name({"deal_stage": {"id": lf.STAGE_MATCHED},
                                   "custom_fields": cf_status(7207584)}) is None)
check("_deal_exit_outcome_name: Matched stage + no exit status at all -> None",
      lf._deal_exit_outcome_name({"deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(None)}) is None)
# Bug fix: Intro Status Closed is a positive/won outcome, checked FIRST --
# ahead of stage-derived AND ahead of the Passed/Withdrawn status fallback
# -- so it's never mistaken for a stage-based loss even in the edge case
# where Pipeline's stage field still shows Lost/Obsolete.
check("_deal_exit_outcome_name: Closed status at an ordinary Matched stage -> 'Closed'",
      lf._deal_exit_outcome_name({"deal_stage": {"id": lf.STAGE_MATCHED},
                                   "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID)}) == "Closed")
check("_deal_exit_outcome_name: Closed status even when stage is ALSO Lost -> 'Closed' (status wins, not 'Passed')",
      lf._deal_exit_outcome_name({"deal_stage": {"id": 111801},
                                   "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID)}) == "Closed")
check("_deal_exit_outcome_name: Closed status even when stage is ALSO Obsolete -> 'Closed' (status wins, not 'Withdrawn')",
      lf._deal_exit_outcome_name({"deal_stage": {"id": lf.OBSOLETE_STAGE_ID},
                                   "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID)}) == "Closed")
check("INTRODUCED_OR_LATER_STATUS_IDS excludes Matched (7207578)", 7207578 not in lf.INTRODUCED_OR_LATER_STATUS_IDS)
check("INTRODUCED_OR_LATER_STATUS_IDS excludes the three exit ids", not (lf.EXIT_STATUS_IDS & lf.INTRODUCED_OR_LATER_STATUS_IDS))
check("INTRODUCED_OR_LATER_STATUS_IDS == {Introduced, NDA, VDR, Sub Docs, Wired, Closed}",
      lf.INTRODUCED_OR_LATER_STATUS_IDS == {7207579, 7207580, 7207581, 7207582, 7207583, 7207587})

check("_is_closed_out_buy_deal: Buy + Lost -> True",
      lf._is_closed_out_buy_deal({"deal_stage": {"id": 111801}, "custom_fields": cf_buy()}))
check("_is_closed_out_buy_deal: Sell + Lost -> False (side gate)",
      not lf._is_closed_out_buy_deal({"deal_stage": {"id": 111801}, "custom_fields": cf_sell()}))
check("_is_closed_out_buy_deal: Buy + Matched -> False (live stage, not dead)",
      not lf._is_closed_out_buy_deal({"deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_buy()}))
check("_is_closed_out_buy_deal is never true for a MATCHED_OR_LATER stage (disjoint by construction)",
      not any(lf._closed_out_outcome_name(sid) is not None for sid in lf.MATCHED_OR_LATER_STAGE_IDS))
# Bug fix guard: a Closed-status deal is NEVER claimed by the stage-based
# dead-exit predicate, even in the edge case where its Pipeline stage
# happens to ALSO be Lost/Trade Broken/Obsolete -- it always routes
# through _is_matched_or_later_buy_deal's own Closed-status check instead.
check("_is_closed_out_buy_deal: Closed status even at a dead stage (Lost) -> False (mutual-exclusivity guard)",
      not lf._is_closed_out_buy_deal({"deal_stage": {"id": 111801},
                                       "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID)}))
check("_is_closed_out_buy_deal: Closed status even at Trade Broken -> False",
      not lf._is_closed_out_buy_deal({"deal_stage": {"id": lf.STAGE_TRADE_BROKEN},
                                       "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID)}))
check("_is_closed_out_buy_deal: Closed status even at Obsolete -> False",
      not lf._is_closed_out_buy_deal({"deal_stage": {"id": lf.OBSOLETE_STAGE_ID},
                                       "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID)}))

check("_closed_out_disclosed: raw status Introduced -> True", lf._closed_out_disclosed({"custom_fields": cf_buy(7207579)}))
check("_closed_out_disclosed: raw status NDA Signed -> True", lf._closed_out_disclosed({"custom_fields": cf_buy(7207580)}))
check("_closed_out_disclosed: raw status empty -> False (anonymized like Pending)", not lf._closed_out_disclosed({"custom_fields": cf_buy()}))
check("_closed_out_disclosed: raw status Matched (explicit) -> False", not lf._closed_out_disclosed({"custom_fields": cf_buy(7207578)}))
check("_closed_out_disclosed: raw status itself Passed (no prior progress recorded) -> False",
      not lf._closed_out_disclosed({"custom_fields": cf_buy(7207585)}))

check("_deal_loss_reason_text: absent -> None", lf._deal_loss_reason_text({}) is None)
check("_deal_loss_reason_text: plain string", lf._deal_loss_reason_text({"deal_loss_reason": "Price too low"}) == "Price too low")
check("_deal_loss_reason_text: {'name':...} object shape",
      lf._deal_loss_reason_text({"deal_loss_reason": {"name": "Went with another buyer"}}) == "Went with another buyer")
check("_deal_loss_reason_text: list-wrapped object shape",
      lf._deal_loss_reason_text({"deal_loss_reason": [{"name": "Financing fell through"}]}) == "Financing fell through")
check("_deal_loss_reason_text: empty string -> None", lf._deal_loss_reason_text({"deal_loss_reason": "  "}) is None)
check("_deal_loss_reason_text: unrecognized dict shape -> None",
      lf._deal_loss_reason_text({"deal_loss_reason": {"unexpected": 1}}) is None)

r1 = lf._resolve_intro_status({"custom_fields": cf_buy(7207585), "updated_at": "2026-08-01T00:00:00Z"}, None)
check("_resolve_intro_status: status jumped straight from empty to Passed -> NOT disclosed",
      r1["is_exit"] and r1["name"] == "Passed" and r1["disclosed"] is False)
r2 = lf._resolve_intro_status({"custom_fields": cf_buy(7207585), "updated_at": "2026-08-01T00:00:00Z"},
                               {"milestones": {"NDA": 1750000000}})
check("_resolve_intro_status: a milestone on record + exit status -> disclosed", r2["is_exit"] and r2["disclosed"] is True)
r3 = lf._resolve_intro_status({"custom_fields": cf_buy(7207583), "updated_at": "2026-08-01T00:00:00Z"},
                               {"status_override": 7207585, "override_at": "2100000000"})
check("_resolve_intro_status: override=Passed but raw field=Wired -> disclosed (status-history signal)",
      r3["is_exit"] and r3["name"] == "Passed" and r3["disclosed"] is True)
r4 = lf._resolve_intro_status({"custom_fields": cf_buy(7207584), "updated_at": "2026-08-01T00:00:00Z"}, None)
check("_resolve_intro_status: Stalled straight from empty, no milestone -> NOT disclosed",
      r4["is_exit"] and r4["name"] == "Stalled" and r4["disclosed"] is False)
r5 = lf._resolve_intro_status({"custom_fields": cf_buy(7207579), "updated_at": "2026-08-01T00:00:00Z"}, None)
check("_resolve_intro_status: Introduced (non-exit) -> disclosed, unaffected", not r5["is_exit"] and r5["disclosed"] is True)
r6 = lf._resolve_intro_status({"custom_fields": cf_buy(), "updated_at": "2026-08-01T00:00:00Z"}, None)
check("_resolve_intro_status: empty/Matched -> not disclosed, unaffected", not r6["is_exit"] and r6["disclosed"] is False)

people = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": 2, "name": "Alice Buyer", "email": "alice@example.com", "custom_fields": {}},
    {"id": 3, "name": "Bob Buyer", "email": "bob@example.com", "custom_fields": {}},
    {"id": 4, "name": "Cara Buyer", "email": "cara@example.com", "custom_fields": {}},
]}
deal_live_buy = {"id": 800, "name": "Live Buy Deal", "company": {"name": "Live Buy Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                 "custom_fields": cf_buy(7207579), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-01T00:00:00Z"}
deal_lost = {"id": 801, "name": "Lost Deal", "company": {"name": "Lost Co"}, "deal_stage": {"id": 111801},
             "custom_fields": cf_buy(7207579), "deal_loss_reason": {"name": "Went with another sponsor"},
             "people": [{"id": TENANT_A_PID}, {"id": 3}], "updated_at": "2026-08-01T00:00:00Z"}
deal_broken = {"id": 802, "name": "Broken Deal", "company": {"name": "Broken Co"}, "deal_stage": {"id": lf.STAGE_TRADE_BROKEN},
               "custom_fields": cf_buy(7207581), "people": [{"id": TENANT_A_PID}, {"id": 4}], "updated_at": "2026-08-01T00:00:00Z"}
deal_obsolete = {"id": 803, "name": "Obsolete Deal", "company": {"name": "Obsolete Co"}, "deal_stage": {"id": lf.OBSOLETE_STAGE_ID},
                 "custom_fields": cf_buy(), "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-01T00:00:00Z"}
# Bug fix fixtures: exits expressed via the Intro Status field on an
# otherwise still-live (matched-or-later) stage -- never a Pipeline
# stage move -- which get_my_closed_out_buy_deals (stage-only) can never
# catch. deal_status_passed carries prior-progress evidence (a
# milestone) so it stays disclosed, exactly like deal_lost above;
# deal_status_withdrawn has none, exactly like deal_obsolete above.
# deal_still_stalled is the negative case: Stalled must stay in
# Introduced, flagged, never routed to Closed out.
deal_status_passed = {"id": 804, "name": "Status Passed Deal", "company": {"name": "Status Passed Co"},
                      "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_buy(7207585),
                      "people": [{"id": TENANT_A_PID}, {"id": 3}], "updated_at": "2026-08-01T00:00:00Z"}
deal_status_withdrawn = {"id": 805, "name": "Status Withdrawn Deal", "company": {"name": "Status Withdrawn Co"},
                        "deal_stage": {"id": lf.STAGE_LOI_SIGNED}, "custom_fields": cf_buy(7207586),
                        "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-01T00:00:00Z"}
deal_still_stalled = {"id": 806, "name": "Stalled Deal", "company": {"name": "Stalled Co"},
                      "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_buy(7207584),
                      "people": [{"id": TENANT_A_PID}, {"id": 4}], "updated_at": "2026-08-01T00:00:00Z"}
# Bug fix fixture: RAW Intro Status Closed on an otherwise-live (Matched)
# stage -- a positive/won outcome, must land in Closed out styled green,
# never lumped in with the gray Passed/Withdrawn rows above, and must
# NEVER be claimed by get_my_closed_out_buy_deals (stage-based, dead
# exits only) since Closed is not a dead outcome.
deal_status_closed = {"id": 807, "name": "Status Closed Deal", "company": {"name": "Status Closed Co"},
                      "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_buy(lf.INTRO_STATUS_CLOSED_ID),
                      "people": [{"id": TENANT_A_PID}, {"id": 2}], "updated_at": "2026-08-01T00:00:00Z"}
deals_list = [deal_900a, deal_live_buy, deal_lost, deal_broken, deal_obsolete,
              deal_status_passed, deal_status_withdrawn, deal_still_stalled, deal_status_closed]
_, fake_table = use_fixture({lf.PEOPLE_KEY: people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_list}},
                             table_items=[
                                 {"tenant": TENANT_A_EMAIL, "sk": "intro#804", "milestones": {"NDA": 1750000000}},
                                 {"tenant": TENANT_A_EMAIL, "sk": "intro#806", "milestones": {"NDA": 1750000000}},
                             ])
tenant_a = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_a is not None

closed_out = lf.get_my_closed_out_buy_deals(TENANT_A_PID)
closed_out_ids = {d["id"] for d in closed_out}
check("get_my_closed_out_buy_deals finds Lost/Trade Broken/Obsolete (3 deals)", closed_out_ids == {801, 802, 803})
check("get_my_closed_out_buy_deals excludes the live Matched deal", 800 not in closed_out_ids)
check("get_my_closed_out_buy_deals excludes the Closed-status deal (807, not a dead/stage-based exit)",
      807 not in closed_out_ids)

page_intros = lf.render_intros_page("Sella Seller", tenant=tenant_a, tenant_email=TENANT_A_EMAIL,
                                     key=None, view_as=None, edit_mode=False)
check("Active Intros: collapsed 'Completed' section present with count (6: 3 stage-based + 2 status-based exits + 1 status-based Closed)",
      '<summary>Completed <span class="count">(6)</span></summary>' in page_intros)
check("Active Intros: the live Matched deal still shows under Introduced", ">Live Buy Co<" in page_intros)
check("Active Intros: a disclosed closed-out row names the real buyer (Bob Buyer)", "Bob Buyer" in page_intros)
check("Active Intros: a disclosed closed-out row shows the loss-reason suffix",
      "— Went with another sponsor" in page_intros)
check("Active Intros: a disclosed-no-reason closed-out row shows a plain gray chip",
      ">Broken Co<" in page_intros and "Cara Buyer" in page_intros)
obs_row = row_for(page_intros, "803") or page_intros[page_intros.find(">Obsolete Co<") - 400: page_intros.find(">Obsolete Co<") + 400]
check("Active Intros: a stage-based closed-out row (Obsolete, empty status) still discloses -- the "
      "deal itself (Buy-tagged, linking the tenant, at the Obsolete stage) is evidence an introduction "
      "happened, per the disclosure-evidence fix -- names the real buyer (Alice Buyer)",
      "Alice Buyer" in obs_row)
check("Active Intros: that row shows the Lost outcome (display-renamed from Withdrawn)",
      '<span class="status-chip exit">Lost</span>' in obs_row)
lost_co_row = page_intros[page_intros.find(">Lost Co<") - 200: page_intros.find(">Lost Co<") + 400]
check("Active Intros: the Lost Co (stage=Lost) row shows the Lost outcome (display-renamed from Passed)",
      '<span class="status-chip exit">Lost</span>' in lost_co_row)

# --- Bug fix regression: exit-via-status-on-live-stage (804/805), and
# the negative case, Stalled-stays-in-Introduced (806) ---
closed_out_section = page_intros[page_intros.find('<details class="closed-out-section intros-completed">'):]
intros_section_only = page_intros[:page_intros.find('<details class="closed-out-section intros-completed">')]
check("exit-via-status-on-live-stage: Status Passed Co (804, Matched+Passed, has milestone) IS in Closed out",
      "Status Passed Co" in closed_out_section and "Status Passed Co" not in intros_section_only)
check("exit-via-status-on-live-stage: disclosed (milestone evidence) -> names the real buyer (Bob Buyer)",
      "Bob Buyer" in closed_out_section)
check("exit-via-status-on-live-stage: Status Withdrawn Co (805, LOI Signed+Withdrawn, no milestone) IS in Closed out",
      "Status Withdrawn Co" in closed_out_section and "Status Withdrawn Co" not in intros_section_only)
check("exit-via-status-on-live-stage: no milestone evidence, but the deal itself (Buy-tagged, linking "
      "the tenant, at LOI Signed -- a live matched-or-later stage) is evidence an introduction happened "
      "-> discloses ('Alice Buyer' named)",
      "Status Withdrawn Co" in closed_out_section
      and "Alice Buyer" in closed_out_section[closed_out_section.find("Status Withdrawn Co"):
                                                closed_out_section.find("Status Withdrawn Co") + 600])
check("exit-via-status-on-live-stage: both status-based exits (Passed AND Withdrawn) render the same "
      "display-renamed 'Lost' chip -- at least two occurrences in the section",
      closed_out_section.count('<span class="status-chip exit">Lost</span>') >= 2)
check("Stalled-stays-in-Introduced: Stalled Co (806, Matched+Stalled) is NOT in Closed out",
      "Stalled Co" not in closed_out_section)
check("Stalled-stays-in-Introduced: Stalled Co IS in the main Introduced table, flagged (stalled-row)",
      "Stalled Co" in intros_section_only
      and 'stalled-row' in row_for(page_intros, "806"))

# --- Bug fix regression: RAW Intro Status Closed on a live stage (807) --
# in Closed out, styled positively, distinct from the gray Passed/
# Withdrawn chips in the very same section ---
check("Closed-status-on-live-stage: Status Closed Co (807, Matched+Closed) IS in Closed out",
      "Status Closed Co" in closed_out_section and "Status Closed Co" not in intros_section_only)
check("Closed-status-on-live-stage: always disclosed (Closed is never anonymized) -> names the real buyer (Alice Buyer)",
      "Status Closed Co" in closed_out_section
      and "Alice Buyer" in closed_out_section[closed_out_section.find("Status Closed Co"):
                                               closed_out_section.find("Status Closed Co") + 600])
check("Closed-status-on-live-stage: rendered with the positive GREEN 'Won' chip, not the red Lost one",
      '<span class="status-chip closed">Won</span>' in closed_out_section)
check("Closed-status-on-live-stage: the green Won chip and the red Lost chips both appear in the same "
      "section (visually distinct outcomes coexist)",
      '<span class="status-chip closed">Won</span>' in closed_out_section
      and closed_out_section.count('<span class="status-chip exit">Lost</span>') >= 2)

page_company_lost = lf.render_company_page("Lost Co", "Sella Seller", tenant_a, TENANT_A_EMAIL, "intros",
                                            key=None, view_as=None, edit_mode=False)
check("Company page (Lost Co): 'Lost' section present with count (1)",
      '<summary>Lost <span class="count">(1)</span></summary>' in page_company_lost)
check("Company page (Lost Co): disclosed buyer named (Bob Buyer)", "Bob Buyer" in page_company_lost)
check("Company page (Lost Co): loss-reason suffix shown", "— Went with another sponsor" in page_company_lost)

page_company_obsolete = lf.render_company_page("Obsolete Co", "Sella Seller", tenant_a, TENANT_A_EMAIL, "intros",
                                                key=None, view_as=None, edit_mode=False)
check("Company page (Obsolete Co): closed-out row discloses -- deal-evidence carve-out (real buyer named)",
      "Alice Buyer" in page_company_obsolete)
check("Company page (Obsolete Co): Withdrawn outcome shown", "Withdrawn" in page_company_obsolete)

page_company_admin = lf.render_company_page("Obsolete Co", "Admin", tenant_a, "admin", "demand",
                                             key=ADMIN_KEY, view_as=TENANT_A_EMAIL, edit_mode=True)
check("Company page (Obsolete Co, admin edit): real buyer shown regardless of disclosure",
      "Alice Buyer" in page_company_admin)

# --- Company page: same status-based-exit fix, same Stalled guard ---
page_company_status_passed = lf.render_company_page("Status Passed Co", "Sella Seller", tenant_a, TENANT_A_EMAIL,
                                                      "intros", key=None, view_as=None, edit_mode=False)
check("Company page (Status Passed Co): 'Lost' section present (not stuck in the Buyers table)",
      '<summary>Lost <span class="count">(1)</span></summary>' in page_company_status_passed)
check("Company page (Status Passed Co): disclosed buyer named (Bob Buyer)",
      "Bob Buyer" in page_company_status_passed)
check("Company page (Status Passed Co): the Buyers table's own 'Introduced' group has nothing (dead intro)",
      "No introductions yet on this deal." in page_company_status_passed)

page_company_status_withdrawn = lf.render_company_page("Status Withdrawn Co", "Sella Seller", tenant_a,
                                                         TENANT_A_EMAIL, "intros", key=None, view_as=None,
                                                         edit_mode=False)
check("Company page (Status Withdrawn Co): closed-out row discloses -- deal-evidence carve-out (real buyer named)",
      "Alice Buyer" in page_company_status_withdrawn)
check("Company page (Status Withdrawn Co): Withdrawn outcome shown", "Withdrawn" in page_company_status_withdrawn)

# --- Company page: same Closed-status routing, same positive-green chip ---
page_company_status_closed = lf.render_company_page("Status Closed Co", "Sella Seller", tenant_a, TENANT_A_EMAIL,
                                                      "intros", key=None, view_as=None, edit_mode=False)
check("Company page (Status Closed Co): 'Won' section present (not stuck in the Buyers table)",
      '<summary>Won <span class="count">(1)</span></summary>' in page_company_status_closed)
check("Company page (Status Closed Co): always-disclosed buyer named (Alice Buyer)",
      "Alice Buyer" in page_company_status_closed)
check("Company page (Status Closed Co): positive solid-green 'Won' chip, not the gray Passed/Withdrawn styling",
      '<span class="status-chip won">Won</span>' in page_company_status_closed
      and 'closed-out-row-won' in page_company_status_closed)

page_company_stalled = lf.render_company_page("Stalled Co", "Sella Seller", tenant_a, TENANT_A_EMAIL, "intros",
                                               key=None, view_as=None, edit_mode=False)
check("Stalled-stays-in-Introduced (company page): Stalled Co has NO 'Closed out' section at all",
      '<details class="closed-out-section">' not in page_company_stalled)
check("Stalled-stays-in-Introduced (company page): Stalled Co is in the Buyers table's Introduced group",
      "Cara Buyer" in page_company_stalled)

page_buyer_bob = lf.render_buyer_page(3, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Buyer page (Bob, disclosed closed-out deal): Lost Co appears in Track with you", "Lost Co" in page_buyer_bob)
check("Buyer page (Bob): Lost chip (display-renamed from Passed) + loss-reason suffix present",
      '<span class="status-chip exit">Lost</span>' in page_buyer_bob
      and "— Went with another sponsor" in page_buyer_bob)

page_buyer_alice = lf.render_buyer_page(2, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Buyer page (Alice): the live Matched deal (Live Buy Co) still appears", "Live Buy Co" in page_buyer_alice)
check("Buyer page (Alice): the closed-out deal (Obsolete Co) now discloses (deal-evidence carve-out) "
      "and appears in Track with you",
      "Obsolete Co" in page_buyer_alice)

# --- Buyer page parity check: Track with you already routes matched-or-
# later deals through _resolve_intro_status directly (never filtered by
# Intro Status the way Active Intros/company page were), so a status-
# based exit was already showing up correctly here -- no code change
# needed on this surface, only this regression guard confirming it.
check("Buyer page (Bob): the status-based exit (Status Passed Co, disclosed) appears in Track with you",
      "Status Passed Co" in page_buyer_bob)
check("Buyer page (Bob): its chip reads 'Lost' (display-renamed from Passed)",
      '<span class="status-chip exit">Lost</span>' in page_buyer_bob)
check("Buyer page (Alice): the status-based exit (Status Withdrawn Co) now discloses (deal-evidence "
      "carve-out) and appears in Track with you",
      "Status Withdrawn Co" in page_buyer_alice)
check("Buyer page (Alice): the Closed-status deal (Status Closed Co, always disclosed) appears in Track with you",
      "Status Closed Co" in page_buyer_alice)
check("Buyer page (Alice): Closed now renders its own solid-tint green 'Won' chip here too (item 1 fix -- "
      "previously fell through to a plain, uncolored status-pill since Closed isn't is_exit), never the red "
      "Lost styling used for a real Passed/Withdrawn exit",
      '<span class="status-chip closed">Won</span>' in page_buyer_alice
      and '<span class="status-pill">Closed</span>' not in page_buyer_alice
      and '<span class="status-chip exit">Won</span>' not in page_buyer_alice)
page_buyer_cara = lf.render_buyer_page(4, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Stalled-stays-in-Introduced (buyer page): Stalled Co appears with the Stalled chip, not an exit chip",
      "Stalled Co" in page_buyer_cara and "Stalled — needs a nudge" in page_buyer_cara)

check("rendering these closed-out rows issues no Dynamo writes",
      fake_table.updates == [] and fake_table.puts == [])


# ======================================================================
# SECTION: Disclosure-evidence carve-out for historical exits (CAREFUL
# MODE fix) + the Notes "forbidden" bug it caused
# ======================================================================
# A Buy-tagged deal is only ever CREATED at Matched (_pipeline_create_
# buy_deal), so reaching a dead-exit stage (Lost/Trade Broken/Obsolete)
# or sitting at any live matched-or-later stage is itself proof an
# introduction happened -- even with zero milestone/status history.
# _deal_is_introduction_evidence/DEAL_EVIDENCE_STAGE_IDS is the shared
# carve-out; _closed_out_disclosed and _resolve_intro_status's exit
# branch (Passed/Withdrawn only, never Stalled) both consult it.

check("_deal_is_introduction_evidence: Buy-tagged, matched-or-later stage -> True",
      lf._deal_is_introduction_evidence({"custom_fields": cf_buy(), "deal_stage": {"id": lf.STAGE_MATCHED}}))
check("_deal_is_introduction_evidence: Buy-tagged, dead-exit stage (Lost) -> True",
      lf._deal_is_introduction_evidence({"custom_fields": cf_buy(), "deal_stage": {"id": 111801}}))
check("_deal_is_introduction_evidence: Buy-tagged, dead-exit stage (Trade Broken) -> True",
      lf._deal_is_introduction_evidence({"custom_fields": cf_buy(), "deal_stage": {"id": lf.STAGE_TRADE_BROKEN}}))
check("_deal_is_introduction_evidence: Buy-tagged, dead-exit stage (Obsolete) -> True",
      lf._deal_is_introduction_evidence({"custom_fields": cf_buy(), "deal_stage": {"id": lf.OBSOLETE_STAGE_ID}}))
check("_deal_is_introduction_evidence: Buy-tagged, a non-evidence stage (Inquiry) -> False",
      not lf._deal_is_introduction_evidence({"custom_fields": cf_buy(), "deal_stage": {"id": lf.STAGE_INQUIRY}}))
check("_deal_is_introduction_evidence: no deal_stage at all -> False",
      not lf._deal_is_introduction_evidence({"custom_fields": cf_buy()}))
check("_deal_is_introduction_evidence: SELL-tagged deal at a matched-or-later stage -> False (not Buy-tagged)",
      not lf._deal_is_introduction_evidence({"custom_fields": cf_sell(), "deal_stage": {"id": lf.STAGE_MATCHED}}))

check("_closed_out_disclosed: Buy-tagged deal at a non-evidence stage, no raw status -> stays anonymized "
      "(the negative case the carve-out does NOT swallow)",
      not lf._closed_out_disclosed({"custom_fields": cf_buy(), "deal_stage": {"id": lf.STAGE_INQUIRY}}))

r_stalled_evidence = lf._resolve_intro_status(
    {"custom_fields": cf_buy(7207584), "deal_stage": {"id": lf.STAGE_MATCHED}, "updated_at": "2026-08-01T00:00:00Z"}, None)
check("_resolve_intro_status: Stalled at a matched-or-later stage, no milestone -> STILL not disclosed "
      "(the deal-evidence carve-out applies only to Passed/Withdrawn, never Stalled -- an ongoing, not "
      "historical, state)",
      r_stalled_evidence["disclosed"] is False)
r_passed_evidence = lf._resolve_intro_status(
    {"custom_fields": cf_buy(7207585), "deal_stage": {"id": lf.STAGE_MATCHED}, "updated_at": "2026-08-01T00:00:00Z"}, None)
check("_resolve_intro_status: Passed at a matched-or-later stage, no milestone -> discloses via deal evidence",
      r_passed_evidence["disclosed"] is True)
r_withdrawn_evidence = lf._resolve_intro_status(
    {"custom_fields": cf_buy(7207586), "deal_stage": {"id": lf.STAGE_LOI_SIGNED}, "updated_at": "2026-08-01T00:00:00Z"}, None)
check("_resolve_intro_status: Withdrawn at a matched-or-later stage, no milestone -> discloses via deal evidence",
      r_withdrawn_evidence["disclosed"] is True)

# --- Real-ticket regression: "forbidden" under Notes on Ferkol's Destinus
# row in Tenant view. Repro: a Matched-stage Introduced deal the tenant
# flags Passed (no milestones ever recorded -- realistic for a deal that
# never had a checkbox ticked before dying) -- same session, no reload
# (the inline-edit script never reloads the page) -- then the tenant
# edits Notes on that SAME still-visible row. Before the fix, the flag
# write flips the row's OWN disclosure to False (no milestone evidence),
# so the very next Notes write on it 403s with a bare "forbidden".
FERKOL_TENANT_EMAIL = "ferkol@example.com"
FERKOL_TENANT_PID = 991201
DESTINUS_BUYER_PID = 991202
DESTINUS_PENDING_BUYER_PID = 991203
ferkol_sell = {"id": 993101, "name": "Ferkol Sell Order", "company": {"name": "Destinus"},
               "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_sell(),
               "people": [{"id": FERKOL_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
ferkol_buy = {"id": 993102, "name": "Destinus: Buy", "company": {"name": "Destinus"},
              "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207579),  # Introduced
              "people": [{"id": FERKOL_TENANT_PID}, {"id": DESTINUS_BUYER_PID}], "updated_at": "2026-08-01T00:00:00Z"}
ferkol_pending = {"id": 993103, "name": "Destinus: Buy 2", "company": {"name": "Destinus"},
                   "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(None),  # never introduced
                   "people": [{"id": FERKOL_TENANT_PID}, {"id": DESTINUS_PENDING_BUYER_PID}],
                   "updated_at": "2026-08-01T00:00:00Z"}
ferkol_people = {"people": [
    {"id": FERKOL_TENANT_PID, "full_name": "Ferkol", "email": FERKOL_TENANT_EMAIL, "custom_fields": {}},
    {"id": DESTINUS_BUYER_PID, "full_name": "Destinus Buyer", "email": "buyer@destinus.example",
     "custom_fields": {}},
    {"id": DESTINUS_PENDING_BUYER_PID, "full_name": "Destinus Pending Buyer", "email": "pending@destinus.example",
     "custom_fields": {}},
]}
_, ferkol_table = use_fixture({lf.PEOPLE_KEY: ferkol_people, lf.INTEREST_KEY: {"buy": {}},
                                lf.DEALS_KEY: {"deals": [ferkol_sell, ferkol_buy, ferkol_pending]}})

resp_flag = lf.lambda_handler(post_event({"deal_id": "993102", "flag": "passed"},
                                          cookies=[tenant_cookie(FERKOL_TENANT_EMAIL)]), None)
check("Ferkol/Destinus repro: tenant flags the deal Passed -> 200", resp_flag["statusCode"] == 200)

resp_notes = lf.lambda_handler(post_event({"deal_id": "993102", "notes": "Following up next week"},
                                           cookies=[tenant_cookie(FERKOL_TENANT_EMAIL)]), None)
check("Ferkol/Destinus repro: Notes write on the same row now succeeds (bug fixed, no more 'forbidden')",
      resp_notes["statusCode"] == 200)
check("Ferkol/Destinus repro: the note was actually saved",
      any(it.get("sk") == "intro#993102" and it.get("notes") == "Following up next week"
          for it in ferkol_table.items))

# --- A genuinely never-introduced (Matched, no evidence) row still 403s
# for a tenant's Notes write -- but with a clear inline message now,
# never the bare "forbidden" string.
resp_notes_pending = lf.lambda_handler(
    post_event({"deal_id": "993103", "notes": "trying anyway"}, cookies=[tenant_cookie(FERKOL_TENANT_EMAIL)]), None)
check("Notes write on a genuinely undisclosed row: still 403 (correctly rejected)",
      resp_notes_pending["statusCode"] == 403)
check("Notes write on a genuinely undisclosed row: clear inline message, not the bare word 'forbidden'",
      json.loads(resp_notes_pending["body"])["error"] != "forbidden"
      and "introduced" in json.loads(resp_notes_pending["body"])["error"].lower())

# --- Same clarity fix for the status-write disclosure/Closed-lock 403s.
resp_status_pending = lf.lambda_handler(
    post_event({"deal_id": "993103", "flag": "passed"}, cookies=[tenant_cookie(FERKOL_TENANT_EMAIL)]), None)
check("Status write on a genuinely undisclosed row: still 403, clear message not bare 'forbidden'",
      resp_status_pending["statusCode"] == 403
      and json.loads(resp_status_pending["body"])["error"] != "forbidden")

resp_status_closed_lock = lf.lambda_handler(
    post_event({"deal_id": "993102", "flag": "stalled"}, cookies=[tenant_cookie(FERKOL_TENANT_EMAIL)]), None)
# 993102 is Passed (an exit), not Closed, so this should actually succeed
# (tenants may re-flag a Passed row) -- included to prove the Closed-lock
# message change didn't accidentally start blocking non-Closed exits too.
check("Re-flagging a Passed (non-Closed) row is still allowed for a tenant",
      resp_status_closed_lock["statusCode"] == 200)


# --- Real-ticket regression: deal 55422151 ("Panthalassa: $250K Buy"),
# tenant elana@tworoads.vc -- Buy-tagged (5077819), stage Won Deal
# (111802), Intro Status Closed (7207587), Elana linked via the deal's
# own "people" list. Reported as rendering nowhere: no Closed section on
# My Deals/Active Intros, Buyers(0) and "No introductions yet on this
# deal." on the company page, Intros column reading "--". Reproduced
# with the exact ids from the report to prove (not just claim) that
# _is_matched_or_later_buy_deal's Closed-status OR-check, together with
# _is_closed_out_buy_deal's matching exclusion, actually holds across
# every one of the three deployed paths named in the report: the intro
# fetch (get_my_matched_buy_deals/_resolve_intro_status), per-company
# stats (_company_buy_stats, My Deals' own Intros column), and the
# company page's Buyers rendering.
ELANA_EMAIL = "elana@tworoads.vc"
ELANA_PID = 990001
elana_sell_deal = {"id": 900700, "name": "Panthalassa Sell Order", "company": {"name": "Panthalassa"},
                    "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_sell(),
                    "people": [{"id": ELANA_PID}], "updated_at": "2026-08-01T00:00:00Z"}
panthalassa_deal = {"id": 55422151, "name": "Panthalassa: $250K Buy", "company": {"name": "Panthalassa"},
                     "deal_stage": {"id": 111802},  # Won Deal
                     "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID],
                                       lf.INTRO_STATUS_FIELD: [lf.INTRO_STATUS_CLOSED_ID],
                                       lf.TICKET_MAX_FIELD: 250000},
                     "people": [{"id": ELANA_PID}, {"id": 5001}], "updated_at": "2026-08-05T00:00:00Z"}
elana_people = {"people": [
    {"id": ELANA_PID, "full_name": "Elana Investor", "email": ELANA_EMAIL, "custom_fields": {}},
    {"id": 5001, "full_name": "Panthalassa Buyer", "email": "buyer@panthalassa-buyer.example", "custom_fields": {}},
]}
use_fixture({lf.PEOPLE_KEY: elana_people, lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [elana_sell_deal, panthalassa_deal]}})
elana_tenant = lf._resolve_tenant(ELANA_EMAIL)
check("Ticket 55422151: elana@tworoads.vc auto-enrolls as a tenant", elana_tenant is not None)

check("Ticket 55422151: _is_matched_or_later_buy_deal(panthalassa_deal) -> True",
      lf._is_matched_or_later_buy_deal(panthalassa_deal))
check("Ticket 55422151: _is_closed_out_buy_deal(panthalassa_deal) -> False (routes via matched-or-later instead)",
      not lf._is_closed_out_buy_deal(panthalassa_deal))

elana_matched = lf.get_my_matched_buy_deals(elana_tenant["person_id"], "Panthalassa")
check("Ticket 55422151: get_my_matched_buy_deals (intro fetch) picks it up",
      [d["id"] for d in elana_matched] == [55422151])

elana_stats = lf._company_buy_stats(elana_tenant["person_id"], "Panthalassa")
check("Ticket 55422151: per-company stats -- intro_count = 1, not 0",
      elana_stats["intro_count"] == 1)

elana_sell_only = [d for d in lf.get_my_deals(elana_tenant["person_id"])
                    if lf.DEAL_SIDE_SELL_ID in lf._deal_cf_option_ids(d, lf.DEAL_SIDE_FIELD)]
page_elana_mydeals = lf.render_my_deals_page("Elana Investor", deals=elana_sell_only, key=None, view_as=None,
                                              person_id=elana_tenant["person_id"], anon_key_email=ELANA_EMAIL)
check("Ticket 55422151: My Deals Active intros column shows '—', since a Won intro is terminal, not active "
      "(Won/Lost are each broken out on the company page and stats card instead)",
      '<a class="mydeals-count-link" href="?company=Panthalassa&ref=mydeals#buyers">' not in page_elana_mydeals)

page_elana_company = lf.render_company_page("Panthalassa", "Elana Investor", elana_tenant, ELANA_EMAIL, "mydeals",
                                             key=None, view_as=None, edit_mode=False)
buyers_section = page_elana_company[page_elana_company.find('id="buyers"'):]
check("Ticket 55422151: company page's Buyers section has a 'Won (1)' group",
      '<summary>Won <span class="count">(1)</span></summary>' in buyers_section)
check("Ticket 55422151: the buyer is named (Closed is always disclosed), not anonymized",
      "Panthalassa Buyer" in buyers_section)
check("Ticket 55422151: styled positively (solid-green .status-chip.won 'Won'), never the gray Passed/Withdrawn chip",
      '<span class="status-chip won">Won</span>' in buyers_section
      and '<span class="status-chip exit">Won</span>' not in buyers_section)

page_elana_intros = lf.render_intros_page("Elana Investor", tenant=elana_tenant, tenant_email=ELANA_EMAIL,
                                           key=None, view_as=None, edit_mode=False)
elana_closed_out = page_elana_intros[page_elana_intros.find('<details class="closed-out-section intros-completed">'):]
check("Ticket 55422151: Active Intros' Closed out section shows it, named, styled green 'Won'",
      "Panthalassa Buyer" in elana_closed_out
      and '<span class="status-chip closed">Won</span>' in elana_closed_out)

elana_raised = lf._raised_headline_stats()
check("Ticket 55422151: contributes to the desk-wide Raised total ($250K)",
      elana_raised["total"] == 250000)


# ======================================================================
# SECTION: Multi-buyer display (primary + secondary + "+N more"), Deal
# team, and the company_name fallback for colleague-matching
# ======================================================================

recs = [{"id": 10, "name": "A"}, {"id": 11, "name": "B"}, {"id": 12, "name": "C"}]
p, s, n = lf._select_display_buyers({}, [recs[0]])
check("_select_display_buyers: 1 buyer -> secondary None, more_count 0", p is recs[0] and s is None and n == 0)
p, s, n = lf._select_display_buyers({}, recs[:2])
check("_select_display_buyers: 2 buyers -> both shown, more_count 0", p is recs[0] and s is recs[1] and n == 0)
p, s, n = lf._select_display_buyers({}, recs)
check("_select_display_buyers: 3 buyers -> primary+secondary shown, more_count 1", p is recs[0] and s is recs[1] and n == 1)
p, s, n = lf._select_display_buyers({}, [])
check("_select_display_buyers: 0 buyers -> (None, None, 0)", p is None and s is None and n == 0)
p, s, n = lf._select_display_buyers({"primary_contact_id": 11}, recs)
check("_select_display_buyers: primary_contact_id names the primary; secondary is the next in order",
      p is recs[1] and s is recs[0] and n == 1)

people = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": 2, "name": "Alice Anderson", "email": "alice@example.com", "company_id": 500,
     "company_name": "Acme Capital", "title": "Principal", "phone": "555-1000", "custom_fields": {}},
    {"id": 3, "name": "Bob Baker", "email": "bob@example.com", "company_id": 500,
     "company_name": "Acme Capital", "title": "Associate", "custom_fields": {}},
    {"id": 4, "name": "Cara Cole", "email": "cara@example.com", "company_id": 500,
     "company_name": "Acme Capital", "custom_fields": {}},
    # Dan: same deal, DIFFERENT company -- never a colleague.
    {"id": 5, "name": "Dan Diff", "email": "dan@example.com", "company_id": 999,
     "company_name": "Other Firm", "custom_fields": {}},
    # Erin: same company_id as Alice, but NOT linked to any shared deal -- excluded.
    {"id": 6, "name": "Erin Excluded", "email": "erin@example.com", "company_id": 500,
     "company_name": "Acme Capital", "custom_fields": {}},
]}
deal_multi = {"id": 800, "name": "Multi Buyer Deal", "company": {"name": "Multi Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
              "custom_fields": cf_status(7207579), "primary_contact_id": 2,
              "people": [{"id": TENANT_A_PID}, {"id": 3}, {"id": 2}, {"id": 4}, {"id": 5}], "updated_at": "2026-08-02T00:00:00Z"}
deals_list = [deal_900a, deal_multi]
use_fixture({lf.PEOPLE_KEY: people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_list}})
tenant_a = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_a is not None

page_intros = lf.render_intros_page("Sella Seller", tenant=tenant_a, tenant_email=TENANT_A_EMAIL,
                                     key=None, view_as=None, edit_mode=False)
check("Active Intros: primary buyer (Alice) named", "Alice Anderson" in page_intros)
check("Active Intros: secondary buyer (Bob, first non-primary in deals.json order) named", "Bob Baker" in page_intros)
check("Active Intros: third+ buyers NOT named (Cara/Dan)",
      "Cara Cole" not in page_intros and "Dan Diff" not in page_intros)
check("Active Intros: '+2 more' shown", "+2 more" in page_intros)
check("Active Intros: contact/detail lines key to the primary only (her company shows)", "Acme Capital" in page_intros)
check("Active Intros: both shown names link to their own buyer page",
      'href="?buyer=2' in page_intros and 'href="?buyer=3' in page_intros)
check("Active Intros: only the primary gets the 'profile ->' suffix treatment",
      page_intros.count('<div class="buyer-cell-secondary">') == 1 and page_intros.count('profile &rarr;') == 1)

page_company = lf.render_company_page("Multi Co", "Sella Seller", tenant_a, TENANT_A_EMAIL, "intros",
                                       key=None, view_as=None, edit_mode=False)
check("Company page: primary buyer (Alice) named", "Alice Anderson" in page_company)
check("Company page: secondary buyer (Bob) named", "Bob Baker" in page_company)
check("Company page: Cara/Dan not named in the Buyers table", "Cara Cole" not in page_company and "Dan Diff" not in page_company)
check("Company page: '+2 more' shown", "+2 more" in page_company)
check("Company page: the primary's phone is shown (Alice has one, Bob doesn't)", "555-1000" in page_company)

page_company_admin = lf.render_company_page("Multi Co", "Admin", tenant_a, "admin", "demand",
                                             key=ADMIN_KEY, view_as=TENANT_A_EMAIL, edit_mode=True)
check("Company page (admin edit): primary + secondary shown, '+2 more' present",
      "Alice Anderson" in page_company_admin and "Bob Baker" in page_company_admin and "+2 more" in page_company_admin)

page_buyer_alice = lf.render_buyer_page(2, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Deal team: heading names the firm", "Deal team at Acme Capital" in page_buyer_alice)
check("Deal team: Bob Baker (same company_id, linked to the shared deal) listed", "Bob Baker" in page_buyer_alice)
check("Deal team: Cara Cole (same company_id, linked to the shared deal) listed", "Cara Cole" in page_buyer_alice)
check("Deal team: Dan Diff (different company) NOT listed", "Dan Diff" not in page_buyer_alice)
check("Deal team: Erin Excluded (same company, not on a shared deal) NOT listed", "Erin Excluded" not in page_buyer_alice)
check("Deal team: titles shown (Associate for Bob)", "Associate" in page_buyer_alice)
check("Deal team: mailto links present for colleagues", "mailto:bob@example.com" in page_buyer_alice)
check("Deal team: colleague names link to their own buyer page", 'href="?buyer=3' in page_buyer_alice)

page_buyer_bob = lf.render_buyer_page(3, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Deal team (Bob's page): Alice listed", "Alice Anderson" in page_buyer_bob)
check("Deal team (Bob's page): Cara listed", "Cara Cole" in page_buyer_bob)
check("Deal team (Bob's page): Bob himself NOT listed as his own colleague",
      page_buyer_bob.split("Deal team at Acme Capital")[1].count("Bob Baker") == 0
      if "Deal team at Acme Capital" in page_buyer_bob else True)

page_buyer_dan = lf.render_buyer_page(5, "Sella Seller", tenant_a, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Deal team (Dan's page): omitted entirely (no Acme colleague shares Dan's own company)",
      "Deal team at" not in page_buyer_dan)

# Fallback: company_name match (case/whitespace-insensitive) when the buyer has no company_id at all.
people2 = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": 8, "name": "Gina Gates", "email": "gina@example.com", "company_name": "Fallback Firm", "custom_fields": {}},
    {"id": 9, "name": "Hank Holt", "email": "hank@example.com", "company_name": "  FALLBACK FIRM  ", "custom_fields": {}},
    {"id": 10, "name": "Ivy Ives", "email": "ivy@example.com", "company_name": "Someone Else Co", "custom_fields": {}},
]}
deal_fallback = {"id": 801, "name": "Fallback Deal", "company": {"name": "Fallback Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                 "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 8}, {"id": 9}, {"id": 10}],
                 "updated_at": "2026-08-02T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people2, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": [deal_900a, deal_fallback]}})
tenant_a2 = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_a2 is not None

page_buyer_gina = lf.render_buyer_page(8, "Sella Seller", tenant_a2, TENANT_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("Deal team fallback: Hank (same company_name, no company_id) listed", "Hank Holt" in page_buyer_gina)
check("Deal team fallback: Ivy (different company_name) NOT listed", "Ivy Ives" not in page_buyer_gina)


# ======================================================================
# SECTION: Page-wrapper spacing (.wrap) consistency across tabs
# ======================================================================

page_intros_wrap = lf.render_intros_page("Sella Seller", tenant=tenant_a, tenant_email=TENANT_A_EMAIL,
                                          key=None, view_as=None, edit_mode=False)
check("Active Intros .wrap has the shared top margin", ".wrap { max-width: 1000px; margin: 28px auto 0; }" in page_intros_wrap)

page_demand_wrap = lf.render_page([], "Admin", key=ADMIN_KEY, view_as=None, anon_key_email="admin",
                                   tenant_picker=True, edit_mode=True)
check("Demand Board admin .wrap keeps the shared 1000px/top margin",
      ".wrap { max-width: 1000px; margin: 28px auto 0; }" in page_demand_wrap)

page_demand_wrap_tenant = lf.render_page([], "Sella Seller", key=None, view_as=None,
                                          anon_key_email=TENANT_A_EMAIL, tenant_picker=False)
check("Demand Board TENANT .wrap is tightened to 760px (same top margin)",
      ".wrap { max-width: 760px; margin: 28px auto 0; }" in page_demand_wrap_tenant)

page_company_wrap = lf.render_company_page("Multi Co", "Sella Seller", tenant_a, TENANT_A_EMAIL, "mydeals",
                                            key=None, view_as=None, edit_mode=False)
check("Company page .wrap is left untouched (not a tab -- no top margin)", ".wrap { max-width: 1000px; margin: 0 auto; }" in page_company_wrap)


# ======================================================================
# SECTION: Buyer photos (?photo=<person_id>)
# ======================================================================

check("_person_initials: first_name+last_name", lf._person_initials({"first_name": "Alice", "last_name": "Buyer"}) == "AB")
check("_person_initials: falls back to full_name split", lf._person_initials({"full_name": "Cara Cole"}) == "CC")
check("_person_initials: single-word name -> first two letters", lf._person_initials({"full_name": "Cher"}) == "CH")
check("_person_initials: no name at all -> '?'", lf._person_initials({}) == "?")

svg = lf._avatar_svg("AB")
check("_avatar_svg: valid inline SVG containing the initials", svg.startswith("<svg") and ">AB<" in svg)
check("_avatar_svg: empty initials fall back to '?'", ">?<" in lf._avatar_svg(""))

people_photo = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": 2, "first_name": "Alice", "last_name": "Buyer", "email": "alice@example.com",
     "company_id": 500, "company_name": "Acme Capital", "custom_fields": {}},
    {"id": 3, "first_name": "Bob", "last_name": "Baker", "email": "bob@example.com", "custom_fields": {}},
    # Dana shares Alice's company_id and is linked to the same disclosed deal -- Alice's Deal team.
    {"id": 4, "first_name": "Dana", "last_name": "Deputy", "email": "dana@example.com",
     "company_id": 500, "company_name": "Acme Capital", "custom_fields": {}},
]}
deal_disclosed = {"id": 700, "company": {"name": "Photo Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                   "custom_fields": cf_status(7207579), "people": [{"id": TENANT_A_PID}, {"id": 2}, {"id": 4}],
                   "updated_at": "2026-08-01T00:00:00Z"}
deal_pending = {"id": 701, "company": {"name": "Pending Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
                "custom_fields": cf_status(None), "people": [{"id": TENANT_A_PID}, {"id": 3}],
                "updated_at": "2026-08-02T00:00:00Z"}
own_sell_deal_photo = {"id": 799, "name": "Sella's Own Deal", "company": {"name": "Sella HoldCo"},
                        "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                        "people": [{"id": TENANT_A_PID}], "updated_at": "2026-08-01T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_photo, lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [deal_disclosed, deal_pending, own_sell_deal_photo]}})
tenant_photo = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_photo is not None

# Stub the live Pipeline fetch -- this sandbox can't reach api.pipelinecrm.com
# (see CLAUDE.md) -- so the auth/caching logic can be tested in isolation
# from the network call itself.
_orig_fetch = lf._pipeline_fetch_person_photo_url
_fetch_calls = []


def _stub_fetch(person_id):
    _fetch_calls.append(person_id)
    return "https://cdn.pipelinecrm.example/thumb/2.jpg" if person_id == 2 else None


lf._pipeline_fetch_person_photo_url = _stub_fetch
lf._PHOTO_CACHE.clear()

resp = lf._handle_photo_request("2", tenant_photo, TENANT_A_EMAIL, True)
check("Photo: admin gets a 302 redirect to the real photo URL, regardless of disclosure",
      resp["statusCode"] == 302 and resp["headers"]["Location"] == "https://cdn.pipelinecrm.example/thumb/2.jpg")

lf._PHOTO_CACHE.clear()
resp = lf._handle_photo_request("2", tenant_photo, TENANT_A_EMAIL, False)
check("Photo: tenant with a disclosed deal linking this person gets the real photo (302)",
      resp["statusCode"] == 302 and resp["headers"]["Location"] == "https://cdn.pipelinecrm.example/thumb/2.jpg")

lf._PHOTO_CACHE.clear()
_fetch_calls.clear()
resp = lf._handle_photo_request("3", tenant_photo, TENANT_A_EMAIL, False)
check("Photo: tenant WITHOUT a disclosed deal for this person gets the fallback SVG avatar (200), never a redirect",
      resp["statusCode"] == 200 and resp["headers"]["Content-Type"] == "image/svg+xml")
check("Photo: a denied request never calls the live Pipeline fetch at all", 3 not in _fetch_calls)

lf._PHOTO_CACHE.clear()
resp = lf._handle_photo_request("3", tenant_photo, TENANT_A_EMAIL, True)
check("Photo: admin but no photo on file for this person (stub returns None) -> fallback SVG avatar with initials",
      resp["statusCode"] == 200 and ">BB<" in resp["body"])

resp = lf._handle_photo_request("not-a-number", tenant_photo, TENANT_A_EMAIL, True)
check("Photo: garbage person_id -> fallback avatar, never crashes", resp["statusCode"] == 200)

lf._PHOTO_CACHE.clear()
_fetch_calls.clear()
lf._handle_photo_request("2", tenant_photo, TENANT_A_EMAIL, True)
lf._handle_photo_request("2", tenant_photo, TENANT_A_EMAIL, True)
check("Photo: warm-invocation cache reused -- only ONE live fetch across two requests within the TTL",
      _fetch_calls.count(2) == 1)

# --- VIEW_AS CONTRACT, bug fix: the 4th arg here is edit_mode, not the
# bare admin-key flag -- an admin previewing this tenant via BARE
# &view_as (no &edit=1) computes edit_mode=False, the exact same value
# passed for the tenant's own session above, so it hits the identical
# disclosure check and gets the SAME result: the real photo only for a
# disclosed person, the fallback avatar otherwise. Before this fix,
# _handle_photo_request keyed off the bare admin-key flag, so a bare
# &view_as preview could still pull the real photo for a person its
# own anonymized render never named.
lf._PHOTO_CACHE.clear()
resp = lf._handle_photo_request("3", tenant_photo, TENANT_A_EMAIL, False)
check("Photo: admin + bare &view_as (edit_mode=False) gets the SAME fallback avatar a real tenant "
      "without disclosure would -- never the real photo it hasn't disclosed",
      resp["statusCode"] == 200 and resp["headers"]["Content-Type"] == "image/svg+xml")

lf._pipeline_fetch_person_photo_url = _orig_fetch
lf._PHOTO_CACHE.clear()

page_buyer_photo = lf.render_buyer_page(2, "Sella Seller", tenant_photo, TENANT_A_EMAIL, key=None, view_as=None,
                                         edit_mode=False)
check("Buyer page: circular header photo <img src=\"?photo=2\"> present",
      'class="buyer-header-photo"' in page_buyer_photo and 'src="?photo=2"' in page_buyer_photo)
check("Buyer page: Deal team small avatar for Dana present", 'class="deal-team-avatar"' in page_buyer_photo
      and 'src="?photo=4"' in page_buyer_photo)


# ======================================================================
# SECTION: Raised headline (desk-wide, item 2)
# ======================================================================

people_raised = {"people": [{"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL,
                              "custom_fields": {}}]}
deals_raised = [
    # Closed via Intro Status Closed, has a max ticket size.
    {"id": 601, "company": {"name": "Closed Co A"}, "deal_stage": {"id": lf.STAGE_MATCHED},
     "custom_fields": cf_status(lf.INTRO_STATUS_CLOSED_ID,
                                 {lf.TICKET_MAX_FIELD: 20_000_000, lf.TICKET_MIN_FIELD: 18_000_000}),
     "people": [], "updated_at": "2026-08-01T00:00:00Z"},
    # Closed via Won stage, no Intro Status set, only a min ticket size on file.
    {"id": 602, "company": {"name": "Closed Co B"}, "deal_stage": {"id": 111802},
     "custom_fields": cf_status(None, {lf.TICKET_MIN_FIELD: 5_000_000}),
     "people": [], "updated_at": "2026-08-02T00:00:00Z"},
    # Closed (Won stage) but missing BOTH ticket fields -- contributes $0; native "value" must NEVER be used.
    {"id": 603, "company": {"name": "Closed Co C"}, "deal_stage": {"id": 111802},
     "custom_fields": cf_status(None), "value": 999999999,
     "people": [], "updated_at": "2026-08-03T00:00:00Z"},
    # Live (Matched, not closed) -- must NOT count toward the total.
    {"id": 604, "company": {"name": "Live Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
     "custom_fields": cf_status(7207579, {lf.TICKET_MAX_FIELD: 50_000_000}),
     "people": [], "updated_at": "2026-08-04T00:00:00Z"},
    # Sell-side, even a "Won"-stage one -- must NOT count (buy deals only).
    {"id": 605, "company": {"name": "Closed Co A"}, "deal_stage": {"id": 111802},
     "custom_fields": cf_sell({lf.TICKET_MAX_FIELD: 99_000_000}),
     "people": [], "updated_at": "2026-08-05T00:00:00Z"},
]
use_fixture({lf.PEOPLE_KEY: people_raised, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_raised}})

raised_stats = lf._raised_headline_stats()
check("_raised_headline_stats: total = $20M + $5M + $0 = $25M (native 'value' never used)",
      raised_stats["total"] == 25_000_000)
check("_raised_headline_stats: closed_count = 3 (601, 602, 603)", raised_stats["closed_count"] == 3)
check("_raised_headline_stats: zero_size_count = 1 (603, missing both ticket fields)",
      raised_stats["zero_size_count"] == 1)
check("_raised_headline_stats: companies_count = 3 (distinct companies among CLOSED buy deals only)",
      raised_stats["companies_count"] == 3)
# Confirming test (no code change needed here -- _raised_headline_stats
# already used this OR-logic before the fix): the same Intro-Status-Closed
# deal (601) this desk-wide total already counted is now ALSO recognized
# by _is_matched_or_later_buy_deal, so a tenant-scoped view of this exact
# deal would no longer have been the invisible case the bug fix targets.
check("_is_matched_or_later_buy_deal also recognizes deal 601 (parity with _raised_headline_stats' own rule)",
      lf._is_matched_or_later_buy_deal(deals_raised[0]))

check("_fmt_raised_headline: $25M -> '$25M+'", lf._fmt_raised_headline(25_000_000) == "$25M+")
check("_fmt_raised_headline: rounds DOWN (25.9M -> '$25M+', not 26)", lf._fmt_raised_headline(25_900_000) == "$25M+")
check("_fmt_raised_headline: below $1M -> suppressed (None)", lf._fmt_raised_headline(999_999) is None)
check("_fmt_raised_headline: exactly $1M -> shown", lf._fmt_raised_headline(1_000_000) == "$1M+")

page_demand_raised = lf.render_page([], "Sella Seller", key=None, view_as=None, anon_key_email=TENANT_A_EMAIL,
                                     tenant_picker=False)
check("Demand Board: bold raised headline shown under the title",
      '<p class="raised-headline">$25M+ closed for sellers through this desk</p>' in page_demand_raised)
check("Demand Board: tenant view has NO admin tooltip (no title attr)",
      'class="raised-headline" title=' not in page_demand_raised)

page_demand_admin = lf.render_page([], "Admin", key=ADMIN_KEY, view_as=None, anon_key_email="admin",
                                    tenant_picker=True, edit_mode=True)
check("Demand Board (admin edit): tooltip carries the EXACT total (not K/M-rounded) and the $0-contributing count",
      "Exact: $25,000,000" in page_demand_admin and "1 contributing $0" in page_demand_admin)

not_enabled_html = lf._message_page("Not enabled", lf.NOT_ENABLED_MESSAGE, show_sell_cta=True)
check("Not-enabled page: raised headline shown", "$25M+ closed for sellers through this desk" in not_enabled_html)
check("Not-enabled page: 'N companies with completed purchases' line shown",
      "3 companies with completed purchases." in not_enabled_html)
check("Not-enabled page: headline appears ABOVE the sell-CTA contact line",
      not_enabled_html.find("closed for sellers through this desk") < not_enabled_html.find("Submit a sell order"))

signin_html = lf._message_page("Access denied", "Sign in to view the Demand Board.", show_signin=True)
check("Sign-in (unauthenticated) page: no raised headline at all", "closed for sellers through this desk" not in signin_html)

use_fixture({lf.PEOPLE_KEY: people_raised, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": []}})
page_demand_empty = lf.render_page([], "Sella Seller", key=None, view_as=None, anon_key_email=TENANT_A_EMAIL,
                                    tenant_picker=False)
check("Demand Board: no closed buys at all -> headline suppressed entirely", "closed for sellers" not in page_demand_empty)
not_enabled_empty = lf._message_page("Not enabled", lf.NOT_ENABLED_MESSAGE, show_sell_cta=True)
check("Not-enabled page: below $1M -> both headline and companies-count line suppressed",
      "closed for sellers" not in not_enabled_empty and "companies with completed purchases" not in not_enabled_empty)


# ======================================================================
# SECTION: Item 3 -- overdue-deadline Next Steps chip reword
# ======================================================================

people_chip = {"people": [{"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL,
                            "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}}]}
overdue_deal = {"id": 620, "name": "Overdue Deal", "company": {"name": "Overdue Co"},
                 "deal_stage": {"id": lf.STAGE_FIRM},
                 "custom_fields": cf_sell({lf.DEADLINE_FIELD: "2020/01/01",
                                           lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES], **full_terms()}),
                 "people": [{"id": TENANT_A_PID}], "updated_at": "2026-08-01T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_chip, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": [overdue_deal]}})
tenant_chip = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_chip is not None
page_mydeals_chip = lf.render_my_deals_page("Sella Seller", deals=[overdue_deal], key=None, view_as=None,
                                             edit_mode=False, person_id=TENANT_A_PID, anon_key_email=TENANT_A_EMAIL)
check("My Deals: past deadline (paperwork in order) shows the red 'Extend deadline ->' chip to the update form",
      'class="action-chip overdue"' in page_mydeals_chip and "Extend deadline &rarr;" in page_mydeals_chip
      and "Update deadline or cancel" not in page_mydeals_chip
      and lf.DEAL_UPDATE_FORM_URL in (row_for(body_only(page_mydeals_chip), "620") or ""))


# ======================================================================
# SECTION: Firm-wide Closed section (item 4) + Net per-share (item 5)
# ======================================================================

people_firm = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "company_id": 700,
     "custom_fields": {}},
    # Colleague sharing company_id 700, linked to a won Sell deal that isn't the tenant's own.
    {"id": 20, "first_name": "Marco", "last_name": "Colleague", "email": "marco@example.com",
     "company_id": 700, "custom_fields": {}},
    # A different-firm person, also on a won Sell deal -- must NOT show up as "firm-wide."
    {"id": 21, "first_name": "Other", "last_name": "Person", "email": "other@example.com",
     "company_id": 999, "custom_fields": {}},
]}
own_won_deal = {"id": 910, "name": "Own Won Deal", "company": {"name": "Own Co"}, "deal_stage": {"id": 111802},
                 "custom_fields": cf_sell({lf.TICKET_MAX_FIELD: 3_000_000, lf.NUM_SHARES_FIELD: 9524,
                                            lf.NET_FIELD: 20.0}),
                 "people": [{"id": TENANT_A_PID}], "updated_at": "2026-08-01T00:00:00Z"}
colleague_won_deal = {"id": 911, "name": "Colleague Won Deal", "company": {"name": "Colleague Co"},
                       "deal_stage": {"id": 111802}, "custom_fields": cf_sell({lf.TICKET_MAX_FIELD: 4_000_000}),
                       "people": [{"id": 20}], "updated_at": "2026-08-02T00:00:00Z"}
other_firm_won_deal = {"id": 912, "name": "Other Firm Won Deal", "company": {"name": "Other Co"},
                        "deal_stage": {"id": 111802}, "custom_fields": cf_sell({lf.TICKET_MAX_FIELD: 9_000_000}),
                        "people": [{"id": 21}], "updated_at": "2026-08-03T00:00:00Z"}
live_own_deal = {"id": 913, "name": "Live Deal", "company": {"name": "Own Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
                  "custom_fields": cf_sell(), "people": [{"id": TENANT_A_PID}], "updated_at": "2026-08-04T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_firm, lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [own_won_deal, colleague_won_deal, other_firm_won_deal, live_own_deal]}})
tenant_firm = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_firm is not None

firm_pairs = lf.get_firm_closed_sell_deals(TENANT_A_PID)
firm_ids = {d.get("id") for d, _ in firm_pairs}
check("get_firm_closed_sell_deals: colleague's won deal (911) included", 911 in firm_ids)
check("get_firm_closed_sell_deals: other firm's won deal (912) excluded", 912 not in firm_ids)
check("get_firm_closed_sell_deals: the viewer's OWN won deal (910) excluded (already personal)", 910 not in firm_ids)
colleague_rec = next(c for d, c in firm_pairs if d.get("id") == 911)
check("get_firm_closed_sell_deals: colleague record is Marco", lf._person_display_name(colleague_rec) == "Marco Colleague")

# Firm-level tenancy: render_my_deals_page now takes `deals` exactly as
# the caller (lambda_handler's mydeals branch) fetches it -- via
# get_firm_sell_deals, already firm-wide -- rather than bolting the
# colleague's closed deal on internally. Mirror that real call here
# instead of hand-building a personal-only list.
firm_sell_deals = lf.get_firm_sell_deals(TENANT_A_PID)
# body_only: the nav dropdown's own Closed group now also carries a "via
# Marco" entry for the same firm-wide deal -- slice it off so the
# occurrence count below reflects the actual table, not the nav.
page_mydeals_firm = body_only(lf.render_my_deals_page("Sella Seller", deals=firm_sell_deals, key=None, view_as=None,
                                                       edit_mode=False, person_id=TENANT_A_PID,
                                                       anon_key_email=TENANT_A_EMAIL))
check("My Deals: Archived section count includes BOTH the personal (910) and firm (911) won deals",
      '<summary>Archived deals <span class="count">(2)</span></summary>' in page_mydeals_firm)
check("My Deals: the firm-wide row shows a 'via Marco' chip", "via Marco" in page_mydeals_firm)
check("My Deals: exactly one via-chip (only the firm row gets one, not the personal row)",
      page_mydeals_firm.count("via Marco") == 1)
check("My Deals: 'Total closed' is now the merged firm-wide figure ($7M = $3M personal + $4M colleague -- "
      "there's no separate personal/firm split anymore now that Active through Closed is one shared view; "
      "the 'via Marco' chip is what tells a personal deal from a colleague's)",
      "$7M" in page_mydeals_firm.split("Total closed")[1][:80])
check("My Deals: net-per-share line on the personal Closed row ('9,524 sh @ $20.00 net')",
      "9,524 sh @ $20.00 net" in page_mydeals_firm)
check("My Deals: no per-share line for the firm row (neither field set on that deal)",
      lf._deal_per_share_text(colleague_won_deal) is None)

page_company_won = lf.render_company_page("Own Co", "Sella Seller", tenant_firm, TENANT_A_EMAIL, "mydeals",
                                           key=None, view_as=None, edit_mode=False)
check("Company page: a won deal's Deal Details card shows the net-per-share line",
      "9,524 sh @ $20.00 net" in page_company_won)

live_deal_only_co = {"id": 914, "name": "Live Only Deal", "company": {"name": "Live Only Co"},
                      "deal_stage": {"id": lf.STAGE_FIRM},
                      "custom_fields": cf_sell({lf.NUM_SHARES_FIELD: 500, lf.NET_FIELD: 10.0}),
                      "people": [{"id": TENANT_A_PID}], "updated_at": "2026-08-05T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_firm, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": [live_deal_only_co]}})
tenant_live_only = lf._resolve_tenant(TENANT_A_EMAIL)
page_company_live = lf.render_company_page("Live Only Co", "Sella Seller", tenant_live_only, TENANT_A_EMAIL,
                                            "mydeals", key=None, view_as=None, edit_mode=False)
check("Company page: a LIVE (non-won) deal's card never shows the per-share line even with both fields set",
      "500 sh" not in page_company_live)

check("_deal_per_share_text: shares only (net absent)",
      lf._deal_per_share_text({"custom_fields": {lf.NUM_SHARES_FIELD: 100}}) == "100 sh")
check("_deal_per_share_text: net only (shares absent), two decimals",
      lf._deal_per_share_text({"custom_fields": {lf.NET_FIELD: 15.5}}) == "@ $15.50 net")
check("_deal_per_share_text: both missing -> None", lf._deal_per_share_text({}) is None)


# ======================================================================
# SECTION: Company-page parity refactor -- shared row-builder
# ======================================================================
# The company page's Buyers table now renders through the SAME shared
# row-builders Active Intros uses (_buy_deal_row_html/_edit_html/
# _pending_buy_deal_row_html/_closed_out_row_html, surface="company"):
# milestone checkboxes + flags-only select (not the old 10-option
# dropdown), a single auto-saving Notes textarea (Next Steps/Follow-up
# retired), a tier badge under Investor Type, up to two buyer names +
# "+N more", centered Size, a colgroup (no horizontal bleed), and the
# same Closed-out collapsed section -- one 6-column shape regardless of
# edit_mode. Deal Details' Size is now a min-max RANGE and Fees now
# lists seller fee first.

people_parity = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": 30, "first_name": "Nina", "last_name": "Novak", "email": "nina@example.com", "custom_fields": {}},
    {"id": 31, "first_name": "Omar", "last_name": "Ortiz", "email": "omar@example.com",
     "custom_fields": {lf.INVESTOR_LEVEL_FIELD: [lf.QP_ID]}},
    {"id": 32, "first_name": "Priya", "last_name": "Patel", "email": "priya@example.com", "custom_fields": {}},
    {"id": 33, "first_name": "Quinn", "last_name": "Quill", "email": "quinn@example.com", "custom_fields": {}},
]}
deal_parity_disclosed = {"id": 951, "name": "Parity Deal", "company": {"name": "Parity Co"},
                          "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207579),
                          "people": [{"id": TENANT_A_PID}, {"id": 31}, {"id": 32}, {"id": 33}],
                          "updated_at": "2026-08-01T00:00:00Z"}
deal_parity_pending = {"id": 952, "name": "Parity Pending Deal", "company": {"name": "Parity Co"},
                        "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(None),
                        "people": [{"id": TENANT_A_PID}, {"id": 30}], "updated_at": "2026-08-02T00:00:00Z"}
deal_parity_closed_out = {"id": 953, "name": "Parity Closed Out Deal", "company": {"name": "Parity Co"},
                          "deal_stage": {"id": 111801}, "custom_fields": cf_status(7207579),
                          "people": [{"id": TENANT_A_PID}, {"id": 30}], "updated_at": "2026-08-03T00:00:00Z"}
deal_parity_sell_range = {"id": 954, "name": "Parity Sell Deal", "company": {"name": "Parity Co"},
                          "deal_stage": {"id": lf.STAGE_FIRM},
                          "custom_fields": cf_sell({lf.TICKET_MIN_FIELD: 500_000, lf.TICKET_MAX_FIELD: 25_000_000,
                                                     lf.SELLER_FEE_FIELD: 7, lf.MGMT_FEE_FIELD: 2, lf.CARRY_FIELD: 20}),
                          "people": [{"id": TENANT_A_PID}], "updated_at": "2026-08-04T00:00:00Z"}
deal_parity_sell_single = {"id": 955, "name": "Parity Sell Single", "company": {"name": "Parity Single Co"},
                           "deal_stage": {"id": lf.STAGE_FIRM},
                           "custom_fields": cf_sell({lf.TICKET_MIN_FIELD: 1_000_000, lf.TICKET_MAX_FIELD: 1_000_000}),
                           "people": [{"id": TENANT_A_PID}], "updated_at": "2026-08-05T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_parity, lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [deal_parity_disclosed, deal_parity_pending, deal_parity_closed_out,
                                       deal_parity_sell_range, deal_parity_sell_single]}},
            table_items=[{"tenant": TENANT_A_EMAIL, "sk": "intro#951", "notes": "Chasing docs",
                          "milestones": {"NDA": 1, "VDR": 1}}])
tenant_parity = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_parity is not None

page_parity = lf.render_company_page("Parity Co", "Sella Seller", tenant_parity, TENANT_A_EMAIL, "mydeals",
                                      key=None, view_as=None, edit_mode=False)

check("Parity: milestone checkboxes present on the Buyers table", 'class="ei-milestone"' in page_parity)
check("Parity: NDA/VDR checked from Dynamo milestones",
      re.search(r'value="NDA"[^>]*checked', page_parity) and re.search(r'value="VDR"[^>]*checked', page_parity))
check("Parity: flags-only select present (not the old 10-option status dropdown)",
      'class="ei-flag"' in page_parity and 'class="ei-status"' not in page_parity)
check("Parity: single Notes column is a 2-line auto-saving textarea",
      '<textarea class="ei-notes"' in page_parity and "Chasing docs" in page_parity)
check("Parity: no Next Steps / Follow-up columns anywhere", ">Next Steps<" not in page_parity
      and ">Follow-up<" not in page_parity and 'class="ei-next-steps"' not in page_parity
      and 'class="ei-follow-up"' not in page_parity)
check("Parity: 'Buyer Notes' header retired in favor of plain 'Notes'",
      ">Buyer Notes<" not in page_parity and ">Notes<" in page_parity)
check("Parity: tier badge shown under Investor Type (Omar is QP)", 'class="tier-badge tier-qp"' in page_parity)
check("Parity: up to two buyer names shown (Omar + Priya, deals.json order) plus '+1 more' (Quinn)",
      "Omar Ortiz" in page_parity and "Priya Patel" in page_parity and "+1 more" in page_parity
      and "Quinn Quill" not in page_parity)
check("Parity: colgroup present (6 columns, matches Active Intros)",
      page_parity[page_parity.find("<colgroup>"):page_parity.find("</colgroup>")].count("<col ") == 6)
check("Parity: table-layout:fixed (no horizontal bleed)", "table-layout: fixed;" in page_parity)
check("Parity: Size column centered via .num", "text-align: center;" in page_parity)
check("Parity: Closed-out collapsed section present (Lost, since deal_parity_closed_out is a Lost-stage exit)",
      '<summary>Lost <span class="count">(1)</span></summary>' in page_parity)
parity_head = page_parity[page_parity.find("<thead>"):page_parity.find("</thead>")]
check("Parity: head_row is unconditionally 6 columns (Buyer name/Company/Investor Type/Size/Status/Notes)",
      [parity_head.find(f">{h}<") for h in ["Buyer name", "Company", "Investor Type", "Size", "Status", "Notes"]]
      == sorted(parity_head.find(f">{h}<")
                for h in ["Buyer name", "Company", "Investor Type", "Size", "Status", "Notes"]))

page_parity_pending_section = page_parity[page_parity.find("Pending introductions"):]
check("Parity: pending row shows the anonymized buyer code, not Nina's real name",
      "Nina Novak" not in page_parity_pending_section.split("</table>")[0]
      if "Pending introductions" in page_parity else True)

page_parity_admin = lf.render_company_page("Parity Co", "Admin", tenant_parity, "admin", "demand",
                                            key=ADMIN_KEY, view_as=TENANT_A_EMAIL, edit_mode=True)
check("Parity (admin edit): milestone checkboxes + flag select, still no old status dropdown",
      'class="ei-milestone"' in page_parity_admin and 'class="ei-flag"' in page_parity_admin
      and 'class="ei-status"' not in page_parity_admin)
check("Parity (admin edit): Notes textarea auto-saves (ei-notes class), not a single-line input",
      '<textarea class="ei-notes"' in page_parity_admin)
check("Parity (admin edit): pending buyer (Nina) IS named -- edit mode never anonymizes",
      "Nina Novak" in page_parity_admin)

# Deal Details: Size as a min-max RANGE, and Fees reordered (seller first).
page_parity_range = lf.render_company_page("Parity Co", "Sella Seller", tenant_parity, TENANT_A_EMAIL, "mydeals",
                                            key=None, view_as=None, edit_mode=False)
check("Deal Details: Size shows a min-max range ('$500K – $25M')", "$500K – $25M" in page_parity_range)
check("Deal Details: fees are one FEES grid cell (Seller 7% Mgmt 2% Carry 20%), no free-text fees line",
      'dc-label">Fees</span><span class="dc-value"><span class="dc-fees">'
      '<span class="dc-fee"><span class="dc-fee-k">Seller</span> <span class="dc-fee-v">7%</span></span>'
      '<span class="dc-fee"><span class="dc-fee-k">Mgmt</span> <span class="dc-fee-v">2%</span></span>'
      '<span class="dc-fee"><span class="dc-fee-k">Carry</span> <span class="dc-fee-v">20%</span></span>'
      '</span></span>' in page_parity_range
      and 'dc-label">Seller fee</span>' not in page_parity_range
      and "7% seller fee · 2% mgmt · 20% carry" not in page_parity_range)

page_parity_single = lf.render_company_page("Parity Single Co", "Sella Seller", tenant_parity, TENANT_A_EMAIL,
                                             "mydeals", key=None, view_as=None, edit_mode=False)
check("Deal Details: min==max collapses to a single figure, not '$1M – $1M'", "$1M – $1M" not in page_parity_single
      and "$1M" in page_parity_single)

check("_deal_size_range_text: min-only -> single figure",
      lf._deal_size_range_text({"custom_fields": {lf.TICKET_MIN_FIELD: 2_000_000}}) == "$2M")
check("_deal_size_range_text: max-only -> single figure",
      lf._deal_size_range_text({"custom_fields": {lf.TICKET_MAX_FIELD: 3_000_000}}) == "$3M")
check("_deal_size_range_text: neither field -> '—' (never the commission 'value')",
      lf._deal_size_range_text({"custom_fields": {}, "value": 4_000_000}) == "—")
check("_deal_size_range_text: nothing at all -> '—'", lf._deal_size_range_text({}) == "—")

check("_fmt_fees: seller/mgmt/carry order",
      lf._fmt_fees({"custom_fields": {lf.SELLER_FEE_FIELD: 4, lf.MGMT_FEE_FIELD: 2, lf.CARRY_FIELD: 20}})
      == "4% seller fee · 2% mgmt · 20% carry")
check("_fmt_fees: omits missing parts, keeps relative order",
      lf._fmt_fees({"custom_fields": {lf.CARRY_FIELD: 20}}) == "20% carry")


# ======================================================================
# SECTION: Navigation & role-sharpening pass -- counts-as-doors (My
# Deals), urgency styling (Active Intros), company-page section nav
# ======================================================================
# Active Intros = triage queue, company page = deal dossier, My Deals =
# hub. Item 1: a nonzero Buyers/Intros count on My Deals is a door to the
# matching anchor on that company's own page. Item 2: a Stalled row on
# Active Intros gets an amber left-border accent and the summary strip's
# "N stalled" segment anchors to the first one. Item 3: the company page
# gets a small section nav under the title. Items 4/5 (no new cross-
# links to Active Intros; ref= breadcrumbs survive the new anchors) are
# checked here too.

people_nav = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": 401, "first_name": "Buyer", "last_name": "One", "email": "buyer1@example.com", "custom_fields": {}},
    {"id": 402, "first_name": "Buyer", "last_name": "Two", "email": "buyer2@example.com", "custom_fields": {}},
]}
deal_nav_sell = {"id": 1101, "name": "Nav Sell Deal", "company": {"name": "Nav Co"},
                 "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                 "people": [{"id": TENANT_A_PID}], "is_archived": False, "updated_at": "2026-08-01T00:00:00Z"}
deal_nav_intro = {"id": 1102, "name": "Nav Intro Deal", "company": {"name": "Nav Co"},
                  "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207579),
                  "people": [{"id": TENANT_A_PID}, {"id": 401}], "updated_at": "2026-08-02T00:00:00Z"}
deal_nav_stalled = {"id": 1103, "name": "Nav Stalled Deal", "company": {"name": "Nav Co"},
                    "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(lf.INTRO_STATUS_STALLED_ID),
                    "people": [{"id": TENANT_A_PID}, {"id": 402}], "updated_at": "2026-08-03T00:00:00Z"}
deal_nav_sell_zero = {"id": 1104, "name": "Zero Sell Deal", "company": {"name": "Zero Co"},
                      "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                      "people": [{"id": TENANT_A_PID}], "is_archived": False, "updated_at": "2026-08-04T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_nav, lf.INTEREST_KEY: {"buy": {"Nav Co": [401, 402]}},
             lf.DEALS_KEY: {"deals": [deal_nav_sell, deal_nav_intro, deal_nav_stalled, deal_nav_sell_zero]}},
            table_items=[{"tenant": TENANT_A_EMAIL, "sk": "intro#1103", "milestones": {"NDA": 1}}])
tenant_nav = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_nav is not None

# --- Item 1: My Deals counts become doors ---
sell_deals_nav = [d for d in lf.get_my_deals(TENANT_A_PID)
                  if lf.DEAL_SIDE_SELL_ID in lf._deal_cf_option_ids(d, lf.DEAL_SIDE_FIELD)]
page_nav_mydeals = lf.render_my_deals_page("Sella Seller", deals=sell_deals_nav, key=None, view_as=None,
                                            edit_mode=False, person_id=TENANT_A_PID, anon_key_email=TENANT_A_EMAIL)
buyer_href_nav = lf._company_href("Nav Co", "mydeals") + "#demand"
intro_href_nav = lf._company_href("Nav Co", "mydeals") + "#buyers"
check("Item 1: nonzero Buyers count (2) is a door to #demand",
      f'<a class="mydeals-count-link" href="{buyer_href_nav}">2</a>' in page_nav_mydeals)
check("Item 1: nonzero Intros count (2) is a door to #buyers",
      f'<a class="mydeals-count-link" href="{intro_href_nav}">2</a>' in page_nav_mydeals)
check("Item 1: count-link CSS reads as a plain number with only a hover affordance",
      ".mydeals-count-link { color: inherit; text-decoration: none; }" in page_nav_mydeals
      and ".mydeals-count-link:hover { color: var(--accent); text-decoration: underline; }" in page_nav_mydeals)
check("Item 1: fragment is appended after the query string -- ref survives for back-link parsing",
      intro_href_nav.split("#")[0].endswith("ref=mydeals") and intro_href_nav.endswith("#buyers"))

row_zero = row_for(page_nav_mydeals, "1104")
check("Item 1: a zero Buyers/Intros count stays plain text, not a link",
      row_zero is not None and "mydeals-count-link" not in row_zero
      and '<td class="num">0</td>' in row_zero and '<td class="num">—</td>' in row_zero)

# --- Item 2: urgency styling on Active Intros ---
page_nav_intros = lf.render_intros_page("Sella Seller", tenant=tenant_nav, tenant_email=TENANT_A_EMAIL,
                                         key=None, view_as=None, edit_mode=False)
row_1102 = row_for(page_nav_intros, "1102")
row_1103 = row_for(page_nav_intros, "1103")
check("Item 2: Stalled row (1103) gets an id anchor and the stalled-row class",
      row_1103 is not None and 'id="intro-row-1103"' in row_1103 and "stalled-row" in row_1103)
check("Item 2: healthy row (1102) is unchanged -- no stalled-row class or id anchor",
      row_1102 is not None and "stalled-row" not in row_1102 and 'id="intro-row-1102"' not in row_1102)
check("Item 2: warning-orange left-border CSS rule for stalled rows",
      "tr.stalled-row {{ box-shadow: inset 3px 0 0 #C2410C; }}" not in page_nav_intros
      and "tr.stalled-row { box-shadow: inset 3px 0 0 #C2410C; }" in page_nav_intros)
check("Item 2: summary strip's '1 stalled' is a same-page anchor to the first stalled row",
      '<a href="#intro-row-1103">1 stalled</a>' in page_nav_intros)

# --- Item 2 (company-page scoping): the shared row-builder must NEVER
# apply stalled-row styling on the company page -- that's Active Intros'
# own triage signal, not the deal dossier's.
page_nav_company_edit = lf.render_company_page("Nav Co", "Admin", tenant_nav, "admin", "mydeals",
                                                key=ADMIN_KEY, view_as=TENANT_A_EMAIL, edit_mode=True)
check("Item 2: company page never gets a stalled-row class, even in admin edit mode",
      "stalled-row" not in page_nav_company_edit)

# --- Item 3: company-page section nav ---
page_nav_company = lf.render_company_page("Nav Co", "Sella Seller", tenant_nav, TENANT_A_EMAIL, "mydeals",
                                           key=None, view_as=None, edit_mode=False)
check("Item 3: section nav under the title links to Deal details / Active intros (N) / Interested buyers (M)",
      '<p class="cd-subnav">' in page_nav_company
      and '<a href="#deal-details">Deal details</a>' in page_nav_company
      and '<a href="#buyers">Active intros (2)</a>' in page_nav_company
      and '<a href="#demand">Interested buyers (2)</a>' in page_nav_company)

# --- Item 4: no new cross-links from company-page buyer rows to Active Intros ---
buyers_section_nav = page_nav_company[page_nav_company.find('id="buyers"'):page_nav_company.find('id="demand"')]
check("Item 4: no cross-links from the company page's Buyers rows to Active Intros",
      "tab=intros" not in buyers_section_nav)

# --- Item 5: ref= breadcrumbs still resolve given the new anchors ---
check("Item 5: ref=mydeals back-link resolves to My Deals",
      '<a class="cd-back" href="?tab=mydeals">&larr; Back to My Deals</a>' in page_nav_company)
page_nav_company_ref_intros = lf.render_company_page("Nav Co", "Sella Seller", tenant_nav, TENANT_A_EMAIL, "intros",
                                                      key=None, view_as=None, edit_mode=False)
check("Item 5: ref=intros back-link resolves to Active Intros",
      '<a class="cd-back" href="?tab=intros">&larr; Back to Active Intros</a>' in page_nav_company_ref_intros)


# ======================================================================
# SECTION: My Deals nav dropdown -- hover/click quick-jump menu
# ======================================================================
# The My Deals tab becomes a hover/click dropdown of the viewing tenant's
# own Sell deals, on every page (see _nav_html's person_id param and
# _mydeals_dropdown_entries/_mydeals_dropdown_html). The tab <a> itself
# is untouched -- a separate caret button opens the menu -- grouped Live/
# On Hold/Closed/Cancelled (company A-Z within each, empty groups
# omitted), each entry a company link carrying an intro-count badge when
# >0, firm-wide Closed rows carry a "via <colleague>" suffix, capped at
# 40 with a trailing "View all in My Deals ->" beyond that, and omitted
# outright for admin-without-view_as (no tenant context).

people_navdrop = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "company_id": 77,
     "custom_fields": {}},
    {"id": 501, "first_name": "Buyer", "last_name": "Alpha", "email": "buyer.alpha@example.com",
     "custom_fields": {}},
    {"id": 502, "full_name": "Marco Colleague", "email": "marco@example.com", "company_id": 77,
     "custom_fields": {}},
]}
deal_nd_live = {"id": 1201, "name": "Alpha Sell", "company": {"name": "Alpha Co"},
                "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                "people": [{"id": TENANT_A_PID}], "is_archived": False, "updated_at": "2026-08-01T00:00:00Z"}
deal_nd_hold = {"id": 1202, "name": "Beta Sell", "company": {"name": "Beta Co"},
                "deal_stage": {"id": lf.HOLD_STAGE_ID}, "custom_fields": cf_sell(),
                "people": [{"id": TENANT_A_PID}], "is_archived": False, "updated_at": "2026-08-02T00:00:00Z"}
deal_nd_cancelled = {"id": 1203, "name": "Charlie Sell", "company": {"name": "Charlie Co"},
                     "deal_stage": {"id": 111801}, "custom_fields": cf_sell(),
                     "people": [{"id": TENANT_A_PID}], "is_archived": True, "updated_at": "2026-08-03T00:00:00Z"}
deal_nd_closed = {"id": 1204, "name": "Delta Sell", "company": {"name": "Delta Co"},
                  "deal_stage": {"id": 111802}, "custom_fields": cf_sell(),
                  "people": [{"id": TENANT_A_PID}], "is_archived": True, "updated_at": "2026-08-04T00:00:00Z"}
deal_nd_intro = {"id": 1205, "name": "Alpha Intro", "company": {"name": "Alpha Co"},
                 "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207579),
                 "people": [{"id": TENANT_A_PID}, {"id": 501}], "updated_at": "2026-08-05T00:00:00Z"}
deal_nd_firm_closed = {"id": 1206, "name": "Colleague Won", "company": {"name": "Echo Co"},
                       "deal_stage": {"id": 111802}, "custom_fields": cf_sell(),
                       "people": [{"id": 502}], "updated_at": "2026-08-06T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_navdrop, lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [deal_nd_live, deal_nd_hold, deal_nd_cancelled, deal_nd_closed,
                                       deal_nd_intro, deal_nd_firm_closed]}})
tenant_navdrop = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_navdrop is not None

entries_nd = lf._mydeals_dropdown_entries(TENANT_A_PID)
check("Dropdown: one entry per company (5: Alpha/Beta/Charlie/Delta/Echo)", len(entries_nd) == 5)
check("Dropdown: group order is Live, On Hold, Closed, Cancelled",
      [e["group"] for e in entries_nd] == ["Live", "On Hold", "Closed", "Closed", "Cancelled"])
check("Dropdown: Closed group sorted A-Z (Delta before Echo)",
      [e["company"] for e in entries_nd if e["group"] == "Closed"] == ["Delta Co", "Echo Co"])
check("Dropdown: Alpha Co (Live) carries its intro_count (1 disclosed matched buy deal)",
      next(e for e in entries_nd if e["company"] == "Alpha Co")["intro_count"] == 1)
check("Dropdown: Beta Co (On Hold) has intro_count 0", next(e for e in entries_nd
      if e["company"] == "Beta Co")["intro_count"] == 0)
check("Dropdown: Delta Co (personal Closed) carries no colleague/via text",
      next(e for e in entries_nd if e["company"] == "Delta Co")["colleague"] is None)
check("Dropdown: Echo Co (firm-wide Closed) carries colleague='Marco'",
      next(e for e in entries_nd if e["company"] == "Echo Co")["colleague"] == "Marco")
check("Dropdown entries: admin-without-view_as (person_id=None) -> no entries at all",
      lf._mydeals_dropdown_entries(None) == [])
check("Dropdown HTML: admin-without-view_as renders nothing (no caret, no menu)",
      lf._mydeals_dropdown_html(None) == "")

menu_html = lf._mydeals_dropdown_html(TENANT_A_PID, key=None, view_as=None)
check("Dropdown HTML: a caret button, a separate element from the tab <a> itself",
      '<button type="button" class="gg-mydeals-caret"' in menu_html)
check("Dropdown HTML: keyboard-accessible caret (aria-haspopup/aria-expanded)",
      'aria-haspopup="true"' in menu_html and 'aria-expanded="false"' in menu_html)
check("Dropdown HTML: menu carries role=menu, entries role=menuitem",
      'role="menu"' in menu_html and 'role="menuitem"' in menu_html)
check("Dropdown HTML: group labels appear in Live/On Hold/Closed/Cancelled order",
      menu_html.find(">Live<") < menu_html.find(">On Hold<") < menu_html.find(">Closed<")
      < menu_html.find(">Cancelled<"))
alpha_href = lf._company_href("Alpha Co", "mydeals", None, None)
check("Dropdown HTML: entry links to ?company=<name>&ref=mydeals", f'href="{alpha_href}"' in menu_html)
check("Dropdown HTML: Alpha Co shows its intro-count badge (1)",
      '<span class="gg-mydeals-menu-badge">1</span>' in menu_html)
check("Dropdown HTML: Beta Co (0 intros) shows no badge for that entry",
      '<span class="gg-mydeals-menu-name">Beta Co</span></a>' in menu_html)
check("Dropdown HTML: Echo Co shows 'via Marco' in muted text",
      '<span class="gg-mydeals-menu-via">via Marco</span>' in menu_html)
check("Dropdown HTML: no 'View all' link when under the 40-entry cap",
      "View all in My Deals" not in menu_html)

menu_html_admin = lf._mydeals_dropdown_html(TENANT_A_PID, key=ADMIN_KEY, view_as=TENANT_A_EMAIL)
alpha_href_admin = lf._company_href("Alpha Co", "mydeals", ADMIN_KEY, TENANT_A_EMAIL)
check("Dropdown HTML: auth params (key/view_as) carried into entry hrefs",
      f'href="{alpha_href_admin}"' in menu_html_admin and "&key=" in alpha_href_admin)

# --- Structure: the tab <a> stays a plain link to My Deals -- the
# caret is a separate sibling element, so a click on the tab label
# itself always navigates rather than being hijacked into opening the
# menu. z-index clears the sticky table header (z-index:1 elsewhere); a
# narrow-width media query keeps the menu from overflowing the nav on
# ~400px screens.
nav_with_dropdown = lf._nav_html("mydeals", "Sella Seller", key=None, view_as=None, person_id=TENANT_A_PID)
check("Dropdown: the My Deals tab is still a plain, unmodified link to ?tab=mydeals",
      '<a class="gg-tab active" href="?tab=mydeals">My Deals</a>' in nav_with_dropdown)
check("Dropdown: the caret is a sibling of the tab <a>, not nested inside it",
      '<a class="gg-tab active" href="?tab=mydeals">My Deals</a>\n        <button type="button" '
      'class="gg-mydeals-caret"' in nav_with_dropdown)
check("Dropdown CSS: menu z-index clears the sticky table header's z-index:1",
      ".gg-mydeals-menu {" in lf.NAV_CSS and "z-index: 50;" in lf.NAV_CSS)
check("Dropdown CSS: narrow-width (<=480px) media query repositions the menu viewport-relative",
      "@media (max-width: 480px)" in lf.NAV_CSS and "position: fixed;" in lf.NAV_CSS)

# --- Rendered on every page, not just My Deals itself ---
page_nd_intros = lf.render_intros_page("Sella Seller", tenant=tenant_navdrop, tenant_email=TENANT_A_EMAIL,
                                        key=None, view_as=None, edit_mode=False)
check("Dropdown: present on Active Intros", 'class="gg-mydeals-caret"' in page_nd_intros)
page_nd_company = lf.render_company_page("Alpha Co", "Sella Seller", tenant_navdrop, TENANT_A_EMAIL, "mydeals",
                                          key=None, view_as=None, edit_mode=False)
check("Dropdown: present on the company page", 'class="gg-mydeals-caret"' in page_nd_company)
page_nd_buyer = lf.render_buyer_page(501, "Sella Seller", tenant_navdrop, TENANT_A_EMAIL,
                                      key=None, view_as=None, edit_mode=False)
check("Dropdown: present on the buyer page", 'class="gg-mydeals-caret"' in page_nd_buyer)
page_nd_demand = lf.render_page(lf.get_company_table(), "Sella Seller", key=None, view_as=None,
                                 anon_key_email=TENANT_A_EMAIL, person_id=TENANT_A_PID)
check("Dropdown: present on the Demand Board", 'class="gg-mydeals-caret"' in page_nd_demand)
page_nd_mydeals = lf.render_my_deals_page("Sella Seller", deals=[deal_nd_live], key=None, view_as=None,
                                           person_id=TENANT_A_PID, anon_key_email=TENANT_A_EMAIL)
check("Dropdown: present on My Deals itself too", 'class="gg-mydeals-caret"' in page_nd_mydeals)

# --- Admin-without-view_as: omitted entirely, on every page ---
page_nd_demand_admin = lf.render_page([], "Admin", key=ADMIN_KEY, view_as=None, anon_key_email="admin",
                                       tenant_picker=True, person_id=None)
check("Dropdown: admin-without-view_as sees no caret on the Demand Board",
      'class="gg-mydeals-caret"' not in page_nd_demand_admin)
page_nd_mydeals_admin = lf.render_my_deals_page("Admin", tenant_picker=True, key=ADMIN_KEY, view_as=None)
check("Dropdown: admin-without-view_as sees no caret on My Deals either",
      'class="gg-mydeals-caret"' not in page_nd_mydeals_admin)

# --- Cap at 40 entries + trailing "View all" ---
deals_cap = [
    {"id": 1300 + i, "name": f"Cap Deal {i}", "company": {"name": f"Cap Co {i:03d}"},
     "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
     "people": [{"id": TENANT_A_PID}], "updated_at": f"2026-09-{(i % 28) + 1:02d}T00:00:00Z"}
    for i in range(45)
]
use_fixture({lf.PEOPLE_KEY: {"people": [{"id": TENANT_A_PID, "full_name": "Sella Seller",
                                          "email": TENANT_A_EMAIL, "custom_fields": {}}]},
             lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_cap}})
entries_cap = lf._mydeals_dropdown_entries(TENANT_A_PID)
check("Dropdown cap: 45 distinct companies -> 45 raw entries (the cap applies at HTML build, not entries)",
      len(entries_cap) == 45)
menu_html_cap = lf._mydeals_dropdown_html(TENANT_A_PID)
check("Dropdown cap: HTML renders only 40 entries", menu_html_cap.count("gg-mydeals-menu-item") == 40)
check("Dropdown cap: trailing 'View all in My Deals ->' item present beyond the cap",
      "View all in My Deals" in menu_html_cap and "gg-mydeals-menu-viewall" in menu_html_cap)
viewall_href = f"?tab=mydeals{lf._tab_qs_suffix(None, None)}"
check("Dropdown cap: 'View all' link points at the My Deals tab",
      f'href="{viewall_href}"' in menu_html_cap)


# ======================================================================
# SECTION: Diagnostic timing instrumentation (perf report task)
# ======================================================================
# _perf_start/_perf_timer/_perf_count/_perf_log -- one "TIMING ..." line
# to CloudWatch (stdout) per request, from the outer lambda_handler
# wrapper (_lambda_handler_impl does the actual routing/rendering,
# unchanged). Diagnostic only: nothing here reaches the HTTP response.
import io
import contextlib

people_perf = {"people": [{"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL,
                            "custom_fields": {}}]}
deal_perf = {"id": 1401, "name": "Perf Deal", "company": {"name": "Perf Co"},
             "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
             "people": [{"id": TENANT_A_PID}], "updated_at": "2026-09-01T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_perf, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": [deal_perf]}})
lf._cold_start_seen["done"] = False  # simulate a fresh container for this section


def _capture_timing_line(event):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        resp = lf.lambda_handler(event, None)
    lines = [ln for ln in buf.getvalue().splitlines() if ln.startswith("TIMING ")]
    return resp, lines


mydeals_event = {"requestContext": {"http": {"method": "GET"}},
                  "queryStringParameters": {"key": ADMIN_KEY, "view_as": TENANT_A_EMAIL, "tab": "mydeals"}}

resp1, lines1 = _capture_timing_line(mydeals_event)
check("TIMING: request succeeds (instrumentation is transparent)", resp1["statusCode"] == 200)
check("TIMING: exactly one summary line logged per request", len(lines1) == 1)
line1 = lines1[0]
check("TIMING: page label matches the requested tab", "page=mydeals" in line1)
check("TIMING: first request in a fresh container is cold=True", "cold=True" in line1)
check("TIMING: reports s3_people/s3_deals/s3_interest fetch+parse timings",
      "s3_people=" in line1 and "s3_deals=" in line1 and "s3_interest=" in line1)
check("TIMING: reports every phase (s3/tenancy/model/dynamo/pipeline_api/render) and total",
      all(f" {ph}=" in line1 for ph in ("s3", "tenancy", "model", "dynamo", "render"))
      and "pipeline_api=0.000s" in line1 and "total=" in line1)
check("TIMING: reports call counts for the named expensive functions",
      "calls_compute_get_firm_deals=" in line1 and "calls_get_deals_list=" in line1
      and "calls_compute_get_firm_matched_buy_deals=" in line1 and "calls_build_tenant_index=" in line1)
check("TIMING: no Pipeline API call happens on a normal page render",
      "calls_pipeline_api_call=" not in line1)

resp2, lines2 = _capture_timing_line(mydeals_event)
check("TIMING: second request in the same warm container is cold=False", "cold=False" in lines2[0])

buyer_event = {"requestContext": {"http": {"method": "GET"}},
               "queryStringParameters": {"key": ADMIN_KEY, "buyer": "1"}}
_, lines_buyer = _capture_timing_line(buyer_event)
check("TIMING: page label follows the actual route (?buyer= -> page=buyer)", "page=buyer" in lines_buyer[0])

action_event = post_event({"deal_id": "1401", "notes": "x"})
_, lines_action = _capture_timing_line(action_event)
check("TIMING: a POST action still logs exactly one line, labeled by its action",
      len(lines_action) == 1 and "page=action:update_intro" in lines_action[0])

check("TIMING: byte sizes are reported for whichever S3 keys this request actually fetched",
      "bytes_people=" in line1 and "bytes_deals=" in line1 and "bytes_interest=" in line1)


# ======================================================================
# SECTION: Perf fixes 1-5 -- request-scoped caching, zero behavior change
# ======================================================================
# Fixes 1-5 from the perf diagnostic: memoize get_my_deals/
# get_my_matched_buy_deals per request (1); validate deals.json's
# snapshot version at most once per request (2); the nav dropdown's
# per-company stats share render_my_deals_page's own cache instead of
# an independent loop (3); one parsed people/deals/interest/companies
# list per request, shared across every function that needs the full
# list (4); one S3 client / Dynamo table binding reused across calls (5).
# The whole existing suite above (668 checks) already re-verifies every
# page's rendered output is unchanged under these fixes -- this section
# adds the fixes' OWN regression coverage: the call-count reduction
# itself, and the specific "did the shared cache accidentally change
# what's disclosed" risk fix 3 raised during design.

people_perf12 = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": 9000, "first_name": "Buyer", "last_name": "Zero", "email": "b0@example.com", "custom_fields": {}},
]}
deals_perf12 = []
for i in range(12):
    deals_perf12.append({"id": 7000 + i, "name": f"Sell {i}", "company": {"name": f"Perf Co {i:02d}"},
                         "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                         "people": [{"id": TENANT_A_PID}], "updated_at": f"2026-08-{(i % 28) + 1:02d}T00:00:00Z"})
for i in range(0, 12, 3):
    deals_perf12.append({"id": 8000 + i, "name": f"Buy {i}", "company": {"name": f"Perf Co {i:02d}"},
                         "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207579),
                         "people": [{"id": TENANT_A_PID}, {"id": 9000 + i}],
                         "updated_at": f"2026-08-{(i % 28) + 1:02d}T00:00:00Z"})
fake_s3_p12, _ = use_fixture({lf.PEOPLE_KEY: people_perf12, lf.INTEREST_KEY: {"buy": {}},
                               lf.DEALS_KEY: {"deals": deals_perf12}})
lf._cold_start_seen["done"] = False

mydeals12_event = {"requestContext": {"http": {"method": "GET"}},
                    "queryStringParameters": {"key": ADMIN_KEY, "view_as": TENANT_A_EMAIL, "tab": "mydeals"}}
resp_p12, lines_p12 = _capture_timing_line(mydeals12_event)
check("Perf fixes: 12-company My Deals page still renders successfully", resp_p12["statusCode"] == 200)
line_p12 = lines_p12[0]

# Before these fixes (see the diagnostic report): calls_get_my_matched_
# buy_deals=24, calls_get_my_deals=26, calls_get_deals_list=26 (cold),
# for this same 12-company shape. Firm-level tenancy then swapped My
# Deals' read path from get_my_deals/get_my_matched_buy_deals to their
# firm-scoped mirrors (get_firm_deals/get_firm_matched_buy_deals) --
# same request-scoped-cache shape, so the same O(1)-per-ask argument
# still holds, just under the new names -- and added one more
# get_deals_list() ask (_firm_sell_person_ids_by_company's own scan,
# itself still just one more request-cache hit, not a real fetch; see
# below for the real S3 fetch count).
check("Perf fix 2: get_deals_list's own call count collapses 26 -> 5 "
      "(only the head_object-and-parse path is entered more than once; see below for real fetch count -- "
      "3 -> 4 as of the nav's searchable tenant picker, which now computes the eligible-tenant list, "
      "and so calls get_deals_list once more via _tenant_index, on every admin page -- then 4 -> 5 as of "
      "firm-level tenancy's _firm_sell_person_ids_by_company, which scans deals.json once more per request "
      "to group the firm's own Sell deals by company -- then 5 -> 6 as of the admin strip's Ownership "
      "badge, whose ownership_report reads the request-cached list once per request)",
      "calls_get_deals_list=6" in line_p12)
check("Perf fix 1: get_firm_deals is computed once per request (_request_memo; every other ask is a memo hit)",
      "calls_compute_get_firm_deals=1" in line_p12)
check("get_firm_matched_buy_deals is computed once per distinct key (12 companies = 12, down from 24 "
      "calls); the dropdown's and page body's repeat asks are memo hits",
      "calls_compute_get_firm_matched_buy_deals=12" in line_p12)

# The real win get_deals_list's call count alone doesn't show: only the
# FIRST of its 3 logical entries this request ever reaches the actual
# S3 fetch -- the other 2 short-circuit on _req_cache["deals"] before
# even a head_object call. Verify directly against the fake S3's own
# call log rather than trusting the derived call-count metric.
s3_get_calls = {"n": 0}
orig_get_object_p12 = fake_s3_p12.get_object
def _counting_get_object_p12(Bucket, Key):
    if Key == lf.DEALS_KEY:
        s3_get_calls["n"] += 1
    return orig_get_object_p12(Bucket, Key)
fake_s3_p12.get_object = _counting_get_object_p12
lf._req_cache_reset()
with contextlib.redirect_stdout(io.StringIO()):
    lf.lambda_handler(mydeals12_event, None)
check("Perf fix 2: deals.json is actually GET-fetched from S3 exactly once for this request "
      "(not 3x, and nowhere near the pre-fix 26x)", s3_get_calls["n"] == 1)
fake_s3_p12.get_object = orig_get_object_p12

# Perf fix 5: the S3 client (and Dynamo table) are constructed once and
# reused -- verify identity stays constant across repeat requests in
# this same container, not just "a client exists".
client_before = lf._s3_client_singleton["client"]
table_before = lf._dynamo_table_singleton["table"]
check("Perf fix 5: S3 client and Dynamo table singletons are populated after a request",
      client_before is not None and table_before is not None)
_capture_timing_line(mydeals12_event)
check("Perf fix 5: the SAME S3 client object is reused across requests in this container",
      lf._s3_client_singleton["client"] is client_before)
check("Perf fix 5: the SAME Dynamo table object is reused across requests in this container",
      lf._dynamo_table_singleton["table"] is table_before)

# Perf fix 1 correctness: memoized results are still the RIGHT results
# -- same object back for a repeated (person_id, company) key, genuinely
# different lists for different companies, and get_my_deals itself
# returns identically-shaped data to a fresh (unmemoized) computation.
lf._req_cache_reset()
first_call = lf.get_my_matched_buy_deals(TENANT_A_PID, "Perf Co 00")
second_call = lf.get_my_matched_buy_deals(TENANT_A_PID, "Perf Co 00")
other_company = lf.get_my_matched_buy_deals(TENANT_A_PID, "Perf Co 03")
check("Perf fix 1: a repeated (person_id, company) call returns the cached list",
      first_call is second_call and len(first_call) == 1 and first_call[0]["id"] == 8000)
check("Perf fix 1: a different company is NOT served the wrong cache entry",
      other_company is not first_call and other_company[0]["id"] == 8003)
my_deals_first = lf.get_my_deals(TENANT_A_PID)
my_deals_second = lf.get_my_deals(TENANT_A_PID)
check("Perf fix 1: get_my_deals is memoized (same object) and still has all 16 of this "
      "tenant's deals (12 sell + 4 buy: i in 0,3,6,9)",
      my_deals_first is my_deals_second and len(my_deals_first) == 16)

# --- Perf fix 3 safety: the shared cache must NOT unify the dropdown's
# raw-only count with render_my_deals_page's own override-aware one --
# a Dynamo status_override that changes disclosure must show up in the
# page's own Intros column WITHOUT leaking into the nav dropdown's
# badge (unchanged from pre-fix behavior on both counts). ---
people_override = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    {"id": 501, "first_name": "Ovi", "last_name": "Buyer", "email": "ovi@example.com", "custom_fields": {}},
]}
deal_override_sell = {"id": 9101, "name": "Override Sell", "company": {"name": "Override Co"},
                      "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                      "people": [{"id": TENANT_A_PID}], "updated_at": "2026-08-01T00:00:00Z"}
deal_override_buy = {"id": 9102, "name": "Override Buy", "company": {"name": "Override Co"},
                     "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(None),
                     "people": [{"id": TENANT_A_PID}, {"id": 501}], "updated_at": "2026-01-01T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: people_override, lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [deal_override_sell, deal_override_buy]}},
            table_items=[{"tenant": TENANT_A_EMAIL, "sk": "intro#9102",
                          "status_override": 7207579, "override_at": "2100000000"}])
tenant_override = lf._resolve_tenant(TENANT_A_EMAIL)
assert tenant_override is not None

page_override = lf.render_my_deals_page(
    "Sella Seller", deals=[deal_override_sell], key=None, view_as=None,
    person_id=TENANT_A_PID, anon_key_email=TENANT_A_EMAIL)
row_override = row_for(page_override, "9101")
check("Perf fix 3 safety: render_my_deals_page's OWN Intros column IS override-aware "
      "(raw status is empty/Matched, but the Dynamo override says Introduced -> counts as 1, "
      "rendered as a count-link since it's nonzero)",
      row_override is not None and 'class="mydeals-count-link"' in row_override
      and ">1</a>" in row_override)
check("Perf fix 3 safety: the SAME page's nav dropdown badge stays RAW-only "
      "(no badge for Override Co -- the override must not leak into the dropdown's count)",
      '<span class="gg-mydeals-menu-name">Override Co</span></a>' in page_override)


# ======================================================================
# SECTION: "+ Add buyer" (admin-only write path) -- ?action=add_buyer,
# ?lookup_deal=, ?lookup_company_buyers=
# ======================================================================
# Two Pipeline PUTs (status, then a best-effort person-linkage merge),
# abort-on-non-2xx for each, a Dynamo status_override so the row shows
# up immediately, and the "never send a bare array" merge safety rule.

AB_TENANT_EMAIL = "sella-ab@example.com"
AB_TENANT_PID = 501
AB_BUYER_PID = 777

ab_people = {"people": [
    {"id": AB_TENANT_PID, "full_name": "Sella AddBuyer", "email": AB_TENANT_EMAIL, "custom_fields": {}},
    {"id": AB_BUYER_PID, "first_name": "Bianca", "last_name": "Buyer", "full_name": "Bianca Buyer",
     "email": "bianca@buyerfirm.com", "company_name": "Buyer Firm", "custom_fields": {}},
]}
# The tenant's own Sell deal (for auto-enrollment eligibility) and a
# Buy-tagged deal for the SAME company that the tenant's person is NOT
# yet linked to -- exactly the "+ Add buyer" starting state.
ab_sell_deal = {"id": 9600, "name": "AB Sell Deal", "company": {"name": "Echo Co"},
                "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                "people": [{"id": AB_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
ab_buy_deal = {"id": 9601, "name": "AB Buy Deal", "company": {"name": "Echo Co"},
               "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(None),
               "people": [{"id": AB_BUYER_PID}], "updated_at": "2026-08-01T00:00:00Z"}
fake_s3_ab, fake_table_ab = use_fixture({
    lf.PEOPLE_KEY: ab_people, lf.INTEREST_KEY: {"buy": {}},
    lf.DEALS_KEY: {"deals": [ab_sell_deal, ab_buy_deal]},
})
ab_tenant = lf._resolve_tenant(AB_TENANT_EMAIL)
assert ab_tenant is not None and ab_tenant["person_id"] == AB_TENANT_PID


class _FakeGetResponse:
    def __init__(self, status, body):
        self.status = status
        self._body = body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return json.dumps(self._body).encode()


def make_ab_urlopen(calls, get_body=None, get_fail=False, get_status=200,
                     status_put_status=200, link_put_status=200):
    """Records every call (method/url/data) into `calls`, in the exact
    order _handle_add_buyer issues them: PUT (status), then GET, then
    (maybe) a second PUT (person-linkage merge)."""
    put_count = {"n": 0}

    def _urlopen(req, timeout=15):
        method = req.get_method()
        data = json.loads(req.data.decode()) if req.data else None
        calls.append({"method": method, "url": req.full_url, "data": data})
        if method == "GET":
            if get_fail:
                raise lf.urllib.error.HTTPError(req.full_url, 502, "boom", {}, None)
            return _FakeGetResponse(get_status, get_body)
        put_count["n"] += 1
        status = status_put_status if put_count["n"] == 1 else link_put_status
        if status >= 400:
            raise lf.urllib.error.HTTPError(req.full_url, status, "boom", {}, None)
        return FakeHTTPResponse(status)
    return _urlopen


def ab_add_buyer_event(body_dict, cookies=None):
    return {"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
            "queryStringParameters": {"action": "add_buyer"}, "cookies": cookies or [],
            "body": json.dumps(body_dict)}


def ab_get_event(query, cookies=None):
    return {"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
            "queryStringParameters": query, "cookies": cookies or []}


# --- Happy path: buyer not yet linked, GET confirms a safe person_ids array
ab_calls = []
lf.urllib.request.urlopen = make_ab_urlopen(ab_calls, get_body={"deal": {"id": 9601, "person_ids": [AB_BUYER_PID]}})
ab_resp = lf.lambda_handler(ab_add_buyer_event({
    "key": ADMIN_KEY, "deal_id": "9601", "status_id": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": AB_TENANT_EMAIL,
}), None)
check("add_buyer happy path -> 200", ab_resp["statusCode"] == 200)
ab_data = json.loads(ab_resp["body"])
check("add_buyer happy path: link_status == 'linked'", ab_data.get("link_status") == "linked")
check("add_buyer happy path: exactly 3 Pipeline calls (status PUT, GET, link PUT)", len(ab_calls) == 3)
check("add_buyer happy path: call 1 is the Intro Status PUT",
      ab_calls[0]["method"] == "PUT"
      and ab_calls[0]["data"]["deal"]["custom_fields"][lf.INTRO_STATUS_FIELD] == lf.INTRO_STATUS_INTRODUCED_ID)
check("add_buyer happy path: call 2 is the live GET (no body)",
      ab_calls[1]["method"] == "GET" and ab_calls[1]["data"] is None)
check("add_buyer happy path: call 3 PUTs the MERGED array (existing buyer kept, tenant appended) "
      "-- never a bare [tenant_id]",
      ab_calls[2]["method"] == "PUT" and ab_calls[2]["data"]["deal"]["person_ids"] == [AB_BUYER_PID, AB_TENANT_PID])
check("add_buyer happy path: Dynamo status_override stored",
      fake_table_ab.updates and fake_table_ab.updates[-1]["ExpressionAttributeValues"].get(":so")
      == lf.INTRO_STATUS_INTRODUCED_ID)
check("add_buyer happy path: audit actor='admin'", fake_table_ab.puts and fake_table_ab.puts[-1].get("actor") == "admin")

# --- The row appears immediately on both surfaces via the Dynamo
# override even though deals.json's own snapshot STILL only lists the
# original buyer (AB_BUYER_PID), not the tenant -- exactly the hourly-
# sync-lag case _augment_with_dynamo_linked_deals exists to bridge.
# The company page's row shows the BUYER's own name (the page is
# already scoped to one company, see _buy_deal_row_cols_html's
# surface="company" branch) -- so "row exists at all" is checked via
# row_for's data-deal-id match, and "Bianca Buyer" confirms it's the
# right one.
page_company_ab = lf.render_company_page("Echo Co", "Admin", ab_tenant, AB_TENANT_EMAIL, "mydeals",
                                          key=ADMIN_KEY, view_as=AB_TENANT_EMAIL, edit_mode=True)
row_company_ab = row_for(page_company_ab, "9601")
check("newly-linked buyer's row appears on the company page immediately",
      row_company_ab is not None and "Bianca Buyer" in row_company_ab)
page_intros_ab = lf.render_intros_page("Sella AddBuyer", tenant=ab_tenant, tenant_email=AB_TENANT_EMAIL,
                                        key=ADMIN_KEY, view_as=AB_TENANT_EMAIL, edit_mode=True)
row_intros_ab = row_for(page_intros_ab, "9601")
check("newly-linked buyer's row appears on Active Intros immediately too",
      row_intros_ab is not None and "Echo Co" in row_intros_ab and "Bianca Buyer" in row_intros_ab)
check("Active Intros row carries a '+ Add buyer' trigger defaulting to this row's company",
      'data-company="Echo Co"' in page_intros_ab)

# --- Already linked: GET shows the tenant is already on the deal -> no
# redundant second PUT
ab_calls2 = []
lf.urllib.request.urlopen = make_ab_urlopen(
    ab_calls2, get_body={"deal": {"id": 9601, "person_ids": [AB_BUYER_PID, AB_TENANT_PID]}})
ab_resp2 = lf.lambda_handler(ab_add_buyer_event({
    "key": ADMIN_KEY, "deal_id": "9601", "status_id": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": AB_TENANT_EMAIL,
}), None)
check("add_buyer already-linked -> 200", ab_resp2["statusCode"] == 200)
check("add_buyer already-linked: link_status == 'already_linked'",
      json.loads(ab_resp2["body"]).get("link_status") == "already_linked")
check("add_buyer already-linked: only 2 Pipeline calls (status PUT + GET, no redundant merge PUT)",
      len(ab_calls2) == 2)

# --- GET fails outright: link write is SKIPPED (never guessed), status
# write still completes, Dynamo still records it, and the response
# tells the admin to link by hand instead of risking an unsafe write.
ab_calls3 = []
lf.urllib.request.urlopen = make_ab_urlopen(ab_calls3, get_fail=True)
fake_table_ab.updates.clear()
ab_resp3 = lf.lambda_handler(ab_add_buyer_event({
    "key": ADMIN_KEY, "deal_id": "9601", "status_id": 7207580,  # NDA Signed
    "tenant_email": AB_TENANT_EMAIL,
}), None)
check("add_buyer GET failure -> still 200 (link is best-effort, not fatal)", ab_resp3["statusCode"] == 200)
ab_data3 = json.loads(ab_resp3["body"])
check("add_buyer GET failure: link_status == 'skipped'", ab_data3.get("link_status") == "skipped")
check("add_buyer GET failure: link_message names the tenant instead of guessing a write",
      "Sella AddBuyer" in (ab_data3.get("link_message") or ""))
check("add_buyer GET failure: only 2 calls attempted (status PUT + failed GET, no link PUT at all)",
      len(ab_calls3) == 2)
check("add_buyer GET failure: Dynamo status_override is still written",
      fake_table_ab.updates and fake_table_ab.updates[-1]["ExpressionAttributeValues"].get(":so") == 7207580)

# --- GET succeeds but the shape is unrecognizable (neither person_ids
# nor people present) -- also skipped, same as an outright GET failure.
ab_calls4 = []
lf.urllib.request.urlopen = make_ab_urlopen(ab_calls4, get_body={"deal": {"id": 9601, "name": "no linkage field"}})
ab_resp4 = lf.lambda_handler(ab_add_buyer_event({
    "key": ADMIN_KEY, "deal_id": "9601", "status_id": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": AB_TENANT_EMAIL,
}), None)
check("add_buyer malformed GET shape: link_status == 'skipped' (never guesses a linkage array)",
      json.loads(ab_resp4["body"]).get("link_status") == "skipped")
check("add_buyer malformed GET shape: no merge PUT was ever attempted",
      len(ab_calls4) == 2 and ab_calls4[1]["method"] == "GET")

# --- The Intro Status PUT itself fails: abort everything, nothing else
# is even attempted, no Dynamo write.
ab_calls5 = []
lf.urllib.request.urlopen = make_ab_urlopen(ab_calls5, status_put_status=502)
fake_table_ab.updates.clear()
ab_resp5 = lf.lambda_handler(ab_add_buyer_event({
    "key": ADMIN_KEY, "deal_id": "9601", "status_id": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": AB_TENANT_EMAIL,
}), None)
check("add_buyer status PUT failure -> 502", ab_resp5["statusCode"] == 502)
check("add_buyer status PUT failure: only 1 call attempted (never reaches the GET)", len(ab_calls5) == 1)
check("add_buyer status PUT failure: no Dynamo write happens", len(fake_table_ab.updates) == 0)

# --- Status PUT succeeds and the GET confirms a safe array, but the
# merge PUT itself fails: this is a determinate failure (not a "can't
# tell" case), so it aborts too -- no Dynamo write, despite the first
# Pipeline write having already gone through.
ab_calls6 = []
lf.urllib.request.urlopen = make_ab_urlopen(
    ab_calls6, get_body={"deal": {"id": 9601, "person_ids": [AB_BUYER_PID]}}, link_put_status=502)
fake_table_ab.updates.clear()
ab_resp6 = lf.lambda_handler(ab_add_buyer_event({
    "key": ADMIN_KEY, "deal_id": "9601", "status_id": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": AB_TENANT_EMAIL,
}), None)
check("add_buyer merge-PUT failure (after a safe GET) -> 502", ab_resp6["statusCode"] == 502)
check("add_buyer merge-PUT failure: all 3 calls were attempted (status PUT, GET, failed link PUT)",
      len(ab_calls6) == 3)
check("add_buyer merge-PUT failure: no Dynamo write happens (abort, even though write 1 already succeeded)",
      len(fake_table_ab.updates) == 0)

# --- Admin-only, enforced server-side: no ADMIN_KEY at all, and a real
# tenant's own identity cookie -- neither authorizes this route (unlike
# ?action=update_intro, there is no tenant fallback here whatsoever).
ab_resp_noauth = lf.lambda_handler(ab_add_buyer_event({
    "deal_id": "9601", "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": AB_TENANT_EMAIL,
}), None)
check("add_buyer with no admin key -> 403", ab_resp_noauth["statusCode"] == 403)
ab_resp_tenant_cookie = lf.lambda_handler(ab_add_buyer_event({
    "deal_id": "9601", "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": AB_TENANT_EMAIL,
}, cookies=[tenant_cookie(AB_TENANT_EMAIL)]), None)
check("add_buyer with a real tenant cookie but no admin key -> still 403 (admin-only, no tenant path exists)",
      ab_resp_tenant_cookie["statusCode"] == 403)

# --- Input validation
ab_resp_bad_status = lf.lambda_handler(ab_add_buyer_event({
    "key": ADMIN_KEY, "deal_id": "9601", "status_id": 999999, "tenant_email": AB_TENANT_EMAIL,
}), None)
check("add_buyer with an invalid status_id -> 400", ab_resp_bad_status["statusCode"] == 400)
ab_resp_bad_tenant = lf.lambda_handler(ab_add_buyer_event({
    "key": ADMIN_KEY, "deal_id": "9601", "status_id": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": "nobody@nowhere.example.com",
}), None)
check("add_buyer with an unresolvable tenant_email -> 400", ab_resp_bad_tenant["statusCode"] == 400)

# --- ?lookup_company_buyers=<company>: the search box's candidate list
# (admin-only GET route)
ab_resp_lookup_co = lf.lambda_handler(ab_get_event({"lookup_company_buyers": "Echo Co", "key": ADMIN_KEY}), None)
check("lookup_company_buyers -> 200", ab_resp_lookup_co["statusCode"] == 200)
ab_lookup_co_data = json.loads(ab_resp_lookup_co["body"])
check("lookup_company_buyers finds the Buy-tagged Echo Co deal",
      any(d["id"] == "9601" for d in ab_lookup_co_data.get("deals", [])))
check("lookup_company_buyers reports the real buyer name (never the tenant's own id/array)",
      any(d.get("buyer_name") == "Bianca Buyer" for d in ab_lookup_co_data["deals"]))
ab_resp_lookup_co_noauth = lf.lambda_handler(ab_get_event({"lookup_company_buyers": "Echo Co"}), None)
check("lookup_company_buyers with no admin key -> 403", ab_resp_lookup_co_noauth["statusCode"] == 403)

# --- ?lookup_deal=<id>: the "paste deal id" flow, live-fetching a deal
# that ISN'T in the deals.json snapshot at all (the snapshot excludes
# won/lost/obsolete by design; this stands in for that case generally).
lf.urllib.request.urlopen = make_ab_urlopen([], get_body={"deal": {
    "id": 9999, "name": "Absent Deal", "company": {"name": "Echo Co"},
    "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(None), "person_ids": [AB_BUYER_PID],
}})
ab_resp_lookup_deal = lf.lambda_handler(ab_get_event({"lookup_deal": "9999", "key": ADMIN_KEY}), None)
check("lookup_deal (absent from the snapshot) -> 200", ab_resp_lookup_deal["statusCode"] == 200)
ab_lookup_deal_data = json.loads(ab_resp_lookup_deal["body"])
check("lookup_deal reports deal name/company/buyer/stage for a snapshot-absent deal",
      ab_lookup_deal_data.get("deal_name") == "Absent Deal"
      and ab_lookup_deal_data.get("company_name") == "Echo Co"
      and ab_lookup_deal_data.get("buyer_name") == "Bianca Buyer"
      and ab_lookup_deal_data.get("stage_name") == "MATCHED")
ab_resp_lookup_deal_noauth = lf.lambda_handler(ab_get_event({"lookup_deal": "9999"}), None)
check("lookup_deal with no admin key -> 403", ab_resp_lookup_deal_noauth["statusCode"] == 403)

# --- ?lookup_deal= on a Sell-side deal is rejected -- this picker is
# for Buy-side deals only.
lf.urllib.request.urlopen = make_ab_urlopen([], get_body={"deal": {
    "id": 9998, "name": "Sell Deal", "company": {"name": "Echo Co"}, "custom_fields": cf_sell(),
}})
ab_resp_lookup_sell = lf.lambda_handler(ab_get_event({"lookup_deal": "9998", "key": ADMIN_KEY}), None)
check("lookup_deal on a Sell-side deal -> 400", ab_resp_lookup_sell["statusCode"] == 400)


# ======================================================================
# SECTION: Buyer Demand tiles admin controls + "Introduce"
# (?action=introduce_buyer)
# ======================================================================
# Admin-only real names/controls on the Demand grid (server-enforced,
# not just UI-hidden); find-or-create a Buy-tagged deal (snapshot ->
# live person-deals scan, capped, with a hard abort on an inconclusive
# live lookup rather than risking a duplicate create), the same
# never-a-bare-array merge rule, and the Dynamo override that makes the
# row appear immediately.

IB_TENANT_EMAIL = "sella-ib@example.com"
IB_TENANT_PID = 601
IB_BUYER_PID = 701        # no snapshot deal for Foxtrot Co -- exercises live/create paths
IB_BUYER_SNAP_PID = 702   # already has a snapshot Buy deal for Foxtrot Co

ib_people = {"people": [
    {"id": IB_TENANT_PID, "full_name": "Sella Introduce", "email": IB_TENANT_EMAIL, "custom_fields": {}},
    {"id": IB_BUYER_PID, "first_name": "Ravi", "last_name": "Buyer", "full_name": "Ravi Buyer",
     "email": "ravi@buyerfirm.com", "company_name": "Ravi Capital", "custom_fields": {}},
    {"id": IB_BUYER_SNAP_PID, "first_name": "Sana", "last_name": "Snapshot", "full_name": "Sana Snapshot",
     "email": "sana@snapcap.com", "company_name": "Snap Capital", "custom_fields": {}},
]}
ib_sell_deal = {"id": 9700, "name": "IB Sell Deal", "company": {"name": "Foxtrot Co"},
                "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                "people": [{"id": IB_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
ib_buy_deal_snapshot = {"id": 9701, "name": "IB Snapshot Buy Deal", "company": {"name": "Foxtrot Co"},
                         "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(None),
                         "people": [{"id": IB_BUYER_SNAP_PID}], "updated_at": "2026-08-01T00:00:00Z"}
ib_interest = {"buy": {"Foxtrot Co": [IB_BUYER_PID, IB_BUYER_SNAP_PID]}}
fake_s3_ib, fake_table_ib = use_fixture({
    lf.PEOPLE_KEY: ib_people, lf.INTEREST_KEY: ib_interest,
    lf.DEALS_KEY: {"deals": [ib_sell_deal, ib_buy_deal_snapshot]},
})
ib_tenant = lf._resolve_tenant(IB_TENANT_EMAIL)
assert ib_tenant is not None and ib_tenant["person_id"] == IB_TENANT_PID


def make_ib_urlopen(calls, person=None, person_fail=False, deals=None, deals_fail=None,
                     status_put_status=200, link_put_status=200,
                     create_status=200, create_body=None, create_fail=False):
    """Dispatches on (method, url) rather than call order, since
    _find_existing_buy_deal_for_person_company's own scan can issue a
    variable number of calls before _handle_introduce_buyer's write
    sequence even starts."""
    deals = deals or {}
    deals_fail = deals_fail or set()

    def _urlopen(req, timeout=15):
        method = req.get_method()
        url = req.full_url
        data = json.loads(req.data.decode()) if req.data else None
        calls.append({"method": method, "url": url, "data": data})
        if method == "GET" and "/people/" in url:
            if person_fail:
                raise lf.urllib.error.HTTPError(url, 502, "boom", {}, None)
            return _FakeGetResponse(200, {"person": person} if person is not None else {})
        if method == "POST" and "/deals.json" in url:
            if create_fail:
                raise lf.urllib.error.HTTPError(url, create_status, "boom", {}, None)
            return _FakeGetResponse(create_status, {"deal": create_body} if create_body else {})
        if method == "GET" and "/deals/" in url:
            m = re.search(r"/deals/(\d+)\.json", url)
            did = m.group(1) if m else None
            if did in deals_fail:
                raise lf.urllib.error.HTTPError(url, 502, "boom", {}, None)
            d = deals.get(did)
            if d is None:
                raise lf.urllib.error.HTTPError(url, 404, "not found", {}, None)
            return _FakeGetResponse(200, {"deal": d})
        if method == "PUT" and "/deals/" in url:
            is_status_put = bool(data and lf.INTRO_STATUS_FIELD in (data.get("deal") or {}).get("custom_fields", {}))
            status = status_put_status if is_status_put else link_put_status
            if status >= 400:
                raise lf.urllib.error.HTTPError(url, status, "boom", {}, None)
            return FakeHTTPResponse(status)
        raise AssertionError(f"unexpected call: {method} {url}")
    return _urlopen


def ib_event(body_dict, cookies=None):
    return {"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
            "queryStringParameters": {"action": "introduce_buyer"}, "cookies": cookies or [],
            "body": json.dumps(body_dict)}


# --- Rendering: a real tenant NEVER sees a buyer's name/id/controls on
# the Demand grid, admin key or not -- the anonymized tile is unchanged.
# edit_mode is the ONLY thing that governs this admin-only content
# anywhere in render_company_page -- these calls are shaped exactly the
# way lambda_handler itself would actually compute edit_mode for each
# scenario (edit_mode = is_admin_key and (not view_as or &edit=1)), so
# a passing test here really does say something about the real route.
page_tenant_view = lf.render_company_page("Foxtrot Co", "Sella Introduce", ib_tenant, IB_TENANT_EMAIL, "mydeals",
                                           key=None, view_as=None, edit_mode=False)
check("tenant view: no real buyer name leaks onto the Demand grid",
      "Ravi Buyer" not in page_tenant_view and "Sana Snapshot" not in page_tenant_view)
# (checked via the actual tag's class="..." attribute, not a bare
# substring -- "intro-buyer-btn" alone also appears in the page's own
# <style> block's ".intro-buyer-btn {" selector, which is always
# present regardless of whether any button renders)
check("tenant view: no Introduce button/controls at all", 'class="intro-buyer-btn"' not in page_tenant_view
      and 'class="intro-status-select"' not in page_tenant_view)
check("tenant view: anonymized 'Buyer ' code tiles still render", "Buyer " in page_tenant_view)

# --- Admin, no &view_as: edit_mode is True here in the real app (view_as
# empty -> "not view_as" is True), so real names show (admin always sees
# the real thing), but NO Introduce controls -- there's no tenant yet to
# link to.
page_admin_noview = lf.render_company_page("Foxtrot Co", "Admin", None, "admin", "mydeals",
                                            key=ADMIN_KEY, view_as=None, edit_mode=True)
check("admin, no &view_as: real buyer names ARE shown", "Ravi Buyer" in page_admin_noview
      and "Sana Snapshot" in page_admin_noview)
check("admin, no &view_as: still no Introduce controls (nothing to link the buyer to)",
      'class="intro-buyer-btn"' not in page_admin_noview)

# --- VIEW_AS CONTRACT, bug fix: admin + BARE &view_as (no &edit=1) --
# edit_mode is False here (see lambda_handler's own formula) -- MUST
# render exactly what that tenant sees: no real buyer name anywhere,
# no Introduce button, no status dropdown. This used to leak all three
# because the Demand-tiles admin branch keyed off the bare admin-key
# flag instead of edit_mode; regression-locked here.
page_admin_bare_view_as = lf.render_company_page("Foxtrot Co", "Admin", ib_tenant, IB_TENANT_EMAIL, "mydeals",
                                                  key=ADMIN_KEY, view_as=IB_TENANT_EMAIL, edit_mode=False)
check("admin + bare &view_as (no &edit=1): NO real buyer name anywhere on the page",
      "Ravi Buyer" not in page_admin_bare_view_as and "Sana Snapshot" not in page_admin_bare_view_as)
check("admin + bare &view_as: NO Introduce button/status-select markup at all",
      'class="intro-buyer-btn"' not in page_admin_bare_view_as
      and 'class="intro-status-select"' not in page_admin_bare_view_as)
check("admin + bare &view_as: anonymized 'Buyer ' code tiles render instead, just like the tenant's own view",
      "Buyer " in page_admin_bare_view_as)

# --- Admin WITH &view_as AND &edit=1: edit_mode is True -- real names
# AND working Introduce controls, each carrying the right
# buyer/company/tenant on its own button.
page_admin_view = lf.render_company_page("Foxtrot Co", "Admin", ib_tenant, IB_TENANT_EMAIL, "mydeals",
                                          key=ADMIN_KEY, view_as=IB_TENANT_EMAIL, edit_mode=True)
check("admin + &view_as + &edit=1: real buyer name shown", "Ravi Buyer" in page_admin_view)
check("admin + &view_as + &edit=1: Introduce button present, keyed to the right buyer/company/tenant",
      f'data-person-id="{IB_BUYER_PID}"' in page_admin_view
      and 'data-company="Foxtrot Co"' in page_admin_view
      and f'data-tenant-email="{IB_TENANT_EMAIL}"' in page_admin_view)
check("admin + &view_as + &edit=1: status dropdown defaults to Introduced (7207579)",
      f'<option value="{lf.INTRO_STATUS_INTRODUCED_ID}" selected>' in page_admin_view)

# --- Admin-only, enforced server-side: no ADMIN_KEY, and a real
# tenant's own cookie -- neither authorizes this route.
ib_resp_noauth = lf.lambda_handler(ib_event({
    "person_id": IB_BUYER_PID, "company": "Foxtrot Co", "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce_buyer with no admin key -> 403", ib_resp_noauth["statusCode"] == 403)
ib_resp_tenant_cookie = lf.lambda_handler(ib_event({
    "person_id": IB_BUYER_PID, "company": "Foxtrot Co", "tenant_email": IB_TENANT_EMAIL,
}, cookies=[tenant_cookie(IB_TENANT_EMAIL)]), None)
check("introduce_buyer with a real tenant cookie but no admin key -> still 403", ib_resp_tenant_cookie["statusCode"] == 403)

# --- Found via the SNAPSHOT (buyer already has a Buy-tagged deal for
# this company on file) -- no live Pipeline lookup needed at all.
ib_calls1 = []
lf.urllib.request.urlopen = make_ib_urlopen(
    ib_calls1, deals={"9701": {"id": 9701, "person_ids": [IB_BUYER_SNAP_PID]}})
ib_resp1 = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_SNAP_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce (snapshot match) -> 200", ib_resp1["statusCode"] == 200)
ib_data1 = json.loads(ib_resp1["body"])
check("introduce (snapshot match): lookup_used == 'snapshot', created == False",
      ib_data1.get("lookup_used") == "snapshot" and ib_data1.get("created") is False)
check("introduce (snapshot match): no /people/ call was ever made (found before the live path)",
      not any("/people/" in c["url"] for c in ib_calls1))
check("introduce (snapshot match): status PUT, then GET, then the merged-array PUT (buyer kept, tenant appended)",
      len(ib_calls1) == 3 and ib_calls1[0]["method"] == "PUT" and ib_calls1[1]["method"] == "GET"
      and ib_calls1[2]["method"] == "PUT"
      and ib_calls1[2]["data"]["deal"]["person_ids"] == [IB_BUYER_SNAP_PID, IB_TENANT_PID])
check("introduce (snapshot match): Dynamo status_override stored for deal 9701",
      fake_table_ib.updates and fake_table_ib.updates[-1]["Key"]["sk"] == "intro#9701")

row_after_snapshot = row_for(
    lf.render_company_page("Foxtrot Co", "Admin", ib_tenant, IB_TENANT_EMAIL, "mydeals",
                            key=ADMIN_KEY, view_as=IB_TENANT_EMAIL, edit_mode=True),
    "9701")
check("introduced buyer's row appears in the Buyers section immediately", row_after_snapshot is not None)

# --- Not in the snapshot, but a LIVE scan of the buyer's own deals
# finds a match (a terminal-stage deal the snapshot excludes by
# design).
ib_calls2 = []
lf.urllib.request.urlopen = make_ib_urlopen(
    ib_calls2,
    person={"id": IB_BUYER_PID, "deal_ids": [5001, 5002]},
    deals={
        "5001": {"id": 5001, "company": {"name": "Some Other Co"},
                  "custom_fields": {lf.DEAL_SIDE_FIELD: lf.DEAL_SIDE_BUY_ID}},
        "5002": {"id": 5002, "company": {"name": "Foxtrot Co"}, "deal_stage": {"id": 111802},  # Won -- terminal
                  "custom_fields": {lf.DEAL_SIDE_FIELD: lf.DEAL_SIDE_BUY_ID}, "person_ids": [IB_BUYER_PID]},
    })
ib_resp2 = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_CLOSED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce (live scan finds a terminal-stage match) -> 200", ib_resp2["statusCode"] == 200)
ib_data2 = json.loads(ib_resp2["body"])
check("introduce (live match): lookup_used == 'live', created == False, deal_id == 5002",
      ib_data2.get("lookup_used") == "live" and ib_data2.get("created") is False
      and ib_data2.get("deal_id") == "5002")
check("introduce (live match): reported which lookup was used, and it checked BOTH candidates before matching 5002",
      any("/people/" in c["url"] for c in ib_calls2)
      and any("/deals/5001.json" in c["url"] for c in ib_calls2)
      and any("/deals/5002.json" in c["url"] for c in ib_calls2))

# --- Not found anywhere (live scan completes, no match) -> CREATE a
# brand-new Buy-tagged deal, Matched stage, linked to both buyer and
# tenant, chosen status set on creation.
ib_calls3 = []
lf.urllib.request.urlopen = make_ib_urlopen(
    ib_calls3, person={"id": IB_BUYER_PID, "deal_ids": []},
    create_status=201, create_body={"id": 9800, "name": "created"})
ib_resp3 = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce (nothing found) -> 200", ib_resp3["statusCode"] == 200)
ib_data3 = json.loads(ib_resp3["body"])
check("introduce (nothing found): lookup_used == 'live', created == True, deal_id == '9800'",
      ib_data3.get("lookup_used") == "live" and ib_data3.get("created") is True
      and ib_data3.get("deal_id") == "9800")
create_call = next(c for c in ib_calls3 if c["method"] == "POST")
create_payload = create_call["data"]["deal"]
check("introduce create: Matched stage, Buy side tag, chosen status, company_name (no companies.json on file)",
      create_payload["deal_stage_id"] == lf.STAGE_MATCHED
      and create_payload["custom_fields"][lf.DEAL_SIDE_FIELD] == [lf.DEAL_SIDE_BUY_ID]
      and create_payload["custom_fields"][lf.INTRO_STATUS_FIELD] == lf.INTRO_STATUS_INTRODUCED_ID
      and create_payload["company_name"] == "Foxtrot Co" and "company_id" not in create_payload)
check("introduce create: linked to BOTH buyer and tenant, buyer as primary contact",
      create_payload["person_ids"] == [IB_BUYER_PID, IB_TENANT_PID]
      and create_payload["primary_contact_id"] == IB_BUYER_PID)
check("introduce create: Dynamo status_override stored under the new deal id",
      fake_table_ib.updates and fake_table_ib.updates[-1]["Key"]["sk"] == "intro#9800")

# --- company_id preferred over company_name when companies.json has a
# match for this company (per Chad's instruction).
fake_s3_ib.objs[lf.COMPANIES_KEY] = {"companies": [{"id": 4242, "name": "Foxtrot Co"}]}
ib_calls3b = []
lf.urllib.request.urlopen = make_ib_urlopen(
    ib_calls3b, person={"id": IB_BUYER_PID, "deal_ids": []},
    create_status=201, create_body={"id": 9801, "name": "created2"})
lf._req_cache_reset()
lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
create_call_b = next(c for c in ib_calls3b if c["method"] == "POST")
check("introduce create: company_id used instead of company_name once companies.json has a match",
      create_call_b["data"]["deal"].get("company_id") == 4242
      and "company_name" not in create_call_b["data"]["deal"])
del fake_s3_ib.objs[lf.COMPANIES_KEY]

# --- Too many candidate deal ids on the buyer's own record -> live
# scan skipped entirely, falls back to create, and says why.
ib_calls4 = []
lf.urllib.request.urlopen = make_ib_urlopen(
    ib_calls4, person={"id": IB_BUYER_PID, "deal_ids": list(range(50))},
    create_status=201, create_body={"id": 9802, "name": "created3"})
ib_resp4 = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
ib_data4 = json.loads(ib_resp4["body"])
check("introduce (too many candidates): lookup_used == 'live-skipped', still creates, and explains why",
      ib_data4.get("lookup_used") == "live-skipped" and ib_data4.get("created") is True
      and "too many" in (ib_data4.get("note") or ""))
check("introduce (too many candidates): no individual /deals/<id> GETs were attempted at all",
      not any(c["method"] == "GET" and "/deals/" in c["url"] for c in ib_calls4))

# --- The live PERSON lookup itself fails: genuinely unknown whether a
# deal already exists, so this aborts rather than risking a duplicate
# create.
ib_calls5 = []
lf.urllib.request.urlopen = make_ib_urlopen(ib_calls5, person_fail=True)
fake_table_ib.updates.clear()
ib_resp5 = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce (live person lookup fails) -> 502, never guesses 'not found'", ib_resp5["statusCode"] == 502)
check("introduce (live person lookup fails): no deal-create or Dynamo write was attempted",
      not any(c["method"] == "POST" for c in ib_calls5) and len(fake_table_ib.updates) == 0)

# --- Found (snapshot), but the GET before the person-linkage merge
# fails -> abort, no Dynamo write, even though the status PUT already
# succeeded.
ib_calls6 = []
lf.urllib.request.urlopen = make_ib_urlopen(ib_calls6, deals_fail={"9701"})
fake_table_ib.updates.clear()
ib_resp6 = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_SNAP_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce (snapshot match, merge GET fails) -> 502", ib_resp6["statusCode"] == 502)
check("introduce (snapshot match, merge GET fails): no Dynamo write (abort)", len(fake_table_ib.updates) == 0)

# --- Found (snapshot), GET succeeds but the shape is unrecognizable
# (neither person_ids nor people) -> abort (no "link manually" skip on
# this route, unlike add_buyer).
ib_calls7 = []
lf.urllib.request.urlopen = make_ib_urlopen(ib_calls7, deals={"9701": {"id": 9701, "name": "no linkage field"}})
fake_table_ib.updates.clear()
ib_resp7 = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_SNAP_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce (snapshot match, unsafe GET shape) -> 502, no silent skip on this route",
      ib_resp7["statusCode"] == 502)
check("introduce (snapshot match, unsafe GET shape): no Dynamo write", len(fake_table_ib.updates) == 0)

# --- Found (snapshot), tenant already linked -> no redundant merge PUT.
ib_calls8 = []
lf.urllib.request.urlopen = make_ib_urlopen(
    ib_calls8, deals={"9701": {"id": 9701, "person_ids": [IB_BUYER_SNAP_PID, IB_TENANT_PID]}})
ib_resp8 = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_SNAP_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce (already linked): only status PUT + GET, no redundant merge PUT",
      ib_resp8["statusCode"] == 200 and len(ib_calls8) == 2)

# --- The Intro Status PUT itself fails on a found deal -> abort
# everything, no GET/merge attempted, no Dynamo write.
ib_calls9 = []
lf.urllib.request.urlopen = make_ib_urlopen(ib_calls9, status_put_status=502)
fake_table_ib.updates.clear()
ib_resp9 = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_SNAP_PID, "company": "Foxtrot Co",
    "status_id": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce (status PUT fails on a found deal) -> 502", ib_resp9["statusCode"] == 502)
check("introduce (status PUT fails): only 1 call attempted (never reaches the merge GET)", len(ib_calls9) == 1)
check("introduce (status PUT fails): no Dynamo write", len(fake_table_ib.updates) == 0)

# --- No status_id in the request -> defaults to Introduced, per
# instruction ("default Introduced 7207579").
ib_calls10 = []
lf.urllib.request.urlopen = make_ib_urlopen(
    ib_calls10, deals={"9701": {"id": 9701, "person_ids": [IB_BUYER_SNAP_PID]}})
lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_SNAP_PID, "company": "Foxtrot Co", "tenant_email": IB_TENANT_EMAIL,
}), None)
status_put_call = next(c for c in ib_calls10 if c["method"] == "PUT"
                        and lf.INTRO_STATUS_FIELD in c["data"]["deal"].get("custom_fields", {}))
check("introduce with no status_id in the request defaults to Introduced",
      status_put_call["data"]["deal"]["custom_fields"][lf.INTRO_STATUS_FIELD] == lf.INTRO_STATUS_INTRODUCED_ID)

# --- Input validation
ib_resp_bad_person = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": "not-an-int", "company": "Foxtrot Co", "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce with a non-integer person_id -> 400", ib_resp_bad_person["statusCode"] == 400)
ib_resp_no_company = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_PID, "company": "", "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce with an empty company -> 400", ib_resp_no_company["statusCode"] == 400)
ib_resp_bad_status = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_PID, "company": "Foxtrot Co", "status_id": 999999,
    "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce with an invalid status_id -> 400", ib_resp_bad_status["statusCode"] == 400)
ib_resp_bad_tenant = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": IB_BUYER_PID, "company": "Foxtrot Co",
    "tenant_email": "nobody@nowhere.example.com",
}), None)
check("introduce with an unresolvable tenant_email -> 400", ib_resp_bad_tenant["statusCode"] == 400)
ib_resp_bad_buyer = lf.lambda_handler(ib_event({
    "key": ADMIN_KEY, "person_id": 999999999, "company": "Foxtrot Co", "tenant_email": IB_TENANT_EMAIL,
}), None)
check("introduce with a person_id matching no real person -> 400", ib_resp_bad_buyer["statusCode"] == 400)


# ======================================================================
# SECTION: Manual intros (Dynamo-only, ?action=manual_intro) + the
# company page's "Add buyer" box below Buyer Demand
# ======================================================================
# NO Pipeline call of any kind on this route. Manual rows resolve name/
# firm/tier/ticket range/contact/photo from the people snapshot exactly
# like deal-derived rows, follow the same disclosure rule (Introduced-
# or-later discloses, Matched stays anonymized), route Passed/Withdrawn
# to Closed out and Closed to a positive closed row, carry a "manual"
# tag, are admin-only to create/edit, and are suppressed once a real
# deal-derived intro covers the same tenant+company+buyer.

MI_TENANT_EMAIL = "elana@tworoads.vc"
MI_TENANT_PID = 801
MI_BUYER_PID = 1277391706   # Chase Fraser -- the literal instruction test case
MI_BUYER2_PID = 802         # disclosure (Matched) test
MI_BUYER3_PID = 803         # suppression test (already has a real deal)
MI_COMPANY = "Panthalassa"

mi_people = {"people": [
    {"id": MI_TENANT_PID, "full_name": "Elana Founder", "email": MI_TENANT_EMAIL, "custom_fields": {}},
    {"id": MI_BUYER_PID, "first_name": "Chase", "last_name": "Fraser", "full_name": "Chase Fraser",
     "email": "chase@example.com", "company_name": "Fraser Capital", "custom_fields": {}},
    {"id": MI_BUYER2_PID, "first_name": "Dana", "last_name": "Second", "full_name": "Dana Second",
     "email": "dana@example.com", "company_name": "Second Capital", "custom_fields": {}},
    {"id": MI_BUYER3_PID, "first_name": "Wren", "last_name": "Third", "full_name": "Wren Third",
     "email": "wren@example.com", "company_name": "Third Capital", "custom_fields": {}},
]}
mi_sell_deal = {"id": 9900, "name": "MI Sell Deal", "company": {"name": MI_COMPANY},
                "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                "people": [{"id": MI_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
mi_real_buy_deal = {"id": 9901, "name": "MI Real Buy Deal", "company": {"name": MI_COMPANY},
                     "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(lf.INTRO_STATUS_INTRODUCED_ID),
                     "people": [{"id": MI_TENANT_PID}, {"id": MI_BUYER3_PID}], "updated_at": "2026-08-01T00:00:00Z"}
fake_s3_mi, fake_table_mi = use_fixture({
    lf.PEOPLE_KEY: mi_people, lf.INTEREST_KEY: {"buy": {}},
    lf.DEALS_KEY: {"deals": [mi_sell_deal, mi_real_buy_deal]},
})
mi_tenant = lf._resolve_tenant(MI_TENANT_EMAIL)
assert mi_tenant is not None and mi_tenant["person_id"] == MI_TENANT_PID


def mi_event(body_dict, cookies=None):
    return {"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
            "queryStringParameters": {"action": "manual_intro"}, "cookies": cookies or [],
            "body": json.dumps(body_dict)}


# --- Admin-only, enforced server-side -- no tenant write path exists
# for manual intros at all.
mi_resp_noauth = lf.lambda_handler(mi_event({
    "company": MI_COMPANY, "person_id": MI_BUYER_PID, "status": lf.INTRO_STATUS_CLOSED_ID,
    "tenant_email": MI_TENANT_EMAIL,
}), None)
check("manual_intro with no admin key -> 403", mi_resp_noauth["statusCode"] == 403)
mi_resp_tenant_cookie = lf.lambda_handler(mi_event({
    "company": MI_COMPANY, "person_id": MI_BUYER_PID, "status": lf.INTRO_STATUS_CLOSED_ID,
    "tenant_email": MI_TENANT_EMAIL,
}, cookies=[tenant_cookie(MI_TENANT_EMAIL)]), None)
check("manual_intro with a real tenant cookie but no admin key -> still 403 (no tenant path exists)",
      mi_resp_tenant_cookie["statusCode"] == 403)

# --- THE literal instruction test case: Chase Fraser (1277391706) on
# Panthalassa for elana@tworoads.vc, status Closed -> must render
# NAMED in her Buyers section.
mi_resp_create = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER_PID,
    "status": lf.INTRO_STATUS_CLOSED_ID, "note": "Wired via SPV", "tenant_email": MI_TENANT_EMAIL,
}), None)
check("manual_intro create (Chase Fraser / Panthalassa / Closed) -> 200", mi_resp_create["statusCode"] == 200)
mi_create_data = json.loads(mi_resp_create["body"])
check("manual_intro create: created == True", mi_create_data.get("created") is True)
mi_sk = f"manual-intro#{MI_COMPANY}#{MI_BUYER_PID}"
check("manual_intro create: Dynamo item written under the right tenant/sk",
      any(it.get("sk") == mi_sk and it.get("tenant") == MI_TENANT_EMAIL for it in fake_table_mi.items))
mi_item = next(it for it in fake_table_mi.items if it.get("sk") == mi_sk)
check("manual_intro create: attributes match (person_id/company/status/note/created_by/created_at/updated_at)",
      mi_item.get("status") == lf.INTRO_STATUS_CLOSED_ID and mi_item.get("note") == "Wired via SPV"
      and mi_item.get("created_by") == "admin" and mi_item.get("created_at") is not None
      and mi_item.get("updated_at") is not None and mi_item.get("person_id") == MI_BUYER_PID
      and mi_item.get("company") == MI_COMPANY)
check("manual_intro create: audit item appended",
      any(it and it.get("actor") == "admin" and str(it.get("sk", "")).startswith(f"audit#{mi_sk}#")
          for it in fake_table_mi.puts))

page_company_mi = lf.render_company_page(MI_COMPANY, "Admin", mi_tenant, MI_TENANT_EMAIL, "mydeals",
                                          key=ADMIN_KEY, view_as=MI_TENANT_EMAIL, edit_mode=True)
check("Chase Fraser renders NAMED in the Buyers section (Closed -> disclosed, positive closed row)",
      "Chase Fraser" in page_company_mi)
co_section_mi = page_company_mi[page_company_mi.find("closed-out-section"):]
check("...inside the Closed out section specifically (Closed routes there per instruction)",
      "closed-out-section" in page_company_mi and "Chase Fraser" in co_section_mi)
check("...styled as a POSITIVE closed row (solid-green 'Won' chip), not gray Passed/Withdrawn styling",
      '<span class="status-chip won">Won</span>' in page_company_mi)
check("...carries the 'manual' tag distinguishing it from a CRM-derived row",
      'class="manual-tag"' in page_company_mi)

page_intros_mi = lf.render_intros_page("Elana Founder", tenant=mi_tenant, tenant_email=MI_TENANT_EMAIL,
                                        key=ADMIN_KEY, view_as=MI_TENANT_EMAIL, edit_mode=True)
check("Chase Fraser also renders named on Active Intros", "Chase Fraser" in page_intros_mi)

# --- Tenant (read-only, no admin key) sees the rendered row too since
# it's Closed (disclosed) -- but gets no create/edit control at all.
MI_BUYER4_PID = 804  # a LIVE (non-closed-out) manual intro, for the disabled-control check below
mi_people["people"].append({"id": MI_BUYER4_PID, "first_name": "Four", "last_name": "Buyer",
                             "full_name": "Four Buyer", "email": "four@example.com",
                             "company_name": "Fourth Capital", "custom_fields": {}})
lf._task_rebuild_slim()  # requests read the slim index; rebuild it out of band, as production does
lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER4_PID, "status": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": MI_TENANT_EMAIL,
}), None)

page_company_mi_tenant = lf.render_company_page(MI_COMPANY, "Elana Founder", mi_tenant, MI_TENANT_EMAIL, "mydeals",
                                                 key=None, view_as=None, edit_mode=False)
check("tenant view: Chase Fraser still renders named (Closed discloses to the tenant too)",
      "Chase Fraser" in page_company_mi_tenant)
check("tenant view: Four Buyer (a live, non-closed-out manual intro) also renders named",
      "Four Buyer" in page_company_mi_tenant)
check("tenant view: its status control renders but DISABLED (read-only)",
      'class="mi-status"' in page_company_mi_tenant and " disabled>" in page_company_mi_tenant)
check("tenant view: note renders as plain text, never an editable textarea",
      'class="mi-note"' not in page_company_mi_tenant)
check("tenant view: no 'Add buyer' create box at all", 'class="manual-intro-box"' not in page_company_mi_tenant)

# --- Disclosure: a manual intro left at Matched renders ANONYMIZED,
# not named -- checked via a non-edit-mode render (tenant/preview),
# where routing unambiguously sends a Matched row through the
# always-anonymized pending-row path.
lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER2_PID, "status": 7207578,  # Matched
    "tenant_email": MI_TENANT_EMAIL,
}), None)
page_company_matched = lf.render_company_page(MI_COMPANY, "Elana Founder", mi_tenant, MI_TENANT_EMAIL, "mydeals",
                                               key=None, view_as=None, edit_mode=False)
check("a manual intro left at Matched renders anonymized (identity shows only Introduced-or-later)",
      "Dana Second" not in page_company_matched)

# --- Exit routing: Passed/Withdrawn go to Closed out too, but styled
# gray (not the green Closed chip) -- and per the SAME simple
# disclosure rule ("not Matched" discloses), a manual row set directly
# to Passed IS named, unlike a real deal's stricter milestone-gated
# exit disclosure.
lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER2_PID, "status": lf.INTRO_STATUS_PASSED_ID,
    "tenant_email": MI_TENANT_EMAIL,
}), None)
page_company_passed = lf.render_company_page(MI_COMPANY, "Admin", mi_tenant, MI_TENANT_EMAIL, "mydeals",
                                              key=ADMIN_KEY, view_as=MI_TENANT_EMAIL, edit_mode=True)
co_section_passed = page_company_passed[page_company_passed.find("closed-out-section"):]
check("a manual intro set to Passed routes to Closed out and is named there (not the green Closed chip)",
      "Dana Second" in co_section_passed
      and '<span class="status-chip closed">Closed</span>' not in
          co_section_passed[co_section_passed.find("Dana Second"):co_section_passed.find("Dana Second") + 400])

# --- Inline edit: .mi-status / .mi-note controls write back to the
# SAME Dynamo item (company+person_id, no deal_id involved at all).
mi_resp_edit_status = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER_PID, "status": 7207583,  # Wired
    "tenant_email": MI_TENANT_EMAIL,
}), None)
check("inline status edit -> 200, created == False (existing item updated, not re-created)",
      mi_resp_edit_status["statusCode"] == 200 and json.loads(mi_resp_edit_status["body"]).get("created") is False)
mi_item_after_status_edit = next(it for it in fake_table_mi.items if it.get("sk") == mi_sk)
check("inline status edit: status updated, note UNTOUCHED (partial update, single field)",
      mi_item_after_status_edit.get("status") == 7207583 and mi_item_after_status_edit.get("note") == "Wired via SPV")

mi_resp_edit_note = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER_PID, "note": "Updated note text",
    "tenant_email": MI_TENANT_EMAIL,
}), None)
check("inline note edit -> 200", mi_resp_edit_note["statusCode"] == 200)
mi_item_after_note_edit = next(it for it in fake_table_mi.items if it.get("sk") == mi_sk)
check("inline note edit: note updated, status UNTOUCHED",
      mi_item_after_note_edit.get("note") == "Updated note text" and mi_item_after_note_edit.get("status") == 7207583)

# --- Suppression: a manual intro for a buyer who ALREADY has a real
# deal-derived intro for this tenant+company is never rendered -- the
# real row wins outright.
lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER3_PID, "status": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": MI_TENANT_EMAIL,
}), None)
page_company_suppress = lf.render_company_page(MI_COMPANY, "Admin", mi_tenant, MI_TENANT_EMAIL, "mydeals",
                                                key=ADMIN_KEY, view_as=MI_TENANT_EMAIL, edit_mode=True)
check("Wren Third (real deal + a manual duplicate) appears exactly once, not twice",
      page_company_suppress.count("Wren Third") == 1)
wren_row = page_company_suppress[max(page_company_suppress.find("Wren Third") - 400, 0):
                                  page_company_suppress.find("Wren Third") + 100]
check("...and that one row is the REAL deal-derived row, not the manual one (no 'manual' tag on it)",
      'class="manual-tag"' not in wren_row)

# --- The company page's "Add buyer" box itself: rendered admin-only,
# directly below the Demand tiles, and creates via the same write path.
check("'Add buyer' box renders below Buyer Demand for admin+&view_as (edit_mode)",
      'class="manual-intro-box"' in page_company_mi
      and page_company_mi.find('class="manual-intro-box"') > page_company_mi.find('id="demand"'))
page_company_admin_noview_mi = lf.render_company_page(MI_COMPANY, "Admin", None, "admin", "mydeals",
                                                       key=ADMIN_KEY, view_as=None, edit_mode=True)
check("'Add buyer' box does NOT render for admin without &view_as (no tenant to attach to)",
      'class="manual-intro-box"' not in page_company_admin_noview_mi)

# --- Input validation
mi_resp_no_company = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "person_id": MI_BUYER_PID, "status": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": MI_TENANT_EMAIL,
}), None)
check("manual_intro with no company -> 400", mi_resp_no_company["statusCode"] == 400)
mi_resp_bad_person = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": "abc", "status": lf.INTRO_STATUS_INTRODUCED_ID,
    "tenant_email": MI_TENANT_EMAIL,
}), None)
check("manual_intro with a non-integer person_id -> 400", mi_resp_bad_person["statusCode"] == 400)
mi_resp_bad_status = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER_PID, "status": 999999,
    "tenant_email": MI_TENANT_EMAIL,
}), None)
check("manual_intro with an invalid status -> 400", mi_resp_bad_status["statusCode"] == 400)
mi_resp_bad_tenant = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER_PID,
    "status": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": "nobody@nowhere.example.com",
}), None)
check("manual_intro with an unresolvable tenant_email -> 400", mi_resp_bad_tenant["statusCode"] == 400)
mi_resp_nothing = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER_PID, "tenant_email": MI_TENANT_EMAIL,
}), None)
check("manual_intro with neither status nor note -> 400 ('nothing to update')", mi_resp_nothing["statusCode"] == 400)
mi_resp_long_note = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER_PID, "note": "x" * 2001,
    "tenant_email": MI_TENANT_EMAIL,
}), None)
check("manual_intro with a note over MAX_INTRO_TEXT_LEN -> 400", mi_resp_long_note["statusCode"] == 400)

# --- Ordinary Pipeline-write regression guard: this whole feature must
# never make a Pipeline API call, under any of the scenarios above.
lf.urllib.request.urlopen = lambda *a, **k: (_ for _ in ()).throw(
    AssertionError("manual_intro must never call Pipeline"))
mi_resp_no_pipeline = lf.lambda_handler(mi_event({
    "key": ADMIN_KEY, "company": MI_COMPANY, "person_id": MI_BUYER_PID,
    "status": lf.INTRO_STATUS_INTRODUCED_ID, "tenant_email": MI_TENANT_EMAIL,
}), None)
check("manual_intro write makes no Pipeline call at all", mi_resp_no_pipeline["statusCode"] == 200)


# ======================================================================
# SECTION: Layout fix -- company page Buyers table column widths
# ======================================================================
# The Buyer name column (rich content: name+link, email/phone, country/
# website/LinkedIn) used to get only 13% while Company (the buyer's own,
# usually-short firm name) got 24% -- backwards versus what each column
# actually holds, and the root cause of the buyer cell's contact line
# visually overlapping the Company column at typical desktop widths.
# Rebalanced to 22%/15%, plus overflow-wrap as a second line of defense
# for any still-unbreakable long token (a long email/URL).
page_company_layout = lf.render_company_page(MI_COMPANY, "Admin", mi_tenant, MI_TENANT_EMAIL, "mydeals",
                                              key=ADMIN_KEY, view_as=MI_TENANT_EMAIL, edit_mode=True)
check("company page: Buyer name column no longer the cramped 13% ('Buyer name'/'Company' swapped in width)",
      '<col style="width:13%">\n          <col style="width:24%">' not in page_company_layout)
check("company page: Buyer name column now WIDER than Company (22% vs 15%, was 13% vs 24%)",
      '<col style="width:22%">\n          <col style="width:15%">' in page_company_layout)
check("company page: the SAME rebalance applied to the Closed out table's own colgroup, not just the main one",
      '<col style="width:22%">\n            <col style="width:15%">' in page_company_layout)
check("company page: overflow-wrap set on table cells (wraps an unbreakable long token instead of overflowing)",
      "overflow-wrap: anywhere;" in page_company_layout)
check("company page: the .buyer-cell-links rule (country/website/LinkedIn line) is no longer missing entirely",
      ".buyer-cell-links {" in page_company_layout)


# ======================================================================
# SECTION: In-page admin/tenant view toggle (replaces &edit=1) +
# "Copy client link" -- full lambda_handler round trips, not direct
# render_* calls, so these prove the real request path (query params +
# cookie -> edit_mode -> render) end to end.
# ======================================================================

VT_TENANT_EMAIL = "toggle-tenant@example.com"
VT_TENANT_PID = 951
VT_BUYER_PID = 952
VT_COMPANY = "Griffin Co"

vt_people = {"people": [
    {"id": VT_TENANT_PID, "full_name": "Toggle Tenant", "email": VT_TENANT_EMAIL, "custom_fields": {}},
    {"id": VT_BUYER_PID, "first_name": "Vera", "last_name": "Realname", "full_name": "Vera Realname",
     "email": "vera@example.com", "company_name": "Vera Capital", "custom_fields": {}},
]}
vt_sell_deal = {"id": 9950, "name": "VT Sell Deal", "company": {"name": VT_COMPANY},
                "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                "people": [{"id": VT_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
vt_buy_deal = {"id": 9951, "name": "VT Buy Deal", "company": {"name": VT_COMPANY},
               # Deliberately Matched/undisclosed (cf_status(None)), not
               # Introduced -- a genuinely Introduced-or-later deal
               # discloses to the tenant themselves too (that's the
               # normal disclosure gate, not an admin-only reveal), so
               # it would prove nothing about the admin-view toggle
               # specifically. Only edit_mode's "admin always sees the
               # real thing" convention should reveal this buyer.
               "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(None),
               "people": [{"id": VT_TENANT_PID}, {"id": VT_BUYER_PID}], "updated_at": "2026-08-01T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: vt_people, lf.INTEREST_KEY: {"buy": {"Griffin Co": [VT_BUYER_PID]}},
             lf.DEALS_KEY: {"deals": [vt_sell_deal, vt_buy_deal]}})
vt_tenant = lf._resolve_tenant(VT_TENANT_EMAIL)
assert vt_tenant is not None


def vt_get_event(query, cookies=None):
    return {"requestContext": {"http": {"method": "GET"}}, "queryStringParameters": query,
            "cookies": cookies or []}


# --- DEFAULT: admin key + &view_as, no cookie, no &edit=1 -> exactly
# the tenant's own read-only view. No real name, no admin controls,
# anywhere -- on BOTH a company page and Active Intros, proving the
# same cookie-free default applies across pages/tabs.
resp_bare_company = lf.lambda_handler(vt_get_event({
    "key": ADMIN_KEY, "view_as": VT_TENANT_EMAIL, "company": VT_COMPANY,
}), None)
check("bare admin+view_as (company page) -> 200", resp_bare_company["statusCode"] == 200)
check("bare admin+view_as (company page): no real buyer name anywhere", "Vera Realname" not in resp_bare_company["body"])
check("bare admin+view_as (company page): no Introduce/status-select admin controls",
      'class="intro-buyer-btn"' not in resp_bare_company["body"]
      and 'class="intro-status-select"' not in resp_bare_company["body"]
      and 'class="manual-intro-box"' not in resp_bare_company["body"])

resp_bare_intros = lf.lambda_handler(vt_get_event({
    "key": ADMIN_KEY, "view_as": VT_TENANT_EMAIL, "tab": "intros",
}), None)
check("bare admin+view_as (Active Intros) -> 200", resp_bare_intros["statusCode"] == 200)
check("bare admin+view_as (Active Intros): no real buyer name anywhere",
      "Vera Realname" not in resp_bare_intros["body"])
# (checked via the actual input/select tag's class="..." attribute, not
# a bare substring -- "ei-milestone"/"ei-flag" alone also appear in the
# page's own <style> block selectors, which are always present)
check("bare admin+view_as (Active Intros): no admin edit controls render on the row at all "
      "(no milestone checkboxes, no flag select)",
      'class="ei-milestone"' not in resp_bare_intros["body"] and 'class="ei-flag' not in resp_bare_intros["body"])

# --- The nav toggle itself: visible (key present), "Tenant view" is the
# active side by default, "Copy client link" is ALSO present (it's
# view_as-gated, not edit_mode-gated -- an admin meta-control, not
# tenant-facing content).
# --- Bug fixes (found via a separate CAREFUL MODE audit of this same
# feature): two more admin-only affordances that kept checking `key`
# directly instead of edit_mode, so they stayed live under bare
# admin+view_as (Tenant view) even though the toggle above is off.
ADMIN_KEY_JS_MARKERS = (f'var ADMIN_KEY = "{ADMIN_KEY}"', f'var KEY = "{ADMIN_KEY}"')
check("bare admin+view_as (company page): no ADMIN badge (an admin-only affordance -- "
      "a real tenant never sees 'ADMIN · viewing as x@y.com')",
      'class="gg-admin-badge"' not in resp_bare_company["body"])
check("bare admin+view_as (Active Intros): no ADMIN badge either",
      'class="gg-admin-badge"' not in resp_bare_intros["body"])
check("bare admin+view_as (company page): the raw ADMIN_KEY never reaches client-side write "
      "scripts (edit script / feature box / feature toggle) -- a Tenant-view preview's save "
      "must fail like an unauthenticated write, never silently succeed as an admin write",
      not any(m in resp_bare_company["body"] for m in ADMIN_KEY_JS_MARKERS))
check("bare admin+view_as (Active Intros): same -- no raw ADMIN_KEY in any client script",
      not any(m in resp_bare_intros["body"] for m in ADMIN_KEY_JS_MARKERS))

check("nav toggle renders under bare admin+view_as", 'class="gg-view-toggle"' in resp_bare_company["body"])
check("nav toggle: 'Tenant view' is the active side by default (no cookie, no &edit=1)",
      '<button type="button" class="gg-view-toggle-btn active" data-mode="tenant">Tenant view</button>'
      in resp_bare_company["body"])
check("nav toggle: 'Admin view' is present but NOT active",
      '<button type="button" class="gg-view-toggle-btn" data-mode="admin">Admin view</button>'
      in resp_bare_company["body"])
check("'Copy client link' renders whenever a tenant is selected, regardless of tenant/admin view mode",
      'id="gg-copy-link-btn"' in resp_bare_company["body"])
# Bug fix: the button used to strip key/view_as/edit off the ADMIN's own
# window.location.href client-side -- those three params were the only
# credential on that URL, so the "copied" link had none left and a tenant
# opening it hit "Access denied." The button now carries a real, permanent,
# server-built per-tenant magic link (_tenant_link_url) in a data attribute;
# the script just copies that fixed string, with a visible-input fallback
# on clipboard failure.
check("Copy client link button carries the real permanent per-tenant link, "
      "not the admin's own URL with params stripped",
      f'data-link="{lf._esc(lf._tenant_link_url(VT_TENANT_EMAIL))}"' in resp_bare_company["body"])
check("Copy client link's permanent link is PUBLIC_BASE_URL/login/<token> and verifies back to this exact tenant",
      lf._tenant_link_url(VT_TENANT_EMAIL).startswith("https://desk.graciagroup.com/dashboard/login/")
      and lf._verify_tenant_link_token(lf._tenant_link_url(VT_TENANT_EMAIL).rsplit("/login/", 1)[1])
      == VT_TENANT_EMAIL.lower())
check("Copy client link's permanent link carries no admin key, no view_as, no sso param",
      "key=" not in lf._tenant_link_url(VT_TENANT_EMAIL)
      and "view_as=" not in lf._tenant_link_url(VT_TENANT_EMAIL)
      and "sso=" not in lf._tenant_link_url(VT_TENANT_EMAIL))
check("Copy client link script reads data-link and copies it verbatim",
      "btn.getAttribute('data-link')" in resp_bare_company["body"])
check("Copy client link: no visible link field; button flips to 'Copied ✓' for 2s, prompt() fallback",
      "gg-copy-link-input" not in resp_bare_company["body"] and "gg-copy-link-fallback" not in resp_bare_company["body"]
      and 'id="gg-copy-link-btn"' in resp_bare_company["body"]
      and "btn.textContent = 'Copied ✓';" in resp_bare_company["body"]
      and "setTimeout(function() { btn.textContent = label; }, 2000);" in resp_bare_company["body"]
      and "window.prompt('Copy this client link:', text);" in resp_bare_company["body"])

# The permanent link itself must actually sign the tenant in: GET it with no
# cookie, no admin key, nothing else -- same as a tenant pasting it cold into
# a fresh browser.
_tlink = lf._tenant_link_url(VT_TENANT_EMAIL)
resp_tenant_link = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}},
                                      "rawPath": "/dashboard/login/" + _tlink.rsplit("/login/", 1)[1],
                                      "queryStringParameters": None}, None)
check("Permanent tenant link: fresh GET (no cookie) redirects (signs in), not 403",
      resp_tenant_link["statusCode"] == 302)
check("Permanent tenant link: sets the same durable gg_id identity cookie the SSO handoff sets",
      any(c.startswith("gg_id=") for c in (resp_tenant_link.get("cookies") or [])))
resp_tenant_link_bad = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}},
                                          "rawPath": "/dashboard/login/not-a-real-token"}, None)
check("Permanent tenant link: tampered token shows the invalid-link page (403, no cookie, no redirect)",
      resp_tenant_link_bad["statusCode"] == 403
      and not (resp_tenant_link_bad.get("cookies") or []))
check("toggle script writes the gg_admin_view cookie client-side, Path=/, no HttpOnly (JS must be able to set it)",
      "document.cookie = 'gg_admin_view=' + mode" in resp_bare_company["body"]
      and "Path=/" in resp_bare_company["body"])

# --- TOGGLE: the gg_admin_view=admin cookie alone (no &edit=1 at all)
# flips to the full admin view -- real name, admin controls -- on both
# pages, proving the cookie (not the URL) now drives it.
resp_cookie_company = lf.lambda_handler(vt_get_event(
    {"key": ADMIN_KEY, "view_as": VT_TENANT_EMAIL, "company": VT_COMPANY},
    cookies=["gg_admin_view=admin"]), None)
check("gg_admin_view=admin cookie (company page): real buyer name now shown",
      "Vera Realname" in resp_cookie_company["body"])
check("gg_admin_view=admin cookie (company page): nav toggle now shows 'Admin view' as active",
      '<button type="button" class="gg-view-toggle-btn active" data-mode="admin">Admin view</button>'
      in resp_cookie_company["body"])
check("gg_admin_view=admin cookie (company page): ADMIN badge now shown",
      'class="gg-admin-badge"' in resp_cookie_company["body"])
check("gg_admin_view=admin cookie (company page): raw ADMIN_KEY now reaches client write scripts",
      any(m in resp_cookie_company["body"] for m in ADMIN_KEY_JS_MARKERS))

resp_cookie_intros = lf.lambda_handler(vt_get_event(
    {"key": ADMIN_KEY, "view_as": VT_TENANT_EMAIL, "tab": "intros"},
    cookies=["gg_admin_view=admin"]), None)
check("gg_admin_view=admin cookie (Active Intros): admin edit controls now render on the row "
      "-- SAME cookie, different page/tab",
      'class="ei-milestone"' in resp_cookie_intros["body"] or 'class="ei-flag' in resp_cookie_intros["body"])
check("gg_admin_view=admin cookie (Active Intros): nav toggle also shows 'Admin view' as active here",
      '<button type="button" class="gg-view-toggle-btn active" data-mode="admin">Admin view</button>'
      in resp_cookie_intros["body"])

# --- &edit=1 still works internally (never required, but not removed)
resp_edit1 = lf.lambda_handler(vt_get_event({
    "key": ADMIN_KEY, "view_as": VT_TENANT_EMAIL, "company": VT_COMPANY, "edit": "1",
}), None)
check("&edit=1 (no cookie) still works as an internal fallback", "Vera Realname" in resp_edit1["body"])

# --- A garbage/irrelevant cookie value does NOT flip the view -- only
# the literal "admin" does.
resp_garbage_cookie = lf.lambda_handler(vt_get_event(
    {"key": ADMIN_KEY, "view_as": VT_TENANT_EMAIL, "company": VT_COMPANY},
    cookies=["gg_admin_view=nonsense"]), None)
check("a non-'admin' gg_admin_view cookie value stays anonymized (Tenant view)",
      "Vera Realname" not in resp_garbage_cookie["body"])

# --- Admin, no &view_as at all: toggle still renders (key present),
# but 'Copy client link' does NOT (no tenant selected to link to).
resp_admin_noview = lf.lambda_handler(vt_get_event({"key": ADMIN_KEY}), None)
check("admin, no &view_as: nav toggle still renders", 'class="gg-view-toggle"' in resp_admin_noview["body"])
check("admin, no &view_as: 'Copy client link' does NOT render (nothing to link to)",
      'id="gg-copy-link-btn"' not in resp_admin_noview["body"])
check("admin, no &view_as: ADMIN badge still shown (edit_mode is always True with no tenant selected)",
      'class="gg-admin-badge"' in resp_admin_noview["body"])

# --- A real tenant session (gg_id cookie, no admin key): no toggle, no
# copy-link, no admin badge -- none of this is visible to a tenant at all.
resp_real_tenant = lf.lambda_handler(vt_get_event(
    {"tab": "mydeals"}, cookies=[tenant_cookie(VT_TENANT_EMAIL)]), None)
check("real tenant session -> 200", resp_real_tenant["statusCode"] == 200)
check("real tenant session: no view toggle", 'class="gg-view-toggle"' not in resp_real_tenant["body"])
check("real tenant session: no 'Copy client link'", 'id="gg-copy-link-btn"' not in resp_real_tenant["body"])
check("real tenant session: no ADMIN badge", 'class="gg-admin-badge"' not in resp_real_tenant["body"])


# ======================================================================
# SECTION: Closed-deals Pipeline source (get_closed_deals_list)
# ======================================================================
# deals.json excludes every terminal stage by design (TERMINAL_STAGE_IDS),
# so this Lambda fetches those deals directly from Pipeline
# (GET /deals.json, conditions[deal_stage][] filter, page/per_page,
# {"entries":[...],"pagination":{...}} envelope -- exact shape Chad
# confirmed) and caches them to S3 (CLOSED_DEALS_KEY) with an hourly TTL.
# get_deals_list() merges this with the live snapshot so every consumer
# (intro fetch/counts, closed-out predicates, per-company stats, Raised,
# trophy shelf, buyer-page history, add-buyer/Introduce lookup) sees one
# combined set automatically.

def cd_urls_query(url):
    return lf.urllib.parse.parse_qs(lf.urllib.parse.urlparse(url).query)


def make_closed_deals_urlopen(all_deals, calls, unfiltered_combined=False, fail=False):
    """Fake Pipeline GET /deals.json responder for get_closed_deals_list's
    fetch. Paginates `all_deals`, filtering by the request's own
    conditions[deal_stage][] ids -- UNLESS unfiltered_combined=True AND
    more than one stage id is requested in a single call, in which case
    every deal in `all_deals` is returned regardless of stage (simulating
    a combined multi-id filter that doesn't actually filter server-side,
    the one failure mode Chad's fallback exists for -- a single-id call
    still filters correctly even when unfiltered_combined=True, since
    that's what the per-stage fallback relies on to recover). fail=True
    makes every call raise, for fail-soft tests."""
    def _urlopen(req, timeout=20):
        url = req.full_url
        calls.append(url)
        if fail:
            raise lf.urllib.error.HTTPError(url, 502, "boom", {}, None)
        q = cd_urls_query(url)
        stage_ids = [int(x) for x in q.get("conditions[deal_stage][]", [])]
        page = int(q.get("page", ["1"])[0])
        per_page = int(q.get("per_page", ["200"])[0])
        if unfiltered_combined and len(stage_ids) > 1:
            pool = list(all_deals)
        else:
            pool = [d for d in all_deals if d.get("deal_stage", {}).get("id") in stage_ids]
        start = (page - 1) * per_page
        page_entries = pool[start:start + per_page]
        body = {"entries": page_entries,
                "pagination": {"page": page, "per_page": per_page, "total": len(pool), "url": "/deals.json"}}
        return _FakeGetResponse(200, body)
    return _urlopen


def cd_deal(deal_id, stage_id, company="Test Co", buyer_pid=70001):
    return {"id": deal_id, "name": f"{company}: Buy", "company": {"name": company},
            "deal_stage": {"id": stage_id},
            "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID]},
            "people": [{"id": buyer_pid}], "updated_at": "2026-08-01T00:00:00Z"}


def cd_iso(seconds_ago=0):
    """last_updated-shaped ISO 8601 UTC timestamp, `seconds_ago` in the
    past -- matches the {"last_updated": ..., "deals": [...]} cache file
    shape _read_closed_deals_cache_from_s3/_decide_closed_deals_fetch_
    mode expect (never a raw epoch float)."""
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")


# --- Pagination: 5 records across 3 pages (per_page overridden to 2).
orig_per_page = lf.CLOSED_DEALS_PER_PAGE
lf.CLOSED_DEALS_PER_PAGE = 2
cd_page_calls = []
cd_pool = [cd_deal(80000 + i, 111802) for i in range(5)]
lf.urllib.request.urlopen = make_closed_deals_urlopen(cd_pool, cd_page_calls)
cd_entries, cd_err = lf._fetch_all_pages_for_stage_ids(sorted(lf.TERMINAL_STAGE_IDS), lf.CLOSED_DEALS_PER_PAGE,
                                                        lf.CLOSED_DEALS_MAX_PAGES)
check("pagination: no error", cd_err is None)
check("pagination: all 5 records collected", len(cd_entries) == 5)
check("pagination: exactly 3 page requests issued (2+2+1)", len(cd_page_calls) == 3)
check("pagination: no duplicate ids", len({d["id"] for d in cd_entries}) == 5)
lf.CLOSED_DEALS_PER_PAGE = orig_per_page

# --- Combined filter returns unfiltered results -> per-stage fallback.
cd_live_stray = cd_deal(81000, lf.STAGE_MATCHED)  # NOT a terminal stage
cd_terminal_a = cd_deal(81001, 111802)
cd_terminal_b = cd_deal(81002, 111801)
cd_fallback_calls = []
lf.urllib.request.urlopen = make_closed_deals_urlopen(
    [cd_live_stray, cd_terminal_a, cd_terminal_b], cd_fallback_calls, unfiltered_combined=True)
cd_fb_deals, cd_fb_stats, cd_fb_err = lf._pipeline_fetch_closed_deals()
check("unfiltered combined response -> fallback triggered, no error", cd_fb_err is None)
check("fallback used ('which_filter' == 'per-stage')", cd_fb_stats["which_filter"] == "per-stage")
check("fallback result excludes the non-terminal stray record",
      81000 not in {d["id"] for d in cd_fb_deals})
check("fallback result includes both terminal records",
      {81001, 81002} <= {d["id"] for d in cd_fb_deals})
check("fallback issued more than one call (one per stage id, not one combined call)",
      len(cd_fallback_calls) > 1)

# --- Combined filter working correctly -> stays on the combined path.
cd_ok_calls = []
lf.urllib.request.urlopen = make_closed_deals_urlopen([cd_terminal_a, cd_terminal_b], cd_ok_calls)
cd_ok_deals, cd_ok_stats, cd_ok_err = lf._pipeline_fetch_closed_deals()
check("working combined filter -> no error", cd_ok_err is None)
check("working combined filter -> 'which_filter' == 'combined'", cd_ok_stats["which_filter"] == "combined")
check("working combined filter -> both records present", {81001, 81002} == {d["id"] for d in cd_ok_deals})

# --- Entries missing custom_fields are skipped and counted, not guessed at.
cd_good = cd_deal(82001, 111802)
cd_bad = cd_deal(82002, 111802)
del cd_bad["custom_fields"]
lf.urllib.request.urlopen = make_closed_deals_urlopen([cd_good, cd_bad], [])
cd_skip_deals, cd_skip_stats, cd_skip_err = lf._pipeline_fetch_closed_deals()
check("missing custom_fields: no error", cd_skip_err is None)
check("missing custom_fields: only the good record kept", [d["id"] for d in cd_skip_deals] == [82001])
check("missing custom_fields: skip counted", cd_skip_stats["skipped_missing_custom_fields"] == 1)
check("missing custom_fields: record_count reflects only kept records", cd_skip_stats["record_count"] == 1)

# --- get_closed_deals_list: fresh fetch (no cache at all) -> full pull,
# streamed to S3 via multipart upload, never put_object.
cd_write_deal = cd_deal(83001, 111802, company="Write Co")
cd_s3, cd_table = use_fixture({lf.DEALS_KEY: {"deals": []}})
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
lf.urllib.request.urlopen = make_closed_deals_urlopen([cd_write_deal], [])
cd_fetched = lf.get_closed_deals_list()
check("S3 write: fetched list is correct", [d["id"] for d in cd_fetched] == [83001])
check("S3 write: went through multipart upload, never put_object",
      len(cd_s3.multipart_calls) == 1 and cd_s3.put_calls == [])
check("S3 write: multipart upload was not aborted", cd_s3.multipart_calls[0]["aborted"] is False)
check("S3 write: written object shape is {last_updated, deals}, readable back",
      "last_updated" in cd_s3.objs[lf.CLOSED_DEALS_KEY]
      and cd_s3.objs[lf.CLOSED_DEALS_KEY]["deals"][0]["id"] == 83001)

# --- Same warm container, second invocation: TTL not expired -> reused
# from the in-memory dict, zero S3 or Pipeline calls.
lf._req_cache_reset()  # a fresh "request" -- deliberately NOT the harness's reset_caches(),
                        # which would also reset _closed_deals_cache and defeat this check
def _cd_raise(*a, **k):
    raise AssertionError("get_closed_deals_list should not hit Pipeline on a warm TTL hit")
lf.urllib.request.urlopen = _cd_raise
cd_s3.get_object = lambda **k: (_ for _ in ()).throw(AssertionError("should not hit S3 on a warm TTL hit"))
cd_reused = lf.get_closed_deals_list()
check("warm TTL reuse: same list returned with zero I/O", [d["id"] for d in cd_reused] == [83001])

# --- S3 cache read: a fresh cached object skips Pipeline entirely.
cd_cached_deal = cd_deal(84001, 111801, company="Cached Co")
cd_s3b, _ = use_fixture({
    lf.DEALS_KEY: {"deals": []},
    lf.CLOSED_DEALS_KEY: {"deals": [cd_cached_deal], "last_updated": cd_iso(0)},
})
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
lf.urllib.request.urlopen = _cd_raise
cd_from_s3 = lf.get_closed_deals_list()
check("fresh S3 cache: served without any Pipeline call", [d["id"] for d in cd_from_s3] == [84001])

# --- S3 cache read: a stale-but-within-7-days cached object triggers an
# INCREMENTAL refresh -- merged with, not replacing, the existing cache
# (a deal Pipeline doesn't mention this round stays exactly as it was).
cd_stale_deal = cd_deal(85001, 111801, company="Stale Co")
cd_fresh_deal = cd_deal(85002, 111801, company="Refreshed Co")
cd_s3c, _ = use_fixture({
    lf.DEALS_KEY: {"deals": []},
    lf.CLOSED_DEALS_KEY: {"deals": [cd_stale_deal], "last_updated": cd_iso(lf.CLOSED_DEALS_TTL_SECONDS + 10)},
})
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
cd_incr_calls = []
lf.urllib.request.urlopen = make_closed_deals_urlopen([cd_fresh_deal], cd_incr_calls)
cd_refreshed = lf.get_closed_deals_list()
check("stale-but-recent S3 cache: incremental refresh merges in the new record",
      {d["id"] for d in cd_refreshed} == {85001, 85002})
check("incremental refresh's request carries conditions[deal_updated][from_date]",
      "conditions[deal_updated][from_date]" in cd_urls_query(cd_incr_calls[0]))

# --- S3 cache older than the 7-day full-repull threshold -> FULL pull,
# replacing the cache wholesale (an id the new fetch doesn't mention is
# dropped, unlike the incremental-merge case above).
cd_old_deal = cd_deal(86001, 111801, company="Ancient Co")
cd_full_deal = cd_deal(86002, 111801, company="Fresh Full-Pull Co")
cd_s3f, _ = use_fixture({
    lf.DEALS_KEY: {"deals": []},
    lf.CLOSED_DEALS_KEY: {"deals": [cd_old_deal], "last_updated": cd_iso(lf.CLOSED_DEALS_FULL_REPULL_SECONDS + 10)},
})
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
cd_full_calls = []
lf.urllib.request.urlopen = make_closed_deals_urlopen([cd_full_deal], cd_full_calls)
cd_full_refreshed = lf.get_closed_deals_list()
check("cache older than 7 days: full pull replaces the cache wholesale (old id dropped)",
      [d["id"] for d in cd_full_refreshed] == [86002])
check("full pull's request carries no conditions[deal_updated][from_date]",
      "conditions[deal_updated][from_date]" not in cd_urls_query(cd_full_calls[0]))

# --- Fail-soft: Pipeline down, but a stale S3 cache exists -> serves the
# stale list rather than erroring or going empty.
cd_s3d, _ = use_fixture({
    lf.DEALS_KEY: {"deals": []},
    lf.CLOSED_DEALS_KEY: {"deals": [cd_stale_deal], "last_updated": cd_iso(lf.CLOSED_DEALS_TTL_SECONDS + 10)},
})
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
lf.urllib.request.urlopen = make_closed_deals_urlopen([], [], fail=True)
cd_fail_with_stale = lf.get_closed_deals_list()
check("fail-soft with stale S3 cache: falls back to the stale list, no raise",
      [d["id"] for d in cd_fail_with_stale] == [85001])

# --- Multipart write failure (e.g. complete_multipart_upload erroring)
# aborts the upload and fails soft -- the freshly fetched list is still
# returned/used for this invocation regardless of the write outcome.
cd_s3g, _ = use_fixture({lf.DEALS_KEY: {"deals": []}})
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
def _cd_broken_complete(Bucket, Key, UploadId, MultipartUpload):
    raise RuntimeError("simulated S3 failure")
cd_s3g.complete_multipart_upload = _cd_broken_complete
cd_abort_deal = cd_deal(87001, 111801, company="Abort Co")
lf.urllib.request.urlopen = make_closed_deals_urlopen([cd_abort_deal], [])
cd_after_write_failure = lf.get_closed_deals_list()
check("write failure: fetched list still used for this invocation despite the write failing",
      [d["id"] for d in cd_after_write_failure] == [87001])
check("write failure: multipart upload was aborted", cd_s3g.multipart_calls[0]["aborted"] is True)
check("write failure: nothing landed in S3 (object never completed)", lf.CLOSED_DEALS_KEY not in cd_s3g.objs)

# --- Fail-soft: Pipeline down, no cache anywhere -> empty list, no raise,
# page still renders.
cd_s3e, _ = use_fixture({lf.DEALS_KEY: {"deals": []}, lf.PEOPLE_KEY: {"people": []}, lf.INTEREST_KEY: {"buy": {}}})
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
lf.urllib.request.urlopen = make_closed_deals_urlopen([], [], fail=True)
cd_empty = lf.get_closed_deals_list()
check("fail-soft with nothing cached: empty list, no raise", cd_empty == [])
cd_merged_live_only = lf.get_deals_list()
check("get_deals_list still returns the live-only set when closed fetch fails", cd_merged_live_only == [])
cd_resp = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": {"key": ADMIN_KEY}, "cookies": []}, None)
check("fail-soft: page still renders 200 despite the closed-deals fetch failing",
      cd_resp["statusCode"] == 200)


# --- Real-ticket verification: deal 55422151 (Panthalassa, Won Deal
# 111802, Intro Status Closed) and deal 55461737 (Senra, Lost 111801) --
# present ONLY via the Pipeline closed-deals fetch, NEVER in the deals.json
# snapshot fixture, proving the merge (not just the downstream render
# logic already covered elsewhere) is what makes them visible.
CD_TENANT_EMAIL = "elana@tworoads.vc"
CD_TENANT_PID = 991001
CD_PANTHALASSA_BUYER_PID = 991002
CD_SENRA_BUYER_PID = 991003

cd_panthalassa_sell = {"id": 991100, "name": "Panthalassa Sell Order", "company": {"name": "Panthalassa"},
                       "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_sell(),
                       "people": [{"id": CD_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
cd_senra_sell = {"id": 991101, "name": "Senra Sell Order", "company": {"name": "Senra"},
                 "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_sell(),
                 "people": [{"id": CD_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
cd_panthalassa_buy = {"id": 55422151, "name": "Panthalassa: $250K Buy", "company": {"name": "Panthalassa"},
                      "deal_stage": {"id": 111802},  # Won Deal
                      "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID],
                                        lf.INTRO_STATUS_FIELD: [lf.INTRO_STATUS_CLOSED_ID],
                                        lf.TICKET_MAX_FIELD: 250000},
                      "people": [{"id": CD_TENANT_PID}, {"id": CD_PANTHALASSA_BUYER_PID}],
                      "updated_at": "2026-08-05T00:00:00Z"}
cd_senra_buy = {"id": 55461737, "name": "Senra: Buy", "company": {"name": "Senra"},
                "deal_stage": {"id": 111801},  # Lost
                # Intro Status Introduced (7207579) so this row carries the
                # prior-progress evidence the disclosure gate requires --
                # otherwise a Passed/Withdrawn exit renders anonymized, per
                # the product-law disclosure rule (exit statuses disclose
                # only given milestone/history evidence). Mirrors the
                # existing deal_lost fixture elsewhere in this suite.
                "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID],
                                  lf.INTRO_STATUS_FIELD: [7207579]},
                "people": [{"id": CD_TENANT_PID}, {"id": CD_SENRA_BUYER_PID}],
                "updated_at": "2026-08-05T00:00:00Z"}
cd_people = {"people": [
    {"id": CD_TENANT_PID, "full_name": "Elana Investor", "email": CD_TENANT_EMAIL, "custom_fields": {}},
    {"id": CD_PANTHALASSA_BUYER_PID, "full_name": "Panthalassa Buyer",
     "email": "buyer@panthalassa-buyer.example", "custom_fields": {}},
    {"id": CD_SENRA_BUYER_PID, "full_name": "Senra Buyer", "email": "buyer@senra-buyer.example",
     "custom_fields": {}},
]}
cd_s3f, cd_table_f = use_fixture({lf.PEOPLE_KEY: cd_people, lf.INTEREST_KEY: {"buy": {}},
                                   lf.DEALS_KEY: {"deals": [cd_panthalassa_sell, cd_senra_sell]}})
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
lf.urllib.request.urlopen = make_closed_deals_urlopen([cd_panthalassa_buy, cd_senra_buy], [])

cd_merged = lf.get_deals_list()
check("55422151 not present in the live snapshot fixture itself",
      55422151 not in {d["id"] for d in (cd_panthalassa_sell, cd_senra_sell)})
check("get_deals_list merge picks up 55422151 (Panthalassa/Won/Closed) from the closed cache",
      55422151 in {d["id"] for d in cd_merged})
check("get_deals_list merge picks up 55461737 (Senra/Lost) from the closed cache",
      55461737 in {d["id"] for d in cd_merged})

cd_tenant = lf._resolve_tenant(CD_TENANT_EMAIL)
check("elana@tworoads.vc still auto-enrolls as a tenant", cd_tenant is not None)

cd_raised = lf._raised_headline_stats()
check("Raised counts 55422151 (Won/Closed) toward closed_count", cd_raised["closed_count"] >= 1)
check("Raised total includes its $250K ticket size", cd_raised["total"] >= 250000)

cd_page_panthalassa = lf.render_company_page("Panthalassa", "Elana Investor", cd_tenant, CD_TENANT_EMAIL, "mydeals",
                                              key=None, view_as=None, edit_mode=False)
cd_buyers_panthalassa = cd_page_panthalassa[cd_page_panthalassa.find('id="buyers"'):]
check("55422151: named in Panthalassa's Buyers section (Closed is always disclosed)",
      "Panthalassa Buyer" in cd_buyers_panthalassa)
check("55422151: styled as a positive Won row (solid-green chip)",
      '<span class="status-chip won">Won</span>' in cd_buyers_panthalassa)

cd_page_senra = lf.render_company_page("Senra", "Elana Investor", cd_tenant, CD_TENANT_EMAIL, "mydeals",
                                        key=None, view_as=None, edit_mode=False)
cd_buyers_senra = cd_page_senra[cd_page_senra.find('id="buyers"'):]
check("55461737: renders in Senra's Buyers Lost group",
      "Senra Buyer" in cd_buyers_senra and '<span class="status-chip exit">Lost</span>' in cd_buyers_senra)

cd_intros_page = lf.render_intros_page("Elana Investor", tenant=cd_tenant, tenant_email=CD_TENANT_EMAIL,
                                        key=None, view_as=None, edit_mode=False)
cd_closed_out = cd_intros_page[cd_intros_page.find('<details class="closed-out-section intros-completed">'):]
check("55422151: Active Intros Closed out section shows Panthalassa Buyer, green Won chip",
      "Panthalassa Buyer" in cd_closed_out and '<span class="status-chip closed">Won</span>' in cd_closed_out)
check("55461737: Active Intros Closed out section shows Senra Buyer, red Lost chip",
      "Senra Buyer" in cd_closed_out and '<span class="status-chip exit">Lost</span>' in cd_closed_out)

cd_existing, cd_existing_source, _ = lf._find_existing_buy_deal_for_person_company(
    CD_PANTHALASSA_BUYER_PID, "Panthalassa")
check("add-buyer/Introduce lookup adopts the existing closed deal (source='snapshot'), no duplicate created",
      cd_existing is not None and cd_existing["id"] == 55422151 and cd_existing_source == "snapshot")

check("no Dynamo writes from any of the above (pure reads)", cd_table_f.updates == [] and cd_table_f.puts == [])


# ======================================================================
# SECTION: Closed-deal loss reason + admin-only loss notes w/ tenant share
# ======================================================================
# deal_loss_reason (the dropdown name, via _deal_loss_reason_text) already
# rendered unconditionally on every closed-out row -- this section covers
# the NEW piece: deal_loss_reason_notes, admin-only (edit_mode) unless a
# per-intro Dynamo flag (loss_reason_shared, default unshared) has been
# explicitly set, via the same write path (?action=update_intro,
# share_loss_reason) every other admin-only field already uses.

check("_deal_loss_reason_notes_text: plain string",
      lf._deal_loss_reason_notes_text({"deal_loss_reason_notes": "hi"}) == "hi")
check("_deal_loss_reason_notes_text: dict w/ 'notes' key",
      lf._deal_loss_reason_notes_text({"deal_loss_reason_notes": {"notes": "hi"}}) == "hi")
check("_deal_loss_reason_notes_text: list of dicts",
      lf._deal_loss_reason_notes_text({"deal_loss_reason_notes": [{"notes": "hi"}]}) == "hi")
check("_deal_loss_reason_notes_text: missing key -> None", lf._deal_loss_reason_notes_text({}) is None)
check("_deal_loss_reason_notes_text: blank string -> None",
      lf._deal_loss_reason_notes_text({"deal_loss_reason_notes": "   "}) is None)

LR_TENANT_EMAIL = "lossreason-tenant@example.com"
LR_TENANT_PID = 992001
LR_BUYER_PID = 992002
LR_NOTES_TEXT = "Buyer said pricing was off by 15%; may revisit next round."
lr_sell_deal = {"id": 993001, "name": "LR Co Sell Order", "company": {"name": "LR Co"},
                "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_sell(),
                "people": [{"id": LR_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
lr_lost_deal = {"id": 993002, "name": "LR Co Buy", "company": {"name": "LR Co"},
                "deal_stage": {"id": 111801},  # Lost
                "deal_loss_reason": {"name": "Went with another sponsor"},
                "deal_loss_reason_notes": LR_NOTES_TEXT,
                "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID],
                                   lf.INTRO_STATUS_FIELD: [7207579]},  # Introduced -- disclosure evidence
                "people": [{"id": LR_TENANT_PID}, {"id": LR_BUYER_PID}], "updated_at": "2026-08-05T00:00:00Z"}
lr_people = {"people": [
    {"id": LR_TENANT_PID, "full_name": "LR Tenant", "email": LR_TENANT_EMAIL, "custom_fields": {}},
    {"id": LR_BUYER_PID, "full_name": "LR Buyer", "email": "buyer@lr.example", "custom_fields": {}},
]}
lr_s3, lr_table = use_fixture({lf.PEOPLE_KEY: lr_people, lf.INTEREST_KEY: {"buy": {}},
                                lf.DEALS_KEY: {"deals": [lr_sell_deal, lr_lost_deal]}})
lr_tenant = lf._resolve_tenant(LR_TENANT_EMAIL)
check("LR: tenant resolves", lr_tenant is not None)

page_admin = lf.render_company_page("LR Co", "Admin", lr_tenant, LR_TENANT_EMAIL, "mydeals",
                                     key=ADMIN_KEY, view_as=LR_TENANT_EMAIL, edit_mode=True)
lr_buyers_admin = page_admin[page_admin.find('id="buyers"'):]
check("LR admin (edit_mode): loss reason dropdown name shown (unconditional, unchanged)",
      "Went with another sponsor" in lr_buyers_admin)
check("LR admin (edit_mode): loss notes shown (admin-only)", LR_NOTES_TEXT in lr_buyers_admin)
check("LR admin (edit_mode): share checkbox present, unchecked by default (default unshared)",
      'class="ei-loss-shared" data-deal-id="993002">' in lr_buyers_admin)

page_tenant_unshared = lf.render_company_page("LR Co", "LR Tenant", lr_tenant, LR_TENANT_EMAIL, "mydeals",
                                               key=None, view_as=None, edit_mode=False)
lr_buyers_tenant = page_tenant_unshared[page_tenant_unshared.find('id="buyers"'):]
check("LR tenant, default unshared: loss reason dropdown name still shown",
      "Went with another sponsor" in lr_buyers_tenant)
check("LR tenant, default unshared: loss notes NOT shown", LR_NOTES_TEXT not in lr_buyers_tenant)
check("LR tenant: no share checkbox rendered at all (admin-only control, never UI-only-restricted)",
      'class="ei-loss-shared"' not in lr_buyers_tenant)

resp_tenant_share = lf.lambda_handler(
    post_event({"deal_id": "993002", "share_loss_reason": False}, cookies=[tenant_cookie(LR_TENANT_EMAIL)]), None)
check("tenant attempting share_loss_reason directly -> 403 (server-side, not just UI-hidden)",
      resp_tenant_share["statusCode"] == 403)
check("tenant's forbidden attempt wrote nothing to Dynamo", lr_table.updates == [] and lr_table.puts == [])

resp_share_only = lf.lambda_handler(post_event({"key": ADMIN_KEY, "deal_id": "993002", "share_loss_reason": True}),
                                     None)
check("admin share_loss_reason-only write is accepted (not rejected as 'nothing to update')",
      resp_share_only["statusCode"] == 200)
check("Dynamo item now carries loss_reason_shared=True",
      any(it.get("tenant") == LR_TENANT_EMAIL and it.get("sk") == "intro#993002"
          and it.get("loss_reason_shared") is True for it in lr_table.items))
lr_audit_items = [it for it in lr_table.puts if str(it.get("sk", "")).startswith("audit#993002#")]
check("audit item recorded the share write (actor=admin, new value True)",
      any(it.get("actor") == "admin" and it.get("new", {}).get("loss_reason_shared") is True
          for it in lr_audit_items))

reset_caches()  # same FakeBoto3 S3/table (use_fixture already bound them) -- just clear module caches
page_tenant_shared = lf.render_company_page("LR Co", "LR Tenant", lr_tenant, LR_TENANT_EMAIL, "mydeals",
                                             key=None, view_as=None, edit_mode=False)
lr_buyers_tenant_shared = page_tenant_shared[page_tenant_shared.find('id="buyers"'):]
check("LR tenant, AFTER admin shares: loss notes now shown", LR_NOTES_TEXT in lr_buyers_tenant_shared)

page_admin_after = lf.render_company_page("LR Co", "Admin", lr_tenant, LR_TENANT_EMAIL, "mydeals",
                                           key=ADMIN_KEY, view_as=LR_TENANT_EMAIL, edit_mode=True)
lr_buyers_admin_after = page_admin_after[page_admin_after.find('id="buyers"'):]
check("LR admin, AFTER sharing: checkbox now renders checked",
      'class="ei-loss-shared" data-deal-id="993002" checked>' in lr_buyers_admin_after)

# --- Active Intros surfaces the same behavior (shared _closed_out_row_html).
page_intros_admin = lf.render_intros_page("Admin", tenant=lr_tenant, tenant_email=LR_TENANT_EMAIL,
                                           key=ADMIN_KEY, view_as=LR_TENANT_EMAIL, edit_mode=True)
intros_closed_out_admin = page_intros_admin[page_intros_admin.find('<details class="closed-out-section intros-completed">'):]
check("Active Intros admin: loss notes shown, share checkbox present",
      LR_NOTES_TEXT in intros_closed_out_admin and 'class="ei-loss-shared"' in intros_closed_out_admin)

page_intros_tenant = lf.render_intros_page("LR Tenant", tenant=lr_tenant, tenant_email=LR_TENANT_EMAIL,
                                            key=None, view_as=None, edit_mode=False)
intros_closed_out_tenant = page_intros_tenant[page_intros_tenant.find('<details class="closed-out-section intros-completed">'):]
check("Active Intros tenant (now shared): loss notes shown, no checkbox",
      LR_NOTES_TEXT in intros_closed_out_tenant and 'class="ei-loss-shared"' not in intros_closed_out_tenant)

# --- A closed deal with a reason but no notes at all: nothing extra
# renders, even in edit_mode -- there's nothing to admin-gate or share.
lr_no_notes_deal = {"id": 993003, "name": "LR Co Buy 2", "company": {"name": "LR Co"},
                     "deal_stage": {"id": lf.OBSOLETE_STAGE_ID},
                     "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID]},
                     "people": [{"id": LR_TENANT_PID}, {"id": LR_BUYER_PID}], "updated_at": "2026-08-05T00:00:00Z"}
use_fixture({lf.PEOPLE_KEY: lr_people, lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [lr_sell_deal, lr_no_notes_deal]}})
lr_tenant2 = lf._resolve_tenant(LR_TENANT_EMAIL)
page_no_notes = lf.render_company_page("LR Co", "Admin", lr_tenant2, LR_TENANT_EMAIL, "mydeals",
                                        key=ADMIN_KEY, view_as=LR_TENANT_EMAIL, edit_mode=True)
lr_buyers_no_notes = page_no_notes[page_no_notes.find('id="buyers"'):]
check("no loss notes on record: no checkbox, no loss-reason-notes div, even for admin",
      'class="ei-loss-shared"' not in lr_buyers_no_notes
      and 'class="loss-reason-notes"' not in lr_buyers_no_notes)


# ======================================================================
# SECTION: Buyer page — Private notes (item 4), per-tenant + buyer,
# autosaved via ?action=update_buyer_note
# ======================================================================
PN_TENANT_EMAIL = "tessa@example.com"
PN_TENANT_PID = 601
PN_OTHER_TENANT_EMAIL = "nora@example.com"
PN_OTHER_TENANT_PID = 602
PN_BUYER_PID = 603

pn_people = {"people": [
    {"id": PN_TENANT_PID, "full_name": "Tessa Seller", "email": PN_TENANT_EMAIL, "custom_fields": {}},
    {"id": PN_OTHER_TENANT_PID, "full_name": "Nora Seller", "email": PN_OTHER_TENANT_EMAIL, "custom_fields": {}},
    {"id": PN_BUYER_PID, "name": "Barry Buyer", "email": "barry@example.com", "custom_fields": {}},
]}
pn_sell_tessa = {"id": 940001, "name": "Tessa's Own Deal", "company": {"name": "PN Sell Co A"},
                 "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                 "people": [{"id": PN_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
pn_sell_nora = {"id": 940002, "name": "Nora's Own Deal", "company": {"name": "PN Sell Co B"},
                "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                "people": [{"id": PN_OTHER_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
pn_buy_deal = {"id": 940003, "name": "Barry's Deal", "company": {"name": "PN Buy Co"},
               "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207579),
               "people": [{"id": PN_TENANT_PID}, {"id": PN_BUYER_PID}], "updated_at": "2026-08-02T00:00:00Z"}
_, pn_table = use_fixture({lf.PEOPLE_KEY: pn_people, lf.INTEREST_KEY: {"buy": {}},
                            lf.DEALS_KEY: {"deals": [pn_sell_tessa, pn_sell_nora, pn_buy_deal]}})
pn_tenant = lf._resolve_tenant(PN_TENANT_EMAIL)
pn_other_tenant = lf._resolve_tenant(PN_OTHER_TENANT_EMAIL)
assert pn_tenant is not None and pn_other_tenant is not None

pn_page = lf.render_buyer_page(PN_BUYER_PID, "Tessa Seller", pn_tenant, PN_TENANT_EMAIL,
                                key=None, view_as=None, edit_mode=False)
check("Person note: input card titled with the buyer's first name",
      '<h2 class="buyer-section-heading">Your notes on Barry</h2>' in pn_page)
check("Person note: subtitle states the verified visibility",
      "About this person, across all deals. Visible to you and Gracia Group." in pn_page)
check("Person note: empty input keyed by buyer_id, short placeholder",
      f'<textarea class="nh-input" data-kind="person" data-buyer-id="{PN_BUYER_PID}" placeholder="Add a note…"></textarea>'
      in pn_page)
check("Deal note: subtitle states the verified visibility",
      ">Deal notes: PN Buy Co</h2>" in pn_page
      and "About this intro only. Visible to you and Gracia Group." in pn_page)

pn_anon_page = lf.render_buyer_page(PN_BUYER_PID, "Nora Seller", pn_other_tenant, PN_OTHER_TENANT_EMAIL,
                                     key=None, view_as=None, edit_mode=False)
# Substring checks target the actual rendered ELEMENTS, not the class
# name alone -- .bn-notes/.buyer-private-notes-card are legitimately
# defined once in the page's <style> block regardless of which branch
# renders (same as every other CSS rule on this page), so a bare
# "bn-notes" in page check would false-positive on the stylesheet.
check("Person note input never rendered on the anonymized (not-yet-disclosed) card",
      '<textarea class="nh-input"' not in pn_anon_page and "Your notes on" not in pn_anon_page)

def buyer_note_event(body_dict, cookies=None):
    return {"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
            "queryStringParameters": {"action": "update_buyer_note"}, "cookies": cookies or [],
            "body": json.dumps(body_dict)}

resp_forbidden_nocookie = lf.lambda_handler(buyer_note_event({"buyer_id": PN_BUYER_PID, "note": "x"}), None)
check("Private notes write: no identity cookie, no admin key -> 403",
      resp_forbidden_nocookie["statusCode"] == 403)

resp_forbidden_undisclosed = lf.lambda_handler(
    buyer_note_event({"buyer_id": PN_BUYER_PID, "note": "sneaky"}, cookies=[tenant_cookie(PN_OTHER_TENANT_EMAIL)]),
    None)
check("Private notes write: tenant with NO disclosed deal linking this buyer -> 403 (server-side, not "
      "just UI-hidden)", resp_forbidden_undisclosed["statusCode"] == 403)
check("Private notes write: the forbidden write above wrote nothing to Dynamo",
      pn_table.updates == [] and pn_table.puts == [])

resp_tenant_write = lf.lambda_handler(
    buyer_note_event({"buyer_id": PN_BUYER_PID, "note": "Wants a 2-layer SPV, follow up in Q3"},
                      cookies=[tenant_cookie(PN_TENANT_EMAIL)]),
    None)
check("Private notes write: tenant WITH a disclosed deal -> 200", resp_tenant_write["statusCode"] == 200)
pn_written = pn_table.updates[-1]
check("Private notes write: Dynamo key is (tenant=<tenant email>, sk='buyer-note#<person_id>')",
      pn_written["Key"] == {"tenant": PN_TENANT_EMAIL, "sk": f"buyer-note#{PN_BUYER_PID}"})
check("Private notes write: note text written correctly",
      pn_written["ExpressionAttributeValues"].get(":n") == "Wants a 2-layer SPV, follow up in Q3"
      and pn_written["ExpressionAttributeValues"][":nh"][-1]["text"] == "Wants a 2-layer SPV, follow up in Q3")
check("Private notes write: response carries the new entry for the no-reload prepend",
      json.loads(resp_tenant_write["body"])["entry"]["tag"] == "Person"
      and json.loads(resp_tenant_write["body"])["entry"]["author_name"] == "Tessa Seller")
check("Private notes write: audit item appended", any(
    it and it.get("actor") == PN_TENANT_EMAIL and str(it.get("sk", "")).startswith(f"audit#buyer-note#{PN_BUYER_PID}#")
    for it in pn_table.puts))

pn_page_after = lf.render_buyer_page(PN_BUYER_PID, "Tessa Seller", pn_tenant, PN_TENANT_EMAIL,
                                      key=None, view_as=None, edit_mode=False)
check("Private notes: saved note appears in Notes history (input stays empty)",
      ">Wants a 2-layer SPV, follow up in Q3</div>" in pn_page_after
      and "Wants a 2-layer SPV, follow up in Q3</textarea>" not in pn_page_after)

resp_admin_no_tenant = lf.lambda_handler(
    buyer_note_event({"key": ADMIN_KEY, "buyer_id": PN_BUYER_PID, "note": "admin note"}), None)
check("Private notes write: admin key present but no tenant_email -> 400 (no deal_id to derive it from)",
      resp_admin_no_tenant["statusCode"] == 400)

resp_admin_write = lf.lambda_handler(
    buyer_note_event({"key": ADMIN_KEY, "buyer_id": PN_BUYER_PID, "note": "Admin follow-up: sent updated deck",
                       "tenant_email": PN_TENANT_EMAIL}),
    None)
check("Private notes write: admin WITH tenant_email -> 200, writes into that same tenant's partition",
      resp_admin_write["statusCode"] == 200
      and pn_table.updates[-1]["Key"] == {"tenant": PN_TENANT_EMAIL, "sk": f"buyer-note#{PN_BUYER_PID}"})

pn_page_admin = lf.render_buyer_page(PN_BUYER_PID, "Admin", pn_tenant, PN_TENANT_EMAIL,
                                      key=ADMIN_KEY, view_as=PN_TENANT_EMAIL, edit_mode=True)
check("Private notes: admin (view_as this tenant) sees both entries, authored by tenant and Gracia Group",
      ">Admin follow-up: sent updated deck</div>" in pn_page_admin
      and ">Wants a 2-layer SPV, follow up in Q3</div>" in pn_page_admin
      and '<span class="nh-author">Gracia Group</span>' in pn_page_admin
      and '<span class="nh-author">Tessa Seller</span>' in pn_page_admin)
pn_page_tenant_after_admin = lf.render_buyer_page(PN_BUYER_PID, "Tessa Seller", pn_tenant, PN_TENANT_EMAIL,
                                                   key=None, view_as=None, edit_mode=False)
check("Private notes: the tenant sees Gracia Group's note on their own record too",
      ">Admin follow-up: sent updated deck</div>" in pn_page_tenant_after_admin)

check("Private notes: never leaked into Nora's (other tenant's) own partition",
      lf._get_buyer_note_item(PN_OTHER_TENANT_EMAIL, PN_BUYER_PID) is None)


# ======================================================================
# SECTION: Firm-level tenancy -- Natoli/Kevin at Mangusta Capital
# ======================================================================
# The live bug this covers: viewing as natoli@mangustacap.com showed
# Kevin Jiang (a Mangusta colleague) as "the buyer" on AMI Labs/
# Anthropic-style deals -- deals where Kevin was the one BUYING equity
# from some unrelated third-party seller, nothing to do with Mangusta's
# own sell-side book. Firm-level tenancy broadens SCOPE (colleagues
# share one view of the firm's own Sell deals and the Buy deals matched
# against them) but must NOT broaden a colleague's own, unrelated
# Buy-side purchase into "one of the firm's intros" just because they
# happen to work at the same firm as the viewing tenant.

MANGUSTA_CID = 8800
MANGUSTA_NATOLI_PID = 601001
MANGUSTA_KEVIN_PID = 601002
MANGUSTA_BUYER_PID = 601010          # legit buyer, matched against Mangusta's own sell deal
MANGUSTA_OUTSIDE_SELLER_PID = 601020  # the real seller on Kevin's own AMI Labs purchase -- not Mangusta

people_mangusta = {"people": [
    {"id": MANGUSTA_NATOLI_PID, "full_name": "Natoli Silva", "email": "natoli@mangustacap.com",
     "company_id": MANGUSTA_CID, "company_name": "Mangusta Capital", "custom_fields": {}},
    {"id": MANGUSTA_KEVIN_PID, "first_name": "Kevin", "last_name": "Jiang", "email": "kevin@mangustacap.com",
     "company_id": MANGUSTA_CID, "company_name": "Mangusta Capital", "custom_fields": {}},
    {"id": MANGUSTA_BUYER_PID, "full_name": "Prime Capital Rep", "email": "buyer@primecapital.example",
     "custom_fields": {}},
    {"id": MANGUSTA_OUTSIDE_SELLER_PID, "full_name": "AMI Labs Founder", "email": "founder@amilabs.example",
     "company_id": 990000, "company_name": "AMI Labs", "custom_fields": {}},
]}

# 1) Natoli's own Sell deal -- the firm's book, and her eligibility grant.
deal_natoli_sell = {"id": 930001, "name": "Mangusta HoldCo Sell", "company": {"name": "Mangusta HoldCo"},
                     "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                     "people": [{"id": MANGUSTA_NATOLI_PID}], "updated_at": "2026-08-01T00:00:00Z"}
# 2) Kevin's own Sell deal -- a DIFFERENT company, same firm. Proves
#    "shared sell deals visible to both" (item 1/4): it should render
#    on Natoli's My Deals (via a "via Kevin" chip) and vice versa.
deal_kevin_sell = {"id": 930002, "name": "Kevin Ventures Sell", "company": {"name": "Kevin Ventures Co"},
                    "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                    "people": [{"id": MANGUSTA_KEVIN_PID}], "updated_at": "2026-08-02T00:00:00Z"}
# 3) A legitimate matched buyer against Natoli's OWN sell deal -- must
#    keep showing up as an intro (baseline, unaffected by firm-scoping).
deal_matched_intro = {"id": 930003, "name": "Prime Capital Match", "company": {"name": "Mangusta HoldCo"},
                       "deal_stage": {"id": lf.STAGE_MATCHED},
                       "custom_fields": cf_status(7207579),
                       "people": [{"id": MANGUSTA_BUYER_PID}, {"id": MANGUSTA_NATOLI_PID}],
                       "updated_at": "2026-08-03T00:00:00Z"}
# 4) THE BUG: Kevin's own, unrelated Buy-side purchase of AMI Labs
#    equity, matched against AMI Labs' own (non-Mangusta) seller. Kevin
#    is the buyer here, not a seller of record for any Mangusta company
#    -- this must never render as one of the firm's intros on ANY
#    Mangusta colleague's page, Natoli's included.
deal_kevin_buy_ami = {"id": 930004, "name": "Kevin buys AMI Labs", "company": {"name": "AMI Labs"},
                       "deal_stage": {"id": lf.STAGE_MATCHED},
                       "custom_fields": cf_status(7207579),
                       "people": [{"id": MANGUSTA_KEVIN_PID}, {"id": MANGUSTA_OUTSIDE_SELLER_PID}],
                       "updated_at": "2026-08-04T00:00:00Z"}
# 5) A buyer matched against Kevin's OWN sell company -- an intro that
#    reached Natoli's Active Intros view only via firm-level sharing, so
#    it must carry the "via Kevin" attribution chip (ATTRIBUTION, item 2).
deal_matched_intro_via_kevin = {"id": 930005, "name": "Kevin Ventures Match", "company": {"name": "Kevin Ventures Co"},
                                 "deal_stage": {"id": lf.STAGE_MATCHED},
                                 "custom_fields": cf_status(7207579),
                                 "people": [{"id": MANGUSTA_BUYER_PID}, {"id": MANGUSTA_KEVIN_PID}],
                                 "updated_at": "2026-08-05T00:00:00Z"}

use_fixture({lf.PEOPLE_KEY: people_mangusta, lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [deal_natoli_sell, deal_kevin_sell, deal_matched_intro, deal_kevin_buy_ami,
                                       deal_matched_intro_via_kevin]}})
natoli_tenant = lf._resolve_tenant("natoli@mangustacap.com")
assert natoli_tenant is not None
kevin_tenant = lf._resolve_tenant("kevin@mangustacap.com")
assert kevin_tenant is not None

# --- 1) SCOPE: shared sell deals visible to both -----------------------
natoli_sell_ids = {d.get("id") for d in lf.get_firm_sell_deals(MANGUSTA_NATOLI_PID)}
kevin_sell_ids = {d.get("id") for d in lf.get_firm_sell_deals(MANGUSTA_KEVIN_PID)}
check("Firm tenancy: Natoli's firm-wide sell deals include BOTH her own and Kevin's",
      natoli_sell_ids == {930001, 930002})
check("Firm tenancy: Kevin's firm-wide sell deals include BOTH his own and Natoli's (shared, symmetric)",
      kevin_sell_ids == {930001, 930002})

# --- 2) CRITICAL FIX: a colleague's own Buy deal is excluded ------------
natoli_intro_ids = {d.get("id") for d in lf.get_firm_matched_buy_deals(MANGUSTA_NATOLI_PID)}
check("Firm tenancy: the legit matched buyer against Natoli's own sell deal IS an intro",
      930003 in natoli_intro_ids)
check("CRITICAL FIX: Kevin's own AMI Labs purchase is NOT one of the firm's intros",
      930004 not in natoli_intro_ids)
check("_is_firm_intro_buy_deal: AMI Labs deal fails the company+seller match directly",
      not lf._is_firm_intro_buy_deal(
          deal_kevin_buy_ami, MANGUSTA_NATOLI_PID, lf._firm_person_ids(MANGUSTA_NATOLI_PID),
          lf._firm_sell_person_ids_by_company(lf._firm_person_ids(MANGUSTA_NATOLI_PID))))

# --- 3) No colleague ever rendered as "the buyer" on the tenant's page -
intros_natoli_full = lf.render_intros_page("Natoli Silva", tenant=natoli_tenant, tenant_email="natoli@mangustacap.com",
                                            key=None, view_as=None, edit_mode=False)
# body_only: the nav's own My Deals quick-jump dropdown legitimately
# lists Kevin's sell deal with a "via Kevin" chip (item 1/4 -- shared
# sell-deal visibility, verified separately above) -- strip it off so
# this checks the actual Buyers table, not the nav.
intros_natoli = body_only(intros_natoli_full)
check("Active Intros: the legit buyer's row is present", "Prime Capital" in intros_natoli or "Mangusta HoldCo" in intros_natoli)
check("Active Intros: Kevin's own AMI Labs purchase never appears at all", "AMI Labs" not in intros_natoli)
check("Active Intros: Kevin never rendered as a buyer identity on Natoli's page (his last name never "
      "appears -- 'Kevin' itself only legitimately shows up via the Kevin Ventures Co company name and "
      "the 'via Kevin' attribution chip, both checked below)",
      "Jiang" not in intros_natoli)
check("Active Intros: the outside AMI Labs seller never leaks onto Natoli's page either",
      "AMI Labs Founder" not in intros_natoli)

# --- Active Intros ATTRIBUTION (fix #2): the colleague-owned row (930005,
# matched against Kevin's own Kevin Ventures Co sell deal) still shows
# the FULL company name (no repeat-suppression, fix #1 applies here too)
# and the "via Kevin" chip is its own block-level line right after the
# company link -- never glued inline to it. Anchored on the intros-page
# href (ref=intros), not the bare company name, so this can't accidentally
# match the nav's own My Deals quick-jump entry for the same company.
via_anchor = '<a class="company-cell-link" href="?company=Kevin%20Ventures%20Co&ref=intros">'
via_row = intros_natoli[intros_natoli.find(via_anchor):]
via_row = via_row[:via_row.find("</tr>")]
check("Active Intros: colleague-owned row's company cell has both the full company name and the via-chip",
      via_row != "" and 'via-colleague-chip">via Kevin</span>' in via_row)
check("Active Intros: via-chip text/logic unchanged -- immediately after the company <a>, same markup shape",
      f'{via_anchor}<span class="company-cell-name">Kevin Ventures Co</span>'
      f'<span class="via-colleague-chip">via Kevin</span></a>' in via_row)
check("Active Intros CSS: .via-colleague-chip is now block-level with a small top margin (fix #2)",
      ".via-colleague-chip { display: block;" in intros_natoli_full
      and "margin-top: 2px;" in intros_natoli_full)

# --- ATTRIBUTION (item 2): the shared sell deal carries a "via Kevin" --
mydeals_natoli = body_only(lf.render_my_deals_page(
    "Natoli Silva", deals=lf.get_firm_sell_deals(MANGUSTA_NATOLI_PID), key=None, view_as=None,
    edit_mode=False, person_id=MANGUSTA_NATOLI_PID, anon_key_email="natoli@mangustacap.com"))
check("My Deals: Kevin's own sell deal shows a 'via Kevin' chip on Natoli's page",
      "via Kevin" in mydeals_natoli)
check("My Deals: Natoli's own sell deal carries no via-chip (it's genuinely hers)",
      mydeals_natoli.count("via Kevin") == 1)

mydeals_kevin = body_only(lf.render_my_deals_page(
    "Kevin Jiang", deals=lf.get_firm_sell_deals(MANGUSTA_KEVIN_PID), key=None, view_as=None,
    edit_mode=False, person_id=MANGUSTA_KEVIN_PID, anon_key_email="kevin@mangustacap.com"))
check("My Deals: Natoli's sell deal shows a 'via Natoli' chip on Kevin's page (shared, symmetric)",
      "via Natoli" in mydeals_kevin)


# ======================================================================
# SECTION: classify_person tier coverage
# ======================================================================
# classify_person is a pure function of custom_fields -- no fixture needed.

check("classify_person: QP alone -> qp",
      lf.classify_person({lf.INVESTOR_LEVEL_FIELD: [lf.QP_ID]}) == "qp")
check("classify_person: QC alone -> accredited",
      lf.classify_person({lf.INVESTOR_LEVEL_FIELD: [lf.QC_ID]}) == "accredited")
check("classify_person: Accredited alone -> accredited",
      lf.classify_person({lf.INVESTOR_LEVEL_FIELD: [lf.ACCREDITED_ID]}) == "accredited")
check("classify_person: Substantive alone -> unknown",
      lf.classify_person({lf.INVESTOR_LEVEL_FIELD: [lf.SUBSTANTIVE_ID]}) == "unknown")
check("classify_person: no investor-level field, no IQF -> unknown",
      lf.classify_person({}) == "unknown")

check("iqf_pending: QP without IQF on file -> True",
      lf.iqf_pending({lf.INVESTOR_LEVEL_FIELD: [lf.QP_ID]}) is True)
check("iqf_pending: accredited (via IQF Yes) without Investor Level -> False",
      lf.iqf_pending({lf.IQF_FIELD: [6496840]}) is False)
check("iqf_pending: QP with IQF Yes (6496840) on file -> False",
      lf.iqf_pending({lf.INVESTOR_LEVEL_FIELD: [lf.QP_ID], lf.IQF_FIELD: [6496840]}) is False)
check("iqf_pending: Accredited with IQF Unnecessary (6596073) on file -> False",
      lf.iqf_pending({lf.INVESTOR_LEVEL_FIELD: [lf.ACCREDITED_ID], lf.IQF_FIELD: [6596073]}) is False)
check("iqf_pending: QC without IQF on file -> True",
      lf.iqf_pending({lf.INVESTOR_LEVEL_FIELD: [lf.QC_ID]}) is True)
check("iqf_pending: unknown-tier (Substantive) person -> False regardless of IQF",
      lf.iqf_pending({lf.INVESTOR_LEVEL_FIELD: [lf.SUBSTANTIVE_ID]}) is False)
check("iqf_pending: no investor-level field at all -> False",
      lf.iqf_pending({}) is False)


# ======================================================================
# SECTION: Demand Board tenant layout (5-column tenant table vs.
# unchanged 6-column admin table, _handle_demand_list untouched)
# ======================================================================

# --- _fmt_tenant_money: rounding boundaries, TENANT-ONLY (never _fmt_money).
check("_fmt_tenant_money: <$100M rounds to nearest $5M (23.95M -> $25M)",
      lf._fmt_tenant_money(23_950_000) == "$25M")
check("_fmt_tenant_money: <$100M rounds DOWN to nearest $5M when closer (22M -> $20M)",
      lf._fmt_tenant_money(22_000_000) == "$20M")
check("_fmt_tenant_money: $100M-$1B rounds to nearest $25M (703.5M -> $700M)",
      lf._fmt_tenant_money(703_500_000) == "$700M")
check("_fmt_tenant_money: exactly $100M sits in the $25M-rounding band ($100M -> $100M)",
      lf._fmt_tenant_money(100_000_000) == "$100M")
check("_fmt_tenant_money: $1B-$1T renders as billions, one decimal ($2,303M -> $2.3B)",
      lf._fmt_tenant_money(2_303_000_000) == "$2.3B")
check("_fmt_tenant_money: a whole-billion value drops the trailing .0 ($2,000M -> $2B)",
      lf._fmt_tenant_money(2_000_000_000) == "$2B")
check("_fmt_tenant_money: exactly $1B sits in the billions band ($1B -> $1B)",
      lf._fmt_tenant_money(1_000_000_000) == "$1B")
check("_fmt_tenant_money: >=$1T renders as trillions, one decimal ($2.5T -> $2.5T)",
      lf._fmt_tenant_money(2_500_000_000_000) == "$2.5T")
check("_fmt_tenant_money: a whole-trillion value drops the trailing .0 ($1T -> $1T)",
      lf._fmt_tenant_money(1_000_000_000_000) == "$1T")

# --- _potential_demand_cell_html: "+" preservation and rounded-equal collapse.
check("_potential_demand_cell_html: ticket_count 0 -> em dash",
      lf._potential_demand_cell_html({"ticket_count": 0, "ticket_min_sum": 0, "ticket_max_sum": 0,
                                       "ticket_plus": False}) == "—")
check("_potential_demand_cell_html: distinct rounded values -> a range",
      lf._potential_demand_cell_html({"ticket_count": 2, "ticket_min_sum": 26_000_000,
                                       "ticket_max_sum": 55_000_000, "ticket_plus": False}) == "$25M – $55M")
check("_potential_demand_cell_html: raw min != max but ROUNDED values match -> single value, no dash",
      lf._potential_demand_cell_html({"ticket_count": 2, "ticket_min_sum": 23_000_000,
                                       "ticket_max_sum": 24_000_000, "ticket_plus": False}) == "$25M")
check("_potential_demand_cell_html: rounded-equal but ticket_plus True -> stays a range with trailing '+'",
      lf._potential_demand_cell_html({"ticket_count": 1, "ticket_min_sum": 100_000_000,
                                       "ticket_max_sum": 100_000_000, "ticket_plus": True}) == "$100M – $100M+")

# --- Fixture-driven table: qualified-buyer sums + latest-interest parsing
# (both Pipeline date shapes, plus an unparseable value and a missing one).
people_ticket = {"people": [
    {"id": TENANT_A_PID, "full_name": "Sella Seller", "email": TENANT_A_EMAIL, "custom_fields": {}},
    # Alpha Co: QP buyer (slash date) + unknown-tier buyer (ISO date, later) ->
    # qualified=1, latest interest = the ISO one (Sep 2026).
    {"id": 201, "full_name": "Alpha Buyer One", "updated_at": "2026/08/15",
     "custom_fields": {lf.TICKET_SIZE_FIELD: [5014555],  # 1M-5M
                        lf.INVESTOR_LEVEL_FIELD: [lf.QP_ID]}},
    {"id": 202, "full_name": "Alpha Buyer Two", "updated_at": "2026-09-01T00:00:00Z",
     "custom_fields": {lf.TICKET_SIZE_FIELD: [5014564]}},  # 25M-50M, no investor level -> unknown
    # Beta Co: accredited buyer w/ unbounded ticket but an UNPARSEABLE date,
    # plus an unknown-tier buyer with NO ticket size and no updated_at at
    # all -> qualified=1, but latest interest has no parseable date anywhere.
    {"id": 203, "full_name": "Beta Buyer One", "updated_at": "not-a-date",
     "custom_fields": {lf.TICKET_SIZE_FIELD: [5014570],  # 100M+
                        lf.INVESTOR_LEVEL_FIELD: [lf.ACCREDITED_ID]}},
    {"id": 204, "full_name": "Beta Buyer Two", "custom_fields": {}},
    # Gamma Co: no buyer has a ticket size (zero-ticket em dash), but both
    # have parseable dates in the OTHER format from Alpha's, proving both
    # Pipeline date shapes parse regardless of which company uses which.
    {"id": 205, "full_name": "Gamma Buyer One", "updated_at": "2026/01/10",
     "custom_fields": {lf.INVESTOR_LEVEL_FIELD: [lf.QC_ID]}},  # accredited tier
    {"id": 206, "full_name": "Gamma Buyer Two", "updated_at": "2025-12-25T10:00:00Z", "custom_fields": {}},
]}
interest_ticket = {"buy": {
    "Alpha Co": [201, 202],
    "Beta Co": [203, 204],
    "Gamma Co": [205, 206],
}}
use_fixture({lf.PEOPLE_KEY: people_ticket, lf.INTEREST_KEY: interest_ticket, lf.DEALS_KEY: {"deals": []}})

ticket_table = lf.get_company_table()
alpha_row = next(r for r in ticket_table if r["company"] == "Alpha Co")
beta_row = next(r for r in ticket_table if r["company"] == "Beta Co")
gamma_row = next(r for r in ticket_table if r["company"] == "Gamma Co")

check("_build_table: Alpha ticket_min_sum = 1M + 25M = 26M (unrounded, field meaning unchanged)",
      alpha_row["ticket_min_sum"] == 26_000_000)
check("_build_table: Alpha ticket_max_sum = 5M + 50M = 55M", alpha_row["ticket_max_sum"] == 55_000_000)
check("_build_table: Alpha ticket_plus is False", alpha_row["ticket_plus"] is False)
check("_build_table: Alpha ticket_count = 2", alpha_row["ticket_count"] == 2)
check("_build_table: Alpha qualified sum (qp=1 + accredited=0) = 1", alpha_row["qp"] + alpha_row["accredited"] == 1)
check("_build_table: Alpha latest_interest_display = 'Sep 2026' (ISO date is the later one)",
      alpha_row["latest_interest_display"] == "Sep 2026")
check("_build_table: Alpha latest_interest_ts is a positive epoch", alpha_row["latest_interest_ts"] > 0)

check("_build_table: Beta qualified sum (qp=0 + accredited=1) = 1", beta_row["qp"] + beta_row["accredited"] == 1)
check("_build_table: Beta ticket_plus is True (unbounded top tier)", beta_row["ticket_plus"] is True)
check("_build_table: Beta latest_interest_ts = 0 (unparseable + missing dates only)",
      beta_row["latest_interest_ts"] == 0)
check("_build_table: Beta latest_interest_display is None (renderer supplies the em dash)",
      beta_row["latest_interest_display"] is None)

check("_build_table: Gamma ticket_count = 0 (zero-ticket em dash case)", gamma_row["ticket_count"] == 0)
check("_build_table: Gamma qualified sum (qp=0 + accredited=1) = 1", gamma_row["qp"] + gamma_row["accredited"] == 1)
check("_build_table: Gamma latest_interest_display = 'Jan 2026' (slash date parses and is the later one)",
      gamma_row["latest_interest_display"] == "Jan 2026")

# --- Tenant layout: exactly 4 columns (Latest interest removed), header
# renamed, 'unknown' the word gone entirely, search + numeric data-sort intact.
tenant_demand_page = lf.render_page(ticket_table, "Sella Seller", key=None, view_as=None,
                                     anon_key_email=TENANT_A_EMAIL, tenant_picker=False)
tenant_thead = tenant_demand_page[tenant_demand_page.find("<thead>"):tenant_demand_page.find("</thead>")]
check("Tenant Demand Board: exactly 4 <th> columns", tenant_thead.count("<th ") == 4)
expected_tenant_headers = ["Company", "Total buyer interest", "Qualified buyers", "Total Potential Demand"]
tenant_header_positions = [tenant_thead.find(f">{h}<") for h in expected_tenant_headers]
check("Tenant Demand Board: header order is Company / Total buyer interest / Qualified buyers / "
      "Total Potential Demand",
      tenant_header_positions == sorted(tenant_header_positions) and all(p != -1 for p in tenant_header_positions))
check("Tenant Demand Board: 'Latest interest' column is gone", "Latest interest" not in tenant_demand_page)
check("Tenant Demand Board: old 'Ticket range' header is gone", "Ticket range" not in tenant_demand_page)
check("Tenant Demand Board: no QP/Accredited/Sellers headers",
      not any(h in tenant_thead for h in [">QP<", ">Accredited<", ">Sellers<"]))
check("Tenant Demand Board: the word 'unknown' never appears anywhere on the page",
      "unknown" not in tenant_demand_page.lower())
check("Tenant Demand Board: legend is gone entirely", 'class="legend"' not in tenant_demand_page)
check("Tenant Demand Board: search box still present", '<input id="search"' in tenant_demand_page)
check("Tenant Demand Board: .wrap width unchanged at 760px (not widened by removing a column)",
      ".wrap { max-width: 760px; margin: 28px auto 0; }" in tenant_demand_page)

alpha_cell = tenant_demand_page[tenant_demand_page.find(">Alpha Co<"):]
alpha_cell = alpha_cell[:alpha_cell.find("</tr>")]
check("Tenant Demand Board: Alpha's Qualified buyers cell shows 1 (qp+accredited)",
      '<td class="num">1</td>' in alpha_cell)
check("Tenant Demand Board: Alpha's Total Potential Demand renders the ROUNDED range '$25M – $55M'",
      "$25M – $55M" in alpha_cell)
check("Tenant Demand Board: Alpha's demand cell carries a numeric data-sort of the unrounded ticket_min_sum",
      'data-sort="26000000">$25M – $55M' in alpha_cell)
check("Tenant Demand Board: Alpha's row has no leftover latest-interest data-sort/text",
      "Sep 2026" not in alpha_cell)

beta_cell = tenant_demand_page[tenant_demand_page.find(">Beta Co<"):]
beta_cell = beta_cell[:beta_cell.find("</tr>")]
check("Tenant Demand Board: Beta's demand cell keeps the trailing '+' despite a rounded-equal range",
      "$100M – $100M+" in beta_cell)

gamma_cell = tenant_demand_page[tenant_demand_page.find(">Gamma Co<"):]
gamma_cell = gamma_cell[:gamma_cell.find("</tr>")]
check("Tenant Demand Board: Gamma's Total Potential Demand is an em dash (zero ticket buyers)",
      'data-sort="0">—' in gamma_cell)
check("Tenant Demand Board: Gamma's row has no leftover latest-interest text",
      "Jan 2026" not in gamma_cell)

# --- Admin layout: 6 original columns + "Active (12 mo)" after Company, legend, 1000px wrap.
admin_demand_page = lf.render_page(ticket_table, "Admin", key=ADMIN_KEY, view_as=None, anon_key_email="admin",
                                    tenant_picker=True, edit_mode=True)
admin_thead = admin_demand_page[admin_demand_page.find("<thead>"):admin_demand_page.find("</thead>")]
check("Admin Demand Board: 7 <th> columns (Active added)", admin_thead.count("<th ") == 7)
check("Admin Demand Board: header order is Company/Active (12 mo)/Total buyers/QP/Accredited/Unknown/Sellers",
      [admin_thead.find(f">{h}<") for h in ["Company", "Active (12 mo)", "Total buyers", "QP", "Accredited",
                                             "Unknown", "Sellers"]]
      == sorted(admin_thead.find(f">{h}<")
                for h in ["Company", "Active (12 mo)", "Total buyers", "QP", "Accredited", "Unknown", "Sellers"]))
check("Admin Demand Board: legend still present with all three tiers",
      'class="legend"' in admin_demand_page and ">QP &mdash;" in admin_demand_page
      and ">Accredited &mdash;" in admin_demand_page and ">Unknown &mdash;" in admin_demand_page)
check("Admin Demand Board: no 'Total Potential Demand'/'Qualified buyers'/'Latest interest' columns",
      not any(h in admin_demand_page for h in ["Total Potential Demand", "Qualified buyers", "Latest interest"]))
check("Admin Demand Board: still the 1000px wrap (unaffected by the tenant 760px change)",
      ".wrap { max-width: 1000px; margin: 28px auto 0; }" in admin_demand_page)
alpha_admin_row = admin_demand_page[admin_demand_page.find(">Alpha Co<"):]
alpha_admin_row = alpha_admin_row[:alpha_admin_row.find("</tr>")]
check("Admin Demand Board: Alpha's row still shows total/qp/accredited/unknown/sellers numerics",
      f'<td class="num">{alpha_row["total"]}</td>' in alpha_admin_row
      and f'<td class="num">{alpha_row["qp"]}</td>' in alpha_admin_row
      and f'<td class="num">{alpha_row["unknown"]}</td>' in alpha_admin_row
      and f'<td class="num">{alpha_row["sellers"]}</td>' in alpha_admin_row)

# --- _handle_demand_list JSON endpoint: unchanged shape (company/buyers/
# sellers only -- no ticket/qualified/latest-interest fields at all).
demand_list_resp = lf._handle_demand_list()
check("_handle_demand_list: 200 OK", demand_list_resp["statusCode"] == 200)
demand_list_data = json.loads(demand_list_resp["body"])
check("_handle_demand_list: companies_with_buyers = 3", demand_list_data["companies_with_buyers"] == 3)
demand_list_alpha = next(r for r in demand_list_data["rows"] if r["company"] == "Alpha Co")
check("_handle_demand_list: row shape is exactly {company, buyers, sellers}",
      set(demand_list_alpha.keys()) == {"company", "buyers", "sellers"})
check("_handle_demand_list: buyers count unchanged (still r['total'], not ticket-filtered)",
      demand_list_alpha["buyers"] == 2)
check("_handle_demand_list: sellers count unchanged (0, no live sell deals in this fixture)",
      demand_list_alpha["sellers"] == 0)


# ======================================================================
# SECTION: Public Bio (custom_label_3801446) -- parser, display, inline
# edit gating, bulk page validation, write order
# ======================================================================

# --- Parser
check("bio parser: headline only", lf.parse_public_bio("Partner at Acme") == ("Partner at Acme", []))
check("bio parser: headline plus points",
      lf.parse_public_bio("Partner at Acme • MIT BS • Sails") == ("Partner at Acme", ["MIT BS", "Sails"]))
check("bio parser: stray whitespace and empty segments dropped",
      lf.parse_public_bio("  Head  •   one  • •  \n two \n •   ") == ("Head", ["one", "two"]))
check("bio parser: empty string", lf.parse_public_bio("") == ("", []))
check("bio parser: None", lf.parse_public_bio(None) == ("", []))
check("bio parser: newlines but no bullet -> headline only",
      lf.parse_public_bio("Line one\nLine two\nLine three") == ("Line one\nLine two\nLine three", []))

# --- HTML escaping
esc_head = lf._bio_card_html('<script>x</script> & "q"', [])
check("bio headline (card title) is HTML-escaped",
      "<script>" not in esc_head and "&lt;script&gt;" in esc_head and "&amp;" in esc_head and "&quot;q&quot;" in esc_head)
esc_card = lf._bio_card_html("Head", ['<b>bold</b>', 'a & b'])
check("bio points are HTML-escaped",
      "<b>" not in esc_card and "&lt;b&gt;bold&lt;/b&gt;" in esc_card and "a &amp; b" in esc_card)
check("bio card title is the headline (same h2 class), no 'Before your call'",
      '<h2 class="buyer-section-heading bio-headline">Head</h2>' in esc_card and "Before your call" not in esc_card)
check("bio card: points with no headline render untitled",
      "<h2" not in lf._bio_card_html("", ["p1"]) and "<li>p1</li>" in lf._bio_card_html("", ["p1"]))
check("bio card renders nothing when headline and points are empty", lf._bio_card_html("", []) == "")

# --- Bulk validation
def _vb(raw):
    return lf.validate_bio_batch(raw)
check("bulk validation: bad JSON rejected", _vb("{not json")[0] is None and "parse" in _vb("{not json")[1])
check("bulk validation: non-numeric key rejected", _vb(json.dumps({"12a": "Head"}))[0] is None)
check("bulk validation: empty value rejected", _vb(json.dumps({"12": "   "}))[0] is None)
check("bulk validation: non-string value rejected", _vb(json.dumps({"12": 5}))[0] is None)
check("bulk validation: value over 1500 chars rejected", _vb(json.dumps({"12": "x" * 1501}))[0] is None)
check("bulk validation: value of exactly 1500 chars accepted", _vb(json.dumps({"12": "x" * 1500}))[0] is not None)
check("bulk validation: more than 25 entries rejected",
      _vb(json.dumps({str(i): "Head" for i in range(1, 27)}))[0] is None)
check("bulk validation: 25 entries accepted", len(_vb(json.dumps({str(i): "Head" for i in range(1, 26)}))[0]) == 25)
check("bulk validation: one bad entry rejects the whole batch",
      _vb(json.dumps({"1": "ok", "2": "ok", "x": "bad"}))[0] is None)

# --- Display fixture: tenant 1 disclosed on buyer 2 (deal 802); buyer 4
# has a CRM bio only; buyer 2 has both, Dynamo written after the
# people.json snapshot (Dynamo bridges until the next refresh).
bio_people = {"people": [
    {"id": TENANT_PID, "full_name": "Sella Seller", "email": TENANT_EMAIL, "custom_fields": {}},
    {"id": 2, "name": "Alice Buyer", "email": "alice@example.com", "work_city": "Boston",
     "custom_fields": {lf.PUBLIC_BIO_FIELD: "CRM headline • CRM point"}},
    {"id": 4, "name": "Carol Buyer", "email": "carol@example.com",
     "custom_fields": {lf.PUBLIC_BIO_FIELD: "Carol CRM headline"}},
]}
bio_items = [{"tenant": "__bios__", "sk": "bio#2", "bio": "Dynamo head <i> • Point one • Point <two>",
              "updated_at": "2026-09-01T00:00:00Z"}]
_, bio_table = use_fixture({lf.PEOPLE_KEY: bio_people, lf.INTEREST_KEY: {"buy": {}},
                            lf.DEALS_KEY: {"deals": [deal_disc_802, deal_own_sell]}}, table_items=bio_items)
bio_tenant = lf._resolve_tenant(TENANT_EMAIL)
lf._s3_last_modified[lf.PEOPLE_KEY] = datetime(2026, 8, 31, tzinfo=timezone.utc)
bio_page = lf.render_buyer_page("2", "Sella Seller", bio_tenant, TENANT_EMAIL, key=None, view_as=None, edit_mode=False)
check("display: Dynamo bio newer than the snapshot wins over the Pipeline field", "Dynamo head" in bio_page and "CRM headline" not in bio_page)
check("display: headline escaped on the page", "Dynamo head &lt;i&gt;" in bio_page and "Dynamo head <i>" not in bio_page)
_bio_hdr = bio_page.split('class="card buyer-header"')[1].split('class="bp-slot bp-o2"')[0]
check("display: headline NOT in the header card", "Dynamo head" not in _bio_hdr and "bio-headline" not in _bio_hdr)
check("display: headline is the bio card title, points escaped below",
      '<div class="card bio-card"><h2 class="buyer-section-heading bio-headline">Dynamo head &lt;i&gt;</h2>' in bio_page
      and "<li>Point one</li>" in bio_page and "<li>Point &lt;two&gt;</li>" in bio_page)
check("display: no 'Before your call' anywhere on the page", "Before your call" not in bio_page)
check("display: bio card sits below the header card, before the right column",
      bio_page.find('class="card buyer-header"') < bio_page.find('class="card bio-card"')
      < bio_page.find('class="buyer-col-right"'))
check("tenant view: no bio edit textarea", 'id="bio-edit-text"' not in bio_page and "save_bio" not in bio_page)

carol_page = lf.render_buyer_page("4", "Sella Seller", bio_tenant, TENANT_EMAIL, key=None, view_as=None, edit_mode=False)
check("display: CRM field used when no Dynamo record", "Carol CRM headline" in carol_page)
check("display: headline-only bio hides the 'Before your call' card", "Before your call" not in carol_page)

bio_table.items.append({"tenant": "__bios__", "sk": "bio#4", "bio": "", "updated_at": "2026-09-02T00:00:00Z"})
carol_cleared = lf.render_buyer_page("4", "Sella Seller", bio_tenant, TENANT_EMAIL, key=None, view_as=None, edit_mode=False)
check("display: a fresh empty Dynamo bio (newer than snapshot) renders nothing until the refresh",
      "Carol CRM headline" not in carol_cleared and 'class="buyer-section-heading bio-headline' not in carol_cleared)

# Pipeline is the source of truth: once a snapshot newer than the Dynamo
# write lands, the Pipeline value wins (incl. an edit made in Pipeline).
_ppb = lf._person_public_bio
_bio_rec2 = {"id": 2, "custom_fields": {lf.PUBLIC_BIO_FIELD: "Pipeline edit • New point"}}
lf._s3_last_modified[lf.PEOPLE_KEY] = datetime(2026, 9, 5, tzinfo=timezone.utc)
check("precedence: Pipeline edit wins after a snapshot newer than the Dynamo write",
      _ppb(_bio_rec2) == "Pipeline edit • New point")
lf._s3_last_modified[lf.PEOPLE_KEY] = datetime(2026, 8, 31, tzinfo=timezone.utc)
check("precedence: fresh Dynamo write (newer than snapshot) wins until the next snapshot",
      _ppb(_bio_rec2).startswith("Dynamo head"))
check("precedence: no Dynamo record -> Pipeline value",
      _ppb({"id": 999, "custom_fields": {lf.PUBLIC_BIO_FIELD: "Only Pipeline"}}) == "Only Pipeline")
lf._s3_last_modified[lf.PEOPLE_KEY] = datetime(2026, 9, 5, tzinfo=timezone.utc)
check("precedence: cleared Pipeline field after refresh -> empty (no stale Dynamo bio)",
      _ppb({"id": 2, "custom_fields": {lf.PUBLIC_BIO_FIELD: ""}}) == ""
      and _ppb({"id": 2, "custom_fields": {}}) == "")
lf._s3_last_modified.pop(lf.PEOPLE_KEY, None)
check("precedence: snapshot time unknown -> Dynamo older than 90 min ignored",
      _ppb(_bio_rec2) == "Pipeline edit • New point")
_fresh_ts = (datetime.now(timezone.utc) - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
bio_table.items.append({"tenant": "__bios__", "sk": "bio#5", "bio": "Fresh Dynamo", "updated_at": _fresh_ts})
check("precedence: snapshot time unknown -> Dynamo within 90 min wins",
      _ppb({"id": 5, "custom_fields": {lf.PUBLIC_BIO_FIELD: "Old Pipeline"}}) == "Fresh Dynamo")
lf._s3_last_modified[lf.PEOPLE_KEY] = datetime(2026, 8, 31, tzinfo=timezone.utc)

admin_edit = lf.render_buyer_page("2", "Sella Seller", bio_tenant, TENANT_EMAIL, key=ADMIN_KEY,
                                  view_as=TENANT_EMAIL, edit_mode=True)
check("admin view (edit_mode): bio textarea prefilled (escaped) + Save",
      'id="bio-edit-text"' in admin_edit and "Dynamo head &lt;i&gt; • Point one • Point &lt;two&gt;" in admin_edit
      and 'id="bio-edit-save"' in admin_edit and "?action=save_bio" in admin_edit)
admin_empty = lf.render_buyer_page("4", "Sella Seller", bio_tenant, TENANT_EMAIL, key=ADMIN_KEY,
                                   view_as=TENANT_EMAIL, edit_mode=True)
check("admin view: editor shown even when the bio is empty, with placeholder",
      'id="bio-edit-text"' in admin_empty and 'placeholder="Headline • point • point"' in admin_empty
      and "?action=save_bio" in admin_empty)
def _bio_card_slice(page):
    i = page.find('class="card bio-card"')
    return page[i:page.find('class="bp-slot', i)] if i >= 0 else ""
def _header_slice(page):
    i = page.find('class="card buyer-header"')
    return page[i:page.find('class="bp-slot', i)] if i >= 0 else ""
check("admin view: bio editor sits inside the bio card, below the bullets, not in the header card",
      'id="bio-edit-text"' in _bio_card_slice(admin_edit) and 'id="bio-edit-text"' not in _header_slice(admin_edit)
      and _bio_card_slice(admin_edit).find('class="bio-points"') < _bio_card_slice(admin_edit).find('id="bio-edit-text"'))
check("admin view: empty bio still renders the card with muted 'Public bio (empty)' + editor",
      ">Public bio (empty)</h2>" in _bio_card_slice(admin_empty) and 'id="bio-edit-text"' in _bio_card_slice(admin_empty)
      and 'id="bio-edit-text"' not in _header_slice(admin_empty))
_bio_tv_empty = lf.render_buyer_page("4", "Sella Seller", bio_tenant, TENANT_EMAIL, key=ADMIN_KEY,
                                     view_as=TENANT_EMAIL, edit_mode=False)
check("tenants / admin Tenant view: no empty bio card, no editor",
      "Public bio (empty)" not in _bio_tv_empty and 'id="bio-edit-text"' not in _bio_tv_empty
      and "Public bio (empty)" not in lf._bio_card_html("", []))
check("admin Tenant view (edit_mode False): no bio editor",
      'id="bio-edit-text"' not in lf.render_buyer_page("2", "Sella Seller", bio_tenant, TENANT_EMAIL, key=ADMIN_KEY,
                                                   view_as=TENANT_EMAIL, edit_mode=False))

def _bio_get(query, cookies=None):
    return {"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
            "queryStringParameters": query, "cookies": cookies or []}

tenant_edit_resp = lf.lambda_handler(_bio_get({"buyer": "2", "edit": "1"}, [tenant_cookie(TENANT_EMAIL)]), None)
check("tenant with &edit=1: page renders but no bio editor",
      tenant_edit_resp["statusCode"] == 200 and "Dynamo head" in tenant_edit_resp["body"]
      and 'id="bio-edit-text"' not in tenant_edit_resp["body"])
admin_edit_resp = lf.lambda_handler(_bio_get({"buyer": "2", "key": ADMIN_KEY, "view_as": TENANT_EMAIL, "edit": "1"}), None)
check("admin &view_as&edit=1 via handler: bio editor shown", 'id="bio-edit-text"' in admin_edit_resp["body"])
admin_cookie_resp = lf.lambda_handler(_bio_get({"buyer": "2", "key": ADMIN_KEY, "view_as": TENANT_EMAIL},
                                               ["gg_admin_view=admin"]), None)
check("admin view toggle (cookie, no &edit=1) via handler: bio editor shown",
      'id="bio-edit-text"' in admin_cookie_resp["body"])
admin_tenantview_resp = lf.lambda_handler(_bio_get({"buyer": "2", "key": ADMIN_KEY, "view_as": TENANT_EMAIL},
                                                   ["gg_admin_view=tenant"]), None)
check("admin Tenant view via handler: no bio editor",
      admin_tenantview_resp["statusCode"] == 200 and 'id="bio-edit-text"' not in admin_tenantview_resp["body"])
admin_bare_resp = lf.lambda_handler(_bio_get({"buyer": "2", "key": ADMIN_KEY}), None)
check("admin without view_as via handler: no tenant picked, no bio editor",
      'id="bio-edit-text"' not in admin_bare_resp["body"])
tenant_bulk = lf.lambda_handler(_bio_get({"view": "bios"}, [tenant_cookie(TENANT_EMAIL)]), None)
check("tenant: bulk bios route is 403 and renders no form",
      tenant_bulk["statusCode"] == 403 and "bios" not in tenant_bulk["body"])
wrongkey_bulk = lf.lambda_handler(_bio_get({"view": "bios", "key": "nope"}), None)
check("wrong key: bulk bios route is 403", wrongkey_bulk["statusCode"] == 403)
admin_bulk = lf.lambda_handler(_bio_get({"view": "bios", "key": ADMIN_KEY}), None)
check("admin: bulk bios page renders textarea + Save",
      admin_bulk["statusCode"] == 200 and '<textarea name="bios">' in admin_bulk["body"] and ">Save<" in admin_bulk["body"])

# --- Write path: Pipeline PUT first; failed PUT -> no Dynamo write
bio_calls = []

def _bio_urlopen_ok(req, timeout=15):
    bio_calls.append((req.get_method(), req.full_url, json.loads(req.data.decode())))
    return FakeHTTPResponse(200)

def _bio_urlopen_fail(req, timeout=15):
    bio_calls.append((req.get_method(), req.full_url, json.loads(req.data.decode())))
    raise lf.urllib.error.HTTPError(req.full_url, 500, "boom", {}, None)

_, bio_table = use_fixture({lf.PEOPLE_KEY: bio_people, lf.INTEREST_KEY: {"buy": {}},
                            lf.DEALS_KEY: {"deals": [deal_disc_802, deal_own_sell]}})
lf.urllib.request.urlopen = _bio_urlopen_fail
bio_fail = lf.write_public_bio("2", "Head • pt")
check("write order: failed Pipeline PUT -> error surfaced, no Dynamo attempt",
      bio_fail["pipeline_ok"] is False and bio_fail["dynamo_ok"] is None and "Pipeline" in bio_fail["error"])
check("write order: failed Pipeline PUT -> zero Dynamo writes", bio_table.puts == [] and bio_table.updates == [])

bio_calls.clear()
lf.urllib.request.urlopen = _bio_urlopen_ok
bio_ok = lf.write_public_bio("2", "Head • pt")
check("write: Pipeline PUT to /people/2.json with ONLY the bio field",
      bio_calls and bio_calls[0][0] == "PUT" and "/people/2.json?" in bio_calls[0][1]
      and "api_key=pk" in bio_calls[0][1] and "app_key=ak" in bio_calls[0][1]
      and bio_calls[0][2] == {"person": {"custom_fields": {lf.PUBLIC_BIO_FIELD: "Head • pt"}}})
bio_rec = next((i for i in bio_table.items if i.get("tenant") == "__bios__" and i.get("sk") == "bio#2"), None)
check("write: Dynamo __bios__ record upserted with bio + ISO UTC updated_at",
      bio_ok["pipeline_ok"] and bio_ok["dynamo_ok"] and bio_rec is not None and bio_rec["bio"] == "Head • pt"
      and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", bio_rec["updated_at"]))

# Inline save endpoint
def _bio_post(body):
    return {"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
            "queryStringParameters": {"action": "save_bio"}, "cookies": [], "body": json.dumps(body)}
check("save_bio: no admin key -> 403",
      lf.lambda_handler(_bio_post({"person_id": "2", "bio": "x"}), None)["statusCode"] == 403)
check("save_bio: tenant cookie without key -> 403",
      lf.lambda_handler(dict(_bio_post({"person_id": "2", "bio": "x"}), cookies=[tenant_cookie(TENANT_EMAIL)]),
                        None)["statusCode"] == 403)
check("save_bio: over-length bio -> 400",
      lf.lambda_handler(_bio_post({"key": ADMIN_KEY, "person_id": "2", "bio": "x" * 1501}), None)["statusCode"] == 400)
lf.urllib.request.urlopen = _bio_urlopen_fail
_, bio_table = use_fixture({lf.PEOPLE_KEY: bio_people, lf.INTEREST_KEY: {"buy": {}},
                            lf.DEALS_KEY: {"deals": [deal_disc_802, deal_own_sell]}})
save_fail = lf.lambda_handler(_bio_post({"key": ADMIN_KEY, "person_id": "2", "bio": "New • p"}), None)
check("save_bio: Pipeline failure -> 502 with error, no Dynamo write",
      save_fail["statusCode"] == 502 and "Pipeline" in json.loads(save_fail["body"])["error"] and bio_table.puts == [])
lf.urllib.request.urlopen = _bio_urlopen_ok
save_ok = lf.lambda_handler(_bio_post({"key": ADMIN_KEY, "person_id": "2", "bio": "New • p"}), None)
check("save_bio: success -> 200 ok", save_ok["statusCode"] == 200 and json.loads(save_ok["body"])["ok"] is True)

# Bulk POST: sequential, per-entry results; stops per person on Pipeline failure
def _bio_bulk_post(raw, key=ADMIN_KEY):
    return {"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
            "queryStringParameters": {"view": "bios", "key": key}, "cookies": [],
            "body": lf.urllib.parse.urlencode({"bios": raw})}

def _bio_urlopen_mixed(req, timeout=15):
    bio_calls.append((req.get_method(), req.full_url, json.loads(req.data.decode())))
    if "/people/5.json" in req.full_url:
        raise lf.urllib.error.HTTPError(req.full_url, 422, "bad", {}, None)
    return FakeHTTPResponse(200)

bio_calls.clear()
lf.urllib.request.urlopen = _bio_urlopen_mixed
_, bio_table = use_fixture({lf.PEOPLE_KEY: bio_people, lf.INTEREST_KEY: {"buy": {}},
                            lf.DEALS_KEY: {"deals": [deal_disc_802, deal_own_sell]}})
bulk_resp = lf.lambda_handler(_bio_bulk_post(json.dumps({"4": "Carol • a", "5": "Dave • b", "2": "Alice • c"})), None)
check("bulk POST: entries processed sequentially in input order",
      [c[1].split("/people/")[1].split(".json")[0] for c in bio_calls] == ["4", "5", "2"])
check("bulk POST: results table has the four columns",
      all(h in bulk_resp["body"] for h in ["<th>person_id</th>", "<th>Pipeline</th>", "<th>Dynamo</th>", "<th>Error</th>"]))
check("bulk POST: failed entry shows Pipeline ERR and its error text",
      "<tr><td>5</td><td>ERR</td><td>—</td><td>Pipeline: HTTP 422" in bulk_resp["body"])
check("bulk POST: good entries show OK/OK", "<tr><td>4</td><td>OK</td><td>OK</td>" in bulk_resp["body"])
check("bulk POST: failed entry never reaches Dynamo",
      not any(i.get("sk") == "bio#5" for i in bio_table.items)
      and any(i.get("sk") == "bio#4" for i in bio_table.items) and any(i.get("sk") == "bio#2" for i in bio_table.items))

bio_calls.clear()
bad_bulk = lf.lambda_handler(_bio_bulk_post(json.dumps({"4": "ok", "abc": "bad"})), None)
check("bulk POST: invalid batch -> 400, nothing written",
      bad_bulk["statusCode"] == 400 and bio_calls == [] and "not a numeric person_id" in bad_bulk["body"])
check("bulk POST: wrong key -> 403",
      lf.lambda_handler(_bio_bulk_post("{}", key="nope"), None)["statusCode"] == 403)
lf.urllib.request.urlopen = fake_urlopen


# ======================================================================
# SECTION: Notes history -- append-only person/deal notes, migration,
# visibility, escaping, buyer-page layout order
# ======================================================================
NH_A_EMAIL, NH_A_PID = "nha@example.com", 701
NH_B_EMAIL, NH_B_PID = "nhb@example.com", 702
NH_BUYER = 703
nh_people = {"people": [
    {"id": NH_A_PID, "full_name": "Ana Seller", "email": NH_A_EMAIL, "custom_fields": {}},
    {"id": NH_B_PID, "full_name": "Ben Seller", "email": NH_B_EMAIL, "custom_fields": {}},
    {"id": NH_BUYER, "first_name": "Quinn", "name": "Quinn Buyer", "email": "quinn@example.com",
     "custom_fields": {lf.PUBLIC_BIO_FIELD: "Partner at Q • Point one"}},
]}
nh_sell_a = {"id": 970001, "name": "A sell", "company": {"name": "A Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
             "custom_fields": cf_sell(), "people": [{"id": NH_A_PID}], "updated_at": "2026-08-01T00:00:00Z"}
nh_sell_b = {"id": 970002, "name": "B sell", "company": {"name": "B Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
             "custom_fields": cf_sell(), "people": [{"id": NH_B_PID}], "updated_at": "2026-08-01T00:00:00Z"}
nh_buy_a = {"id": 970003, "name": "A buy", "company": {"name": "Orbit Labs"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": NH_A_PID}, {"id": NH_BUYER}],
            "updated_at": "2026-08-02T00:00:00Z"}
nh_buy_b = {"id": 970004, "name": "B buy", "company": {"name": "Nova Inc"}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": NH_B_PID}, {"id": NH_BUYER}],
            "updated_at": "2026-08-02T00:00:00Z"}
nh_legacy_items = [
    {"tenant": NH_A_EMAIL, "sk": f"buyer-note#{NH_BUYER}", "note": "Old person note", "buyer_id": NH_BUYER,
     "updated_at": 1757000000},
    {"tenant": NH_A_EMAIL, "sk": "intro#970003", "notes": "Old deal note", "milestones": {}},
    {"tenant": NH_B_EMAIL, "sk": "intro#970004", "notes": "B private deal note", "milestones": {}},
    {"tenant": NH_B_EMAIL, "sk": f"buyer-note#{NH_BUYER}", "note": "B private person note", "buyer_id": NH_BUYER},
]
_, nh_table = use_fixture({lf.PEOPLE_KEY: nh_people, lf.INTEREST_KEY: {"buy": {}},
                           lf.DEALS_KEY: {"deals": [nh_sell_a, nh_sell_b, nh_buy_a, nh_buy_b]}},
                          table_items=[dict(i) for i in nh_legacy_items])
nh_a = lf._resolve_tenant(NH_A_EMAIL)
nh_b = lf._resolve_tenant(NH_B_EMAIL)

def _nh_item(tenant, sk):
    return next((i for i in nh_table.items if i["tenant"] == tenant and i["sk"] == sk), None)

# --- Migration: legacy -> first entry; idempotent
n1 = lf.migrate_notes_history(NH_A_EMAIL)
pn_hist = _nh_item(NH_A_EMAIL, f"buyer-note#{NH_BUYER}")["notes_history"]
dn_hist = _nh_item(NH_A_EMAIL, "intro#970003")["notes_history"]
check("migration: two legacy items migrated in tenant A's partition", n1 == 2)
check("migration: person note became the first entry, stored timestamp kept",
      len(pn_hist) == 1 and pn_hist[0]["text"] == "Old person note" and pn_hist[0]["type"] == "person"
      and pn_hist[0]["created_at"] == "2025-09-04T15:33:20Z" and pn_hist[0]["id"] == f"legacy-buyer-note#{NH_BUYER}")
check("migration: deal note with no timestamp gets the migration time + company/deal_id",
      len(dn_hist) == 1 and dn_hist[0]["text"] == "Old deal note" and dn_hist[0]["company"] == "Orbit Labs"
      and dn_hist[0]["deal_id"] == "970003" and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", dn_hist[0]["created_at"]))
check("migration: legacy single-value fields left in place (nothing lost)",
      _nh_item(NH_A_EMAIL, "intro#970003")["notes"] == "Old deal note")
n2 = lf.migrate_notes_history(NH_A_EMAIL)
check("migration idempotency: second run migrates nothing", n2 == 0)
check("migration idempotency: no duplicate entries after re-run",
      len(_nh_item(NH_A_EMAIL, f"buyer-note#{NH_BUYER}")["notes_history"]) == 1
      and len(_nh_item(NH_A_EMAIL, "intro#970003")["notes_history"]) == 1)
mig_route = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                               "queryStringParameters": {"migrate_notes": "1", "key": ADMIN_KEY}, "cookies": []}, None)
mig_route2 = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                "queryStringParameters": {"migrate_notes": "1", "key": ADMIN_KEY}, "cookies": []}, None)
check("migration route: admin run migrates tenant B, re-run migrates 0",
      json.loads(mig_route["body"])["migrated_items"] == 2 and json.loads(mig_route2["body"])["migrated_items"] == 0)
check("migration route: tenant cookie -> 403",
      lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                         "queryStringParameters": {"migrate_notes": "1"},
                         "cookies": [tenant_cookie(NH_A_EMAIL)]}, None)["statusCode"] == 403)

# --- Append: two saves -> two new entries, newest first
lf.urllib.request.urlopen = fake_urlopen2
def _nh_note_post(action, body, email):
    return lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": {"action": action}, "cookies": [tenant_cookie(email)],
                              "body": json.dumps(body)}, None)
r1 = _nh_note_post("update_buyer_note", {"buyer_id": NH_BUYER, "note": "First save"}, NH_A_EMAIL)
r2 = _nh_note_post("update_buyer_note", {"buyer_id": NH_BUYER, "note": "Second save"}, NH_A_EMAIL)
pn_hist = _nh_item(NH_A_EMAIL, f"buyer-note#{NH_BUYER}")["notes_history"]
check("append (person): two saves -> 200 each, two new entries after the migrated one",
      r1["statusCode"] == 200 and r2["statusCode"] == 200
      and [e["text"] for e in pn_hist] == ["Old person note", "First save", "Second save"])
check("append (person): entry fields complete",
      set(pn_hist[-1]) == {"id", "type", "company", "deal_id", "text", "author_email", "author_name", "created_at"}
      and pn_hist[-1]["author_email"] == NH_A_EMAIL and pn_hist[-1]["author_name"] == "Ana Seller")
d1 = _nh_note_post("update_intro", {"deal_id": "970003", "notes": "Deal save one"}, NH_A_EMAIL)
d2 = _nh_note_post("update_intro", {"deal_id": "970003", "notes": "Deal save two"}, NH_A_EMAIL)
dn_hist = _nh_item(NH_A_EMAIL, "intro#970003")["notes_history"]
check("append (deal): two saves -> two entries, earlier ones kept",
      d1["statusCode"] == 200 and d2["statusCode"] == 200
      and [e["text"] for e in dn_hist] == ["Old deal note", "Deal save one", "Deal save two"])
check("append (deal): response carries the entry (company tag) for the no-reload prepend",
      json.loads(d2["body"])["entry"]["tag"] == "Orbit Labs" and json.loads(d2["body"])["entry"]["text"] == "Deal save two")
check("append (deal): an audit item written per save",
      sum(1 for p in nh_table.puts if p and str(p.get("sk", "")).startswith("audit#970003#")) == 2)
d_dup = _nh_note_post("update_intro", {"deal_id": "970003", "notes": "Deal save two"}, NH_A_EMAIL)
check("append (deal): re-posting the unchanged latest text (Active Intros blur) adds no entry",
      d_dup["statusCode"] == 200 and len(_nh_item(NH_A_EMAIL, "intro#970003")["notes_history"]) == 3)
check("append (person): blank note rejected, nothing appended",
      _nh_note_post("update_buyer_note", {"buyer_id": NH_BUYER, "note": "   "}, NH_A_EMAIL)["statusCode"] == 400
      and len(_nh_item(NH_A_EMAIL, f"buyer-note#{NH_BUYER}")["notes_history"]) == 3)

nh_hist_a = [e["text"] for e, _o in lf._buyer_note_history_entries(NH_BUYER, nh_a, NH_A_EMAIL, False)]
check("history order: newest first",
      nh_hist_a.index("Deal save two") < nh_hist_a.index("Deal save one")
      and nh_hist_a.index("Second save") < nh_hist_a.index("First save")
      and nh_hist_a[-1] == "Old person note")

# --- Visibility
check("visibility: tenant A sees none of tenant B's person/deal notes",
      "B private deal note" not in nh_hist_a and "B private person note" not in nh_hist_a)
nh_hist_b = [e["text"] for e, _o in lf._buyer_note_history_entries(NH_BUYER, nh_b, NH_B_EMAIL, False)]
check("visibility: tenant B sees only their own notes",
      set(nh_hist_b) == {"B private deal note", "B private person note"})
nh_hist_admin = [e["text"] for e, _o in lf._buyer_note_history_entries(NH_BUYER, nh_a, NH_A_EMAIL, True)]
check("visibility: admin sees every author's entries",
      all(t in nh_hist_admin for t in ("B private deal note", "B private person note", "Second save", "Deal save two",
                                        "Old person note")))
nh_page_a = lf.render_buyer_page(NH_BUYER, "Ana Seller", nh_a, NH_A_EMAIL, key=None, view_as=None, edit_mode=False)
check("visibility: tenant A's rendered page leaks nothing of tenant B's",
      "B private" not in nh_page_a and "Nova Inc" not in nh_page_a)
nh_page_admin = lf.render_buyer_page(NH_BUYER, "Admin", nh_a, NH_A_EMAIL, key=ADMIN_KEY, view_as=NH_A_EMAIL,
                                     edit_mode=True)
check("visibility: admin page shows tenant B's notes, labelled with tenant B",
      "B private deal note" in nh_page_admin and '<span class="nh-owner">· Ben Seller</span>' in nh_page_admin)
check("tenant B cannot append to tenant A's deal note -> 403",
      _nh_note_post("update_intro", {"deal_id": "970003", "notes": "hijack"}, NH_B_EMAIL)["statusCode"] == 403
      and len(_nh_item(NH_A_EMAIL, "intro#970003")["notes_history"]) == 3)

# --- Escaping and line breaks
esc_row = lf._note_history_row_html({"type": "deal", "company": "<Co>", "author_name": "A & B",
                                     "text": "line <one>\nline \"two\"", "created_at": "2026-09-23T12:00:00Z"})
check("escaping: text, tag and author escaped; newline -> <br>",
      "line &lt;one&gt;<br>line &quot;two&quot;" in esc_row and "&lt;Co&gt;" in esc_row and "A &amp; B" in esc_row
      and "<one>" not in esc_row)
check("date format: 'Sep 23, 2026'", "Sep 23, 2026" in esc_row)
check("type tag: person entries tagged 'Person'",
      ">Person</span>" in lf._note_history_row_html({"type": "person", "text": "x", "created_at": ""}))

# --- Layout order
nh_body = nh_page_a[nh_page_a.find('<div class="buyer-columns">'):]
nh_left = nh_body.split('<div class="buyer-col-left">')[1].split('<div class="buyer-col-right">')[0]
nh_right = nh_body.split('<div class="buyer-col-right">')[1]
check("layout: header card is the first left-column card", nh_left.find('class="card buyer-header"') == nh_left.find('class="card'))
check("layout: left column slots header(o1) -> bio(o2) -> firm(o5) -> Notes history(o6)",
      0 <= nh_left.find('bp-slot bp-o1') < nh_left.find('bp-slot bp-o2') < nh_left.find('bp-slot bp-o5')
      < nh_left.find('bp-slot bp-o6') < nh_left.find(">Notes history</h2>")
      and nh_left.find('class="card buyer-header"') < nh_left.find('bp-slot bp-o2'))
check("layout: Deals with you is the first right-column card",
      nh_right.find('class="card') == nh_right.find('class="card buyer-track-card"'))
check("layout: right column order Deals with you -> person note -> deal note -> standing slot",
      nh_right.find("Deals with you") < nh_right.find("Your notes on Quinn") < nh_right.find("Deal notes: Orbit Labs")
      < nh_right.find('bp-slot bp-o7'))
check("layout: mobile order classes (header 1, bio 2, deals 3, inputs 4, firm 5, history 6, standing 7)",
      all(f'bp-slot bp-o{i}' in nh_body for i in range(1, 8))
      and ".bp-o7 {{" not in nh_page_a and ".bp-o7 { order: 7; }" in nh_page_a)
check("layout: old side-by-side private-notes card is gone", "buyer-top-row" not in nh_page_a)
lf.urllib.request.urlopen = fake_urlopen


# ======================================================================
# SECTION: Domain team tenancy -- corporate-domain teams, free-mail /
# academic / blocklisted individuals, TENANT_BLOCKLIST, team notes
# ======================================================================
_saved_tenant_blocklist = set(lf.TENANT_BLOCKLIST)
_saved_domain_blocklist = set(lf.DOMAIN_SHARING_BLOCKLIST)
lf.DOMAIN_SHARING_BLOCKLIST = {"bigbank.com"}
lf.TENANT_BLOCKLIST = _saved_tenant_blocklist | {"tom@acmecap.com"}

check("domain class: gmail.com is not corporate", not lf._is_corporate_domain("gmail.com"))
check("domain class: .edu is not corporate", not lf._is_corporate_domain("mit.edu"))
check("domain class: .ac.uk / .ac.jp are not corporate",
      not lf._is_corporate_domain("ox.ac.uk") and not lf._is_corporate_domain("u-tokyo.ac.jp"))
check("domain class: DOMAIN_SHARING_BLOCKLIST domain is not corporate", not lf._is_corporate_domain("bigbank.com"))
check("domain class: an ordinary firm domain is corporate", lf._is_corporate_domain("acmecap.com"))
check("domain class: every listed free-mail domain present",
      {"yahoo.co.uk", "proton.me", "163.com", "tutanota.com", "i.ua", "t-online.de"} <= lf.FREE_MAIL_DOMAINS
      and len(lf.FREE_MAIL_DOMAINS) == 45)

TT_BUYER = 850
tt_people = {"people": [
    {"id": 801, "full_name": "Alice Acme", "email": "alice@acmecap.com", "company_id": 5001,
     "company_name": "Acme Capital", "custom_fields": {}},
    # Colleague: CRM record, no deal linkage, messy case/whitespace, different company_id.
    {"id": 802, "full_name": "Bob Acme", "email": "  Bob@AcmeCap.COM ", "company_id": 5002,
     "company_name": "Acme Ventures", "custom_fields": {}},
    # Bob's company colleague on gmail, with his own sell deal -> team sees it via firm scope.
    {"id": 803, "full_name": "Dan Gmail", "email": "dan@gmail.com", "company_id": 5002,
     "company_name": "Acme Ventures", "custom_fields": {}},
    {"id": 804, "full_name": "Tom Blocked", "email": "tom@acmecap.com", "company_id": 5001, "custom_fields": {}},
    {"id": 810, "full_name": "Gina Gmail", "email": "gina@gmail.com", "custom_fields": {}},
    {"id": 811, "full_name": "Gus Gmail", "email": "gus@gmail.com", "custom_fields": {}},
    {"id": 820, "full_name": "Eve Edu", "email": "eve@mit.edu", "custom_fields": {}},
    {"id": 821, "full_name": "Ed Edu", "email": "ed@mit.edu", "custom_fields": {}},
    {"id": 822, "full_name": "Oli Ox", "email": "oli@ox.ac.uk", "custom_fields": {}},
    {"id": 823, "full_name": "Ola Ox", "email": "ola@ox.ac.uk", "custom_fields": {}},
    {"id": 824, "full_name": "Bea Bank", "email": "bea@bigbank.com", "custom_fields": {}},
    {"id": 825, "full_name": "Ben Bank", "email": "ben@bigbank.com", "custom_fields": {}},
    {"id": 830, "full_name": "Zed Zeta", "email": "zed@zeta.io", "company_id": 6001,
     "company_name": "Zeta Partners", "custom_fields": {}},
    {"id": TT_BUYER, "first_name": "Xena", "full_name": "Xena Buyer", "email": "xena@buyerfund.com",
     "custom_fields": {}},
]}

def _tt_sell(did, company, pid):
    return {"id": did, "name": f"{company} sell", "company": {"name": company}, "deal_stage": {"id": lf.STAGE_FIRM},
            "custom_fields": cf_sell(), "people": [{"id": pid}], "updated_at": "2026-08-01T00:00:00Z"}

def _tt_buy(did, company, pid):
    return {"id": did, "name": f"{company} buy", "company": {"name": company}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(7207579), "people": [{"id": pid}, {"id": TT_BUYER}],
            "updated_at": "2026-08-02T00:00:00Z"}

tt_deals = [
    _tt_sell(980001, "Widget Co", 801), _tt_buy(980101, "Widget Co", 801),
    _tt_sell(980002, "Gadget Co", 803),
    _tt_sell(980003, "Gizmo Co", 810), _tt_buy(980103, "Gizmo Co", 810),
    _tt_sell(980004, "Gear Co", 811),
    _tt_sell(980005, "Edu Sell Co", 820), _tt_sell(980006, "Ox Sell Co", 822),
    _tt_sell(980007, "Bank Sell Co", 824),
    _tt_sell(980008, "Zeta Target", 830), _tt_buy(980108, "Zeta Target", 830),
    _tt_sell(980009, "Tom Sell Co", 804),
]
_, tt_table = use_fixture({lf.PEOPLE_KEY: tt_people, lf.INTEREST_KEY: {"buy": {}},
                           lf.DEALS_KEY: {"deals": tt_deals}})

tt_idx = lf._tenant_index()
check("team: Bob (CRM record, no deals) is enrolled on the acmecap.com team",
      tt_idx.get("bob@acmecap.com", {}).get("team_domain") == "acmecap.com")
check("team: case/whitespace in the CRM email normalized", "bob@acmecap.com" in tt_idx
      and lf._resolve_tenant("  BOB@ACMECAP.com ") is not None)
check("team: a same-domain email with no CRM record is not enrolled", lf._resolve_tenant("carl@acmecap.com") is None)
check("team: TENANT_BLOCKLIST removes Tom even though he is at the team domain and has a deal",
      lf._resolve_tenant("tom@acmecap.com") is None)
check("individual: gmail seller has no team", tt_idx["gina@gmail.com"]["team_domain"] is None)
check("individual: .edu and .ac.uk sellers have no team",
      tt_idx["eve@mit.edu"]["team_domain"] is None and tt_idx["oli@ox.ac.uk"]["team_domain"] is None)
check("individual: .edu / .ac.uk colleagues without deals are not enrolled",
      lf._resolve_tenant("ed@mit.edu") is None and lf._resolve_tenant("ola@ox.ac.uk") is None)
check("individual: DOMAIN_SHARING_BLOCKLIST seller falls back to individual tenancy",
      tt_idx["bea@bigbank.com"]["team_domain"] is None and lf._resolve_tenant("ben@bigbank.com") is None)
check("team: gmail colleague Dan is NOT a team member (individual)", tt_idx["dan@gmail.com"]["team_domain"] is None)
check("team: the deal's owning partition is still its seller, never a non-seller teammate",
      lf._tenant_email_for_deal(tt_deals[1]) == "alice@acmecap.com")

def _tt_get(email, tab="mydeals", extra=None):
    q = {"tab": tab}
    q.update(extra or {})
    return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": q,
                              "cookies": [tenant_cookie(email)]}, None)

bob_resp = _tt_get("BOB@acmecap.com")
check("team: Bob (no deals of his own) sees the team's deals (Alice's Widget Co)",
      bob_resp["statusCode"] == 200 and "Widget Co" in bob_resp["body"])
check("team: Bob also sees firm-scope deals of his own company (Dan's Gadget Co)", "Gadget Co" in bob_resp["body"])
check("team: Bob sees nothing of other teams / individuals",
      not any(c in bob_resp["body"] for c in ("Zeta Target", "Gizmo Co", "Gear Co", "Bank Sell Co")))
alice_resp = _tt_get("alice@acmecap.com")
check("team: Alice sees the same team deal set (Widget Co + Gadget Co)",
      "Widget Co" in alice_resp["body"] and "Gadget Co" in alice_resp["body"])
check("team: Alice and Bob get the same firm-scope person set",
      lf._firm_person_ids(801) == lf._firm_person_ids(802))
carl_resp = _tt_get("carl@acmecap.com")
check("team: same-domain email without a CRM record is denied (not-a-tenant page)",
      lf.NOT_ENABLED_MESSAGE in carl_resp["body"] and "Widget Co" not in carl_resp["body"])
tom_resp = _tt_get("tom@acmecap.com")
check("team: TENANT_BLOCKLIST member denied", lf.NOT_ENABLED_MESSAGE in tom_resp["body"])
dan_resp = _tt_get("dan@gmail.com")
check("individual: Dan (gmail) keeps his own company-firm scope only -- no Widget Co",
      "Gadget Co" in dan_resp["body"] and "Widget Co" not in dan_resp["body"])
gina_resp = _tt_get("gina@gmail.com")
gus_resp = _tt_get("gus@gmail.com")
check("individual: gmail Gina sees only her own deals",
      "Gizmo Co" in gina_resp["body"] and "Gear Co" not in gina_resp["body"] and "Widget Co" not in gina_resp["body"])
check("individual: gmail Gus sees nothing of Gina's", "Gear Co" in gus_resp["body"] and "Gizmo Co" not in gus_resp["body"])
check("individual: .edu Eve sees only her own", "Edu Sell Co" in _tt_get("eve@mit.edu")["body"]
      and "Ox Sell Co" not in _tt_get("eve@mit.edu")["body"])
check("individual: blocklisted-domain Bea sees only her own",
      "Bank Sell Co" in _tt_get("bea@bigbank.com")["body"] and "Widget Co" not in _tt_get("bea@bigbank.com")["body"])
check("team: identical anonymized buyer codes for every team member",
      lf._anon_buyer_code("alice@acmecap.com", 12345) == lf._anon_buyer_code("bob@acmecap.com", 12345))
check("individual: anonymized codes still differ between individual tenants",
      lf._anon_buyer_code("gina@gmail.com", 12345) != lf._anon_buyer_code("gus@gmail.com", 12345))
bob_intros = _tt_get("bob@acmecap.com", tab="intros")
check("team: Bob's Active Intros shows the team's intro (Widget Co)",
      bob_intros["statusCode"] == 200 and "Widget Co" in bob_intros["body"])

# --- Admin: grouped picker, view_as any member
tt_entries = lf._eligible_tenants_list()
acme_rows = [e for e in tt_entries if e.get("team_domain") == "acmecap.com"]
check("admin picker: acmecap.com members grouped under '<Firm> (<domain>) — N members'",
      {e["email"] for e in acme_rows} == {"alice@acmecap.com", "bob@acmecap.com"}
      and all(e["group"] == "Acme Capital (acmecap.com) — 2 members" for e in acme_rows))
check("admin picker: team rows are contiguous", [e.get("team_domain") for e in tt_entries].count("acmecap.com") == 2
      and abs(tt_entries.index(acme_rows[0]) - tt_entries.index(acme_rows[1])) == 1)
check("admin picker: individual tenants listed as today (no group)",
      next(e for e in tt_entries if e["email"] == "gina@gmail.com").get("group") is None)
tt_search_html, tt_search_js = lf._tenant_search_html(ADMIN_KEY, None)
check("admin picker: script renders team group headers", "gg-tenant-search-group" in tt_search_js
      and "Acme Capital (acmecap.com) \\u2014 2 members" in tt_search_js)
tt_admin_bob = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                  "queryStringParameters": {"key": ADMIN_KEY, "view_as": "bob@acmecap.com",
                                                            "tab": "mydeals"}, "cookies": []}, None)
check("admin view_as a no-deal team member renders the team view",
      tt_admin_bob["statusCode"] == 200 and "Widget Co" in tt_admin_bob["body"] and "Gadget Co" in tt_admin_bob["body"])

# --- Notes: shared within a team, isolated across teams, individual stays private
lf.urllib.request.urlopen = fake_urlopen2
def _tt_post(action, body, email):
    return lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": {"action": action}, "cookies": [tenant_cookie(email)],
                              "body": json.dumps(body)}, None)
r_alice_deal = _tt_post("update_intro", {"deal_id": "980101", "notes": "Alice deal note"}, "alice@acmecap.com")
r_bob_person = _tt_post("update_buyer_note", {"buyer_id": TT_BUYER, "note": "Bob person note"}, "bob@acmecap.com")
r_bob_deal = _tt_post("update_intro", {"deal_id": "980101", "notes": "Bob deal note on Alice's intro"},
                      "bob@acmecap.com")
r_bob_status = _tt_post("update_intro", {"deal_id": "980101", "milestone_step": "NDA", "milestone_checked": True},
                        "bob@acmecap.com")
r_zed_person = _tt_post("update_buyer_note", {"buyer_id": TT_BUYER, "note": "Zed private"}, "zed@zeta.io")
r_zed_deal = _tt_post("update_intro", {"deal_id": "980108", "notes": "Zed deal note"}, "zed@zeta.io")
r_gina_person = _tt_post("update_buyer_note", {"buyer_id": TT_BUYER, "note": "Gina private"}, "gina@gmail.com")
r_zed_hijack = _tt_post("update_intro", {"deal_id": "980101", "notes": "Zed hijack"}, "zed@zeta.io")
check("notes: all legitimate saves -> 200",
      all(r["statusCode"] == 200 for r in (r_alice_deal, r_bob_person, r_bob_deal, r_zed_person, r_zed_deal,
                                           r_gina_person)))
check("firm/team writes: a teammate can also change status on another member's intro, audited as the teammate",
      r_bob_status["statusCode"] == 200
      and any(p and p.get("actor") == "bob@acmecap.com" and p.get("tenant") == "alice@acmecap.com"
              and str(p.get("sk", "")).startswith("audit#980101#") and (p.get("new") or {}).get("milestones")
              for p in tt_table.puts))
check("notes: another team cannot write a note on this team's intro", r_zed_hijack["statusCode"] == 403)
tt_item = next(i for i in tt_table.items if i["tenant"] == "alice@acmecap.com" and i["sk"] == "intro#980101")
check("notes: Bob's deal note lands on the owning item with Bob as author",
      tt_item["notes_history"][-1]["text"] == "Bob deal note on Alice's intro"
      and tt_item["notes_history"][-1]["author_name"] == "Bob Acme"
      and tt_item["notes_history"][-1]["author_email"] == "bob@acmecap.com")

def _tt_hist(email, pid):
    tenant = lf._resolve_tenant(email)
    return [(e["text"], e["author_name"]) for e, _o in lf._buyer_note_history_entries(TT_BUYER, tenant, email, False)]

h_alice = _tt_hist("alice@acmecap.com", 801)
h_bob = _tt_hist("bob@acmecap.com", 802)
check("notes shared in team: Alice sees Bob's person note and both deal notes with author names",
      ("Bob person note", "Bob Acme") in h_alice and ("Alice deal note", "Alice Acme") in h_alice
      and ("Bob deal note on Alice's intro", "Bob Acme") in h_alice)
check("notes shared in team: Bob sees exactly what Alice sees", sorted(h_alice) == sorted(h_bob))
check("notes isolated across teams: acme sees nothing of Zed's; Zed sees nothing of acme's",
      not any("Zed" in t for t, _a in h_alice)
      and not any(t in ("Bob person note", "Alice deal note") for t, _a in _tt_hist("zed@zeta.io", 830)))
check("individual notes private: Gina's note visible to Gina only",
      ("Gina private", "Gina Gmail") in _tt_hist("gina@gmail.com", 810)
      and not any(t == "Gina private" for t, _a in h_alice + _tt_hist("zed@zeta.io", 830)))
tt_admin_hist = [e["text"] for e, _o in lf._buyer_note_history_entries(
    TT_BUYER, lf._resolve_tenant("alice@acmecap.com"), "alice@acmecap.com", True)]
check("notes: admin sees every team's and individual's entries",
      all(t in tt_admin_hist for t in ("Bob person note", "Alice deal note", "Zed private", "Zed deal note",
                                        "Gina private")))
tt_bob_page = lf.render_buyer_page(TT_BUYER, "Bob Acme", lf._resolve_tenant("bob@acmecap.com"), "bob@acmecap.com")
check("labels: team person-note subtitle names the domain",
      "About this person, across all deals. Visible to your team at acmecap.com and Gracia Group." in tt_bob_page)
check("labels: team deal-note input for the teammate's intro, domain subtitle",
      ">Deal notes: Widget Co</h2>" in tt_bob_page
      and "About this intro only. Visible to your team at acmecap.com and Gracia Group." in tt_bob_page)
check("labels: team page history shows teammate authors", '<span class="nh-author">Alice Acme</span>' in tt_bob_page)
tt_gina_page = lf.render_buyer_page(TT_BUYER, "Gina Gmail", lf._resolve_tenant("gina@gmail.com"), "gina@gmail.com")
check("labels: individual tenant subtitle says 'you'",
      "About this person, across all deals. Visible to you and Gracia Group." in tt_gina_page
      and "Bob person note" not in tt_gina_page)


# --- Company teams (membership by Pipeline company_id) ---
_saved_company_blocklist = set(lf.COMPANY_SHARING_BLOCKLIST)
ct_people = {"people": [
    {"id": 901, "full_name": "Brian Ignite", "email": "brian@teamignite.ventures", "company_id": 7001,
     "company_name": "Team Ignite", "custom_fields": {}},
    {"id": 902, "full_name": "Mattia Ignite", "email": "mattia@teamignite.vc", "company_id": 7001,
     "company_name": "Team Ignite", "custom_fields": {}},
    # (b) same company_name, different company_id -> not merged
    {"id": 903, "full_name": "Nora Namesake", "email": "nora@otherignite.com", "company_id": 7002,
     "company_name": "Team Ignite", "custom_fields": {}},
    # (c) blocklisted company
    {"id": 904, "full_name": "Sam Bank", "email": "sam@gmail.com", "company_id": 7003,
     "company_name": "Huge Bank", "custom_fields": {}},
    {"id": 905, "full_name": "Sue Bank", "email": "sue@hugebank.org", "company_id": 7003,
     "company_name": "Huge Bank", "custom_fields": {}},
    # (d) gmail-only seller + company-mate
    {"id": 906, "full_name": "Gil Gmail", "email": "gil@gmail.com", "company_id": 7004,
     "company_name": "Gil Partners", "custom_fields": {}},
    {"id": 907, "full_name": "Pam Mate", "email": "pam@yahoo.com", "company_id": 7004,
     "company_name": "Gil Partners", "custom_fields": {}},
    # (e) Hal is a seller on domain team halcap.com; Ivy is on domain team ivycap.com
    #     (seller Ian) but shares Hal's company_id -> Ivy never moves.
    {"id": 908, "full_name": "Hal Cap", "email": "hal@halcap.com", "company_id": 7005,
     "company_name": "Hal Capital", "custom_fields": {}},
    {"id": 909, "full_name": "Ian Ivy", "email": "ian@ivycap.com", "company_id": 7006,
     "company_name": "Ivy Capital", "custom_fields": {}},
    {"id": 910, "full_name": "Ivy Ivy", "email": "ivy@ivycap.com", "company_id": 7005,
     "company_name": "Hal Capital", "custom_fields": {}},
    {"id": 911, "full_name": "Lone Gmail", "email": "lone@gmail.com", "company_id": 7007,
     "company_name": "Lone LLC", "custom_fields": {}},
]}
ct_deals = [_tt_sell(990001, "Ignite Co", 901), _tt_sell(990002, "Bank Co", 904),
            _tt_sell(990003, "Gil Co", 906), _tt_sell(990004, "Hal Co", 908),
            _tt_sell(990005, "Ian Co", 909), _tt_sell(990006, "Lone Co", 911)]
lf.COMPANY_SHARING_BLOCKLIST = {7003}
use_fixture({lf.PEOPLE_KEY: ct_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": ct_deals}})
ct_idx = lf._tenant_index()
check("company team (a): Mattia (different domain, same company_id) is a tenant on Brian's team",
      ct_idx.get("mattia@teamignite.vc", {}).get("team_domain") == "teamignite.ventures"
      and ct_idx["brian@teamignite.ventures"]["team_domain"] == "teamignite.ventures")
check("company team (a): Brian and Mattia share the anon key team#teamignite.ventures",
      lf._anon_key_for("mattia@teamignite.vc") == lf._anon_key_for("brian@teamignite.ventures")
      == "team#teamignite.ventures"
      and lf._anon_buyer_code("mattia@teamignite.vc", 1) == lf._anon_buyer_code("brian@teamignite.ventures", 1))
check("company team (a): team members/partitions include Mattia",
      lf._tenant_teams()["teamignite.ventures"]["member_emails"] == ["brian@teamignite.ventures", "mattia@teamignite.vc"])
check("company team (b): same company_name, different company_id -> not merged",
      lf._resolve_tenant("nora@otherignite.com") is None)
check("company team (c): COMPANY_SHARING_BLOCKLIST company -> no merge",
      lf._resolve_tenant("sue@hugebank.org") is None and ct_idx["sam@gmail.com"]["team_domain"] is None)
check("company team (d): gmail seller + company-mate -> team company-7004",
      ct_idx["gil@gmail.com"]["team_domain"] == "company-7004"
      and ct_idx.get("pam@yahoo.com", {}).get("team_domain") == "company-7004"
      and lf._anon_key_for("pam@yahoo.com") == "team#company-7004"
      and lf._tenant_teams()["company-7004"]["name"] == "Gil Partners")
check("company team (d): label names the company",
      lf._note_visibility_text("pam@yahoo.com") == "Visible to your team at Gil Partners and Gracia Group.")
check("company team (e): a person already on a domain team is never moved",
      ct_idx["ivy@ivycap.com"]["team_domain"] == "ivycap.com" and ct_idx["hal@halcap.com"]["team_domain"] == "halcap.com"
      and lf._tenant_teams()["halcap.com"]["member_emails"] == ["hal@halcap.com"])
check("company team: a lone gmail seller with no company-mates stays individual",
      ct_idx["lone@gmail.com"]["team_domain"] is None and lf._anon_key_for("lone@gmail.com") == "lone@gmail.com")
ct_rows = [e for e in lf._eligible_tenants_list() if e.get("team_domain") == "teamignite.ventures"]
check("company team: admin picker groups Mattia under Brian's team",
      {e["email"] for e in ct_rows} == {"brian@teamignite.ventures", "mattia@teamignite.vc"})
lf.COMPANY_SHARING_BLOCKLIST = _saved_company_blocklist

# --- Intermediary rule (INTERMEDIARY_RULE_ENABLED, off for now) ---
def _ir_cf(transactor=None, pdr=None):
    cf = {}
    if transactor is not None:
        cf["custom_label_3759163"] = transactor
    if pdr is not None:
        cf["custom_label_4011837"] = pdr
    return cf
ir_people = {"people": [
    {"id": 951, "full_name": "Brian Ignite", "email": "brian@teamignite.ventures", "company_id": 7101,
     "company_name": "Team Ignite", "custom_fields": _ir_cf([6484810])},
    {"id": 952, "full_name": "Mattia Ignite", "email": "mattia@teamignite.vc", "company_id": 7101,
     "company_name": "Team Ignite", "custom_fields": {}},
    # intermediary company-mate of a normal seller
    {"id": 953, "full_name": "Carl CoBroker", "email": "carl@other.vc", "company_id": 7101,
     "company_name": "Team Ignite", "custom_fields": _ir_cf([6577160])},
    # intermediary domain-mate (different company)
    {"id": 954, "full_name": "Dora Finder", "email": "dora@teamignite.ventures", "company_id": 7199,
     "company_name": "Elsewhere", "custom_fields": _ir_cf(6888332, 7218527)},
    # Referral - Client, not an intermediary, at Brian's company
    {"id": 955, "full_name": "Rita Referred", "email": "rita@teamignite.vc", "company_id": 7101,
     "company_name": "Team Ignite", "custom_fields": _ir_cf([6484810], [7218570])},
    # intermediary SELLER without Partner - Registered, with a domain-mate and company-mate
    {"id": 956, "full_name": "Ivan Inter", "email": "ivan@brokerco.com", "company_id": 7201,
     "company_name": "Broker Co", "custom_fields": _ir_cf([6888333], [7218527])},
    {"id": 957, "full_name": "Bea Broker", "email": "bea@brokerco.com", "company_id": 7202,
     "company_name": "Broker Two", "custom_fields": {}},
    {"id": 958, "full_name": "Cal Broker", "email": "cal@gmail.com", "company_id": 7201,
     "company_name": "Broker Co", "custom_fields": {}},
    # intermediary SELLER with Partner - Registered
    {"id": 959, "full_name": "Pat Partner", "email": "pat@partnerco.com", "company_id": 7301,
     "company_name": "Partner Co", "custom_fields": _ir_cf([6577160, 6484810], [7218528])},
]}
ir_deals = [_tt_sell(990101, "Ignite Co", 951), _tt_sell(990102, "Broker Deal", 956),
            _tt_sell(990103, "Partner Deal", 959)]
use_fixture({lf.PEOPLE_KEY: ir_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": ir_deals}})
check("intermediary rule: ON; Partner Desk Response in slim custom fields; no 'type' slim field",
      lf.INTERMEDIARY_RULE_ENABLED is True and "custom_label_4011837" in lf.PEOPLE_SLIM_CUSTOM_FIELDS
      and "type" not in lf.PEOPLE_SLIM_FIELDS and not hasattr(lf, "CONTACT_RULE_ENABLED"))
ir_off = lf._build_tenant_index(intermediary_rule=False)
check("intermediary rule off: current behavior (intermediaries still get access)",
      "ivan@brokerco.com" in ir_off and "carl@other.vc" in ir_off and "rita@teamignite.vc" in ir_off)
ir_on = lf._build_tenant_index(intermediary_rule=True)
check("intermediary rule: intermediary seller without Partner - Registered -> no access",
      "ivan@brokerco.com" not in ir_on and ir_on.blocked.get("ivan@brokerco.com") == "intermediary")
check("intermediary rule: intermediary seller with Partner - Registered -> access",
      ir_on.get("pat@partnerco.com", {}).get("is_seller") is True)
check("intermediary rule: intermediary company-mate of a normal seller -> no access", "carl@other.vc" not in ir_on)
check("intermediary rule: intermediary domain-mate -> no access", "dora@teamignite.ventures" not in ir_on)
check("intermediary rule: Referral - Client non-intermediary -> no access",
      "rita@teamignite.vc" not in ir_on and ir_on.blocked.get("rita@teamignite.vc") == "referral_client")
check("intermediary rule: blocked seller's domain/company forms no team",
      "bea@brokerco.com" not in ir_on and "cal@gmail.com" not in ir_on
      and "brokerco.com" not in ir_on.teams and "company-7201" not in ir_on.teams)
check("intermediary rule: Brian/Mattia team unchanged, blocked people not in member list",
      ir_on.get("mattia@teamignite.vc", {}).get("team_domain") == "teamignite.ventures"
      and ir_on.teams["teamignite.ventures"]["member_emails"] == ["brian@teamignite.ventures", "mattia@teamignite.vc"]
      and 953 not in ir_on.teams["teamignite.ventures"]["person_ids"])
check("intermediary rule: multi-select transactor type (list) handled", lf._person_block_reason(
      {"custom_fields": _ir_cf([6484810, 6888332])}) == "intermediary"
      and lf._person_block_reason({"custom_fields": _ir_cf([6484810])}) is None)

_saved_ir = lf.INTERMEDIARY_RULE_ENABLED
lf.INTERMEDIARY_RULE_ENABLED = True
use_fixture({lf.PEOPLE_KEY: ir_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": ir_deals}})
_ir_ivan = _tt_get("ivan@brokerco.com")
check("intermediary rule: blocked intermediary sign-in -> not-a-tenant page with Partner Desk text + link",
      "Blockbook isn&#x27;t available to co-brokers or foreign finders. See how to work with Gracia Group:" in _ir_ivan["body"]
      or "Blockbook isn't available to co-brokers or foreign finders. See how to work with Gracia Group:" in _ir_ivan["body"])
check("intermediary rule: blocked page links the Partner Desk",
      'href="https://trades.graciagroup.com/?view=partner-desk"' in _ir_ivan["body"] and "Ignite Co" not in _ir_ivan["body"])
check("intermediary rule: blocked page has no sell-order line but keeps Sign out",
      "Submit a sell order" not in _ir_ivan["body"] and "Sign out" in _ir_ivan["body"])
_ir_rita = _tt_get("rita@teamignite.vc")
check("intermediary rule: Referral - Client sign-in -> plain not-a-tenant page, no Partner Desk link",
      lf.NOT_ENABLED_MESSAGE in _ir_rita["body"] and "partner-desk" not in _ir_rita["body"])
check("intermediary rule: normal non-tenant still gets the plain page",
      "partner-desk" not in _tt_get("nobody@nowhere.com")["body"])
lf.INTERMEDIARY_RULE_ENABLED = _saved_ir

# --- Rainmaker + platform blocks (same switch) ---
rp_people = {"people": [
    {"id": 951, "full_name": "Brian Ignite", "email": "brian@teamignite.ventures", "company_id": 7101,
     "company_name": "Team Ignite", "custom_fields": {}},
    {"id": 952, "full_name": "Mattia Ignite", "email": "mattia@teamignite.vc", "company_id": 7101,
     "company_name": "Team Ignite", "custom_fields": {}},
    # Rainmaker by domain (a seller, Partner - Registered) -> still blocked
    {"id": 961, "full_name": "Rae Maker", "email": "rae@gmail.com",
     "emails": [{"address": "rae@RainmakerSecurities.com"}], "company_id": 7401,
     "company_name": "Rae LLC", "custom_fields": _ir_cf([6577160], [7218528])},
    # Rainmaker by company name, non-Rainmaker domain
    {"id": 962, "full_name": "Ron Maker", "email": "ron@rmsalt.com", "company_id": 7402,
     "company_name": "  Rainmaker Securities ", "custom_fields": {}},
    # Platform seller by domain + a colleague at the same domain and company
    {"id": 963, "full_name": "Pia Platform", "email": "pia@equityzen.com", "company_id": 7501,
     "company_name": "EquityZen", "custom_fields": {}},
    {"id": 964, "full_name": "Paz Platform", "email": "paz@equityzen.com", "company_id": 7501,
     "company_name": "EquityZen", "custom_fields": {}},
    {"id": 965, "full_name": "Pol Gmail", "email": "pol@gmail.com", "company_id": 7501,
     "company_name": "EquityZen", "custom_fields": {}},
    # Platform by company name (subdomain email)
    {"id": 966, "full_name": "Nia Notice", "email": "nia@bd.notice.co", "company_id": 7601,
     "company_name": "Notice.co", "custom_fields": {}},
    {"id": 967, "full_name": "Ned Npm", "email": "ned@nasdaq.com", "company_id": 7602,
     "company_name": "Nasdaq Private Markets", "custom_fields": {}},
]}
rp_deals = [_tt_sell(990201, "Ignite Co", 951), _tt_sell(990202, "Rae Deal", 961), _tt_sell(990203, "Ron Deal", 962),
            _tt_sell(990204, "Pia Deal", 963), _tt_sell(990205, "Nia Deal", 966), _tt_sell(990206, "Ned Deal", 967)]
use_fixture({lf.PEOPLE_KEY: rp_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": rp_deals}})
rp_on = lf._build_tenant_index()
rp_off = lf._build_tenant_index(intermediary_rule=False)
check("rainmaker: blocked by any email @rainmakersecurities.com (all of their emails)",
      "rae@gmail.com" not in rp_on and "rae@rainmakersecurities.com" not in rp_on
      and rp_on.blocked.get("rae@gmail.com") == "rainmaker" and "rae@gmail.com" in rp_off)
check("rainmaker: Partner - Registered intermediary seller at Rainmaker still blocked",
      lf._person_block_reason(rp_people["people"][2]) == "rainmaker")
check("rainmaker: blocked by company name with a non-Rainmaker domain",
      "ron@rmsalt.com" not in rp_on and rp_on.blocked.get("ron@rmsalt.com") == "rainmaker" and "ron@rmsalt.com" in rp_off)
check("platform: blocked by domain (seller)", "pia@equityzen.com" not in rp_on
      and rp_on.blocked.get("pia@equityzen.com") == "platform")
check("platform: colleague can't seed or join a team (domain or company)",
      "paz@equityzen.com" not in rp_on and "pol@gmail.com" not in rp_on
      and "equityzen.com" not in rp_on.teams and "company-7501" not in rp_on.teams)
check("platform: blocked by company name (Notice.co subdomain, Nasdaq Private Markets)",
      rp_on.blocked.get("nia@bd.notice.co") == "platform" and rp_on.blocked.get("ned@nasdaq.com") == "platform")
check("platform: SVIC domains blocked",
      lf._person_block_reason({"email": "a@siliconvalleyinvestclub.com"}) == "platform"
      and lf._person_block_reason({"email": "b@investclub.sv"}) == "platform")
_mx = lf._intermediary_mixed_groups([
    {"full_name": "I One", "email": "i@mix.com", "company_name": "Mix Co", "custom_fields": _ir_cf([6577160])},
    {"full_name": "N Two", "email": "n@mix.com", "company_name": "Mix Co", "custom_fields": _ir_cf([6484810])},
    {"full_name": "A Solo", "email": "a@solo.com", "company_name": "Solo", "custom_fields": _ir_cf([6577160])}])
check("debug mixed: groups with intermediaries and non-intermediaries (company + domain), others skipped",
      sorted((g["kind"], g["group"]) for g in _mx) == [("company", "Mix Co"), ("domain", "mix.com")]
      and _mx[0]["people"][0]["transactor_type"] == ["Intermediary - Co-Broker"])
check("platform: Brian/Mattia team unchanged",
      rp_on.get("mattia@teamignite.vc", {}).get("team_domain") == "teamignite.ventures"
      and rp_on.teams["teamignite.ventures"]["member_emails"] == ["brian@teamignite.ventures", "mattia@teamignite.vc"])
for _rp_email in ("rae@gmail.com", "pia@equityzen.com"):
    _rp_page = _tt_get(_rp_email)["body"]
    check(f"blocked sign-in ({_rp_email}): plain not-a-tenant page, no Partner Desk link",
          lf.NOT_ENABLED_MESSAGE in _rp_page and "partner-desk" not in _rp_page and "Ignite Co" not in _rp_page
          and "Sign out" in _rp_page)
check("rainmaker sign-in: no sell-order line", "Submit a sell order" not in _tt_get("rae@gmail.com")["body"])
check("platform sign-in: no sell-order line", "Submit a sell order" not in _tt_get("pia@equityzen.com")["body"])
check("platform: Linqto Liquidshares by company name, clarity.com by domain",
      lf._person_block_reason({"email": "x@nikkl.com", "company_name": " Linqto Liquidshares "}) == "platform"
      and lf._person_block_reason({"email": "y@clarity.com"}) == "platform"
      and lf._person_block_reason({"email": "z@claritypartners.net", "company_name": "Clarity Partners"}) is None)

def _dp_get(q, method="GET"):
    return lf.lambda_handler({"requestContext": {"http": {"method": method}}, "rawPath": "/",
                              "queryStringParameters": q, "cookies": []}, None)
check("debug_people: no admin key -> 403", _dp_get({"debug_people": "teamignite"})["statusCode"] == 403)
check("debug_people: wrong key -> 403", _dp_get({"debug_people": "teamignite", "key": "nope"})["statusCode"] == 403)
check("debug_people: POST -> 403",
      _dp_get({"debug_people": "teamignite", "key": ADMIN_KEY}, method="POST")["statusCode"] in (403, 405))
_dp_s3, _ = use_fixture({lf.PEOPLE_KEY: ir_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": ir_deals}})
lf._tenant_index()  # warm (first run writes the slim file)
_dp_puts_before = len(_dp_s3.put_calls)
_dp = _dp_get({"debug_people": "teamignite", "key": ADMIN_KEY})
_dpj = json.loads(_dp["body"])
_dp_lost = {r["email"]: r for r in _dpj["intermediary_rule_impact"]["would_lose_access"]}
check("debug_people: admin GET returns matches with labels and the intermediary impact list",
      _dp["statusCode"] == 200 and {m["id"] for m in _dpj["matches"]} == {951, 952, 954, 955}
      and set(_dp_lost) == {"carl@other.vc", "dora@teamignite.ventures", "rita@teamignite.vc",
                            "ivan@brokerco.com", "bea@brokerco.com", "cal@gmail.com"})
check("debug_people: impact rows carry seller flag, team and labels",
      _dp_lost["ivan@brokerco.com"]["is_seller"] is True
      and _dp_lost["ivan@brokerco.com"]["transactor_type"] == ["Intermediary - Other"]
      and _dp_lost["ivan@brokerco.com"]["partner_desk_response"] == ["Partner - Interested"]
      and _dp_lost["carl@other.vc"]["team_key"] == "teamignite.ventures"
      and _dpj["intermediary_rule_impact"]["tenant_emails_rule_off"] - _dpj["intermediary_rule_impact"]["tenant_emails_rule_on"] == 6)
check("debug_people: read-only (no S3 writes)", len(_dp_s3.put_calls) == _dp_puts_before and not _dp_s3.multipart_calls)
check("debug_people: never linked from a page", "debug_people" not in lf.render_client_links_page())

lf.urllib.request.urlopen = fake_urlopen
lf.DOMAIN_SHARING_BLOCKLIST = _saved_domain_blocklist
lf.TENANT_BLOCKLIST = _saved_tenant_blocklist
reset_caches()


# ======================================================================
# SECTION: My Deals fixes -- team-level ID status (shared with the
# company page), actions on every team row + firm/team write auth,
# Archived deals section
# ======================================================================
MD_TERMS = {lf.TICKET_MIN_FIELD: 1_000_000, lf.TICKET_MAX_FIELD: 5_000_000, lf.MGMT_FEE_FIELD: 2,
            lf.CARRY_FIELD: 20, lf.SELLER_FEE_FIELD: 4, lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES]}

def _md_fixture(bob_cef):
    people_md = {"people": [
        {"id": 1601, "full_name": "Alice Hark", "email": "alice@harkcap.com", "company_id": 7001,
         "custom_fields": {lf.CEF_FIELD: [lf.CEF_NO_ID]}},
        {"id": 1602, "full_name": "Bob Hark", "email": "bob@harkcap.com", "company_id": 7002,
         "custom_fields": ({lf.CEF_FIELD: [bob_cef]} if bob_cef else {})},
        {"id": 1610, "full_name": "Gina Solo", "email": "gina.solo@gmail.com",
         "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}},
        {"id": 1650, "full_name": "Buyer One", "email": "b1@buyerco.com", "custom_fields": {}},
    ]}
    deals_md = [
        {"id": 54779042, "name": "Hark Labs Block", "company": {"name": "Hark Labs"},
         "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(MD_TERMS),
         "people": [{"id": 1601}], "is_archived": False, "updated_at": "2026-08-01T00:00:00Z"},
        {"id": 54779050, "name": "Dead Co Block", "company": {"name": "Dead Co"},
         "deal_stage": {"id": lf.OBSOLETE_STAGE_ID},
         "custom_fields": cf_sell({lf.TICKET_MIN_FIELD: 70_000_000, lf.TICKET_MAX_FIELD: 90_000_000}),
         "people": [{"id": 1601}], "is_archived": True, "updated_at": "2026-08-01T00:00:00Z"},
        {"id": 54779051, "name": "Broken Co Block", "company": {"name": "Broken Co"},
         "deal_stage": {"id": lf.STAGE_TRADE_BROKEN}, "custom_fields": cf_sell(),
         "people": [{"id": 1601}], "is_archived": False, "updated_at": "2026-08-01T00:00:00Z"},
        {"id": 54779060, "name": "Dead Co buy", "company": {"name": "Dead Co"},
         "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207579),
         "people": [{"id": 1601}, {"id": 1650}], "updated_at": "2026-08-02T00:00:00Z"},
        {"id": 54779070, "name": "Solo Block", "company": {"name": "Solo Co"},
         "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(MD_TERMS),
         "people": [{"id": 1610}], "is_archived": False, "updated_at": "2026-08-01T00:00:00Z"},
    ]
    return use_fixture({lf.PEOPLE_KEY: people_md, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_md}},
                       ses=FakeSES())

def _md_get(email, extra):
    q = {"tab": "mydeals"}
    q.update(extra)
    return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": q, "cookies": [tenant_cookie(email)]}, None)

# --- ID status: team-level, one decision shared by table + company page
_md_fixture(lf.CEF_YES_ID)
md_deal = next(d for d in lf.get_deals_list() if d["id"] == 54779042)
check("ID status: a teammate (Bob, no deals) with CEF Yes satisfies it for Alice's deal",
      lf._deal_id_status(md_deal, "alice@harkcap.com", 1601) == "verified"
      and lf._deal_id_status(md_deal, "bob@harkcap.com", 1602) == "verified")
alice_md = body_only(_md_get("alice@harkcap.com", {})["body"])
alice_row = row_for(alice_md, "54779042") or ""
check("paperwork: teammate CEF Yes + sell-side agreement on the deal -> in order (row is Live)",
      lf.deal_paperwork_status(md_deal, "alice@harkcap.com", 1601)
      == {"in_order": True, "missing": [], "buy_side": False}
      and "Not live" not in alice_row and 'class="visibility-badge live"' in alice_row)
alice_co = _md_get("alice@harkcap.com", {"company": "Hark Labs"})["body"]
check("paperwork: company page Deal Details shows the same 'in order' status",
      "&#10003; Paperwork in order</span>" in alice_co)

_md_fixture(lf.CEF_NA_ID)
check("ID status: CEF N/A also satisfies the requirement",
      lf._deal_id_status(md_deal, "alice@harkcap.com", 1601) == "verified")

_md_fixture(None)
check("ID status: no qualifying team member -> required",
      lf._deal_id_status(md_deal, "alice@harkcap.com", 1601) == "required")
alice_md_req = body_only(_md_get("alice@harkcap.com", {})["body"])
alice_row_req = row_for(alice_md_req, "54779042") or ""
check("paperwork: sell-side agreement but no CEF anywhere on the team -> Live + amber 'ID needed' line",
      lf.deal_paperwork_status(md_deal, "alice@harkcap.com", 1601)
      == {"in_order": False, "missing": ["ID required"], "buy_side": False}
      and 'class="visibility-badge live"' in alice_row_req and "Not live" not in alice_row_req
      and "ID needed before introductions</a>" in alice_row_req
      and '<a class="action-chip paperwork-needed" href="' + lf.CEF_FORM_URL in alice_row_req
      and "Agent agreement needed &rarr;" not in alice_row_req)
alice_co_req = _md_get("alice@harkcap.com", {"company": "Hark Labs"})["body"]
check("paperwork: company page shows the full FINRA wording for the same status",
      "&#10007; FINRA-mandated ID requirements unmet</a>" in alice_co_req
      and "Paperwork in order" not in alice_co_req and "Agent agreement required" not in alice_co_req)
check("ID status: an individual tenant's own CEF Yes still satisfies their own deals",
      lf._deal_id_status({}, "gina.solo@gmail.com", 1610) == "verified")

_md_fixture(lf.CEF_YES_ID)
check("nav badge: Alice (own CEF No) shows verified because teammate Bob has CEF Yes",
      "ID verified" in _md_get("alice@harkcap.com", {})["body"]
      and "CEF required — FINRA compliance" not in _md_get("alice@harkcap.com", {})["body"])

# CEF on the team but NO sell-side agreement on the deal
_md_fixture(lf.CEF_YES_ID)
md_noagr = dict(md_deal, custom_fields=cf_sell({k: v for k, v in MD_TERMS.items() if k != lf.AGENT_AGREEMENT_FIELD}))
check("paperwork: CEF on the team but no agreement -> 'Agent agreement required'",
      lf.deal_paperwork_status(md_noagr, "bob@harkcap.com", 1602)
      == {"in_order": False, "missing": ["Agent agreement required"], "buy_side": False})
md_noagr_row = lf._my_deal_row_html(md_noagr, "Hark Labs", None, {"non_terminal_count": 0, "stalled": False},
                                     0, lf.deal_paperwork_status(md_noagr, "bob@harkcap.com", 1602), "active")
md_noagr_card = lf._deal_card_html(md_noagr, "Hark Labs",
                                   paperwork=lf.deal_paperwork_status(md_noagr, "bob@harkcap.com", 1602))
_noagr_mailto = lf._esc(lf._agent_agreement_mailto("Hark Labs", md_noagr["id"]))
check("paperwork: table row and detail card agree on the amber agreement mailto",
      'class="visibility-badge live"' in md_noagr_row and "Not live" not in md_noagr_row
      and f'<a class="paperwork-note needed" href="{_noagr_mailto}">No agent agreement — outreach OK, no introductions until signed</a>'
          in md_noagr_row
      and f'<a class="id-status-badge id-needed" href="{_noagr_mailto}">No agent agreement — outreach OK, no introductions until signed</a>'
          in md_noagr_card and "Paperwork in order" not in md_noagr_card)

# --- Deal Details card: Deadline column, "Not set", footer button + verify line
_dc_soon = (lf.datetime.now(lf.timezone.utc) + lf.timedelta(days=9)).strftime("%Y/%m/%d")
_dc_far = "2099/10/31"
_dc_cf_soon = dict(md_noagr["custom_fields"]); _dc_cf_soon[lf.DEADLINE_FIELD] = _dc_soon
_dc_cf_far = dict(md_noagr["custom_fields"]); _dc_cf_far[lf.DEADLINE_FIELD] = _dc_far
_dc_cf_none = {k: v for k, v in md_noagr["custom_fields"].items() if k not in (lf.DEADLINE_FIELD, lf.NET_FIELD)}
_dc_pw = lf.deal_paperwork_status(md_noagr, "bob@harkcap.com", 1602)
dc_soon = lf._deal_card_html(dict(md_noagr, custom_fields=_dc_cf_soon), "Hark Labs", paperwork=_dc_pw)
dc_far = lf._deal_card_html(dict(md_noagr, custom_fields=_dc_cf_far), "Hark Labs", paperwork=_dc_pw)
dc_none = lf._deal_card_html(dict(md_noagr, custom_fields=_dc_cf_none), "Hark Labs", paperwork=_dc_pw)
_grid_order = re.findall(r'dc-label">([^<]+)<', dc_far)
check("deal card: grid order SIZE|EST. VALUATION|NET PRICE|DEADLINE / STRUCTURE|EXEMPTION|FEES (wide); 'Oct 31, 2099', no far hint",
      _grid_order == ["Size", "Est. valuation", "Net price", "Deadline", "Structure", "Exemption", "Fees"]
      and dc_far.count('class="dc-cell') == 7 and 'dc-cell-empty' not in dc_far
      and 'class="dc-cell dc-cell-wide"><span class="dc-label">Fees<' in dc_far
      and "Oct 31, 2099" in dc_far and "dc-hint" not in dc_far and "Deadline: " not in dc_far)
check("deal card: deadline within 14 days carries the 'in 9 days' hint",
      '<span class="dc-hint">in 9 days</span>' in dc_soon)
check("deal card: missing Net / Deadline show amber 'Not set'; only the NET PRICE cell shows the em dash",
      dc_none.count(lf.DC_NOT_SET_HTML) >= 2 and dc_none.count('class="dc-value">—<') == 1
      and _dc_cell(dc_none, "Net price") == "—")
check("deal card: live card puts the Update button in the footer beside the verify line, badge stays above",
      '<div class="dc-footer"><div class="dc-verify">' + lf._esc(lf.DC_VERIFY_TEXT) + '</div><a class="update-cancel-btn"'
      in dc_far and dc_far.count("update-cancel-btn") == 1
      and dc_far.index("No agent agreement — outreach OK, no introductions until signed") < dc_far.index("dc-footer"))

# --- Deal Details card: NET PRICE (Sell) / GROSS PRICE (Buy), combined fee cell, Sell-only agreement chip
_px_sell_cf = cf_sell({lf.NET_FIELD: 110.25, lf.GROSS_FIELD: 115.5})
_px_buy_cf = dict(_px_sell_cf, **{lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID]})
_px_sell = lf._deal_card_html(dict(md_noagr, custom_fields=dict(md_noagr["custom_fields"], **_px_sell_cf), value=999),
                              "Hark Labs", paperwork=_dc_pw)
_px_buy = lf._deal_card_html(dict(md_noagr, custom_fields=dict(md_noagr["custom_fields"], **_px_buy_cf), value=999),
                             "Hark Labs", paperwork=_dc_pw)
check("deal card price: Sell deal shows NET PRICE from Net 3064369 with 2 decimals, never Gross",
      _dc_cell(_px_sell, "Net price") == "$110.25" and "Gross price" not in _px_sell and "$115.50" not in _px_sell)
check("deal card price: Buy deal shows GROSS PRICE from Gross 3064339 with 2 decimals, never NET PRICE",
      _dc_cell(_px_buy, "Gross price") == "$115.50" and "Net price" not in _px_buy)
_px_whole = lf._deal_card_html(dict(md_noagr, custom_fields=dict(md_noagr["custom_fields"], **{lf.NET_FIELD: 30})),
                               "Hark Labs", paperwork=_dc_pw)
check("deal card price: whole-dollar price still renders 2 decimals ($30.00)", _dc_cell(_px_whole, "Net price") == "$30.00")
_px_buy_blank = lf._deal_card_html(dict(md_noagr, custom_fields=dict(
    {k: v for k, v in md_noagr["custom_fields"].items() if k != lf.GROSS_FIELD},
    **{lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID], lf.NET_FIELD: 110.25})), "Hark Labs", paperwork=_dc_pw)
check("deal card price: blank price shows the em dash, never derived from the other price",
      _dc_cell(dc_none, "Net price") == "—" and _dc_cell(_px_buy_blank, "Gross price") == "—")
check("deal card price: the deal value (commission) never appears", "$999" not in _px_sell and "$999" not in _px_buy)
check("deal card fees: FEES cell renders three labeled pieces 'Seller 4%  Mgmt 2%  Carry 20%', no dots/slashes",
      _dc_cell(dc_far, "Fees") == _fees_cell("4%", "2%", "20%")
      and "Seller fee · Mgmt / Carry" not in dc_far and 'dc-label">Mgmt / Carry</span>' not in dc_far
      and " · " not in re.sub("<[^>]+>", "", _dc_cell(dc_far, "Fees"))
      and "/" not in re.sub("<[^>]+>", "", _dc_cell(dc_far, "Fees")))
_fee_blank = lf._deal_card_html(dict(md_noagr, custom_fields={k: v for k, v in md_noagr["custom_fields"].items()
                                                              if k not in (lf.SELLER_FEE_FIELD, lf.CARRY_FIELD)}),
                                "Hark Labs", paperwork=_dc_pw)
_fee_none = lf._deal_card_html(dict(md_noagr, custom_fields={k: v for k, v in md_noagr["custom_fields"].items()
                                                             if k not in (lf.SELLER_FEE_FIELD, lf.MGMT_FEE_FIELD,
                                                                          lf.CARRY_FIELD)}),
                               "Hark Labs", paperwork=_dc_pw)
check("deal card fees: each piece keeps its own blank handling (amber Not set)",
      _dc_cell(_fee_blank, "Fees") == _fees_cell(lf.DC_NOT_SET_HTML, "2%", lf.DC_NOT_SET_HTML)
      and _dc_cell(_fee_none, "Fees") == _fees_cell(lf.DC_NOT_SET_HTML, lf.DC_NOT_SET_HTML, lf.DC_NOT_SET_HTML))
_chip = lf._esc("No agent agreement — outreach OK, no introductions until signed")
check("agreement chip: new wording is the shared constant",
      lf.PAPERWORK_AGREEMENT_NEEDED_TEXT == "No agent agreement — outreach OK, no introductions until signed")
check("agreement chip: renders (amber id-needed) on a Sell deal card with the new text",
      f'class="id-status-badge id-needed" href=' in _px_sell and _chip + "</a>" in _px_sell
      and "Agent agreement needed before introductions" not in _px_sell)
check("agreement chip: never renders on a Buy deal card, same paperwork status",
      "id-needed" not in _px_buy and _chip not in _px_buy)

# --- Actions on every team row + write auth
_md_fixture(lf.CEF_YES_ID)
bob_md = body_only(_md_get("bob@harkcap.com", {})["body"])
bob_row = row_for(bob_md, "54779042") or ""
check("actions: a teammate's row shows the single Update button (update form), no Hold/Cancel",
      bob_row.count("update-cancel-btn") == 1 and lf.DEAL_UPDATE_FORM_URL + "?deal_id=54779042" in bob_row
      and "deal-stage-btn" not in bob_row)

def _md_post(action, body, email):
    return lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": {"action": action}, "cookies": [tenant_cookie(email)],
                              "body": json.dumps(body)}, None)
_, md_table = _md_fixture(lf.CEF_YES_ID)
md_stage_ok = _md_post("deal_stage", {"deal_id": "54779042", "target": "hold"}, "bob@harkcap.com")
check("write auth: team member's Hold on a teammate's deal -> 200", md_stage_ok["statusCode"] == 200)
check("write auth: stage override lands in the owner's partition, actor = the authenticated email",
      any(p and p.get("tenant") == "alice@harkcap.com" and p.get("actor") == "bob@harkcap.com" for p in md_table.puts))
md_stage_no = _md_post("deal_stage", {"deal_id": "54779042", "target": "cancel"}, "gina.solo@gmail.com")
check("write auth: non-member's stage POST -> 403", md_stage_no["statusCode"] == 403)
lf.urllib.request.urlopen = fake_urlopen2
md_upd_ok = _md_post("update_intro", {"deal_id": "54779060", "notes": "Bob on Dead Co intro"}, "bob@harkcap.com")
md_upd_no = _md_post("update_intro", {"deal_id": "54779060", "notes": "Gina hijack"}, "gina.solo@gmail.com")
check("write auth: team member's update_intro -> 200; non-member -> 403",
      md_upd_ok["statusCode"] == 200 and md_upd_no["statusCode"] == 403)
lf.urllib.request.urlopen = fake_urlopen

# --- Archived deals
_md_fixture(lf.CEF_YES_ID)
arch_page = body_only(_md_get("alice@harkcap.com", {})["body"])
arch_main = arch_page.split('<details class="closed-out-section mydeals-archived">')[0]
arch_sec = arch_page.split('<details class="closed-out-section mydeals-archived">')[1].split("</details>")[0]
check("archive: Obsolete and Trade Broken deals render only in the Archived section",
      "Dead Co" in arch_sec and "Broken Co" in arch_sec and "Dead Co" not in arch_main and "Broken Co" not in arch_main)
check("archive: section is collapsed by default and titled 'Archived deals (2)'",
      '<details class="closed-out-section mydeals-archived"><summary>Archived deals <span class="count">(2)</span>'
      in arch_page and "mydeals-archived\" open" not in arch_page)
check("archive: archived rows have no Update/Hold/Cancel", "update-cancel-btn" not in arch_sec
      and "deal-stage-btn" not in arch_sec)
check("archive: archived rows carry no Reopen chip and no update-form link for tenants",
      "Reopen" not in arch_sec and lf.DEAL_UPDATE_FORM_URL not in arch_sec)
check("archive: ▸ marker comes from the shared closed-out-section style",
      'details.closed-out-section summary::before { content: "\\25B8 "' in _md_get("alice@harkcap.com", {})["body"])
arch_summary = arch_page[arch_page.find('class="mydeals-summary"'):]
arch_summary = arch_summary[:arch_summary.find("</p>")]
check("archive: 'Total in pipeline' excludes the archived $90M Obsolete deal (live Hark Labs only: $5M)",
      "Total in pipeline" in arch_summary and "$5M" in arch_summary and "$95M" not in arch_summary)
check("archive: 'introduced total' still counts the archived Dead Co intro", "1 introduced total" in arch_summary)
check("archive: 'in motion' counts live deals only (Dead Co's intro is not in motion)", "in motion" not in arch_summary)


# ======================================================================
# SECTION: Paperwork follow-ups -- buy-side exception, tenant wording
# (no "CEF"), Active Intros colleague edits
# ======================================================================
def _pw_fixture(agreement_ids, bob_cef=None):
    people_pw = {"people": [
        {"id": 1701, "full_name": "Ann Pw", "email": "ann@pwcap.com", "custom_fields": {}},
        {"id": 1702, "full_name": "Ben Pw", "email": "ben@pwcap.com",
         "custom_fields": ({lf.CEF_FIELD: [bob_cef]} if bob_cef else {})},
        {"id": 1710, "full_name": "Olly Out", "email": "olly@outsider.io", "custom_fields": {}},
        {"id": 1750, "full_name": "Byron Buyer", "email": "byron@buyers.com", "custom_fields": {}},
    ]}
    deals_pw = [
        {"id": 88001, "name": "Pw Block", "company": {"name": "Pw Target"}, "deal_stage": {"id": lf.STAGE_FIRM},
         "custom_fields": cf_sell({**MD_TERMS, lf.AGENT_AGREEMENT_FIELD: agreement_ids}),
         "people": [{"id": 1701}], "is_archived": False, "updated_at": "2026-08-01T00:00:00Z"},
        {"id": 88002, "name": "Pw buy", "company": {"name": "Pw Target"}, "deal_stage": {"id": lf.STAGE_MATCHED},
         "custom_fields": cf_status(7207579), "people": [{"id": 1701}, {"id": 1750}],
         "updated_at": "2026-08-02T00:00:00Z"},
        {"id": 88009, "name": "Out Block", "company": {"name": "Out Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
         "custom_fields": cf_sell(), "people": [{"id": 1710}], "is_archived": False,
         "updated_at": "2026-08-01T00:00:00Z"},
    ]
    return use_fixture({lf.PEOPLE_KEY: people_pw, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": deals_pw}},
                       ses=FakeSES())

def _pw_get(email, extra=None):
    q = {"tab": "mydeals"}
    q.update(extra or {})
    return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": q, "cookies": [tenant_cookie(email)]}, None)

# Buy-side agreement, no CEF anywhere on the team -> in order
_pw_fixture([lf.AGENT_AGREEMENT_BUY_SIGNED_ID])
pw_deal = next(d for d in lf.get_deals_list() if d["id"] == 88001)
check("buy-side: 6354274 with no CEF on the team -> in order, buy_side flagged",
      lf.deal_paperwork_status(pw_deal, "ann@pwcap.com", 1701) == {"in_order": True, "missing": [], "buy_side": True})
pw_row = row_for(body_only(_pw_get("ann@pwcap.com")["body"]), "88001") or ""
check("buy-side: My Deals Status shows the green 'Buy-side agreement' note, no red paperwork",
      '<span class="paperwork-note buy-side">&#10003; Buy-side agreement</span>' in pw_row
      and "Not live" not in pw_row and "action-chip paperwork" not in pw_row)
pw_card = _pw_get("ann@pwcap.com", {"company": "Pw Target"})["body"]
check("buy-side: detail card shows the same green 'Buy-side agreement'",
      '<span class="id-status-badge id-ok">&#10003; Buy-side agreement</span>' in pw_card)

# Sell-side agreement, no CEF -> "ID required"; nav + card use the full FINRA wording
_pw_fixture([lf.AGENT_AGREEMENT_SELL_SIGNED_ID])
pw_mydeals = _pw_get("ann@pwcap.com")["body"]
pw_row = row_for(body_only(pw_mydeals), "88001") or ""
check("sell-side without CEF: Live pill + amber 'ID needed before introductions' to the engagement form",
      'class="visibility-badge live"' in pw_row and "Not live" not in pw_row
      and f'href="{lf.CEF_FORM_URL}" target="_blank" rel="noopener noreferrer">ID needed before introductions</a>'
          in pw_row)
check("nav badge: full 'FINRA-mandated ID requirements unmet' wording",
      "&#10007; FINRA-mandated ID requirements unmet</a>" in pw_mydeals)
pw_card = _pw_get("ann@pwcap.com", {"company": "Pw Target"})["body"]
check("detail card: full 'FINRA-mandated ID requirements unmet' wording",
      '<a class="id-status-badge id-missing"' in pw_card and "FINRA-mandated ID requirements unmet</a>" in pw_card)

# In Process -> Agent agreement required
_pw_fixture([6354283], bob_cef=lf.CEF_YES_ID)
pw_row = row_for(body_only(_pw_get("ann@pwcap.com")["body"]), "88001") or ""
check("In Process agreement -> Live pill + amber 'No agent agreement — outreach OK, no introductions until signed'",
      'class="visibility-badge live"' in pw_row and "Not live" not in pw_row
      and "No agent agreement — outreach OK, no introductions until signed</a>" in pw_row)
_pw_fixture([])
check("blank agreement -> 'Agent agreement required'",
      lf.deal_paperwork_status(next(d for d in lf.get_deals_list() if d["id"] == 88001), "ann@pwcap.com", 1701)
      ["missing"] == ["ID required", "Agent agreement required"])

# No "CEF" anywhere in tenant-facing pages (tenant session and admin view_as without &edit=1)
_pw_fixture([lf.AGENT_AGREEMENT_SELL_SIGNED_ID])
pw_pages = [_pw_get("ann@pwcap.com", q)["body"]
            for q in ({}, {"tab": "intros"}, {"tab": "demand"}, {"company": "Pw Target"}, {"buyer": "1750"})]
pw_pages.append(lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                   "queryStringParameters": {"key": ADMIN_KEY, "view_as": "ann@pwcap.com",
                                                             "tab": "mydeals"}, "cookies": []}, None)["body"])
check("tenant-facing text never contains 'CEF' (My Deals, Active Intros, Demand, company, person, admin view_as)",
      all("CEF" not in p for p in pw_pages))

# Active Intros: a teammate's row is editable; outsiders get 403
_, pw_table = _pw_fixture([lf.AGENT_AGREEMENT_SELL_SIGNED_ID])
ben_intros = _pw_get("ben@pwcap.com", {"tab": "intros"})["body"]
ben_row = row_for(ben_intros, "88002") or ""
check("Active Intros: teammate Ben sees Ann's intro with editable controls (notes textarea, enabled milestones)",
      '<textarea class="ei-notes" data-deal-id="88002"' in ben_row
      and re.search(r'<input type="checkbox" class="ei-milestone"(?![^>]*disabled)[^>]*data-deal-id="88002"', ben_row)
      is not None)
lf.urllib.request.urlopen = fake_urlopen2
pw_ok = lf.lambda_handler(post_event({"deal_id": "88002", "milestone_step": "NDA", "milestone_checked": True},
                                     cookies=[tenant_cookie("ben@pwcap.com")]), None)
pw_no = lf.lambda_handler(post_event({"deal_id": "88002", "notes": "outsider"},
                                     cookies=[tenant_cookie("olly@outsider.io")]), None)
check("Active Intros: teammate's edit -> 200, audited as the teammate in the owner's partition",
      pw_ok["statusCode"] == 200
      and any(p and p.get("actor") == "ben@pwcap.com" and p.get("tenant") == "ann@pwcap.com" for p in pw_table.puts))
check("Active Intros: non-member's edit -> 403", pw_no["statusCode"] == 403)
lf.urllib.request.urlopen = fake_urlopen


# ======================================================================
# SECTION: Overview tab -- nav, default landing, section order, one Won /
# Capital Raised definition, figure parity with My Deals / company page,
# attention list, disclosure, team scoping, view_as on links
# ======================================================================
OV_FULL = {**MD_TERMS}

def _ov_fixture(clean_only=False):
    people_ov = {"people": [
        {"id": 1801, "full_name": "Alice Ov", "email": "alice@ovcap.com", "company_id": 8801,
         "company_name": "Ov Capital", "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}},
        {"id": 1802, "full_name": "Bob Ov", "email": "bob@ovcap.com", "company_id": 8801, "custom_fields": {}},
        {"id": 1830, "full_name": "Zed Zov", "email": "zed@zetaov.io", "custom_fields": {}},
        {"id": 1901, "full_name": "Dora Disclosed", "email": "dora@buy1.com", "custom_fields": {}},
        {"id": 1902, "full_name": "Pat Pending", "email": "pat@buy2.com", "custom_fields": {}},
        {"id": 1903, "full_name": "Wes Won", "email": "wes@buy3.com", "custom_fields": {}},
        {"id": 1904, "full_name": "Cleo Closed", "email": "cleo@buy4.com", "custom_fields": {}},
        {"id": 1905, "full_name": "Walt Wired", "email": "walt@buy5.com", "custom_fields": {}},
        {"id": 1906, "full_name": "Stan Stagewon", "email": "stan@buy6.com", "custom_fields": {}},
    ]}

    def sell(did, company, stage, cf, extra=None):
        d = {"id": did, "name": f"{company} block", "company": {"name": company}, "deal_stage": {"id": stage},
             "custom_fields": cf_sell(cf), "people": [{"id": 1801}], "is_archived": stage not in lf.LIVE_SELL_STAGE_IDS,
             "updated_at": "2026-08-01T00:00:00Z", "created_at": "2026-03-02T00:00:00Z"}
        d.update(extra or {})
        return d

    def buy(did, company, status, pid, stage=lf.STAGE_MATCHED, upd="2026-08-05T00:00:00Z", ticket=2_000_000):
        return {"id": did, "name": f"{company} buy", "company": {"name": company}, "deal_stage": {"id": stage},
                "custom_fields": cf_status(status, {lf.TICKET_MAX_FIELD: ticket}),
                "people": [{"id": 1801}, {"id": pid}], "updated_at": upd}

    live = [sell(89001, "Orion Co", lf.STAGE_FIRM, {**OV_FULL, lf.DEADLINE_FIELD: "2099/01/01"}),
            buy(89101, "Orion Co", 7207579, 1901, upd="2026-08-09T00:00:00Z"),
            buy(89102, "Orion Co", 7207578, 1902, upd="2026-08-07T00:00:00Z")]
    closed = []
    if not clean_only:
        live += [
            # A Closed intro on the live Orion deal -> Orion is a won deal.
            buy(89105, "Orion Co", lf.INTRO_STATUS_CLOSED_ID, 1904, upd="2026-08-08T00:00:00Z"),
            sell(89002, "Pax Co", lf.STAGE_FIRM, {k: v for k, v in OV_FULL.items() if k != lf.AGENT_AGREEMENT_FIELD}),
            buy(89106, "Pax Co", lf.INTRO_STATUS_WIRED_ID, 1905, ticket=1_500_000),
            sell(89003, "Quill Co", lf.STAGE_FIRM, {**OV_FULL, lf.DEADLINE_FIELD: "2020/01/01"}),
            {"id": 89901, "name": "Zeta block", "company": {"name": "Zeta Private Co"},
             "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(OV_FULL), "people": [{"id": 1830}],
             "is_archived": False, "updated_at": "2026-08-01T00:00:00Z"},
        ]
        # Terminal-stage deals live ONLY in deals-closed.json (the closed cache).
        closed = [
            sell(89004, "Rex Co", 111802, {lf.TICKET_MAX_FIELD: 3_000_000}, {"closed_time": "2026-06-15T00:00:00Z"}),
            sell(89005, "Sol Co", lf.OBSOLETE_STAGE_ID, {}),
            buy(89103, "Rex Co", lf.INTRO_STATUS_CLOSED_ID, 1903, stage=111802),
            # A buy deal at stage Won with a stale Wired status resolves to Closed
            # (existing rule: a Won stage supersedes Intro Status) -> a won intro.
            buy(89107, "Quill Co", lf.INTRO_STATUS_WIRED_ID, 1906, stage=111802, ticket=1_000_000),
        ]
    out = use_fixture({lf.PEOPLE_KEY: people_ov, lf.INTEREST_KEY: {"buy": {"Orion Co": [1901, 1902, 1903]}},
                       lf.DEALS_KEY: {"deals": live}}, ses=FakeSES())
    lf._closed_deals_cache["deals"] = closed
    lf._closed_deals_cache["fetched_at"] = time.time()
    lf._req_cache_reset()
    return out

def _ov_get(email, q=None):
    return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": q or {}, "cookies": [tenant_cookie(email)]}, None)

def _ov_header(page):
    return page[page.find('<header class="gg-nav">'):page.find("</header>")]

def _ov_fresh():
    lf._req_cache_reset()

_ov_fixture()
ov_page = _ov_get("alice@ovcap.com")["body"]
ov_hdr = _ov_header(ov_page)
check("nav: Overview is the first tab and 'Gracia Group' is gone from the nav",
      ov_hdr.find(">Overview</a>") != -1
      and ov_hdr.find(">Overview</a>") < ov_hdr.find(">My Deals</a>") < ov_hdr.find(">Active Intros</a>")
      < ov_hdr.find(">Demand Board</a>") and "Gracia Group" not in ov_hdr)
check("nav: Overview is the primary tab (larger/bolder class, ⌂ icon) with the normal active state",
      '<a class="gg-tab gg-tab-primary active" href="?tab=overview"><span class="gg-tab-icon" aria-hidden="true">&#8962;</span>Overview</a>'
      in ov_hdr and ".gg-tab-primary { font-size: 14px; font-weight: 700; }" in ov_page)
check("default landing: a tenant with no ?tab gets Overview", "Needs your attention" in ov_page)
ov_admin_va = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                 "queryStringParameters": {"key": ADMIN_KEY, "view_as": "alice@ovcap.com"},
                                 "cookies": []}, None)["body"]
check("default landing: admin view_as with no tab gets Overview", "Needs your attention" in ov_admin_va
      and 'class="gg-tab gg-tab-primary active" href="?tab=overview' in _ov_header(ov_admin_va))
ov_admin = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": {"key": ADMIN_KEY}, "cookies": []}, None)["body"]
check("default landing: admin without view_as keeps My Deals",
      'class="gg-tab active" href="?tab=mydeals' in _ov_header(ov_admin) and "Needs your attention" not in ov_admin)

ov_body = body_only(ov_page)
check("title 'Overview' + subtitle '<firm> · updated <relative time>'",
      '<h1 class="ov-title">Overview</h1>' in ov_body
      and re.search(r'<p class="ov-subtitle">Ov Capital · updated (just now|\d+ (min|h) ago|\d+ days? ago)</p>', ov_body))
order = [ov_body.find(m) for m in ('<h1 class="ov-title">', '<div class="ov-tiles">', 'class="ov-section ov-intros"',
                                   'class="ov-section ov-open"', 'class="ov-section ov-attention"',
                                   'class="ov-section ov-track"')]
check("section order: title, tiles, Active intros, Open deals, Needs your attention, Track record",
      all(p != -1 for p in order) and order == sorted(order))
tile_labels = ("Capital Raised", "Live deals", "$ in pipeline", "Active intros", "Won", "Buyers introduced", "Intro → won")
tile_pos = [ov_body.find(f'<div class="ov-tile-label">{lbl}</div>') for lbl in tile_labels]
check("tiles: Capital Raised first (primary/largest), then the rest in spec order",
      all(p != -1 for p in tile_pos) and tile_pos == sorted(tile_pos)
      and '<div class="ov-tile ov-tile-primary"><div class="ov-tile-label">Capital Raised</div>' in ov_body)

# --- One Won definition, deals-closed.json included
ov_deals = lf.get_firm_sell_deals(1801)
ov_model = lf._overview_model(ov_deals, 1801, "alice@ovcap.com")
t = ov_model["tiles"]
ov_track = ov_body[ov_body.find('<section class="ov-section ov-track">'):]
won_table = ov_track[:ov_track.find("</table>")]
check("won: a Won deal present ONLY in deals-closed.json (Rex Co) shows on Overview",
      89004 in {d["id"] for d in lf.get_closed_deals_list()}
      and 89004 not in {d["id"] for d in lf._get_live_deals_list()} and "Rex Co" in won_table)
check("won: a Closed intro on a live deal (Orion) makes that deal won",
      lf._sell_deal_is_won(next(d for d in ov_deals if d["id"] == 89001), lf.STAGE_FIRM,
                           lf._company_buy_stats(1801, "Orion Co", lf.get_intro_details("alice@ovcap.com")[0],
                                                 tenant_email="alice@ovcap.com"))
      and "Orion Co" in won_table)
check("won: a Wired-only intro (Pax) does NOT make its deal won",
      "Pax Co" not in won_table)
check("won: a stage-Won buy deal resolves to Closed (existing rule) -> Quill is won",
      "Quill Co" in won_table)
check("won: Won tile equals the won rows listed in Track record",
      t["won_count"] == 3 == won_table.count("<tr><td>")
      and '<div class="ov-tile-label">Won</div><div class="ov-tile-value">3</div>' in ov_body)
check("won: history line counts won deals by the same definition",
      "5 deals listed · 3 won · 1 lost/obsolete since Mar 2, 2026" in ov_track)

# --- Capital Raised = Wired + Closed intro amounts, each once
check("capital raised: Orion Closed $2M + Rex Closed $2M + Pax Wired $1.5M + Quill Wired(stage Won) $1M = $6.5M",
      t["capital_raised"] == 6_500_000
      and '<div class="ov-tile-label">Capital Raised</div><div class="ov-tile-value">$6.5M</div>' in ov_body)
check("capital raised: Introduced/Matched intros never count (Orion's $2M Introduced + $2M Matched excluded)",
      t["capital_raised"] == 2_000_000 + 2_000_000 + 1_500_000 + 1_000_000)

# --- Company page: Won count equals its listed Won rows
def _co_won(company):
    _ov_fresh()
    page = _ov_get("alice@ovcap.com", {"company": company})["body"]
    card = re.search(r'<span>Won</span><span class="cd-stat-num">(\d+)</span>', page)
    sec = re.search(r'<summary>Won <span class="count">\((\d+)\)</span></summary>(.*?)</details>', page, re.S)
    listed = sec.group(2).split("<tbody>")[1].count("<tr") if sec else 0
    return int(card.group(1)), (int(sec.group(1)) if sec else 0), listed, page

orion_card, orion_sec, orion_listed, orion_page = _co_won("Orion Co")
check("company page (Orion): Won card = Won section count = listed won rows = 1",
      orion_card == orion_sec == orion_listed == 1)
quill_card, quill_sec, quill_listed, quill_page = _co_won("Quill Co")
check("company page (Quill): Won card = Won section count = listed won rows = 1",
      quill_card == quill_sec == quill_listed == 1)
pax_card, pax_sec, pax_listed, pax_page = _co_won("Pax Co")
check("company page (Pax): a Wired intro is not won (0 won, none listed) but counts in Total raised ($1.5M)",
      pax_card == pax_sec == pax_listed == 0
      and '<span>Total raised</span><span class="cd-stat-num">$1.5M</span>' in pax_page)

# --- Tiles equal My Deals and company-page figures
_ov_fresh()
md_page = body_only(_ov_get("alice@ovcap.com", {"tab": "mydeals"})["body"])
md_summary = md_page[md_page.find('class="mydeals-summary"'):]
md_summary = md_summary[:md_summary.find("</p>")]
md_model = lf._my_deals_model(ov_deals, 1801, "alice@ovcap.com")
check("parity: Live deals = My Deals 'N live'", f'{t["live_deals"]} live' in md_summary)
check("parity: $ in pipeline = My Deals 'Total in pipeline'",
      lf._fmt_money(t["pipeline_total"]) in md_summary.split("Total in pipeline")[1][:80])
check("parity: Won = My Deals 'N won'", f'{t["won_count"]} won' in md_summary)
co_raised = 0
co_active = 0
for co in ("Orion Co", "Pax Co", "Quill Co", "Rex Co", "Sol Co"):
    _ov_fresh()
    pg = _ov_get("alice@ovcap.com", {"company": co})["body"]
    m = re.search(r'<span>Total raised</span><span class="cd-stat-num">([^<]+)</span>', pg)
    raised_txt = m.group(1) if m else "—"
    co_raised += 0 if raised_txt == "—" else float(raised_txt.strip("$M")) * 1_000_000
    co_active += int(re.search(r'<span>Active intros</span><span class="cd-stat-num">(\d+)', pg).group(1))
check("parity: Capital Raised = sum of the company pages' 'Total raised'", co_raised == t["capital_raised"])
_aim_ov = lf._active_intros_model(1801, "alice@ovcap.com", lf.get_intro_details("alice@ovcap.com")[0])
_bk_ov = lf._intro_buckets(1801, "alice@ovcap.com", lf.get_intro_details("alice@ovcap.com")[0])
check("active intros: tile = Active bucket = sum of the company pages' 'Active intros'; Pat (Matched) is Pending",
      t["active_intros"] == len(_bk_ov["active"]) == len(ov_model["recent_intros"]) == co_active
      and t["pending_intros"] == len(_bk_ov["pending"]) == 1
      and len(_aim_ov["kept_deals"]) == co_active + 1)
check("parity: Intro -> won % uses the company-page won/intro counts (3 won of 5 introduced -> 60%)",
      t["won_intros"] == 3 and t["intro_total"] == md_model["intros_total"] == 5 and t["intro_won_pct"] == 60)
check("parity: Buyers introduced = unique disclosed buyers (Dora, Cleo, Walt, Stan, Wes; Pat pending)",
      t["buyers_introduced"] == 5)

# --- Needs your attention == My Deals' red chips
md_red = sorted(c for c in lf.RED_ACTION_CHIP_RE.findall(md_page) if 'class="action-chip reopen"' not in c)
ov_att = ov_body[ov_body.find('class="ov-section ov-attention"'):ov_body.find('class="ov-section ov-track"')]
ov_red = sorted(lf.RED_ACTION_CHIP_RE.findall(ov_att))
check("attention: exactly My Deals' red chips excluding Reopen (same text + targets)",
      md_red == ov_red and len(ov_red) == 1 and "Extend deadline" in ov_red[0])
_pax_mailto = lf._esc(lf._agent_agreement_mailto("Pax Co", 89002))
check("attention: includes the amber paperwork item with the same mailto as the Status line",
      f'<a class="action-chip paperwork-needed" href="{_pax_mailto}">No agent agreement — outreach OK, no introductions until signed</a>'
      in ov_att
      and f'<a class="paperwork-note needed" href="{_pax_mailto}">No agent agreement — outreach OK, no introductions until signed</a>'
      in (row_for(md_page, "89002") or ""))
check("attention: never contains a Reopen chip", "Reopen" not in ov_att)
check("attention: no all-clear line when there are items", "All paperwork in order" not in ov_att)

# --- Disclosure, open deals, intros
ov_intros = ov_body[ov_body.find('class="ov-section ov-intros"'):ov_body.find('class="ov-section ov-open"')]
ov_pending = ov_body[ov_body.find('class="ov-section ov-pending"'):ov_body.find('class="ov-section ov-intros"')]
check("active intros: disclosed buyer by name; pending buyer only in Pending, as its anon code",
      "Dora Disclosed" in ov_intros and "Pat Pending" not in ov_intros + ov_pending
      and f'Buyer {lf._anon_buyer_code("alice@ovcap.com", 1902)}' in ov_pending
      and f'Buyer {lf._anon_buyer_code("alice@ovcap.com", 1902)}' not in ov_intros
      and 'href="?tab=intros">See all in Active Intros &rarr;</a>' in ov_intros)
check("disclosure: Pat Pending's name/email appear nowhere on Overview", "Pat Pending" not in ov_page and "pat@buy2.com" not in ov_page)
ov_open = ov_body[ov_body.find('class="ov-section ov-open"'):ov_body.find('class="ov-section ov-attention"')]
check("open deals: live deals only, See all link to My Deals",
      "Orion Co" in ov_open and "Rex Co" not in ov_open and "Sol Co" not in ov_open
      and 'href="?tab=mydeals">See all in My Deals &rarr;</a>' in ov_open)

# --- Status: paperwork gates introductions, not visibility
ov_open_head = ov_open[ov_open.find("<thead>"):ov_open.find("</thead>")]
check("status: Overview Open deals header reads Status (rendered uppercase as STATUS), not Visibility",
      "<th>Status</th>" in ov_open_head and "Visibility" not in ov_open_head
      and "text-transform: uppercase" in lf.OVERVIEW_CSS)
_md_head = md_page[md_page.find("<thead>"):md_page.find("</thead>")]
check("status: My Deals header reads Status, not Visibility", "<th>Status</th>" in _md_head and "Visibility" not in _md_head)
_pax_row = row_for(md_page, "89002") or ""
check("status: Pax (no agent agreement) is 'Live · shown to buyers' plus the amber agreement line",
      '<span class="visibility-badge live">Live · shown to buyers</span>' in _pax_row
      and "No agent agreement — outreach OK, no introductions until signed</a>" in _pax_row and "Not live" not in _pax_row
      and "Pax Co" in ov_open and "No agent agreement — outreach OK, no introductions until signed</a>" in ov_open)
_live_ids = {r["deal"]["id"] for r in md_model["live_rows"]}
check("status: Pax counts in Live deals and in $ in pipeline",
      89002 in _live_ids and t["live_deals"] == len(_live_ids) == 3
      and lf._deal_pipeline_size(next(d for d in ov_deals if d["id"] == 89002)) > 0)
check("pipeline: $ in pipeline = sum of sizes over exactly the Live-deals set",
      t["pipeline_total"] == sum(lf._deal_pipeline_size(r["deal"]) or 0 for r in md_model["live_rows"])
      and t["pipeline_total"] == md_model["pipeline_total"]
      and _live_ids == {r["deal"]["id"] for r in md_model["rows"] if r["section"] == "active"
                        and lf._my_deal_visibility_state(r["deal"], r["id_status"], False) == "live"})

# --- Team scoping
_ov_fresh()
bob_ov = _ov_get("bob@ovcap.com")["body"]
_ov_fresh()
check("team: teammate Bob (no deals) sees the same Overview figures",
      lf._overview_model(lf.get_firm_sell_deals(1802), 1802, "bob@ovcap.com")["tiles"] == t and "Orion Co" in bob_ov)
check("team: another team's deal never appears", "Zeta Private Co" not in ov_page and "Zeta Private Co" not in bob_ov)

# --- view_as preserved on every Overview link
va_body = body_only(ov_admin_va)
va_links = re.findall(r'href="(\?[^"]*)"', va_body) + re.findall(r'href="(\?[^"]*)"', _ov_header(ov_admin_va))
check("view_as: every in-app link on Overview (body + nav tabs) carries view_as and key",
      va_links and all("view_as=alice%40ovcap.com" in h and "key=" in h for h in va_links))

# --- All-clear
_ov_fixture(clean_only=True)
ov_clean = body_only(_ov_get("alice@ovcap.com")["body"])
check("attention: the green all-clear line when nothing is red",
      '<div class="ov-all-clear">All paperwork in order, no deadlines past.</div>' in ov_clean
      and not lf.RED_ACTION_CHIP_RE.findall(ov_clean))

# --- Zero live deals, no intros, nothing closed: $0 pipeline + compact empty states
use_fixture({lf.PEOPLE_KEY: {"people": [
                 {"id": 1851, "full_name": "Nia None", "email": "nia@nonecap.com", "company_id": 8851,
                  "company_name": "None Capital", "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}}]},
             lf.INTEREST_KEY: {"buy": {}},
             lf.DEALS_KEY: {"deals": [
                 # Sized, but no fees -> "Not live · awaiting deal terms": not a live deal.
                 {"id": 89501, "name": "Nova block", "company": {"name": "Nova Co"},
                  "deal_stage": {"id": lf.STAGE_FIRM}, "people": [{"id": 1851}], "is_archived": False,
                  "custom_fields": cf_sell({lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES], lf.TICKET_MAX_FIELD: 4_000_000}),
                  "updated_at": "2026-08-01T00:00:00Z", "created_at": "2026-03-02T00:00:00Z"}]}},
            ses=FakeSES())
lf._closed_deals_cache["deals"] = []
lf._closed_deals_cache["fetched_at"] = time.time()
lf._req_cache_reset()
_zero_tiles = lf._overview_model(lf.get_firm_sell_deals(1851), 1851, "nia@nonecap.com")["tiles"]
ov_zero = body_only(_ov_get("nia@nonecap.com")["body"])
check("pipeline: a fixture with 0 live deals shows $0 in pipeline",
      _zero_tiles["live_deals"] == 0 and _zero_tiles["pipeline_total"] == 0
      and '<div class="ov-tile-label">Live deals</div><div class="ov-tile-value">0</div>' in ov_zero
      and '<div class="ov-tile-label">$ in pipeline</div><div class="ov-tile-value">$0</div>' in ov_zero)
_empty_line = ('<p class="ov-empty-line ov-intros-empty">No introductions yet. Buyers are introduced '
               "once there's interest and paperwork is in place.</p>")
check("empty intros: one muted line replaces the Active intros card",
      _empty_line in ov_zero and 'class="ov-section ov-intros"' not in ov_zero)
_tiles_end = ov_zero.find('<div class="ov-tiles">')
check("empty intros: the line sits under the tiles and Open deals comes first after it",
      _tiles_end != -1 and _tiles_end < ov_zero.find(_empty_line) < ov_zero.find('class="ov-section ov-open"')
      and ov_zero.find('class="ov-section ov-open"') < ov_zero.find('class="ov-section ov-attention"')
      < ov_zero.find('class="ov-section ov-track"'))
_zero_track = ov_zero[ov_zero.find('class="ov-section ov-track"'):]
check("empty track record: compact 'No closed deals yet.' line, no table/history",
      '<p class="ov-empty-line">No closed deals yet.</p>' in _zero_track and "ov-table" not in _zero_track
      and "deals listed" not in _zero_track)


# ======================================================================
# SECTION: Follow-ups to 7b03616 -- size never shows commission, admin
# raised = Capital Raised, Pipeline dates, Reopen scope
# ======================================================================
# --- Admin raised headline == tenant Capital Raised (Overview fixture)
_ov_fixture()
lf._raised_cache["version"] = None
lf._raised_cache["total"] = None
_fu_tiles = lf._overview_model(lf.get_firm_sell_deals(1801), 1801, "alice@ovcap.com")["tiles"]
check("admin raised: desk-wide headline total equals the tenant Capital Raised for the same fixture ($6.5M)",
      lf._raised_headline_stats()["total"] == _fu_tiles["capital_raised"] == 6_500_000)

# --- A buy deal with no ticket min/max but a native "value" renders "—" everywhere
_fu_people = {"people": [
    {"id": 2001, "full_name": "Sid Seller", "email": "sid@fucap.com", "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}},
    {"id": 2002, "full_name": "Vic Valueonly", "email": "vic@vbuy.com", "custom_fields": {}},
]}
_fu_deals = [
    {"id": 99001, "name": "Vee block", "company": {"name": "Vee Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(MD_TERMS), "people": [{"id": 2001}], "updated_at": "2026-08-01T00:00:00Z"},
    {"id": 99002, "name": "Vee buy", "company": {"name": "Vee Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
     "custom_fields": cf_status(7207579), "value": 987_654, "value_in_cents": 98_765_400,
     "people": [{"id": 2001}, {"id": 2002}], "updated_at": "2026-08-02T00:00:00Z"},
]
use_fixture({lf.PEOPLE_KEY: _fu_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": _fu_deals}})

def _fu_get(q, admin=False):
    lf._req_cache_reset()
    if admin:
        qq = dict(q, key=ADMIN_KEY, view_as="sid@fucap.com", edit="1")
        return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                  "queryStringParameters": qq, "cookies": []}, None)["body"]
    return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": q, "cookies": [tenant_cookie("sid@fucap.com")]}, None)["body"]

_fu_pages = {
    "Active Intros": _fu_get({"tab": "intros"}),
    "company page": _fu_get({"company": "Vee Co"}),
    "Overview": _fu_get({}),
    "person page": _fu_get({"buyer": "2002"}),
    "admin Active Intros": _fu_get({"tab": "intros"}, admin=True),
    "admin company page": _fu_get({"company": "Vee Co"}, admin=True),
    "admin person page": _fu_get({"buyer": "2002"}, admin=True),
}
check("size: the commission 'value' ($987.7K / $988K) never renders on any page",
      all("$987" not in pg and "$988" not in pg and "987,654" not in pg for pg in _fu_pages.values()))
check("size: Active Intros Size cell renders '—' for the value-only buy deal",
      '<td class="num">—</td>' in (row_for(_fu_pages["Active Intros"], "99002") or ""))
check("size: company page Buyers row renders '—'", '<td class="num">—</td>' in (row_for(_fu_pages["company page"], "99002") or "")
      or '<td class="num">—</td>' in _fu_pages["company page"])
check("size: _deal_size_text / _deal_pipeline_size never fall back to value",
      lf._deal_size_text(_fu_deals[1]) == "—" and lf._deal_pipeline_size(_fu_deals[1]) is None
      and lf._intro_amount(_fu_deals[1]) == 0)

# --- Dates: created_at / closed_time / days_in_stage
_dt_now = datetime.now(timezone.utc)
_dt_people = {"people": [{"id": 2101, "full_name": "Dee Dates", "email": "dee@dtcap.com",
                          "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}}]}
_dt_live = [{"id": 99101, "name": "Live dt", "company": {"name": "Live Dt Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
             "custom_fields": cf_sell(MD_TERMS), "people": [{"id": 2101}], "updated_at": "2026-08-01T00:00:00Z",
             "created_at": "2026/05/10 09:00:00 -0700"}]
_dt_closed = [
    {"id": 99102, "name": "Won dt", "company": {"name": "Won Dt Co"}, "deal_stage": {"id": 111802},
     "custom_fields": cf_sell({lf.TICKET_MAX_FIELD: 2_000_000}), "people": [{"id": 2101}],
     "updated_at": "2026-08-01T00:00:00Z", "created_at": "2026/03/02 14:05:09 -0700", "days_in_stage": 3},
    {"id": 99103, "name": "Lost dt", "company": {"name": "Lost Dt Co"}, "deal_stage": {"id": lf.OBSOLETE_STAGE_ID},
     "custom_fields": cf_sell(), "people": [{"id": 2101}], "updated_at": "2026-08-01T00:00:00Z",
     "created_at": "2026/04/01 08:00:00 +0000", "closed_time": "2026/06/15 10:00:00 +0000", "days_in_stage": 40},
]
use_fixture({lf.PEOPLE_KEY: _dt_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": _dt_live}})
lf._closed_deals_cache["deals"] = _dt_closed
lf._closed_deals_cache["fetched_at"] = time.time()
lf._req_cache_reset()
check("dates: created_at 'YYYY/MM/DD HH:MM:SS +ZZZZ' parses (slashes normalized)",
      lf._deal_listed_dt(_dt_closed[0]) == datetime(2026, 3, 2, 21, 5, 9, tzinfo=timezone.utc))
_won_expected = lf._fmt_dt_short(_dt_now - timedelta(days=3))
check("dates: Won with no closed_time -> today minus days_in_stage, labelled 'Won <date>'",
      lf._deal_closed_label(_dt_closed[0], 111802) == f"Won {_won_expected}")
check("dates: closed_time wins over days_in_stage, labelled 'Closed <date>' for a non-won stage",
      lf._deal_closed_label(_dt_closed[1], lf.OBSOLETE_STAGE_ID) == "Closed Jun 15, 2026")
_dt_page = body_only(lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                         "queryStringParameters": {}, "cookies": [tenant_cookie("dee@dtcap.com")]},
                                        None)["body"])
_dt_track = _dt_page[_dt_page.find('class="ov-section ov-track"'):]
check("dates: Track record won row shows 'Won <today-3>'", f"Won {_won_expected}" in _dt_track.split("</table>")[0])
check("dates: All closed deals shows Listed (created_at) and Closed labels",
      "Mar 2, 2026" in _dt_track and "Closed Jun 15, 2026" in _dt_track and "Apr 1, 2026" in _dt_track)
check("dates: history line 'since <earliest created_at>'",
      "3 deals listed · 1 won · 1 lost/obsolete since Mar 2, 2026" in _dt_track)

# --- Reopen scope on My Deals archived rows
_dt_md = body_only(lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                       "queryStringParameters": {"tab": "mydeals"},
                                       "cookies": [tenant_cookie("dee@dtcap.com")]}, None)["body"])
check("reopen: no Reopen chip on the Won archived row", "Reopen" not in (row_for(_dt_md, "99102") or "x Reopen"))
check("reopen: no Reopen chip on the Obsolete archived row for tenants",
      "Reopen" not in (row_for(_dt_md, "99103") or "Reopen"))
check("reopen: never in Overview's Needs your attention",
      "Reopen" not in _dt_page[_dt_page.find('class="ov-section ov-attention"'):_dt_page.find('class="ov-section ov-track"')])


# ======================================================================
# Shared deal action ("Update, Pause or Cancel" / Reopen / none),
# company-page Closed down section, Overview consistency
# ======================================================================
_ac_now = datetime.now(timezone.utc)
_ac_past = (_ac_now - timedelta(days=37)).strftime("%Y/%m/%d")
_ac_people = {"people": [{"id": 2301, "full_name": "Ada Action", "email": "ada@actcap.com",
                          "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}}]
              + [{"id": 2400 + i, "full_name": f"Buyer {i}", "email": f"b{i}@buy{i}.com", "custom_fields": {}}
                 for i in range(12)]}


def _ac_sell(did, name, stage, cf=None, extra=None):
    d = {"id": did, "name": name, "company": {"name": "Act Co"}, "deal_stage": {"id": stage},
         "custom_fields": cf_sell(cf), "people": [{"id": 2301}], "updated_at": "2026-08-01T00:00:00Z",
         "created_at": "2026/03/02 09:00:00 +0000"}
    d.update(extra or {})
    return d


# 12 active intros (Introduced / VDR / Docs Sent / Wired) -> the tile must be 12, the list capped at 10.
_ac_statuses = [7207579, 7207581, 7207582, 7207583] * 3
_ac_buys = [{"id": 99300 + i, "name": "Act Co buy", "company": {"name": "Act Co"},
             "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(st, {lf.TICKET_MAX_FIELD: 1_000_000}),
             "people": [{"id": 2301}, {"id": 2400 + i}], "updated_at": f"2026-08-{10 + i:02d}T00:00:00Z"}
            for i, st in enumerate(_ac_statuses)]
_ac_live = [_ac_sell(99201, "Act live block", lf.STAGE_FIRM, {**MD_TERMS, lf.DEADLINE_FIELD: _ac_past})] + _ac_buys
_ac_closed = [
    _ac_sell(99202, "Act won block", 111802, {lf.TICKET_MAX_FIELD: 2_000_000}, {"closed_time": "2026/09/03 10:00:00 +0000"}),
    _ac_sell(99203, "Act obsolete block", lf.OBSOLETE_STAGE_ID, {}, {"closed_time": "2026/07/01 10:00:00 +0000"}),
    _ac_sell(99204, "Act lost block", 111801, {}, {"closed_time": "2026/07/02 10:00:00 +0000"}),
]
use_fixture({lf.PEOPLE_KEY: _ac_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": _ac_live}})
lf._closed_deals_cache["deals"] = _ac_closed
lf._closed_deals_cache["fetched_at"] = time.time()
lf._req_cache_reset()


def _ac_get(q):
    lf._req_cache_reset()
    return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": q, "cookies": [tenant_cookie("ada@actcap.com")]}, None)["body"]


_AC_BTN = ">Update, Pause or Cancel<"
_AC_STACK = 'class="update-cancel-btn stacked"'
# --- The shared helper
check("action helper: live stage -> the 'Update, Pause or Cancel' button to the signed update form",
      _AC_BTN in lf._deal_action_html("99201", lf.STAGE_FIRM)
      and lf._deal_update_form_url("99201") in lf._deal_action_html("99201", lf.STAGE_FIRM))
check("action helper: Hold is live -> the button", _AC_BTN in lf._deal_action_html("99201", lf.HOLD_STAGE_ID))
check("action helper: Obsolete / Lost / Trade Broken -> nothing for tenants, Reopen for admin, never the button",
      all(lf._deal_action_html("1", sid) == "" and "Reopen &rarr;" in lf._deal_action_html("1", sid, admin=True)
          and _AC_BTN not in lf._deal_action_html("1", sid, admin=True)
          for sid in (lf.OBSOLETE_STAGE_ID, 111801, 2379322, lf.STAGE_TRADE_BROKEN)))
check("action helper: Won -> no action at all",
      lf._deal_action_html("1", 111802) == "" and lf._deal_action_html("1", 2379321) == "")

# --- My Deals
_ac_md = body_only(_ac_get({"tab": "mydeals"}))
check("my deals: live row has the shared button (stacked variant)", _AC_STACK in (row_for(_ac_md, "99201") or ""))
check("my deals: Obsolete/Lost rows have no Reopen and no button (tenant)",
      all("Reopen" not in (row_for(_ac_md, i) or "Reopen") and _AC_BTN not in (row_for(_ac_md, i) or "x")
          for i in ("99203", "99204")))
check("my deals: Won row has no action",
      _AC_BTN not in (row_for(_ac_md, "99202") or _AC_BTN) and "Reopen" not in (row_for(_ac_md, "99202") or "Reopen"))
check("feedback box: on My Deals", 'id="feature-box"' in _ac_md)

# --- Overview
_ac_ov = body_only(_ac_get({"tab": "overview"}))
_ac_open = _ac_ov[_ac_ov.find('class="ov-section ov-open"'):]
_ac_open = _ac_open[:_ac_open.find("</section>")]
_ac_att = _ac_ov[_ac_ov.find('class="ov-section ov-attention"'):]
_ac_att = _ac_att[:_ac_att.find("</section>")]
_ac_track = _ac_ov[_ac_ov.find('class="ov-section ov-track"'):]
_ac_track = _ac_track[:_ac_track.find("</section>")]
_ac_intros = _ac_ov[_ac_ov.find('class="ov-section ov-intros"'):]
_ac_intros = _ac_intros[:_ac_intros.find("</section>")]
check("overview: Open deals row has the shared button (stacked variant)", _AC_STACK in _ac_open)
check("overview: a past deadline in Open deals renders red with the 'Extend deadline' chip",
      '<span class="deadline-overdue">' in _ac_open and 'class="action-chip overdue"' in _ac_open
      and "Extend deadline &rarr;" in _ac_open)
# --- Admin-only "deadline passed" nudge bell (_overview_deadline_html, NUDGE_KEY)
_nb_saved = lf.NUDGE_KEY
lf.NUDGE_KEY = "test-nudge-key&x"
_nb_rows = lf._overview_model(lf.get_firm_sell_deals(2301), 2301, "ada@actcap.com")["rows"]
_nb_over = [r for r in _nb_rows if r["deadline"] and lf._my_deal_is_overdue(r["deadline"], r["section"])]
_nb_r = _nb_over[0]
_nb_ok = [dict(_nb_r, deadline=(datetime.now(timezone.utc) + timedelta(days=30)).strftime("%Y/%m/%d"))]
_nb_id = str(_nb_r["deal"].get("id"))
_nb_html = lf._overview_deadline_html(_nb_r, ADMIN_KEY, None, edit_mode=True)
check("nudge bell: overdue deal in admin edit_mode with NUDGE_KEY -> bell with msg=expired and the deal id",
      'class="ov-expired-bell"' in _nb_html and "msg=expired" in _nb_html
      and f"?deal_id={_nb_id}&amp;key=test-nudge-key%26x&amp;msg=expired" in _nb_html
      and _nb_html.index('class="deadline-overdue"') < _nb_html.index("ov-expired-bell")
      and lf.NUDGE_URL in _nb_html and 'target="_blank" rel="noopener"' in _nb_html)
check("nudge bell: absent when edit_mode is False",
      "ov-expired-bell" not in lf._overview_deadline_html(_nb_r, ADMIN_KEY, "ada@actcap.com"))
check("nudge bell: absent for a non-overdue deal",
      not lf._my_deal_is_overdue(_nb_ok[0]["deadline"], _nb_ok[0]["section"]) and all("ov-expired-bell" not in lf._overview_deadline_html(r, ADMIN_KEY, None, edit_mode=True)
                           for r in _nb_ok))
check("nudge bell: tenant Overview page never carries the bell or the key",
      "ov-expired-bell" not in _ac_open and "test-nudge-key" not in body_only(_ac_get({"tab": "overview"})))
lf._req_cache_reset()
_nb_tv = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                            "queryStringParameters": {"tab": "overview", "key": ADMIN_KEY,
                                                      "view_as": "ada@actcap.com"}}, None)["body"]
check("nudge bell: admin Tenant view (key + view_as) never carries the bell or the key",
      'class="deadline-overdue"' in _nb_tv and "ov-expired-bell" not in _nb_tv and "test-nudge-key" not in _nb_tv)
lf.NUDGE_KEY = ""
check("nudge bell: absent when NUDGE_KEY is empty",
      "ov-expired-bell" not in lf._overview_deadline_html(_nb_r, ADMIN_KEY, None, edit_mode=True))
lf.NUDGE_KEY = _nb_saved
check("overview: Needs your attention row (Extend) also carries the shared button",
      "Extend deadline &rarr;" in _ac_att and _AC_STACK in _ac_att and "Reopen" not in _ac_att)
_ac_all_closed = _ac_track[_ac_track.find("ov-all-closed"):]
check("overview: All closed deals -> no actions for tenants (read-only archive)",
      "Reopen" not in _ac_all_closed and _AC_BTN not in _ac_track)
_ac_model = lf._overview_model(lf.get_firm_sell_deals(2301), 2301, "ada@actcap.com")
_ac_bk = lf._intro_buckets(2301, "ada@actcap.com", lf.get_intro_details("ada@actcap.com")[0])
check("overview: Active intros tile = uncapped Active bucket (12)",
      _ac_model["tiles"]["active_intros"] == len(_ac_bk["active"]) == 12
      and '<div class="ov-tile-label">Active intros</div><div class="ov-tile-value">12</div>' in _ac_ov)
check("overview: the Active intros section lists 10 (capped) of those 12",
      _ac_intros.split("<tbody>")[1].count("<tr>") == lf.OVERVIEW_LIST_LIMIT == 10)
check("overview: Won tile caption 'deals closed'",
      '<div class="ov-tile-label">Won</div><div class="ov-tile-value">1</div><div class="ov-tile-sub">deals closed</div>'
      in _ac_ov)
check("overview: Intro -> won caption 'intros that closed'",
      re.search(r'Intro → won</div><div class="ov-tile-value">[^<]*</div><div class="ov-tile-sub">intros that closed',
                _ac_ov) is not None)
check("feedback box: on Overview", 'id="feature-box"' in _ac_ov)

# --- Company page
_ac_co = body_only(_ac_get({"company": "Act Co"}))
_ac_dd = _ac_co[_ac_co.find('id="deal-details"'):]
_ac_dd = _ac_dd[:_ac_dd.find('<div class="cd-stats-col">')]
_ac_i_live, _ac_i_won, _ac_i_down = (_ac_dd.find("Act live block"), _ac_dd.find('<h3 class="cd-deals-subhead">Won</h3>'),
                                     _ac_dd.find('<details class="closed-out-section cd-closed-down">'))
check("company page: order is live, then Won, then Closed down",
      -1 < _ac_i_live < _ac_i_won < _ac_i_down)
_ac_won_sec = _ac_dd[_ac_i_won:_ac_i_down]
_ac_down_sec = _ac_dd[_ac_i_down:]
check("company page: Won card sits in the expanded Won section (not in any <details>)",
      "Act won block" in _ac_won_sec and "<details" not in _ac_won_sec)
check("company page: Closed down is collapsed by default with its count",
      '<details class="closed-out-section cd-closed-down"><summary>Closed down <span class="count">(2)</span></summary>'
      in _ac_dd)
check("company page: Obsolete and Lost appear ONLY inside Closed down",
      "Act obsolete block" in _ac_down_sec and "Act lost block" in _ac_down_sec
      and "Act obsolete block" not in _ac_dd[:_ac_i_down] and "Act lost block" not in _ac_dd[:_ac_i_down])
check("company page: live card has the shared button",
      _AC_BTN in _ac_dd[_ac_i_live:_ac_i_won])
check("company page: closed-down and Won cards have no action for tenants",
      "Reopen" not in _ac_down_sec and _AC_BTN not in _ac_down_sec
      and _AC_BTN not in _ac_won_sec and "Reopen" not in _ac_won_sec)
check("company page: closed cards show close labels and no paperwork",
      "&#10003; Won · Sep 3, 2026" in _ac_won_sec and "Closed Jul 1, 2026" in _ac_down_sec and "Closed Jul 2, 2026" in _ac_down_sec
      and "id-status-badge" not in _ac_won_sec + _ac_down_sec
      and "engagement-badge" not in _ac_won_sec + _ac_down_sec
      and "Deadline passed" not in _ac_won_sec + _ac_down_sec)
check("company page: no 'Help shape this dashboard' box", 'id="feature-box"' not in _ac_co
      and "Help shape this dashboard" not in _ac_co)
_ac_ai = body_only(_ac_get({"tab": "intros"}))
check("feedback box: not on Active Intros", 'id="feature-box"' not in _ac_ai)
check("active intros: the company link is the shared button (stacked variant)", _AC_STACK in _ac_ai)


# ======================================================================
# Active vs Pending intros (_intro_buckets): one split everywhere
# ======================================================================
_pn_terms_no_agreement = {k: v for k, v in MD_TERMS.items() if k != lf.AGENT_AGREEMENT_FIELD}
_pn_people = {"people": [
    {"id": 2501, "full_name": "Pia Pen", "email": "pia@pencap.com", "custom_fields": {lf.CEF_FIELD: [lf.CEF_NO_ID]}},
    {"id": 2502, "full_name": "Quinn Q", "email": "quinn@qcap.com", "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}},
] + [{"id": 2600 + i, "full_name": f"Pnbuyer {i}", "email": f"pn{i}@pnbuy{i}.com", "custom_fields": {}}
     for i in range(20)]}


def _pn_sell(did, company, owner, cf):
    return {"id": did, "name": f"{company} block", "company": {"name": company}, "deal_stage": {"id": lf.STAGE_FIRM},
            "custom_fields": cf_sell(cf), "people": [{"id": owner}], "updated_at": "2026-08-01T00:00:00Z",
            "created_at": "2026/03/02 09:00:00 +0000"}


def _pn_buy(did, company, owner, status, buyer, stage=lf.STAGE_MATCHED):
    return {"id": did, "name": f"{company} buy", "company": {"name": company}, "deal_stage": {"id": stage},
            "custom_fields": cf_status(status, {lf.TICKET_MAX_FIELD: 1_000_000}),
            "people": [{"id": owner}, {"id": buyer}], "updated_at": f"2026-08-{did % 28 + 1:02d}T00:00:00Z"}


_pn_deals = [
    _pn_sell(99501, "Pen Agree Co", 2501, _pn_terms_no_agreement),   # Pia: CEF No + no agreement -> both
    _pn_sell(99502, "Pen Id Co", 2501, MD_TERMS),                    # Pia: agreement signed, CEF No -> ID
    _pn_sell(99503, "Q Ready Co", 2502, MD_TERMS),                   # Quinn: in order -> awaiting
    _pn_sell(99504, "Q Agree Co", 2502, _pn_terms_no_agreement),     # Quinn: CEF Yes, no agreement -> agreement
    _pn_buy(99601, "Pen Agree Co", 2501, 7207578, 2600),                       # Matched -> Pending
    _pn_buy(99602, "Pen Agree Co", 2501, None, 2601),                          # blank (derived Matched) -> Pending
    _pn_buy(99603, "Pen Agree Co", 2501, 7207579, 2602),                       # Introduced -> Active
    _pn_buy(99604, "Pen Agree Co", 2501, 7207581, 2603),                       # VDR -> Active
    _pn_buy(99605, "Pen Agree Co", 2501, 7207582, 2604),                       # Docs Sent -> Active
    _pn_buy(99606, "Pen Agree Co", 2501, lf.INTRO_STATUS_WIRED_ID, 2605),      # Wired -> Active
    _pn_buy(99607, "Pen Agree Co", 2501, lf.INTRO_STATUS_STALLED_ID, 2606),    # Stalled + milestone -> Active
    _pn_buy(99608, "Pen Agree Co", 2501, lf.INTRO_STATUS_STALLED_ID, 2607),    # Stalled, no evidence -> Pending
    _pn_buy(99609, "Pen Agree Co", 2501, lf.INTRO_STATUS_CLOSED_ID, 2608),     # Closed -> neither
    _pn_buy(99610, "Pen Agree Co", 2501, 7207585, 2609),                       # Passed -> neither
    _pn_buy(99611, "Pen Agree Co", 2501, 7207586, 2610),                       # Withdrawn -> neither
    _pn_buy(99612, "Pen Id Co", 2501, 7207578, 2611),                          # Matched -> Pending (ID)
    _pn_buy(99613, "Q Ready Co", 2502, 7207578, 2612),                         # Matched -> Pending (awaiting)
    _pn_buy(99614, "Q Agree Co", 2502, 7207578, 2613),                         # Matched -> Pending (agreement)
]
_pn_items = [{"tenant": "pia@pencap.com", "sk": "intro#99607", "milestones": {"NDA": 1}},
             {"tenant": "pia@pencap.com", "sk": "intro#99610", "milestones": {"NDA": 1}},
             {"tenant": "pia@pencap.com", "sk": "intro#99611", "milestones": {"NDA": 1}}]
use_fixture({lf.PEOPLE_KEY: _pn_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": _pn_deals}},
            table_items=_pn_items)
lf._closed_deals_cache["deals"] = []
lf._closed_deals_cache["fetched_at"] = time.time()
lf._req_cache_reset()


def _pn_get(email, q):
    lf._req_cache_reset()
    return body_only(lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                        "queryStringParameters": q, "cookies": [tenant_cookie(email)]}, None)["body"])


_pn_by_id = {d["id"]: d for d in _pn_deals}
_pn_details = lf.get_intro_details("pia@pencap.com")[0]


def _pn_res(did):
    return lf._resolve_intro_status(_pn_by_id[did], _pn_details.get(str(did)))


check("pending: Matched (explicit or blank) -> Pending, not Active, anonymous (undisclosed)",
      all(lf._intro_is_pending(_pn_res(i)) and not lf._intro_is_active(_pn_res(i)) and not _pn_res(i)["disclosed"]
          for i in (99601, 99602, 99612)))
check("active: Introduced / VDR / Docs Sent / Wired -> Active (disclosed)",
      all(lf._intro_is_active(_pn_res(i)) and not lf._intro_is_pending(_pn_res(i)) and _pn_res(i)["disclosed"]
          for i in (99603, 99604, 99605, 99606)))
check("stalled: with a recorded introduction -> Active; with none (pre-introduction underneath) -> Pending",
      lf._intro_is_active(_pn_res(99607)) and lf._intro_is_pending(_pn_res(99608))
      and not _pn_res(99608)["disclosed"])
check("neither: Closed / Passed / Withdrawn are neither Active nor Pending",
      all(not lf._intro_is_active(_pn_res(i)) and not lf._intro_is_pending(_pn_res(i)) for i in (99609, 99610, 99611)))
_pn_bk = lf._intro_buckets(2501, "pia@pencap.com", _pn_details)
_pn_active_ids = sorted(d["id"] for d, _r in _pn_bk["active"])
_pn_pending_ids = sorted(d["id"] for d, _r, _s, _i in _pn_bk["pending"])
check("buckets (Pia): Active = 99603-99607 (5), Pending = 99601, 99602, 99608, 99612 (4); stalled split 1 / 1",
      _pn_active_ids == [99603, 99604, 99605, 99606, 99607] and _pn_pending_ids == [99601, 99602, 99608, 99612])
_pn_blocks = {d["id"]: [l for l, _h, _t in items] for d, _r, _s, items in _pn_bk["pending"]}
check("blocked by: agreement missing + ID missing -> both (agreement first)",
      _pn_blocks[99601] == ["Agent agreement needed", "ID needed"] == _pn_blocks[99608])
check("blocked by: agreement signed, ID missing -> 'ID needed' only", _pn_blocks[99612] == ["ID needed"])
_qn_details = lf.get_intro_details("quinn@qcap.com")[0]
_qn_bk = lf._intro_buckets(2502, "quinn@qcap.com", _qn_details)
_qn_blocks = {d["id"]: [l for l, _h, _t in items] for d, _r, _s, items in _qn_bk["pending"]}
check("blocked by: ID in order, no agreement -> 'Agent agreement needed' only", _qn_blocks[99614] == ["Agent agreement needed"])
check("blocked by: paperwork in order -> none (awaiting Gracia Group)", _qn_blocks[99613] == [])
check("blocked by: awaiting cell text", lf.PENDING_AWAITING_TEXT in lf._pending_block_html([])
      and lf.PENDING_AWAITING_TEXT == "Awaiting introduction by Gracia Group")
_pn_items_01 = next(items for d, _r, _s, items in _pn_bk["pending"] if d["id"] == 99601)
check("blocked by: links are the same fixes as the paperwork chips (agreement mailto, ID form)",
      _pn_items_01[0][1] == lf._agent_agreement_mailto("Pen Agree Co", 99501) and _pn_items_01[1][1] == lf.CEF_FORM_URL)

# --- Overview
_pn_ov = _pn_get("pia@pencap.com", {"tab": "overview"})
_pn_model = lf._overview_model(lf.get_firm_sell_deals(2501), 2501, "pia@pencap.com")
check("overview: Active intros tile 5, Pending intros tile 4 with 'waiting on you'",
      _pn_model["tiles"]["active_intros"] == 5 and _pn_model["tiles"]["pending_intros"] == 4
      and '<div class="ov-tile-label">Active intros</div><div class="ov-tile-value">5</div>' in _pn_ov
      and '<div class="ov-tile-label">Pending intros</div><div class="ov-tile-value">4</div>'
          '<div class="ov-tile-sub">waiting on you</div>' in _pn_ov)
_pn_i_pend, _pn_i_act, _pn_i_open, _pn_i_att, _pn_i_track = (
    _pn_ov.find('class="ov-section ov-pending"'), _pn_ov.find('class="ov-section ov-intros"'),
    _pn_ov.find('class="ov-section ov-open"'), _pn_ov.find('class="ov-section ov-attention"'),
    _pn_ov.find('class="ov-section ov-track"'))
check("overview: section order Pending, Active intros, Open deals, Needs your attention",
      -1 < _pn_i_pend < _pn_i_act < _pn_i_open < _pn_i_att)
_pn_pend_sec = _pn_ov[_pn_i_pend:_pn_i_act]
check("overview: Pending rows are anonymous Buyer codes with company and blocked-by chips",
      _pn_pend_sec.count("<tr><td>") == 4
      and all(f'Buyer {lf._anon_buyer_code("pia@pencap.com", 2600 + i)}' in _pn_pend_sec for i in (0, 1, 7, 11))
      and "Pnbuyer" not in _pn_pend_sec and "pnbuy" not in _pn_pend_sec
      and "Pen Agree Co" in _pn_pend_sec and 'class="action-chip paperwork-needed"' in _pn_pend_sec
      and ">Agent agreement needed<" in _pn_pend_sec and ">ID needed<" in _pn_pend_sec)
check("overview: pending buyers' names never render anywhere on Overview",
      not any(f"Pnbuyer {i}<" in _pn_ov for i in (0, 1, 7, 11)))
_pn_act_sec = _pn_ov[_pn_i_act:_pn_i_open]
check("overview: Active intros section lists the 5 active buyers by name, none pending",
      _pn_act_sec.split("<tbody>")[1].count("<tr>") == 5 and "Pnbuyer 2<" in _pn_act_sec
      and "Buyer " + lf._anon_buyer_code("pia@pencap.com", 2600) not in _pn_act_sec)
_pn_att = _pn_ov[_pn_i_att:_pn_i_track]
check("needs your attention: '3 buyers waiting — Agent agreement needed' line for Pen Agree Co",
      '<span class="ov-waiting">3 buyers waiting — </span>' in _pn_att
      and f'href="{lf._esc(lf._agent_agreement_mailto("Pen Agree Co", 99501))}">Agent agreement needed</a>' in _pn_att)
check("needs your attention: '1 buyer waiting — ID needed' line for Pen Id Co",
      '<span class="ov-waiting">1 buyer waiting — </span>' in _pn_att
      and f'href="{lf.CEF_FORM_URL}" target="_blank" rel="noopener noreferrer">ID needed</a>' in _pn_att)
_qn_ov = _pn_get("quinn@qcap.com", {"tab": "overview"})
check("overview (Quinn): awaiting row shows 'Awaiting introduction by Gracia Group'; only the blocked deal "
      "gets a waiting line",
      "Awaiting introduction by Gracia Group" in _qn_ov and _qn_ov.count('class="ov-waiting"') == 1)

# --- Active Intros tab
_pn_ai = _pn_get("pia@pencap.com", {"tab": "intros"})
_pn_ai_p, _pn_ai_a = _pn_ai.find(">Pending (4)<"), _pn_ai.find(">Active (5)<")
check("Active Intros tab: 'Pending (4)' section on top, then 'Active (5)' -- same counts as the Overview tiles",
      -1 < _pn_ai_p < _pn_ai_a)
_pn_ai_pend = _pn_ai[_pn_ai_p:_pn_ai_a]
check("Active Intros tab: pending rows anonymous, with blocked-by chips",
      "Pnbuyer" not in _pn_ai_pend and _pn_ai_pend.count('class="pending-row') == 4
      and ">Agent agreement needed<" in _pn_ai_pend and ">ID needed<" in _pn_ai_pend)
check("Active Intros tab: pending buyers' names appear nowhere on the page",
      not any(f"Pnbuyer {i}<" in _pn_ai for i in (0, 1, 7, 11)))
_qn_ai = _pn_get("quinn@qcap.com", {"tab": "intros"})
check("Active Intros tab: no Active rows still renders 'Active (0)' after Pending",
      -1 < _qn_ai.find(">Pending (2)<") < _qn_ai.find(">Active (0)<"))

# --- My Deals + company page use the same Active count
_pn_md = _pn_get("pia@pencap.com", {"tab": "mydeals"})
_pn_row = row_for(_pn_md, "99501") or ""
check("My Deals: Active intros column = 5 with muted '+3 pending'",
      ">5</a>" in _pn_row and '<div class="mydeals-pending">+3 pending</div>' in _pn_row)
_pn_md_active = sum(int(m) for m in re.findall(r'#buyers">(\d+)</a>', _pn_md))
check("My Deals: Active intros column sums to the Overview Active tile", _pn_md_active == 5)
_pn_co = _pn_get("pia@pencap.com", {"company": "Pen Agree Co"})
check("company page: 'Active intros' stat = 5 with '+3 pending'; sub-nav count = 5",
      '<span>Active intros</span><span class="cd-stat-num">5<span class="cd-stat-pending">+3 pending</span></span>'
      in _pn_co and ">Active intros (5)</a>" in _pn_co)
_pn_open = _pn_ov[_pn_i_open:_pn_i_att]
check("overview: Open deals column header is 'Active intros'", '<th class="num">Active intros</th>' in _pn_open)


# ======================================================================
# Next Steps ownership + paperwork chips; stacked action in tables
# ======================================================================
_ns_past = (datetime.now(timezone.utc) - timedelta(days=10)).strftime("%Y/%m/%d")
_ns_people = {"people": [
    {"id": 2801, "full_name": "Mia Mang", "email": "mia@mangusta.com", "company_id": 9801,
     "company_name": "Mangusta Capital", "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}},
    {"id": 2802, "full_name": "Ivy Solo", "email": "ivy.solo@gmail.com", "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}},
    {"id": 2901, "full_name": "Nsbuyer Stalled", "email": "s@nsb1.com", "custom_fields": {}},
    {"id": 2902, "full_name": "Nsbuyer Pending", "email": "p@nsb2.com", "custom_fields": {}},
]}
_ns_deals = [
    # Mia (team "Mangusta Capital"): paperwork in order, Share Class missing -> Complete deal terms,
    # past deadline -> Extend, a stalled intro -> Nudge, a pending intro -> Awaiting introduction.
    {"id": 99801, "name": "Mang block", "company": {"name": "Mang Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell({**MD_TERMS, lf.DEADLINE_FIELD: _ns_past}), "people": [{"id": 2801}],
     "updated_at": "2026-08-01T00:00:00Z", "created_at": "2026/03/02 09:00:00 +0000"},
    {"id": 99811, "name": "Mang buy", "company": {"name": "Mang Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
     "custom_fields": cf_status(lf.INTRO_STATUS_STALLED_ID), "people": [{"id": 2801}, {"id": 2901}],
     "updated_at": "2026-08-02T00:00:00Z"},
    {"id": 99812, "name": "Mang buy", "company": {"name": "Mang Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
     "custom_fields": cf_status(7207578), "people": [{"id": 2801}, {"id": 2902}], "updated_at": "2026-08-02T00:00:00Z"},
    # Ivy (individual, gmail): no agent agreement -> agreement chip, "You to do".
    {"id": 99802, "name": "Ivy block", "company": {"name": "Ivy Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell({k: v for k, v in MD_TERMS.items() if k != lf.AGENT_AGREEMENT_FIELD}),
     "people": [{"id": 2802}], "updated_at": "2026-08-01T00:00:00Z", "created_at": "2026/03/02 09:00:00 +0000"},
]
use_fixture({lf.PEOPLE_KEY: _ns_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": _ns_deals}},
            table_items=[{"tenant": "mia@mangusta.com", "sk": "intro#99811", "milestones": {"NDA": 1}}])
lf._closed_deals_cache["deals"] = []
lf._closed_deals_cache["fetched_at"] = time.time()
lf._req_cache_reset()


def _ns_get(email, q):
    lf._req_cache_reset()
    return body_only(lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                        "queryStringParameters": q, "cookies": [tenant_cookie(email)]}, None)["body"])


def _ns_owner_after(html, chip_text):
    """The owner line of the Next Steps item whose chip contains chip_text."""
    i = html.find(chip_text)
    m = re.compile(r'<div class="next-step-owner">([^<]*)</div>').search(html, i) if i != -1 else None
    return m.group(1) if m else None


check("owner map: seller name = team company name, else 'You'",
      lf._seller_owner_name("mia@mangusta.com") == "Mangusta Capital"
      and lf._seller_owner_name("ivy.solo@gmail.com") == "You")
check("owner map: Chad owns Nudge buyers and Awaiting introduction; the seller owns every other item",
      all(lf._next_step_owner_text(k, "Mangusta Capital") == "Chad to do" for k in ("nudge", "awaiting"))
      and all(lf._next_step_owner_text(k, "Mangusta Capital") == "Mangusta Capital to do"
              for k in ("agreement", "id", "terms", "terms-nudge", "overdue", "reopen", "waiting")))
_ns_mia = _ns_get("mia@mangusta.com", {"tab": "mydeals"})
_ns_mia_row = row_for(_ns_mia, "99801") or ""
_ns_mia_steps = _ns_mia_row[_ns_mia_row.find('<div class="next-step">'):]
check("next steps (team): Complete deal terms -> 'Mangusta Capital to do'",
      _ns_owner_after(_ns_mia_steps, "Complete deal terms") == "Mangusta Capital to do")
check("next steps (team): Extend deadline -> 'Mangusta Capital to do'",
      _ns_owner_after(_ns_mia_steps, "Extend deadline") == "Mangusta Capital to do")
check("next steps: Nudge buyers -> 'Chad to do'", _ns_owner_after(_ns_mia_steps, "Nudge buyers") == "Chad to do")
check("next steps: pending intro with paperwork in order -> 'Awaiting introduction by Gracia Group', 'Chad to do'",
      _ns_owner_after(_ns_mia_steps, "Awaiting introduction by Gracia Group") == "Chad to do")
check("next steps: order = deal terms, deadline, nudge, awaiting; no paperwork chip when in order",
      -1 < _ns_mia_steps.find("Complete deal terms") < _ns_mia_steps.find("Extend deadline")
      < _ns_mia_steps.find("Nudge buyers") < _ns_mia_steps.find("Awaiting introduction")
      and "paperwork-needed" not in _ns_mia_steps)
check("next steps: every chip carries an owner line",
      _ns_mia_steps.count('<div class="next-step">') == _ns_mia_steps.count('<div class="next-step-owner">') == 4)
_ns_ivy = _ns_get("ivy.solo@gmail.com", {"tab": "mydeals"})
_ns_ivy_row = row_for(_ns_ivy, "99802") or ""
_ns_ivy_mailto = lf._esc(lf._agent_agreement_mailto("Ivy Co", 99802))
check("next steps: a deal missing its agreement shows the amber agreement chip (same mailto), first",
      f'<a class="action-chip paperwork-needed" href="{_ns_ivy_mailto}">Agent agreement needed &rarr;</a>'
      in _ns_ivy_row
      and _ns_ivy_row.find("Agent agreement needed &rarr;") < _ns_ivy_row.find("Complete deal terms"))
check("next steps (individual): agreement and deal terms -> 'You to do'",
      _ns_owner_after(_ns_ivy_row, "Agent agreement needed &rarr;") == "You to do"
      and _ns_owner_after(_ns_ivy_row, "Complete deal terms") == "You to do")

# --- Overview Needs your attention uses the same owner labels
_ns_mia_ov = _ns_get("mia@mangusta.com", {"tab": "overview"})
_ns_mia_att = _ns_mia_ov[_ns_mia_ov.find('class="ov-section ov-attention"'):_ns_mia_ov.find('class="ov-section ov-track"')]
check("attention (team): Extend deadline row labelled 'Mangusta Capital to do'",
      _ns_owner_after(_ns_mia_att, "Extend deadline") == "Mangusta Capital to do")
_ns_ivy_ov = _ns_get("ivy.solo@gmail.com", {"tab": "overview"})
_ns_ivy_att = _ns_ivy_ov[_ns_ivy_ov.find('class="ov-section ov-attention"'):_ns_ivy_ov.find('class="ov-section ov-track"')]
check("attention (individual): agreement row labelled 'You to do'",
      _ns_owner_after(_ns_ivy_att, "No agent agreement — outreach OK, no introductions until signed") == "You to do")

# --- Stacked action button: every table action cell uses the compact variant
_ns_stack = lf._deal_action_html("99801", lf.STAGE_FIRM, stacked=True)
check("stacked: one link, same target, 'Update' / 'Pause' / 'Cancel' on separate lines",
      _ns_stack.count("<a ") == 1 and lf._deal_update_form_url("99801") in _ns_stack
      and "<span>Update</span><span>Pause</span><span>Cancel</span>" in _ns_stack
      and 'class="update-cancel-btn stacked"' in _ns_stack)
check("stacked: CSS stacks the words, centers them and caps the width at the cell (no overflow)",
      ".update-cancel-btn.stacked span { display: block; }" in lf.STACKED_ACTION_CSS
      and "max-width: 100%" in lf.STACKED_ACTION_CSS and "text-align: center" in lf.STACKED_ACTION_CSS)


def _ns_table_action_cells_stacked(html):
    buttons = re.findall(r'<a class="update-cancel-btn[^"]*"', html)
    return bool(buttons) and all(b == '<a class="update-cancel-btn stacked"' for b in buttons)


check("stacked: My Deals table action cells only use the stacked variant, in a fixed-width column",
      _ns_table_action_cells_stacked(_ns_mia)
      and f'<col class="col-actions" style="width:{lf.ACTION_COL_PX}px">' in _ns_mia
      and '<td class="actions"><div class="actions-stack"><a class="update-cancel-btn stacked"' in _ns_mia_row)
_ns_mia_open = _ns_mia_ov[_ns_mia_ov.find('class="ov-section ov-open"'):_ns_mia_ov.find('class="ov-section ov-attention"')]
check("stacked: Overview Open deals and Needs your attention use only the stacked variant",
      _ns_table_action_cells_stacked(_ns_mia_open) and _ns_table_action_cells_stacked(_ns_mia_att)
      and '<td class="ov-actions"><a class="update-cancel-btn stacked"' in _ns_mia_open)
_ns_mia_co = _ns_get("mia@mangusta.com", {"company": "Mang Co"})
check("company-page cards keep the one-line label",
      '<a class="update-cancel-btn" href=' in _ns_mia_co and ">Update, Pause or Cancel</a>" in _ns_mia_co)


# ======================================================================
# Performance: cross-request caches, per-request model memo, timing table
# ======================================================================
_pf_people = {"people": [
    {"id": 3001, "full_name": "Pat Perf", "email": "pat@perfcap.com", "summary": "INTERNAL long text",
     "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID], "custom_label_9999999": "unused"}},
    {"id": 3101, "full_name": "Bea Buyer", "email": "bea@buyer1.com", "custom_fields": {}},
]}
_pf_deals = [
    {"id": 99901, "name": "Perf block", "company": {"name": "Perf Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(MD_TERMS), "people": [{"id": 3001}], "updated_at": "2026-08-01T00:00:00Z",
     "created_at": "2026/03/02 09:00:00 +0000"},
    {"id": 99911, "name": "Perf buy", "company": {"name": "Perf Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
     "custom_fields": cf_status(7207579), "people": [{"id": 3001}, {"id": 3101}], "updated_at": "2026-08-02T00:00:00Z"},
]
_pf_lm = {k: datetime(2026, 9, 1, tzinfo=timezone.utc)
          for k in (lf.PEOPLE_KEY, lf.PEOPLE_SLIM_KEY, lf.DEALS_KEY, lf.INTEREST_KEY, lf.COMPANIES_KEY)}
_pf_s3, _pf_table = use_fixture({lf.PEOPLE_KEY: _pf_people, lf.INTEREST_KEY: {"buy": {"Perf Co": [3101]}},
                                 lf.DEALS_KEY: {"deals": _pf_deals}}, last_modified=_pf_lm)
lf._closed_deals_cache["deals"] = []
lf._closed_deals_cache["fetched_at"] = time.time()
_pf_gets, _pf_heads = [], []
_pf_orig_get, _pf_orig_head = _pf_s3.get_object, _pf_s3.head_object


def _pf_get_object(Bucket, Key):
    _pf_gets.append(Key)
    return _pf_orig_get(Bucket, Key)


def _pf_head_object(Bucket, Key):
    _pf_heads.append(Key)
    return _pf_orig_head(Bucket, Key)


_pf_s3.get_object, _pf_s3.head_object = _pf_get_object, _pf_head_object


def _pf_req(q, cookie=True):
    ev = {"requestContext": {"http": {"method": "GET"}}, "rawPath": "/", "queryStringParameters": q}
    if cookie:
        ev["cookies"] = [tenant_cookie("pat@perfcap.com")]
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        resp = lf.lambda_handler(ev, None)
    line = next((ln for ln in buf.getvalue().splitlines() if ln.startswith("TIMING ")), "")
    return resp, line


# --- Caches: a repeat request with unchanged versions re-parses nothing
_pf_r1, _pf_l1 = _pf_req({"tab": "overview"})
check("perf: first request parses people.json (full export, slimmed) and deals.json",
      _pf_r1["statusCode"] == 200 and "calls_people_full_parse=1" in _pf_l1 and lf.PEOPLE_KEY in _pf_gets
      and lf.DEALS_KEY in _pf_gets)
check("perf: the slim people index is written back to S3, tagged with the source version",
      lf.PEOPLE_SLIM_KEY in _pf_s3.objs
      and _pf_s3.objs[lf.PEOPLE_SLIM_KEY]["source_version"] == _pf_lm[lf.PEOPLE_KEY].isoformat())
_pf_slim_rec = next(r for r in _pf_s3.objs[lf.PEOPLE_SLIM_KEY]["people"] if r["id"] == 3001)
check("perf: slim records keep only used fields (no internal summary, no unreferenced custom fields)",
      "summary" not in _pf_slim_rec and _pf_slim_rec["full_name"] == "Pat Perf"
      and lf.CEF_FIELD in _pf_slim_rec["custom_fields"] and "custom_label_9999999" not in _pf_slim_rec["custom_fields"])
# CRMDealDetails reads CEF + IQF Status per person from people-slim.json (Seller KYC / Buyer accreditation).
_slim_cf = lf._slim_person({"id": 1, "custom_fields": {"custom_label_3796440": 6600515,
                                                       "custom_label_3763008": [6496840]}})["custom_fields"]
_slim_none = lf._slim_person({"id": 2, "custom_fields": {"custom_label_3759163": 6484810}})
_slim_nocf = lf._slim_person({"id": 3})
check("slim: CEF (3796440) and IQF Status (3763008) are kept raw for downstream readers",
      {"custom_label_3796440", "custom_label_3763008"} <= lf.PEOPLE_SLIM_CUSTOM_FIELDS
      and _slim_cf == {"custom_label_3796440": 6600515, "custom_label_3763008": [6496840]})
check("slim: a person without CEF/IQF simply omits them (no nulls, no crash, no custom_fields invented)",
      _slim_none["custom_fields"] == {"custom_label_3759163": 6484810} and _slim_nocf == {"id": 3})
_pf_gets.clear()
_pf_r2, _pf_l2 = _pf_req({"tab": "mydeals"})
check("perf: a repeat request with unchanged versions re-parses nothing (no S3 GET at all)",
      _pf_r2["statusCode"] == 200 and _pf_gets == [] and "parse_" not in _pf_l2 and "people_full_parse" not in _pf_l2)
lf.S3_VERSION_TTL_SECONDS = 60
_pf_heads.clear()
_pf_req({"tab": "intros"})
_pf_req({"tab": "intros"})
_pf_heads_after_two = list(_pf_heads)
_pf_heads.clear()
_pf_req({"tab": "overview"})
check("perf: within the 60s window a request re-uses the checked versions (no HEAD on the next click)",
      _pf_heads == [])
lf.S3_VERSION_TTL_SECONDS = 0
_pf_lm[lf.PEOPLE_KEY] = datetime(2026, 9, 2, tzinfo=timezone.utc)
_pf_gets.clear()
_pf_r3, _pf_l3 = _pf_req({"tab": "mydeals"})
check("cold load: a newer people.json never triggers a full parse on a request (stale slim served)",
      _pf_r3["statusCode"] == 200 and "people_full_parse" not in _pf_l3 and lf.PEOPLE_KEY not in _pf_gets)
_pf_gets.clear()
_pf_buf = io.StringIO()
with contextlib.redirect_stdout(_pf_buf):
    _pf_rb = lf.lambda_handler({"task": "rebuild_slim"}, None)
check("cold load: rebuild_slim rebuilds when people.json's version differs from the slim source_version, "
      "and returns without rendering",
      {k: v for k, v in _pf_rb.items() if k != "interest_activity"}
      == {"task": "rebuild_slim", "rebuilt": True, "source_version": _pf_lm[lf.PEOPLE_KEY].isoformat()}
      and _pf_rb["interest_activity"]["task"] == "rebuild_interest_activity"
      and _pf_s3.objs[lf.PEOPLE_SLIM_KEY]["source_version"] == _pf_lm[lf.PEOPLE_KEY].isoformat()
      and "TIMING page=task_rebuild_slim" in _pf_buf.getvalue())
with contextlib.redirect_stdout(io.StringIO()):
    _pf_rb2 = lf.lambda_handler({"task": "rebuild_slim"}, None)
check("cold load: rebuild_slim is a no-op when the slim file is current",
      _pf_rb2["rebuilt"] is False and "statusCode" not in _pf_rb2)
_pf_gets.clear()
_pf_r3b, _pf_l3b = _pf_req({"tab": "mydeals"})
check("cold load: the next request picks up the rebuilt slim file (slim read, no full parse)",
      "calls_people_slim_hit=1" in _pf_l3b and lf.PEOPLE_KEY not in _pf_gets)
lf._data_cache.clear()
lf._deals_cache.update({"version": None, "deals": None})
lf._people_cache.update({"version": None, "people": None, "by_id": None})
lf._tenant_cache.update({"version": None, "by_email": None})
with contextlib.redirect_stdout(io.StringIO()):
    _pf_warm = lf.lambda_handler({"task": "warm"}, None)
check("cold load: warm loads people/tenants/deals caches and returns without rendering",
      "statusCode" not in _pf_warm and "body" not in _pf_warm and all(_pf_warm["loaded"][k] for k in ("people", "tenants", "deals", "interest"))
      and lf._people_cache["people"] and lf._tenant_cache["by_email"] and lf._deals_cache["deals"] is not None)
_pf_gets.clear()
_pf_r3c, _pf_l3c = _pf_req({"tab": "overview"})
check("cold load: after warm, a request re-parses nothing", _pf_r3c["statusCode"] == 200 and _pf_gets == [])
# A cold container (module caches empty) reads the slim file, not the full export.
lf._data_cache.clear()
lf._people_cache.update({"version": None, "people": None, "by_id": None})
lf._tenant_cache.update({"version": None, "by_email": None})
_pf_gets.clear()
_pf_r4, _pf_l4 = _pf_req({"tab": "overview"})
check("perf: a cold container with a current slim file reads it instead of the full people.json",
      _pf_r4["statusCode"] == 200 and "calls_people_slim_hit=1" in _pf_l4 and lf.PEOPLE_KEY not in _pf_gets
      and "Bea Buyer" in _pf_r4["body"])
check("perf: every custom_label the code references is kept by the slim index",
      set(re.findall(r"custom_label_\d+", open(lf.__file__).read())) <= lf.PEOPLE_SLIM_CUSTOM_FIELDS)
_pf_src = open(lf.__file__).read()
_pf_person_keys = set(re.findall(r'\b(?:rec|primary)\.get\("([a-z_]+)"\)', _pf_src))
check("perf: every person field the code reads is kept by the slim index",
      _pf_person_keys - {"description", "city", "country", "founded_year", "name_override"} <= set(lf.PEOPLE_SLIM_FIELDS)
      or print("missing:", _pf_person_keys - set(lf.PEOPLE_SLIM_FIELDS)))

# --- One computation of each shared model per request
for _pf_q in ({"tab": "overview"}, {"tab": "mydeals"}, {"tab": "intros"}):
    _pf_resp, _pf_line = _pf_req(_pf_q)
    _pf_counts = dict(p.split("=", 1) for p in _pf_line.split()[1:] if p.startswith("calls_compute_"))
    check(f"perf: {_pf_q['tab']}: each shared model computed at most once per request "
          f"({', '.join(f'{k}={v}' for k, v in sorted(_pf_counts.items()))})",
          _pf_resp["statusCode"] == 200 and _pf_counts
          and all(v == "1" for k, v in _pf_counts.items() if k != "calls_compute_get_firm_matched_buy_deals")
          # keyed per company: one computation per distinct key (all companies + "Perf Co")
          and int(_pf_counts.get("calls_compute_get_firm_matched_buy_deals", "0")) <= 2)
_pf_ov_counts = dict(p.split("=", 1) for p in _pf_req({"tab": "overview"})[1].split()[1:] if p.startswith("calls_"))
check("perf: Overview reuses the Active Intros model instead of rebuilding it (buckets + my-deals model once)",
      _pf_ov_counts.get("calls_compute_active_intros_model") == "1"
      and _pf_ov_counts.get("calls_compute_intro_buckets") == "1"
      and _pf_ov_counts.get("calls_compute_my_deals_model") == "1")
check("perf: each Dynamo partition is read once per request (intro items, manual intros)",
      _pf_ov_counts.get("calls_get_intro_details", "1") == "1" and _pf_ov_counts.get("calls_get_manual_intros", "1") == "1")

# --- Admin aggregates (feature requests + desk Raised manual intros): ONE shared Scan, not one Query per tenant
_pf_table.items += [{"tenant": "pat@perfcap.com", "sk": "feature#1700000000000", "text": "Perf wish",
                     "page": "demand", "done": False},
                    {"tenant": "pat@perfcap.com", "sk": lf._manual_intro_sk("Perf Manual Co", 3101),
                     "status": 7207583, "created_at": "2026-08-04T00:00:00Z", "updated_at": "2026-08-04T00:00:00Z"}]
_pf_dq = {"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
          "queryStringParameters": {"key": ADMIN_KEY, "tab": "demand"}}


def _pf_admin_demand():
    lf._feature_agg_cache["value"] = None
    lf._raised_cache["version"] = None
    _pf_table.scan_calls = 0
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        resp = lf.lambda_handler(_pf_dq, None)
    out = buf.getvalue()
    line = next((ln for ln in out.splitlines() if ln.startswith("TIMING ")), "")
    return resp, dict(p.split("=", 1) for p in line.split()[1:] if p.startswith("calls_")), out


_pf_dresp, _pf_dcounts, _pf_dout = _pf_admin_demand()
_pf_raised_scan = dict(lf._raised_cache)
check("perf: admin Demand Board runs ONE shared aggregate Scan (4 parts) for both feature requests and manual intros "
      f"({_pf_dcounts.get('calls_aggregate_scan')} scan calls, {_pf_table.scan_calls} table scans)",
      _pf_dresp["statusCode"] == 200 and _pf_table.scan_calls == lf.AGGREGATE_SCAN_SEGMENTS == 4
      and _pf_dcounts.get("calls_aggregate_scan") == str(lf.AGGREGATE_SCAN_SEGMENTS))
check("perf: admin Demand Board makes zero per-partition feature-request or manual-intro Queries "
      f"(get_feature_requests={_pf_dcounts.get('calls_get_feature_requests', '0')}, "
      f"get_manual_intros={_pf_dcounts.get('calls_get_manual_intros', '0')})",
      "calls_get_feature_requests" not in _pf_dcounts and "calls_get_manual_intros" not in _pf_dcounts)
check("perf: the scanned aggregate still lists a tenant's feature request on the admin Demand Board",
      "Perf wish" in _pf_dresp["body"])
check("perf: desk Raised counts the scanned seller manual intro (Wired)",
      _pf_raised_scan["closed_count"] >= 1)
# Scan denied -> both aggregates fall back to the per-partition path, same page, one warning each.
_pf_orig_scan = _pf_table.scan


_pf_scan_lock = __import__("threading").Lock()


def _pf_denied_scan(**kw):
    with _pf_scan_lock:
        _pf_table.scan_calls = getattr(_pf_table, "scan_calls", 0) + 1
    raise RuntimeError("AccessDeniedException")


_pf_table.scan = _pf_denied_scan
# Count Scan rounds (one parallel map over the segments): pool.map cancels
# segments that have not started once one fails, so 1..4 segment calls run.
_pf_scan_rounds = []
_pf_orig_pmap = lf._dynamo_parallel_map


def _pf_counting_pmap(fn, args):
    if fn is lf._scan_aggregate_segment:
        _pf_scan_rounds.append(1)
    return _pf_orig_pmap(fn, args)


lf._dynamo_parallel_map = _pf_counting_pmap
_pf_fresp, _pf_fcounts, _pf_fout = _pf_admin_demand()
lf._dynamo_parallel_map = _pf_orig_pmap
_pf_raised_fallback = dict(lf._raised_cache)
_pf_table.scan = _pf_orig_scan
check("perf: Scan denied -> admin Demand Board still renders the same feature list via per-partition Queries",
      _pf_fresp["statusCode"] == 200 and "Perf wish" in _pf_fresp["body"]
      and int(_pf_fcounts.get("calls_get_feature_requests", "0")) >= 1
      and int(_pf_fcounts.get("calls_get_manual_intros", "0")) >= 1)
check("perf: Scan denied -> the failed shared scan is attempted once per request (not retried by the second consumer)",
      len(_pf_scan_rounds) == 1 and 1 <= _pf_table.scan_calls <= lf.AGGREGATE_SCAN_SEGMENTS
      and "feature aggregate scan failed, falling back to per-partition queries" in _pf_fout
      and "manual intro aggregate scan failed, falling back to per-partition queries" in _pf_fout)
check("perf: desk Raised from the Scan equals the per-partition fallback",
      all(_pf_raised_scan[k] == _pf_raised_fallback[k]
          for k in ("total", "closed_count", "zero_size_count", "companies_count")))
check("perf: Scan and fallback render the same admin Demand Board body",
      _pf_dresp["body"] == _pf_fresp["body"])
lf._req_cache_reset()
lf._req_cache["memo_dynamo"] = True
_pf_m1 = lf.get_manual_intros("pat@perfcap.com", "Perf Manual Co")
_pf_mq = lf._perf["counts"].get("get_manual_intros", 0)
_pf_m2 = lf.get_manual_intros("pat@perfcap.com", "Perf Manual Co")
check("perf: get_manual_intros is memoized per GET request by (tenant, company)",
      _pf_m1 == _pf_m2 and _pf_m1[0] is not _pf_m2[0] and lf._perf["counts"].get("get_manual_intros", 0) == _pf_mq
      and ("Perf Manual Co", 3101) in _pf_m1[0])
lf._req_cache_reset()
lf._req_cache["memo_dynamo"] = True
_pf_f1 = lf.get_feature_requests("pat@perfcap.com", page="demand")
_pf_f2 = lf.get_feature_requests("pat@perfcap.com", page="demand")
_pf_f3 = lf.get_feature_requests("pat@perfcap.com", page="my-deals")
check("perf: get_feature_requests is memoized per GET request by (partition, page)",
      _pf_f1 is _pf_f2 and _pf_f3 is not _pf_f1)
lf._req_cache_reset()
check("perf: POSTs never memoize feature requests (memo_dynamo off)",
      lf.get_feature_requests("pat@perfcap.com", page="demand") is not lf.get_feature_requests("pat@perfcap.com", page="demand"))

# --- &timing=1: admin only
_pf_admin, _ = _pf_req({"key": ADMIN_KEY, "view_as": "pat@perfcap.com", "tab": "overview", "timing": "1"}, cookie=False)
check("timing table: admin key + &timing=1 appends the per-phase table",
      'id="gg-timing"' in _pf_admin["body"] and all(f"<td>{ph}</td>" in _pf_admin["body"] for ph in lf.PERF_PHASES)
      and "<td>tenancy</td>" in _pf_admin["body"] and "<td>total</td>" in _pf_admin["body"])
_pf_tenant, _ = _pf_req({"tab": "overview", "timing": "1"})
check("timing table: &timing=1 is ignored without the admin key", 'id="gg-timing"' not in _pf_tenant["body"])
_pf_badkey, _ = _pf_req({"tab": "overview", "timing": "1", "key": "wrong"})
check("timing table: a wrong key never shows it either", 'id="gg-timing"' not in _pf_badkey["body"])
_pf_nt, _ = _pf_req({"key": ADMIN_KEY, "view_as": "pat@perfcap.com", "tab": "overview"}, cookie=False)
check("timing table: admin without &timing=1 gets no table", 'id="gg-timing"' not in _pf_nt["body"])

# --- Batched reads
_pf_table.items += [{"tenant": "pat@perfcap.com", "sk": lf._buyer_note_sk(3101), "note": "Call Tue",
                     "updated_at": "2026-08-03T00:00:00Z"}]
_pf_table.batch_calls = 0
_pf_bn = lf._buyer_note_history_entries(3101, None, "admin", True)
check("batched: admin notes history reads every tenant's person note in one BatchGetItem",
      _pf_table.batch_calls == 1 and any(e.get("text") == "Call Tue" for e, _o in _pf_bn))
lf._raised_cache["version"] = None
_pf_table.batch_calls = 0
lf._req_cache_reset()
lf._raised_headline_stats()
check("batched: desk-wide Raised reads owner intro items via BatchGetItem, not one Query per owner",
      _pf_table.batch_calls == 1)
check("tenant owner lookup: O(1) map returns the first seller email linked to the deal",
      lf._tenant_email_for_deal(_pf_deals[1]) == "pat@perfcap.com" and lf._tenant_email_for_deal({"people": []}) is None)


# ======================================================================
# SECTION: Update-form key rotation -- form links sign with FORM_HMAC_SECRET
# ======================================================================
import hashlib as _hl, hmac as _hm, base64 as _b64
def _sig(secret, ident):
    return _b64.urlsafe_b64encode(_hm.new(secret.encode(), str(ident).encode(), _hl.sha256).digest()).decode().rstrip("=")
_rot_url = lf._deal_update_form_url(54779042)
check("rotation: update-form link token is HMAC(FORM_HMAC_SECRET, deal_id)",
      _rot_url == f"{lf.DEAL_UPDATE_FORM_URL}?deal_id=54779042&token={_sig('test-form-hmac-secret', 54779042)}")
check("rotation: update-form link is NOT signed with HMAC_SECRET",
      _sig("test-hmac-secret", 54779042) not in _rot_url)
check("rotation: tenant magic links sign with TENANT_LINK_SECRET only",
      lf._make_tenant_link_token("a@b.com").split(".", 1)[1] == _sig("test-tenant-link-secret", "tenant-link:a@b.com"))
_saved_form_key = os.environ.pop("FORM_HMAC_SECRET")
check("rotation: no FORM_HMAC_SECRET -> no update-form link at all (never falls back to HMAC_SECRET)",
      lf._deal_update_form_url(54779042) is None and lf._deal_action_html("54779042", lf.STAGE_FIRM) == ""
      and lf._deal_action_html("54779042", lf.OBSOLETE_STAGE_ID) == "")
os.environ["FORM_HMAC_SECRET"] = _saved_form_key


# ======================================================================
# SECTION: Active Intros chip picks the same Sell deal as Deal Details
# ======================================================================
# A newer-updated archived Sell deal must never shadow a live one: the
# chip and the company page's first Deal Details card both go through
# _preferred_sell_deal / _sell_deals_by_preference.
PREF_TENANT_PID, PREF_BUYER_PID = 702001, 702002
_pref_people = {"people": [
    {"id": PREF_TENANT_PID, "full_name": "Pia Pref", "email": "pia@example.com", "custom_fields": {}},
    {"id": PREF_BUYER_PID, "full_name": "Buyer P", "email": "bp@example.com", "custom_fields": {}},
]}
_pref_live = {"id": 950001, "name": "Pref Co Live", "company": {"name": "Pref Co"},
              "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
              "people": [{"id": PREF_TENANT_PID}], "updated_at": "2026-08-01T00:00:00Z"}
_pref_old = {"id": 950002, "name": "Pref Co Old", "company": {"name": "Pref Co"},
             "deal_stage": {"id": lf.OBSOLETE_STAGE_ID}, "custom_fields": cf_sell(),
             "people": [{"id": PREF_TENANT_PID}], "updated_at": "2026-09-01T00:00:00Z"}
_pref_buy = {"id": 950003, "name": "Pref Buy", "company": {"name": "Pref Co"},
             "deal_stage": {"id": lf.STAGE_MATCHED}, "custom_fields": cf_status(7207579),
             "people": [{"id": PREF_TENANT_PID}, {"id": PREF_BUYER_PID}], "updated_at": "2026-08-02T00:00:00Z"}


def _pref_scenario(sell_deals):
    use_fixture({lf.PEOPLE_KEY: _pref_people, lf.INTEREST_KEY: {"buy": {}},
                 lf.DEALS_KEY: {"deals": sell_deals + [_pref_buy]}})
    t = lf._resolve_tenant("pia@example.com")
    chip = lf._company_update_link_html(PREF_TENANT_PID, "Pref Co", "pia@example.com")
    intros = body_only(lf.render_intros_page("Pia Pref", tenant=t, tenant_email="pia@example.com",
                                             key=None, view_as=None, edit_mode=False))
    comp = lf.render_company_page("Pref Co", "Pia Pref", t, "pia@example.com", "intros")
    dd = comp[comp.find('id="deal-details"'):]
    card_ids = re.findall(r"deal_id=(\d+)", dd)
    chip_ids = re.findall(r"deal_id=(\d+)", chip)
    return chip, intros, card_ids, chip_ids


_c, _p, _cards, _chips = _pref_scenario([_pref_live, _pref_old])
check("deal preference: newer archived deal does not shadow the live one -- chip is Update, not Reopen",
      'class="update-cancel-btn stacked"' in _c and "Reopen" not in _c and _chips == ["950001"])
check("deal preference: Active Intros row renders the live deal's Update chip, no Reopen",
      'class="update-cancel-btn stacked"' in _p and "Reopen &rarr;" not in _p.split("company-update-link", 1)[1][:600])
check("deal preference: chip and company-page Deal Details lead with the same (live) deal",
      bool(_cards) and _cards[0] == _chips[0] == "950001")

_c, _p, _cards, _chips = _pref_scenario([_pref_old])
check("deal preference: only archived Sell deals -> no chip for tenants (read-only archive)",
      _c == "" and _chips == [] and _cards == [])
check("deal preference: archived-only -> the preferred deal is still the archived one",
      str(lf._preferred_sell_deal(PREF_TENANT_PID, "Pref Co")[0]["id"]) == "950002")
_pref_won = dict(_pref_old, id=950004, deal_stage={"id": 111802},
                 updated_at="2026-07-01T00:00:00Z")
check("deal preference: helper falls back to the newest-updated archived deal",
      lf._sell_deals_by_preference([_pref_won, _pref_old])[1][0][0]["id"] == 950002
      and lf._sell_deals_by_preference([_pref_won, _pref_old])[0] == [])


# ======================================================================
# SECTION: Intros pause when the firm's Sell deal is closed; Re-Open Deal
# ======================================================================
RO_PID, RO_BUYER, RO_OTHER = 703001, 703002, 703003
RO_EMAIL, RO_OTHER_EMAIL = "rita@example.com", "oscar@example.org"
_ro_people = {"people": [
    {"id": RO_PID, "full_name": "Rita Reopen", "email": RO_EMAIL, "custom_fields": {lf.CEF_FIELD: [lf.CEF_YES_ID]}},
    {"id": RO_BUYER, "full_name": "Bob Hiddenbuyer", "email": "bob@buyerfirm.com", "custom_fields": {}},
    {"id": RO_OTHER, "full_name": "Oscar Other", "email": RO_OTHER_EMAIL, "custom_fields": {}},
    {"id": 703004, "full_name": "Lena Lostbuyer", "email": "lena@buyerfirm2.com", "custom_fields": {}},
]}


def _ro_sell(did, company, stage):
    return {"id": did, "name": f"{company} block", "company": {"name": company}, "deal_stage": {"id": stage},
            "custom_fields": cf_sell({lf.AGENT_AGREEMENT_FIELD: [AGREEMENT_YES]}),
            "people": [{"id": RO_PID}], "updated_at": "2026-08-01T00:00:00Z"}


def _ro_buy(did, company, status):
    return {"id": did, "name": f"{company} buy", "company": {"name": company}, "deal_stage": {"id": lf.STAGE_MATCHED},
            "custom_fields": cf_status(status), "people": [{"id": RO_PID}, {"id": RO_BUYER}],
            "updated_at": "2026-08-02T00:00:00Z"}


_ro_deals = [
    _ro_sell(960001, "Paused Co", lf.OBSOLETE_STAGE_ID), _ro_buy(960002, "Paused Co", 7207578),
    _ro_sell(960011, "Liveish Co", lf.STAGE_FIRM), _ro_buy(960012, "Liveish Co", 7207578),
    _ro_sell(960021, "Wononly Co", 111802), _ro_buy(960022, "Wononly Co", 7207579),
    {"id": 960031, "name": "Other firm block", "company": {"name": "Elsewhere Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(), "people": [{"id": RO_OTHER}], "updated_at": "2026-08-01T00:00:00Z"},
    # Completed: a Won intro (Intro Status Closed) at a live-deal company
    # that sorts LAST A-Z, and a Passed (renders Lost) intro at Liveish Co.
    _ro_sell(960041, "Zzz Won Co", lf.STAGE_FIRM), _ro_buy(960042, "Zzz Won Co", 7207587),
    dict(_ro_buy(960013, "Liveish Co", 7207585), people=[{"id": RO_PID}, {"id": 703004}]),
]


def _ro_fixture(deals=None):
    return use_fixture({lf.PEOPLE_KEY: _ro_people, lf.INTEREST_KEY: {"buy": {"Paused Co": [RO_BUYER]}},
                        lf.DEALS_KEY: {"deals": _ro_deals if deals is None else deals}}, ses=FakeSES())


def _ro_intros_full():
    lf._req_cache_reset()
    return lf.render_intros_page("Rita", tenant=lf._resolve_tenant(RO_EMAIL), tenant_email=RO_EMAIL, key=None,
                                 view_as=None, edit_mode=False)


def _ro_pages():
    lf._req_cache_reset()
    t = lf._resolve_tenant(RO_EMAIL)
    intros = body_only(lf.render_intros_page("Rita", tenant=t, tenant_email=RO_EMAIL, key=None, view_as=None,
                                             edit_mode=False))
    comps = {c: lf.render_company_page(c, "Rita", t, RO_EMAIL, "intros")
             for c in ("Paused Co", "Liveish Co", "Wononly Co")}
    return intros, comps


def _ro_split(intros):
    """(live part, Paused section) -- Paused renders first, then Completed."""
    i = intros.find('<details class="closed-out-section intros-paused">')
    if i == -1:
        return intros, ""
    j = intros.find('<details class="closed-out-section intros-completed">', i)
    return intros[:i], (intros[i:] if j == -1 else intros[i:j])


def _ro_completed(intros):
    i = intros.find('<details class="closed-out-section intros-completed">')
    return "" if i == -1 else intros[i:]


def _ro_card(comp):
    i = comp.find('class="card cd-stats-card"')
    return comp[i:comp.find('Total raised', i)]


def _ro_deal_details(comp):
    return comp[comp.find('id="deal-details"'):comp.find('id="buyers"')]


def _ro_buyers(comp):
    return comp[comp.find('id="buyers"'):comp.find('id="demand"')]


_ro_s3, _ro_table = _ro_fixture()
_ro_intros, _ro_comps = _ro_pages()
_ro_main, _ro_closed = _ro_split(_ro_intros)
_ro_summary = _ro_intros[_ro_intros.find('class="mydeals-summary"'):][:200]
check("paused: Matched intro with an Obsolete sell deal renders under Paused on Active Intros, not Pending",
      "Paused Co" in _ro_closed and "Paused Co" not in _ro_main)
check("paused: Won-only company's intro also moves to Paused (no live sell deal)",
      "Wononly Co" in _ro_closed and "Wononly Co" not in _ro_main)
_ro_paused_row = _ro_closed[_ro_closed.find("?company=Paused%20Co"):]
_ro_paused_row = _ro_paused_row[:_ro_paused_row.find("</tr>")]
check("paused: a paused pending row keeps the buyer anonymous; a paused disclosed row stays named",
      _ro_paused_row and "Hiddenbuyer" not in _ro_paused_row and "Buyer " in _ro_paused_row
      and "Bob Hiddenbuyer" in _ro_closed[_ro_closed.find("?company=Wononly%20Co"):])
check("paused: Active Intros header excludes paused rows (1 pending = Liveish Co only, nothing in motion)",
      "1 pending introduction" in _ro_summary and "2 pending" not in _ro_summary and "in motion" not in _ro_summary
      and "Pending (1)" in _ro_main and "Active (0)" in _ro_main)
check("paused: paused rows carry the 'Paused — deal closed' chip",
      _ro_closed.count(lf.PAUSED_INTRO_TEXT) == 2)
check("paused: no Re-Open Deal button for tenants (closed deals are a read-only archive)",
      'class="reopen-deal-btn"' not in _ro_closed)
_ro_done = _ro_completed(_ro_intros)
check("Paused section: '<summary>Paused (2)', holding exactly the paused rows (no Won/Lost rows)",
      '<summary>Paused <span class="count">(2)</span></summary>' in _ro_closed
      and "Zzz Won Co" not in _ro_closed and "status-chip exit" not in _ro_closed)
check("Paused rows: no old 'Reopen ->' update-form chip, the Re-Open Deal button is the one reopen affordance",
      "Reopen &rarr;" not in _ro_closed and "company-update-link" not in _ro_closed)
check("tenant company-page Deal Details Closed-down card has no 'Reopen ->' either",
      "Reopen" not in _ro_deal_details(_ro_comps["Paused Co"]))
check("Completed section: '<summary>Completed (2)' with the Won row above the Lost row (status chips unchanged)",
      '<summary>Completed <span class="count">(2)</span></summary>' in _ro_done
      and 0 <= _ro_done.find("Zzz Won Co") < _ro_done.find("?company=Liveish%20Co")
      and '<span class="status-chip closed">Won</span>' in _ro_done
      and '<span class="status-chip exit">Lost</span>' in _ro_done
      and _ro_done.find("status-chip closed") < _ro_done.find("status-chip exit")
      and lf.PAUSED_INTRO_TEXT not in _ro_done)
check("Active Intros page no longer says 'Closed out' anywhere", "Closed out" not in _ro_intros_full())
_ro_paused_rows = [r for r in _intro_rows(_ro_closed) if lf.PAUSED_INTRO_TEXT in r]
_ro_done_rows = _intro_rows(_ro_done)
check("Paused rows (tenant): no Re-Open Deal button in any cell; status cell is the paused chip",
      len(_ro_paused_rows) == 2
      and all(len(_row_cells(r)) == 7 for r in _ro_paused_rows)
      and all("reopen-deal-btn" not in c for r in _ro_paused_rows for c in _row_cells(r))
      and all(_row_cells(r)[4] == f'<td><span class="status-chip paused">{lf.PAUSED_INTRO_TEXT}</span></td>'
              for r in _ro_paused_rows))
check("Paused/Completed rows: 7 cells with a full-cell company link, columns aligned with the live table",
      _ro_done_rows and all(len(_row_cells(r)) == 7 for r in _ro_done_rows)
      and all('<a class="company-cell-link" href="?company=' in _row_cells(r)[0]
              for r in _ro_paused_rows + _ro_done_rows)
      and all(_row_cells(r)[-1].startswith('<td class="intro-actions">') for r in _ro_done_rows)
      and _ro_closed.count('<th class="intro-actions"></th>') == 1
      and _ro_done.count('<th class="intro-actions"></th>') == 1)
check("Active Intros write paths untouched: tenant page still wires the update_intro save script and "
      "per-row controls; paused page still posts the Re-Open to ?action=deal_stage target=reopen",
      "fetch('?action=' + (action || 'update_intro')" in page_repeat_full
      and all(re.search(r'<textarea class="ei-notes" data-deal-id="94000[23]"', _row_cells(r)[5]) for r in _lay_rows)
      and "fetch('?action=deal_stage'" in _ro_intros_full() and "target: 'reopen'" in _ro_intros_full())
check("Company page paused block: no Re-Open Deal button for tenants",
      'class="reopen-deal-btn"' not in _ro_comps["Paused Co"])
_ro_fixture([d for d in _ro_deals if d["id"] in (960001, 960002)])
check("empty state: only Paused non-empty -> 'see Paused below'",
      "No live introductions right now — see Paused below for past ones." in _ro_intros_full())
_ro_fixture([d for d in _ro_deals if d["id"] in (960041, 960042)])
check("empty state: only Completed non-empty -> 'see Completed below'",
      "No live introductions right now — see Completed below for past ones." in _ro_intros_full())
_ro_fixture([d for d in _ro_deals if d["id"] in (960001, 960002, 960041, 960042)])
check("empty state: both non-empty -> 'see Paused and Completed below'",
      "No live introductions right now — see Paused and Completed below for past ones." in _ro_intros_full())
_ro_s3, _ro_table = _ro_fixture()
check("paused: Won-only company gets no Re-Open Deal button anywhere",
      'data-deal-id="960021"' not in _ro_closed and "reopen-deal-btn" not in _ro_comps["Wononly Co"].split("<script")[0]
      and 'data-deal-id="960021"' not in _ro_comps["Wononly Co"])
_ro_bk = lf._intro_buckets(RO_PID, RO_EMAIL, lf.get_intro_details(RO_EMAIL)[0])
check("paused: _intro_buckets -- 1 pending, 0 active, 2 paused (Overview tiles follow the same split)",
      len(_ro_bk["pending"]) == 1 and len(_ro_bk["active"]) == 0 and len(_ro_bk["paused"]) == 2)

_ro_pc = _ro_comps["Paused Co"]
check("paused company page: no 'Pending introductions' section; rows in a collapsed 'Paused — deal closed' block",
      "Pending introductions" not in _ro_buyers(_ro_pc) and 'class="closed-out-section cd-paused-intros"' in _ro_pc
      and "Hiddenbuyer" not in _ro_pc)
check("paused company page: THIS COMPANY 'Active intros' shows 0 with no '+N pending'",
      '<span>Active intros</span><span class="cd-stat-num">0</span>' in _ro_pc and "cd-stat-pending" not in _ro_card(_ro_pc))
check("paused company page: Interested buyers count unchanged (demand is real)",
      '<span>Interested buyers</span><span class="cd-stat-num">1</span>' in _ro_pc)
check("paused company page: Deal Details 'Closed down' card has no Re-Open Deal button for tenants",
      'class="reopen-deal-btn"' not in _ro_deal_details(_ro_pc)
      and "cd-closed-down" in _ro_deal_details(_ro_pc))
_ro_pc_admin = lf.render_company_page("Paused Co", "Admin", lf._resolve_tenant(RO_EMAIL), RO_EMAIL, "intros",
                                      key=ADMIN_KEY, view_as=RO_EMAIL, edit_mode=True)
check("paused company page (admin Admin view): Closed down card keeps the Re-Open Deal button",
      'class="reopen-deal-btn" data-deal-id="960001"' in _ro_deal_details(_ro_pc_admin))
_ro_lc = _ro_comps["Liveish Co"]
check("live sell deal: company page fully unaffected (Pending section, +1 pending, no pause, no Re-Open)",
      "Pending introductions" in _ro_buyers(_ro_lc) and "+1 pending" in _ro_card(_ro_lc)
      and "cd-paused-intros" not in _ro_lc and 'class="reopen-deal-btn"' not in _ro_lc)
check("live sell deal: its intro stays in Pending on Active Intros", "Liveish Co" in _ro_main
      and "Liveish Co" not in _ro_closed)

# Re-Open write path: Pipeline first, then the Dynamo override + audit item.
_ro_saved_pipe, _ro_saved_ident = lf._pipeline_update_deal_stage, lf._read_identity_email
_ro_pipe_calls = []


def _ro_pipe_ok(deal_id, stage_id):
    _ro_pipe_calls.append((deal_id, stage_id, len(_ro_table.updates), len(_ro_table.puts)))
    return True, None


lf._pipeline_update_deal_stage = _ro_pipe_ok
lf._read_identity_email = lambda event: RO_EMAIL
_ro_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960001", "target": "reopen"})})
check("reopen: tenant POST on a closed deal -> 409 read-only, nothing written",
      _ro_resp["statusCode"] == 409 and json.loads(_ro_resp["body"])["error"] == lf.CLOSED_DEAL_READ_ONLY_MSG
      and _ro_pipe_calls == [] and not _ro_table.updates and not _ro_table.puts)
for _ro_tgt in ("hold", "cancel", "reactivate"):
    check(f"closed deal: tenant {_ro_tgt} -> 409, no Pipeline call",
          lf._handle_deal_stage({"body": json.dumps({"deal_id": "960001", "target": _ro_tgt})})["statusCode"] == 409
          and _ro_pipe_calls == [])
_ro_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960001", "target": "reopen", "key": ADMIN_KEY})})
_ro_audit = [it for it in _ro_table.puts if str(it.get("sk", "")).startswith("audit#960001#")]
check("reopen: admin POST -> 200, Pipeline PUT to Inquiry (2109142) before any Dynamo write",
      _ro_resp["statusCode"] == 200 and _ro_pipe_calls == [("960001", lf.STAGE_INQUIRY, 0, 0)])
check("reopen: Dynamo stage override (Inquiry) in the owner's partition + audit item with actor 'admin'",
      any(u["Key"] == {"tenant": RO_EMAIL, "sk": "intro#960001"}
          and u["ExpressionAttributeValues"][":s"] == lf.STAGE_INQUIRY for u in _ro_table.updates)
      and len(_ro_audit) == 1 and _ro_audit[0]["actor"] == "admin"
      and _ro_audit[0]["old"] == {"stage": lf.OBSOLETE_STAGE_ID} and _ro_audit[0]["new"] == {"stage": lf.STAGE_INQUIRY})
_ro_intros2, _ro_comps2 = _ro_pages()
_ro_main2, _ro_closed2 = _ro_split(_ro_intros2)
check("reopen: after refresh the deal is live and its intro is back in Pending (Active Intros)",
      "Paused Co" in _ro_main2 and "Paused Co" not in _ro_closed2
      and "2 pending introductions" in _ro_intros2[_ro_intros2.find('class="mydeals-summary"'):][:200])
check("reopen: after refresh the company page shows Pending introductions again, no Re-Open button",
      "Pending introductions" in _ro_buyers(_ro_comps2["Paused Co"]) and "cd-paused-intros" not in _ro_comps2["Paused Co"]
      and 'class="reopen-deal-btn"' not in _ro_comps2["Paused Co"] and "+1 pending" in _ro_card(_ro_comps2["Paused Co"]))

_ro_s3, _ro_table = _ro_fixture()
_ro_pipe_calls.clear()
lf._read_identity_email = lambda event: RO_OTHER_EMAIL
_ro_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960001", "target": "reopen"})})
check("reopen: a different-firm tenant gets 403 and nothing is written",
      _ro_resp["statusCode"] == 403 and _ro_pipe_calls == [] and not _ro_table.updates and not _ro_table.puts)
lf._read_identity_email = lambda event: RO_EMAIL
_ro_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960021", "target": "reopen"})})
check("reopen: a Won deal is refused (409), no Pipeline call", _ro_resp["statusCode"] == 409 and _ro_pipe_calls == [])
_ro_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960011", "target": "reopen"})})
check("reopen: a live deal is refused (409), no Pipeline call", _ro_resp["statusCode"] == 409 and _ro_pipe_calls == [])
lf._pipeline_update_deal_stage = lambda deal_id, stage_id: (False, "HTTP 500")
_ro_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960001", "target": "reopen", "key": ADMIN_KEY})})
check("reopen: Pipeline failure aborts everything (502, no Dynamo write, no audit)",
      _ro_resp["statusCode"] == 502 and not _ro_table.updates and not _ro_table.puts)
lf._pipeline_update_deal_stage = _ro_pipe_ok
lf._read_identity_email = lambda event: None
_ro_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960001", "target": "reopen", "key": ADMIN_KEY})})
_ro_audit = [it for it in _ro_table.puts if str(it.get("sk", "")).startswith("audit#960001#")]
check("reopen: admin key path -> 200, Pipeline first, audit actor 'admin'",
      _ro_resp["statusCode"] == 200 and _ro_pipe_calls == [("960001", lf.STAGE_INQUIRY, 0, 0)]
      and len(_ro_audit) == 1 and _ro_audit[0]["actor"] == "admin")
_ro_admin_comp = lf.render_company_page("Wononly Co", "Admin", lf._resolve_tenant(RO_EMAIL), RO_EMAIL, "intros",
                                        key=ADMIN_KEY, view_as=RO_EMAIL, edit_mode=True)
check("reopen: admin edit view of a Won-only company has no Re-Open button either",
      'class="reopen-deal-btn"' not in _ro_admin_comp)
lf._pipeline_update_deal_stage, lf._read_identity_email = _ro_saved_pipe, _ro_saved_ident


# ======================================================================
# SECTION: Public companies (name ends with "$") + My Deals Created column
# ======================================================================
check("_is_public_company('SpaceX$') -> True", lf._is_public_company("SpaceX$") is True)
check("_is_public_company('SpaceX') -> False", lf._is_public_company("SpaceX") is False)
check("_is_public_company('  SpaceX$ ') -> True", lf._is_public_company("  SpaceX$ ") is True)

_pub_stats = {"non_terminal_count": 0, "stalled": False}
_pub_arch = dict(_ro_sell(960051, "SpaceX$", lf.OBSOLETE_STAGE_ID), created_at="2026/03/05 10:00:00 -0500")
_pub_arch_row = lf._my_deal_row_html(_pub_arch, "SpaceX$", None, _pub_stats, 0, None, "cancelled",
                                     archived=True, resolved_stage=lf.OBSOLETE_STAGE_ID)
check("public archived deal: 'Public company' badge, no Reopen / Re-Open Deal / Live badge",
      "Public company" in _pub_arch_row and "Reopen" not in _pub_arch_row
      and "Re-Open Deal" not in _pub_arch_row and "Live · shown to buyers" not in _pub_arch_row)
check("public archived deal: no Re-Open Deal button helper output",
      lf._reopen_deal_button_html(_pub_arch, lf.OBSOLETE_STAGE_ID) == "")
_pub_live = _ro_sell(960052, "SpaceX$", lf.STAGE_FIRM)
_pub_live_row = lf._my_deal_row_html(_pub_live, "SpaceX$", None, _pub_stats, 0, None, "active",
                                     resolved_stage=lf.STAGE_FIRM)
check("public live deal: no Update/Pause/Cancel button, no owner line, 'Public company' badge",
      "update-cancel-btn" not in _pub_live_row and lf.DEAL_ACTION_LABEL not in _pub_live_row
      and "to do" not in _pub_live_row and "Public company" in _pub_live_row
      and "Live · shown to buyers" not in _pub_live_row)
_np_arch = _ro_sell(960053, "Rocket Co", lf.OBSOLETE_STAGE_ID)
_np_arch_row = lf._my_deal_row_html(_np_arch, "Rocket Co", None, _pub_stats, 0, None, "cancelled",
                                    archived=True, resolved_stage=lf.OBSOLETE_STAGE_ID)
check("non-public archived deal: no Reopen chip for tenants",
      "Reopen" not in _np_arch_row
      and "Public company" not in _np_arch_row)
check("My Deals row: Created column shows created_at via _fmt_short_date",
      "<td><span class=\"mydeals-created\">Mar 5, '26</span></td>" in _pub_arch_row)
check("My Deals row: Created column is an em dash when created_at is missing",
      "<td>—</td>" in _np_arch_row)

_ro_fixture(_ro_deals + [_pub_arch])
_pub_calls = []
lf._pipeline_update_deal_stage = lambda deal_id, stage_id: (_pub_calls.append(deal_id) or (True, None))
lf._read_identity_email = lambda event: RO_EMAIL
_pub_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960051", "target": "reopen"})})
check("reopen handler refuses a public-company deal (409, public-company message, no Pipeline call)",
      _pub_resp["statusCode"] == 409 and json.loads(_pub_resp["body"])["error"] == lf.PUBLIC_COMPANY_REFUSAL
      and _pub_calls == [])
lf._pipeline_update_deal_stage, lf._read_identity_email = _ro_saved_pipe, _ro_saved_ident


# ======================================================================
# Summary
# ======================================================================

# ======================================================================
# SECTION: Tenant login links -- TENANT_LINK_SECRET only, fail closed
# ======================================================================
_tl_email = "tina@linkco.com"
use_fixture({"people.json": {"people": [{"id": 5501, "full_name": "Tina Link", "email": _tl_email,
                                         "company_name": "LinkCo", "custom_fields": {}}]},
             "interest_people.json": {"buy": {}},
             "deals.json": {"deals": [{"id": 55010, "name": "LinkCo sell", "company": {"name": "LinkCo"},
                                       "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                                       "people": [{"id": 5501}], "updated_at": "2026-08-01T00:00:00Z"}]}})


def _tl_get(q, cookies=None):
    ev = {"requestContext": {"http": {"method": "GET"}}, "rawPath": "/", "queryStringParameters": q}
    if cookies:
        ev["cookies"] = cookies
    with contextlib.redirect_stdout(io.StringIO()):
        return lf.lambda_handler(ev, None)


def _tl_path(path, q=None, cookies=None):
    ev = {"requestContext": {"http": {"method": "GET"}}, "rawPath": path, "queryStringParameters": q}
    if cookies:
        ev["cookies"] = cookies
    with contextlib.redirect_stdout(io.StringIO()):
        return lf.lambda_handler(ev, None)


_tl_b64 = _b64.urlsafe_b64encode(_tl_email.encode()).decode().rstrip("=")
_tl_new = f'{_tl_b64}.{_sig("test-tenant-link-secret", f"tenant-link:{_tl_email}")}'
_tl_old = f'{_tl_b64}.{_sig("test-hmac-secret", f"tenant-link:{_tl_email}")}'
check("login token = b64url(email) + '.' + HMAC(TENANT_LINK_SECRET, 'tenant-link:'+email), unpadded",
      lf._make_tenant_link_token(_tl_email) == _tl_new and "=" not in _tl_new)
check("login link URL is PUBLIC_BASE_URL/login/<token>",
      lf._tenant_link_url(_tl_email) == f"https://desk.graciagroup.com/dashboard/login/{_tl_new}")
_tl_ok = _tl_path(f"/dashboard/login/{_tl_new}")
_tl_cookie = (_tl_ok.get("cookies") or [""])[0]
check("login link: valid token -> 302 to the clean Overview URL (token not kept)",
      _tl_ok["statusCode"] == 302
      and _tl_ok["headers"]["Location"] == "https://desk.graciagroup.com/dashboard/?tab=overview")
check("login link: sets gg_id (shared with trades) for .graciagroup.com, Secure, HttpOnly, SameSite=Lax",
      _tl_cookie.startswith("gg_id=") and "Domain=.graciagroup.com" in _tl_cookie and "Secure" in _tl_cookie
      and "HttpOnly" in _tl_cookie and "SameSite=Lax" in _tl_cookie)
_tl_cookie_val = _tl_cookie.split(";", 1)[0]
_tl_after = _tl_path("/dashboard/", {"tab": "overview"}, cookies=[_tl_cookie_val])
check("login link: the cookie it set signs the tenant in (Overview renders)",
      _tl_after["statusCode"] == 200 and "Overview" in _tl_after["body"] and "LinkCo" in _tl_after["body"])
_tl_bad = _tl_path(f"/dashboard/login/{_tl_old}")
check("login link: an old HMAC_SECRET-signed token -> invalid-link page, no cookie, no redirect",
      _tl_bad["statusCode"] == 403 and not _tl_bad.get("cookies") and "Location" not in _tl_bad["headers"]
      and "This link is invalid or has expired. Please contact cgracia@rainmakersecurities.com for a new one."
      in _tl_bad["body"])
_tl_swapped = _tl_path("/dashboard/login/" + _b64.urlsafe_b64encode(b"x@linkco.com").decode().rstrip("=")
                       + "." + _tl_new.split(".", 1)[1])
check("login link: a valid signature for another email is rejected",
      _tl_swapped["statusCode"] == 403 and not _tl_swapped.get("cookies"))
for _tl_junk in ("garbage", "", ".", "abc.def", _tl_new + "x"):
    _r = _tl_path(f"/dashboard/login/{_tl_junk}")
    check(f"login link: malformed token {_tl_junk[:12]!r} -> invalid-link page",
          _r["statusCode"] == 403 and not _r.get("cookies") and "invalid or has expired" in _r["body"])
_tl_oldfmt = _tl_path("/dashboard", {"tenant": _tl_email, "token": _sig("test-tenant-link-secret", f"tenant-link:{_tl_email}")})
check("old ?tenant=&token= login format is rejected (even with a correctly signed token)",
      _tl_oldfmt["statusCode"] == 403 and not _tl_oldfmt.get("cookies"))
_tl_fn = _tl_path(f"/login/{_tl_new}")
check("login link on the direct Function URL: host-only cookie, relative redirect",
      _tl_fn["statusCode"] == 302 and _tl_fn["headers"]["Location"] == "/?tab=overview"
      and "Domain=" not in _tl_fn["cookies"][0])
_tl_saved = os.environ.pop("TENANT_LINK_SECRET")
_tl_buf = io.StringIO()
with contextlib.redirect_stdout(_tl_buf):
    _tl_minted = lf._make_tenant_link_token(_tl_email)
    _tl_url = lf._tenant_link_url(_tl_email)
    _tl_verified = lf._verify_tenant_link_token(_tl_new)
check("login link: missing TENANT_LINK_SECRET mints nothing, accepts nothing, and logs an error",
      _tl_minted is None and _tl_url is None and _tl_verified is None
      and "ERROR tenant links disabled" in _tl_buf.getvalue())
_tl_nokey = _tl_path(f"/dashboard/login/{_tl_new}")
check("login link: missing TENANT_LINK_SECRET -> a formerly valid link shows the invalid-link page",
      _tl_nokey["statusCode"] == 403 and not _tl_nokey.get("cookies"))
os.environ["TENANT_LINK_SECRET"] = _tl_saved

# /dashboard prefix: same routing as "/"
_tl_ck = [lf._make_identity_cookie(_tl_email).split(";", 1)[0]]
for _tl_p in ("/dashboard", "/dashboard/"):
    _r = _tl_path(_tl_p, None, cookies=_tl_ck)
    check(f"{_tl_p} renders Overview for a signed-in tenant",
          _r["statusCode"] == 200 and "<h1" in _r["body"] and ">Overview<" in _r["body"])
_r_tab = _tl_path("/dashboard/", {"tab": "mydeals"}, cookies=_tl_ck)
_r_root = _tl_path("/", {"tab": "mydeals"}, cookies=_tl_ck)
check("/dashboard/?tab=mydeals routes exactly like /?tab=mydeals",
      _r_tab["statusCode"] == 200 and _r_tab["body"] == _r_root["body"])
check("tenant pages are never cacheable by CloudFront", "no-store" in _r_tab["headers"].get("Cache-Control", ""))
_r_admin = _tl_path("/", {"key": ADMIN_KEY, "tab": "mydeals"})
check("admin ?key= on the Function URL root still works", _r_admin["statusCode"] == 200)
check("admin ?key=&tenants=list on the Function URL still works",
      _tl_path("/", {"key": ADMIN_KEY, "tenants": "list"})["statusCode"] == 200)

_cl_admin = _tl_get({"key": ADMIN_KEY, "view": "client_links"})
check("client_links: admin gets the page with a fresh signed link + copy button per tenant",
      _cl_admin["statusCode"] == 200 and "Copy client link" in _cl_admin["body"]
      and f'data-link="https://desk.graciagroup.com/dashboard/login/{_tl_new}"' in _cl_admin["body"]
      and _tl_email in _cl_admin["body"])
check("client_links: no key -> 403", _tl_get({"view": "client_links"})["statusCode"] == 403)
check("client_links: wrong key -> 403", _tl_get({"key": "nope", "view": "client_links"})["statusCode"] == 403)
check("client_links: a signed-in tenant without the admin key -> 403",
      _tl_get({"view": "client_links"}, cookies=[tenant_cookie(_tl_email)])["statusCode"] == 403)
_tl_saved = os.environ.pop("TENANT_LINK_SECRET")
with contextlib.redirect_stdout(io.StringIO()):
    _cl_nokey = _tl_get({"key": ADMIN_KEY, "view": "client_links"})
check("client_links: without TENANT_LINK_SECRET the page shows no links and says so",
      "/login/" not in _cl_nokey["body"] and "TENANT_LINK_SECRET is not set" in _cl_nokey["body"])
os.environ["TENANT_LINK_SECRET"] = _tl_saved

# --- Sign-in from trades: the gg_id cookie alone (no ?sso=, no login link)
_gi_val = lf._make_identity_cookie(_tl_email).split(";", 1)[0]
_gi_r = _tl_path("/dashboard", None, cookies=[_gi_val])
check("gg_id cookie alone signs a tenant in at /dashboard (Overview)",
      _gi_r["statusCode"] == 200 and ">Overview<" in _gi_r["body"] and "LinkCo" in _gi_r["body"])
_gi_hdr = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/dashboard/",
                             "headers": {"cookie": "other=1; " + _gi_val}}, None)
check("gg_id in a plain Cookie header also signs the tenant in", _gi_hdr["statusCode"] == 200
      and ">Overview<" in _gi_hdr["body"])
_gi_two = _tl_path("/dashboard", None, cookies=["gg_id=bm90LXZhbGlk", _gi_val])
check("two gg_id cookies (stale one first): the valid one is used", _gi_two["statusCode"] == 200
      and ">Overview<" in _gi_two["body"])
_gi_email_b64, = [_gi_val.split("=", 1)[1]]
_gi_decoded = _b64.urlsafe_b64decode(_gi_email_b64 + "=" * (-len(_gi_email_b64) % 4)).decode()
_gi_forged = "gg_id=" + _b64.urlsafe_b64encode(
    ("x" + _gi_decoded).encode()).decode().rstrip("=")  # email changed, old signature kept
_gi_bad = _tl_path("/dashboard", None, cookies=[_gi_forged])
check("tampered gg_id cookie is rejected (sign-in page, 403)",
      _gi_bad["statusCode"] == 403 and "LinkCo" not in _gi_bad["body"])
_gi_resigned = "gg_id=" + _b64.urlsafe_b64encode(
    f"{_tl_email}|{_hm.new(b'wrong-key', _tl_email.encode(), _hl.sha256).hexdigest()}".encode()).decode().rstrip("=")
check("gg_id signed with the wrong key is rejected",
      _tl_path("/dashboard", None, cookies=[_gi_resigned])["statusCode"] == 403)
_gi_nt = _tl_path("/dashboard", None, cookies=[lf._make_identity_cookie("nobody@elsewhere.io").split(";", 1)[0]])
check("valid gg_id for a non-tenant -> the existing not-a-tenant page",
      _gi_nt["statusCode"] == 200 and lf.NOT_ENABLED_MESSAGE[:40] in _gi_nt["body"] and "LinkCo" not in _gi_nt["body"])
_gi_exp = int(time.time()) + 300
_gi_sso = _b64.urlsafe_b64encode(
    f"{_tl_email}|{_gi_exp}|{_hm.new(b'test-secret', f'{_tl_email}|{_gi_exp}'.encode(), _hl.sha256).hexdigest()}"
    .encode()).decode().rstrip("=")
_gi_s = _tl_path("/dashboard", {"sso": _gi_sso, "tab": "overview"})
check("?sso= handoff still works: sets gg_id and redirects to the clean dashboard URL",
      _gi_s["statusCode"] == 302 and _gi_s["headers"]["Location"] == "https://desk.graciagroup.com/dashboard/?tab=overview"
      and _gi_s["cookies"][0].startswith("gg_id="))
check("?sso= cookie then signs the tenant in",
      ">Overview<" in _tl_path("/dashboard/", {"tab": "overview"},
                               cookies=[_gi_s["cookies"][0].split(";", 1)[0]])["body"])

# --- client_links search box (admin-only page)
check("client_links: search box present, autofocused, with No matches placeholder and per-row search text",
      'id="cl-search"' in _cl_admin["body"] and "autofocus" in _cl_admin["body"]
      and 'id="cl-nomatch"' in _cl_admin["body"] and ">No matches<" in _cl_admin["body"]
      and f'data-search="tina link {_tl_email} linkco' in _cl_admin["body"]
      and "input.addEventListener('input', apply)" in _cl_admin["body"])
for _cl_q in ({"view": "client_links"}, {"key": "nope", "view": "client_links"}):
    _r = _tl_get(_cl_q, cookies=[_gi_val])
    check(f"client_links search markup never served without the admin key ({sorted(_cl_q)})",
          _r["statusCode"] == 403 and 'id="cl-search"' not in _r["body"])


# --- Dual public prefix (/dashboard + /blockbook) and BASE_PATH -------------
import importlib.util as _ilu


def _bp_links():
    """Every generated absolute tenant link, as (label, value) pairs."""
    _login = _tl_path(f"/dashboard/login/{_tl_new}")
    _sso = _tl_path("/dashboard", {"sso": _gi_sso, "tab": "overview"})
    _cl = _tl_get({"key": ADMIN_KEY, "view": "client_links"})["body"]
    _nav = _tl_get({"key": ADMIN_KEY, "view_as": _tl_email})["body"]
    _url = lf._tenant_link_url(_tl_email)
    return {
        "login link": _url,
        "post-login redirect": _login["headers"]["Location"],
        "sso redirect": _sso["headers"]["Location"],
        "client_links link": re.search(r'data-link="([^"]*/login/' + re.escape(_tl_new) + ')"', _cl).group(1),
        "nav Copy client link": re.search(r'id="gg-copy-link-btn"[^>]*data-link="([^"]*)"|data-link="([^"]*)"[^>]*id="gg-copy-link-btn"', _nav).group(0),
    }


# (a) /dashboard/... and /blockbook/... route identically
check("_split_public_prefix: /blockbook is equivalent to /dashboard",
      [lf._split_public_prefix(p) for p in ("/blockbook", "/blockbook/", "/blockbook/login/abc")]
      == [lf._split_public_prefix(p) for p in ("/dashboard", "/dashboard/", "/dashboard/login/abc")]
      == [("/", True), ("/", True), ("/login/abc", True)])
check("_split_public_prefix: unprefixed and look-alike paths are not public",
      lf._split_public_prefix("/") == ("/", False) and lf._split_public_prefix(None) == ("/", False)
      and lf._split_public_prefix("/login/abc") == ("/login/abc", False)
      and lf._split_public_prefix("/blockbooks") == ("/blockbooks", False))
for _bp_p in ("/blockbook", "/blockbook/"):
    _r = _tl_path(_bp_p, None, cookies=_tl_ck)
    check(f"{_bp_p} renders Overview for a signed-in tenant",
          _r["statusCode"] == 200 and ">Overview<" in _r["body"])
check("/blockbook/?tab=mydeals routes exactly like /dashboard/?tab=mydeals",
      _tl_path("/blockbook/", {"tab": "mydeals"}, cookies=_tl_ck)["body"]
      == _tl_path("/dashboard/", {"tab": "mydeals"}, cookies=_tl_ck)["body"])
_bp_ld = _tl_path(f"/dashboard/login/{_tl_new}")
_bp_lb = _tl_path(f"/blockbook/login/{_tl_new}")
check("login link: /blockbook/login/<token> behaves exactly like /dashboard/login/<token>",
      _bp_lb["statusCode"] == _bp_ld["statusCode"] == 302
      and _bp_lb["headers"] == _bp_ld["headers"]
      and [c.split(";", 1)[1] for c in _bp_lb["cookies"]] == [c.split(";", 1)[1] for c in _bp_ld["cookies"]]
      and "Domain=.graciagroup.com" in _bp_lb["cookies"][0])
check("login link: invalid token under /blockbook -> the same 403 page",
      _tl_path("/blockbook/login/not-a-real-token")["body"]
      == _tl_path("/dashboard/login/not-a-real-token")["body"])

# (b) BASE_PATH unset -> links byte-identical to before
check("BASE_PATH unset -> PUBLIC_BASE_URL is https://desk.graciagroup.com/dashboard",
      "BASE_PATH" not in os.environ and lf.PUBLIC_BASE_URL == "https://desk.graciagroup.com/dashboard"
      and lf._public_base_url(None) == lf._public_base_url("") == lf.PUBLIC_BASE_URL)
_bp_default = _bp_links()
check("BASE_PATH unset: login link unchanged",
      _bp_default["login link"] == f"https://desk.graciagroup.com/dashboard/login/{_tl_new}")
check("BASE_PATH unset: post-login redirect unchanged",
      _bp_default["post-login redirect"] == "https://desk.graciagroup.com/dashboard/?tab=overview")
check("BASE_PATH unset: sso redirect unchanged",
      _bp_default["sso redirect"] == "https://desk.graciagroup.com/dashboard/?tab=overview")
check("BASE_PATH unset: client_links link unchanged",
      _bp_default["client_links link"] == f"https://desk.graciagroup.com/dashboard/login/{_tl_new}")
check("BASE_PATH unset: nav Copy client link unchanged",
      f'data-link="https://desk.graciagroup.com/dashboard/login/{_tl_new}"' in _bp_default["nav Copy client link"])

# (c) BASE_PATH="/blockbook" -> every generated link uses /blockbook
os.environ["BASE_PATH"] = "/blockbook"
try:
    _bp_spec = _ilu.spec_from_file_location("_lf_basepath_probe", lf.__file__)
    _bp_mod = _ilu.module_from_spec(_bp_spec)
    _bp_spec.loader.exec_module(_bp_mod)
    check("BASE_PATH=/blockbook read from the environment at import",
          _bp_mod.PUBLIC_BASE_URL == "https://desk.graciagroup.com/blockbook")
finally:
    del os.environ["BASE_PATH"]
check("_public_base_url normalizes slashes",
      lf._public_base_url("blockbook/") == lf._public_base_url("/blockbook") == "https://desk.graciagroup.com/blockbook")
_bp_saved = lf.PUBLIC_BASE_URL
lf.PUBLIC_BASE_URL = _bp_mod.PUBLIC_BASE_URL
try:
    _bp_bb = _bp_links()
finally:
    lf.PUBLIC_BASE_URL = _bp_saved
check("BASE_PATH=/blockbook: login link", _bp_bb["login link"] == f"https://desk.graciagroup.com/blockbook/login/{_tl_new}")
check("BASE_PATH=/blockbook: post-login redirect",
      _bp_bb["post-login redirect"] == "https://desk.graciagroup.com/blockbook/?tab=overview")
check("BASE_PATH=/blockbook: sso redirect", _bp_bb["sso redirect"] == "https://desk.graciagroup.com/blockbook/?tab=overview")
check("BASE_PATH=/blockbook: client_links link",
      _bp_bb["client_links link"] == f"https://desk.graciagroup.com/blockbook/login/{_tl_new}")
check("BASE_PATH=/blockbook: nav Copy client link",
      f'data-link="https://desk.graciagroup.com/blockbook/login/{_tl_new}"' in _bp_bb["nav Copy client link"])
check("BASE_PATH=/blockbook: no generated link still points at /dashboard",
      not any("/dashboard" in v for v in _bp_bb.values()))
check("BASE_PATH=/blockbook: the same token still validates (signing unchanged)",
      _bp_bb["login link"].rsplit("/login/", 1)[1] == _bp_default["login link"].rsplit("/login/", 1)[1]
      and lf._verify_tenant_link_token(_tl_new) == _tl_email)



# ======================================================================
# SECTION: tenant account menu, /signout, signed-out sign-in page
# ======================================================================

import html as _am_html
import urllib.parse

_ov_fixture()
_am_page = _ov_get("alice@ovcap.com", {"tab": "overview"})["body"]
_am_hdr = _ov_header(_am_page)
check("account menu: tenant header has the '<name> ▾' trigger",
      '<button type="button" class="gg-account-trigger" aria-haspopup="true" aria-expanded="false">Alice Ov &#9662;</button>'
      in _am_hdr)
check("account menu: static 'Signed in as <email>' line",
      '<div class="gg-account-item gg-account-static">Signed in as alice@ovcap.com</div>' in _am_hdr)
check("account menu: Sign out links to PUBLIC_BASE_URL/signout",
      f'<a class="gg-account-item" role="menuitem" href="{lf.PUBLIC_BASE_URL}/signout">Sign out</a>' in _am_hdr)
check("account menu: ID-verified badge still in the header", "ID verified" in _am_hdr)
for _am_tab in ("mydeals", "intros", "demand"):
    _ov_fresh()
    check(f"account menu: present on ?tab={_am_tab}",
          "Signed in as alice@ovcap.com" in _ov_header(_ov_get("alice@ovcap.com", {"tab": _am_tab})["body"]))
check("account menu: email is HTML-escaped",
      "Signed in as a&amp;b&lt;x&gt;@ex.com" in lf._account_menu_html("A", "a&b<x>@ex.com"))

_ov_fresh()
_am_admin = _ov_header(lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                          "queryStringParameters": {"key": ADMIN_KEY}, "cookies": []}, None)["body"])
_ov_fresh()
_am_admin_va = _ov_header(lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                             "queryStringParameters": {"key": ADMIN_KEY, "view_as": "alice@ovcap.com"},
                                             "cookies": [tenant_cookie("alice@ovcap.com")]}, None)["body"])
check("admin view unchanged: plain 'Admin' viewer, no account menu",
      '<div class="gg-viewer">Admin</div>' in _am_admin and "gg-account" not in _am_admin)
check("admin view_as unchanged: plain tenant name, no account menu / sign out",
      '<div class="gg-viewer">Alice Ov</div>' in _am_admin_va and "gg-account" not in _am_admin_va
      and "/signout" not in _am_admin_va)

for _so_prefix in ("/dashboard", "/blockbook"):
    _so_path = f"{_so_prefix}/signout"
    _so = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": _so_path,
                             "queryStringParameters": {}, "cookies": [tenant_cookie("alice@ovcap.com")]}, None)
    _so_cookies = _so.get("cookies") or []
    check(f"{_so_path}: 302 to the dashboard sign-in page under the same prefix, no-store",
          _so["statusCode"] == 302
          and _so["headers"]["Location"] == f"https://desk.graciagroup.com{_so_prefix}/"
          and _so["headers"].get("Cache-Control") == "no-store")
    check(f"{_so_path}: never sends the person to trades",
          "trades.graciagroup.com" not in _so["headers"]["Location"])
    _ov_fresh()
    _so_land = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}},
                                  "rawPath": urllib.parse.urlparse(_so["headers"]["Location"]).path,
                                  "queryStringParameters": {}, "cookies": []}, None)
    _so_href = re.search(r'<a class="gg-signin-btn" href="([^"]+)">Sign in</a>', _so_land["body"])
    _so_state = urllib.parse.parse_qs(urllib.parse.urlparse(
        _am_html.unescape(_so_href.group(1)) if _so_href else "").query).get("state", [""])[0]
    check(f"{_so_path}: lands on 'Sign in to your dashboard', state returns to {_so_prefix}/?tab=overview",
          "Sign in to your dashboard" in _so_land["body"] and _so_state
          and lf._b64u_decode(_so_state).decode() == f"https://desk.graciagroup.com{_so_prefix}/?tab=overview")
    check(f"{_so_path}: expires gg_id with Domain=.graciagroup.com",
          any(c.startswith("gg_id=;") and "Max-Age=0" in c and "Domain=.graciagroup.com" in c and "Path=/" in c
              and "Secure" in c and "SameSite=Lax" in c for c in _so_cookies))
    check(f"{_so_path}: expires host-only gg_id",
          any(c.startswith("gg_id=;") and "Max-Age=0" in c and "Domain=" not in c and "Path=/" in c
              and "Secure" in c and "SameSite=Lax" in c for c in _so_cookies))
    check(f"{_so_path}: expires the admin view cookie too",
          any(c.startswith(f"{lf.ADMIN_VIEW_COOKIE}=;") and "Max-Age=0" in c for c in _so_cookies))

_ov_fresh()
_si = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/dashboard/",
                         "queryStringParameters": {"tab": "mydeals"}, "cookies": []}, None)
_si_body = _si["body"]
_si_href = re.search(r'<a class="gg-signin-btn" href="([^"]+)">Sign in</a>', _si_body)
check("no session: sign-in page with heading and button",
      "Sign in to your dashboard" in _si_body and _si_href is not None)
_si_url = _am_html.unescape(_si_href.group(1)) if _si_href else ""
_si_qs = urllib.parse.parse_qs(urllib.parse.urlparse(_si_url).query)
check("no session: button goes to the trades Cognito hosted login",
      _si_url.startswith("https://us-east-1dsttcaqx7.auth.us-east-1.amazoncognito.com/login?")
      and _si_qs.get("client_id") == ["71vrglkidm13jb73u7nje3d1t2"]
      and _si_qs.get("redirect_uri") == ["https://trades.graciagroup.com"]
      and _si_qs.get("response_type") == ["code"])
_si_state = (_si_qs.get("state") or [""])[0]
check("no session: state = base64url-nopad(PUBLIC_BASE_URL/?tab=overview), trades' format",
      "=" not in _si_state
      and lf._b64u_decode(_si_state).decode() == f"{lf.PUBLIC_BASE_URL}/?tab=overview")
check("no session: a garbage gg_id also gets the sign-in page",
      "Sign in to your dashboard" in lf.lambda_handler(
          {"requestContext": {"http": {"method": "GET"}}, "rawPath": "/", "queryStringParameters": {},
           "cookies": ["gg_id=bm9wZQ"]}, None)["body"])

_ov_fresh()
_nt = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                         "queryStringParameters": {}, "cookies": [tenant_cookie("stranger@nowhere.io")]}, None)["body"]
check("signed-in non-tenant: not-a-tenant page plus a Sign out link",
      "This dashboard is for sellers" in _nt and f'href="{lf.PUBLIC_BASE_URL}/signout">Sign out</a>' in _nt)

# "updated …": production HEADs carry an ETag (the cache version), so the
# time comes from LastModified, not from parsing the version.
_ov_fixture()
_up_s3 = lf._s3_client()
_up_orig_head = _up_s3.head_object
_up_when = datetime.now(timezone.utc) - timedelta(hours=3)
_up_s3.head_object = lambda Bucket, Key: {"ETag": '"abc123"', "LastModified": _up_when}
try:
    lf._s3_version_cache.clear()
    _ov_fresh()
    check("Overview subtitle: ETag-versioned deals.json still shows 'updated 3 h ago'",
          lf._overview_subtitle(1801, "alice@ovcap.com", "Alice Ov") == "Ov Capital · updated 3 h ago")
    _up_s3.head_object = lambda Bucket, Key: {"ETag": '"abc124"'}
    lf._s3_version_cache.clear()
    lf._s3_last_modified.clear()
    _ov_fresh()
    check("Overview subtitle: unknown refresh time -> '· updated …' dropped",
          lf._overview_subtitle(1801, "alice@ovcap.com", "Alice Ov") == "Ov Capital")
finally:
    _up_s3.head_object = _up_orig_head
    lf._s3_version_cache.clear()
    lf._s3_last_modified.clear()
    _ov_fresh()


# ======================================================================
# SECTION: Client Standing -- won-deal trades (both sides, sizes), tier
# rules, referrals (confirmed/pending), repairs, per-person visibility,
# save (rev/backup/history/migration), admin gating, seller surfaces, JSON
# ======================================================================
_ST_IL = lf.INVESTOR_LEVEL_FIELD
_ST_GOOD = {lf.CEF_FIELD: lf.CEF_YES_ID, lf.IQF_FIELD: 6496840}
_st_people = {"people": [
    {"id": 1, "full_name": "Sella Seller", "email": TENANT_EMAIL, "custom_fields": {}},
    {"id": 2, "full_name": "Alice Standing", "email": "alice@alphacap.com", "emails": ["alice@gmail.com"],
     "company_id": 50, "company_name": "Alpha Cap", "won_deals_total": 3,
     "custom_fields": dict(_ST_GOOD, **{_ST_IL: lf.QP_ID})},
    {"id": 3, "full_name": "Bob Pending", "email": "bob@betafund.com", "company_id": 51, "company_name": "Beta Fund",
     "custom_fields": {lf.CEF_FIELD: lf.CEF_NO_ID}},
    {"id": 5, "full_name": "Rita Referred", "email": "rita@ritafund.com", "company_id": 60,
     "custom_fields": {lf.CEF_FIELD: lf.CEF_YES_ID, _ST_IL: lf.ACCREDITED_ID, lf.IQF_FIELD: 6596073}},
    {"id": 6, "full_name": "Ron Related", "email": "ron@ronco.com", "company_id": 50,
     "custom_fields": {lf.CEF_FIELD: lf.CEF_YES_ID, _ST_IL: lf.QC_ID}},
    {"id": 7, "full_name": "Nina Pending", "email": "nina@ninaco.com",
     "custom_fields": {lf.CEF_FIELD: lf.CEF_PENDING_ID, _ST_IL: lf.ACCREDITED_ID}},
    {"id": 8, "full_name": "Gus Gmail", "email": "gus@gmail.com",
     "custom_fields": {lf.CEF_FIELD: lf.CEF_YES_ID, _ST_IL: lf.QP_ID}},
    {"id": 9, "full_name": "Dee Domain", "email": "dee@alphacap.com", "company_id": 99,
     "custom_fields": {lf.CEF_FIELD: lf.CEF_YES_ID, _ST_IL: lf.QP_ID, lf.IQF_FIELD: 6496840}},
    {"id": 11, "full_name": "Sam Substantive", "email": "sam@samco.com",
     "custom_fields": {lf.CEF_FIELD: lf.CEF_YES_ID, _ST_IL: lf.SUBSTANTIVE_ID}},
    {"id": 10, "full_name": "Ivy Interest", "email": "ivy@ivyco.com", "custom_fields": {lf.CEF_FIELD: lf.CEF_NA_ID}},
    {"id": 12, "full_name": "Julio Pekarovic", "email": "julio@jpcap.com", "custom_fields": dict(_ST_GOOD)},
    {"id": 13, "full_name": "Tia Tiers", "email": "tia@tiaco.com", "custom_fields": dict(_ST_GOOD)},
    {"id": 14, "full_name": "Nora Nolevel", "email": "nora@noraco.com", "custom_fields": {lf.CEF_FIELD: lf.CEF_YES_ID}},
    {"id": 15, "full_name": "Sid Seller", "email": "sid@sidco.com", "custom_fields": {}},
    {"id": 16, "full_name": "Sue Sellint", "email": "sue@sueco.com",
     "custom_fields": {lf.CEF_FIELD: lf.CEF_YES_ID, lf.SELL_INTEREST_FIELD: [7300001]}},
    {"id": 17, "full_name": "Bea Buyint", "email": "bea@beaco.com", "custom_fields": {lf.IQF_FIELD: 6496840}},
    {"id": 18, "full_name": "Bertan İlbak", "email": "bertan@ilbak.com.tr", "custom_fields": {}},
    {"id": 19, "full_name": "Sam Same", "email": "sam1@firmone.com", "company_name": "Firm One", "custom_fields": {}},
    {"id": 20, "full_name": "Sam Same", "email": "sam2@firmtwo.com", "company_name": "Firm Two", "custom_fields": {}},
    {"id": 21, "first_name": "Hal", "last_name": "Harlow", "email": "hal@halco.com", "custom_fields": dict(_ST_GOOD)},
    {"id": 22, "first_name": "Hana", "last_name": "HARLOW ", "email": "hana@hanaco.com",
     "custom_fields": {lf.IQF_FIELD: 6496840}},
    {"id": 23, "first_name": "Wes", "last_name": "", "email": "wes@wesco.com", "custom_fields": {lf.IQF_FIELD: 6496840}},
    # Buy Interest (Delta Co) but IQF Unnecessary -> seller-only.
    {"id": 24, "full_name": "Una Unneeded", "email": "una@unaco.com",
     "custom_fields": {lf.CEF_FIELD: lf.CEF_YES_ID, lf.IQF_FIELD: 6596073}},
]}
_ST_WON, _ST_WON2 = 111802, 2379321
_st_deals = [
    {"id": 950, "name": "Sella Sell", "company": {"name": "Gamma Co"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(), "people": [{"id": 1}], "updated_at": "2026-08-01T00:00:00Z"},
    {"id": 951, "name": "Alice intro", "company": {"name": "Gamma Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
     "custom_fields": cf_status(7207579), "people": [{"id": 1}, {"id": 2}], "updated_at": "2026-08-02T00:00:00Z"},
    {"id": 952, "name": "Bob pending", "company": {"name": "Gamma Co"}, "deal_stage": {"id": lf.STAGE_MATCHED},
     "custom_fields": cf_status(7207578), "people": [{"id": 1}, {"id": 3}], "updated_at": "2026-08-03T00:00:00Z"},
    {"id": 953, "name": "Alice won 1", "company": {"name": "Old Co"}, "deal_stage": {"id": _ST_WON}, "value": 999999,
     "custom_fields": cf_status(None, {lf.TICKET_MAX_FIELD: 3000000}), "people": [{"id": 2}]},
    {"id": 954, "name": "Alice won 2", "company": {"name": "Old Co2"}, "deal_stage": {"id": _ST_WON2}, "value": 888888,
     "custom_fields": cf_status(None, {lf.TICKET_MIN_FIELD: 1000000}), "people": [{"id": 2}]},
    {"id": 955, "name": "Alice sold $9M", "company": {"name": "Old Co3"}, "deal_stage": {"id": _ST_WON},
     "custom_fields": cf_sell({lf.TICKET_MAX_FIELD: 250000}), "people": [{"id": 2}]},
    {"id": 960, "name": "Gecko: $100K Buy", "deal_stage": {"id": _ST_WON}, "value": 7000,
     "custom_fields": cf_status(None, {lf.TICKET_MAX_FIELD: 100000}), "person_ids": [12]},
    {"id": 961, "name": "Gecko Robotics: $1M Sell", "deal_stage": {"id": _ST_WON}, "value": 50000,
     "custom_fields": cf_sell(), "person_ids": [12], "closed_time": "2025/03/02 10:00:00 +0000"},
    {"id": 962, "name": "Dataminr: $7.48M Sell", "deal_stage": {"id": _ST_WON2}, "value": 300000,
     "custom_fields": cf_sell(), "person_ids": [12], "closed_time": "2021/04/23 10:00:00 +0000"},
    {"id": 963, "name": "Lost Co: $50M Sell", "deal_stage": {"id": 111801}, "custom_fields": cf_sell(),
     "person_ids": [12]},
    {"id": 964, "name": "Mystery Sell", "deal_stage": {"id": _ST_WON}, "value": 123456,
     "custom_fields": {}, "person_ids": [12]},
    {"id": 965, "name": "Sid Co: $2M Sell", "deal_stage": {"id": _ST_WON}, "custom_fields": cf_sell(), "person_ids": [15]},
]
_st_s3, _ = use_fixture({lf.PEOPLE_KEY: _st_people, lf.INTEREST_KEY: {"buy": {"Gamma Co": [3, 10], "Other": [999], "Delta Co": [17, 24]}},
                         lf.DEALS_KEY: {"deals": _st_deals}})


def _st_state(clients=None, rev=4):
    return lf._normalize_standing_state({"rev": rev, "updated_at": "2026-10-01T00:00:00Z", "clients": clients or {}})


def _st_put(clients=None, rev=4, extra=None):
    obj = {"rev": rev, "updated_at": "2026-10-01T00:00:00Z", "clients": clients or {}}
    obj.update(extra or {})
    _st_s3.objs[lf.STANDING_KEY] = obj
    lf._req_cache_reset()
    lf._data_cache.pop(lf.STANDING_KEY, None)
    lf._standing_missing_at["t"] = None


def _st_cs(pid, clients=None):
    lf._req_cache_reset()
    return lf.compute_client_standing(pid, state=_st_state(clients))


_ST_OPTOUT = [{"at": "2026-09-15T00:00:00Z", "field": "share_with_sellers", "from": True, "to": False,
               "reason": "set by client on desk"}]
# The client's own opt-in (sharing named standing with sellers is opt-in).
_ST_OPTIN = [{"at": "2026-09-16T00:00:00Z", "field": "share_with_sellers", "from": False, "to": True,
              "reason": "set by client on desk"}]


def _st_manual(*sizes):
    return [{"label": f"T{i}", "size_usd": s, "date": ""} for i, s in enumerate(sizes)]


# --- Deal sizes: max, else min, else "$<n><K|M|B>" in the name, never value
check("deal name size: $7.48M", lf._deal_name_size("Dataminr: $7.48M Sell") == 7480000)
check("deal name size: $100K", lf._deal_name_size("Gecko: $100K Buy") == 100000)
check("deal name size: $1.2B and lower-case suffix", lf._deal_name_size("Big $1.2b round") == 1200000000)
check("deal name size: first match wins", lf._deal_name_size("$2M then $9M") == 2000000)
check("deal name size: no K/M/B suffix -> none", lf._deal_name_size("Co $500 Sell") is None
      and lf._deal_name_size("$5 Million") is None and lf._deal_name_size("No dollars") is None)
check("deal size: max beats min beats name",
      lf._standing_deal_size({"name": "$9M", "custom_fields": {lf.TICKET_MAX_FIELD: 2, lf.TICKET_MIN_FIELD: 1}}) == (2, "max")
      and lf._standing_deal_size({"name": "$9M", "custom_fields": {lf.TICKET_MIN_FIELD: 1}}) == (1, "min")
      and lf._standing_deal_size({"name": "$9M", "custom_fields": {}, "value": 5}) == (9000000, "name")
      and lf._standing_deal_size({"name": "x", "custom_fields": {}, "value": 5}) == (None, "unknown"))

# --- Won deals: every side, each linked person once
_cs = _st_cs(12)
check("Julio: 4 won deals across Buy and Sell (lost deal ignored)",
      _cs["trades"] == 4 and sorted(d["deal_id"] for d in _cs["won_deals"]) == ["960", "961", "962", "964"])
check("Julio: volume = 100K + 1M + 7.48M from max/name, never native value", _cs["volume"] == 8580000)
check("Julio: unknown-size deal counts as a trade but not toward volume/250K/1M",
      _cs["unknown_size"] == 1 and _cs["trades_250k"] == 2 and _cs["trades_1m"] == 2)
_jd = {d["deal_id"]: d for d in _cs["won_deals"]}
check("Julio: side and close date per deal",
      _jd["960"]["side"] == "Buy" and _jd["961"]["side"] == "Sell" and _jd["962"]["date"] == "2021-04-23"
      and _jd["964"]["auto_size"] is None and _jd["962"]["size_source"] == "name")
check("Julio: gold by volume >= $5M", _cs["tier"] == "gold")
_cs = _st_cs(2)
check("Alice: buy AND sell won deals counted (3 trades, $4.25M)", _cs["trades"] == 3 and _cs["volume"] == 4250000)
check("Alice: 3 trades >= $250K -> gold even under $5M", _cs["trades_250k"] == 3 and _cs["tier"] == "gold")
check("Alice: name parse not used when max size is set", _st_cs(2)["volume"] == 4250000)

# --- trade_edits / manual trades
_cs = _st_cs(12, {"12": {"trade_edits": {"962": {"excluded": True}, "964": {"size_usd": 400000}}}})
check("trade edits: excluded deal dropped, filled size counted",
      _cs["trades"] == 3 and _cs["volume"] == 1500000 and _cs["unknown_size"] == 0 and _cs["trades_250k"] == 2)
_cs = _st_cs(12, {"12": {"manual_trades": [{"label": "Old SPV", "size_usd": 2000000, "date": "2019-01-02"},
                                           {"label": "No size", "size_usd": None, "date": ""}]}})
check("manual trades: added to trades, unknown size excluded from volume",
      _cs["trades"] == 6 and _cs["volume"] == 10580000 and _cs["unknown_size"] == 2 and _cs["tier"] == "platinum")

# --- Tier rules (Tia: good standing, no Pipeline deals)
check("tier: nothing -> none", _st_cs(13)["tier"] is None and _st_cs(13)["trades"] == 0)
check("tier: volume exactly $10M -> platinum 20%",
      (lambda c: c["tier"] == "platinum" and c["discount_pct"] == 20)(_st_cs(13, {"13": {"manual_trades": _st_manual(10000000)}})))
check("tier: five $1M trades ($5M) -> platinum by trades_1m",
      _st_cs(13, {"13": {"manual_trades": _st_manual(*[1000000] * 5)}})["tier"] == "platinum")
check("tier: four $1M trades -> gold (trades_250k), not platinum",
      _st_cs(13, {"13": {"manual_trades": _st_manual(*[1000000] * 4)}})["tier"] == "gold")
check("tier: $9,999,999 -> gold 15%",
      (lambda c: c["tier"] == "gold" and c["discount_pct"] == 15)(_st_cs(13, {"13": {"manual_trades": _st_manual(9999999)}})))
check("tier: volume exactly $5M -> gold", _st_cs(13, {"13": {"manual_trades": _st_manual(5000000)}})["tier"] == "gold")
check("tier: three trades of exactly $250K -> gold",
      _st_cs(13, {"13": {"manual_trades": _st_manual(250000, 250000, 250000)}})["tier"] == "gold")
check("tier: two $300K + one $249,999 -> none",
      _st_cs(13, {"13": {"manual_trades": _st_manual(300000, 300000, 249999)}})["tier"] is None)
check("tier: $4,999,999 single trade -> none", _st_cs(13, {"13": {"manual_trades": _st_manual(4999999)}})["tier"] is None)
check("tier: one confirmed referral -> preferred 10%",
      (lambda c: c["tier"] == "preferred" and c["discount_pct"] == 10)(
          _st_cs(13, {"13": {"referrals": [{"person_id": "5", "confirmed_unrelated": True}]}})))
for _f in ("terms_repair", "payments_repair", "respond_repair"):
    _c = _st_cs(13, {"13": {_f: 1, "manual_trades": _st_manual(20000000)}})
    check(f"tier: {_f}=1 breaks good standing -> no computed tier even at $20M",
          not _c["good_standing"] and _c["tier"] is None and _c["computed_tier"] is None)
check("tier: CEF open blocks the computed tier", _st_cs(3, {"3": {"manual_trades": _st_manual(20000000)}})["tier"] is None)
check("tier: floor applies without good standing (gold, 15%)",
      (lambda c: c["tier"] == "gold" and c["discount_pct"] == 15)(_st_cs(3, {"3": {"tier_floor": "gold"}})))
check("tier: higher computed tier beats a lower floor",
      _st_cs(13, {"13": {"tier_floor": "preferred", "manual_trades": _st_manual(12000000)}})["tier"] == "platinum")
check("tier: higher floor beats a lower computed tier", _st_cs(2, {"2": {"tier_floor": "platinum"}})["tier"] == "platinum")
check("tier: invalid stored floor reads as none", _st_cs(13, {"13": {"tier_floor": "diamond"}})["tier"] is None)
check("repairs: stored values capped at 6", _st_cs(13, {"13": {"terms_repair": 6}})["record"]["terms_repair"] == 6
      and _st_cs(13, {"13": {"terms_repair": 7}})["record"]["terms_repair"] == 0)

# --- Referrals: Confirmed / Pending onboarding
def _st_ref(pid, ticked=True, client="13"):
    c = _st_cs(int(client), {client: {"referrals": [{"person_id": str(pid), "confirmed_unrelated": ticked}]}})
    return c["referrals"][0], c
_r, _c = _st_ref(5)
check("referral: IQF Unnecessary (seller-only) with the engagement form -> Confirmed",
      _r["confirmed"] and _c["confirmed_referrals"] == 1 and _c["pending_referrals"] == 0)
_r, _c = _st_ref(5, False)
check("referral: stored confirmed_unrelated=false is ignored -> Confirmed",
      _r["confirmed"] and _c["confirmed_referrals"] == 1 and _c["pending_referrals"] == 0
      and _c["record"]["referrals"][0]["confirmed_unrelated"] is True)
check("referral: same-firm referral is not counted as pending onboarding",
      _st_ref(9, client="2")[1]["pending_referrals"] == 0)
check("referral: seller (Sell deal) without the engagement form -> pending, needs engagement form",
      (lambda r: not r["confirmed"] and r["missing"] == ["engagement form"] and r["role"] == "Seller")(_st_ref(15)[0]))
check("referral: buyer (default role) with only the engagement form -> pending, needs IQF",
      (lambda r: not r["confirmed"] and r["missing"] == ["IQF"] and r["role"] == "Buyer")(_st_ref(14)[0]))
check("referral: buyer + seller with neither form -> both missing",
      _st_ref(1)[0]["missing"] == ["engagement form", "IQF"] and _st_ref(1)[0]["role"] == "Buyer + seller")
check("referral: seller (Sell Interest) with the engagement form only -> Confirmed",
      (lambda r: r["confirmed"] and r["role"] == "Seller")(_st_ref(16)[0]))
check("referral: buyer (Buy Interest) with IQF Yes and no Investor Level -> Confirmed",
      (lambda r: r["confirmed"] and r["role"] == "Buyer")(_st_ref(17)[0]))
check("referral: same-firm referral never counts even when onboarded",
      (lambda r: r[0]["related"] and r[0]["onboarded"] and not r[0]["confirmed"] and r[1]["confirmed_referrals"] == 0)(
          _st_ref(9, client="2")))
check("referral: CEF N/A is not Yes", not _st_ref(10)[0]["confirmed"])
check("referral: Substantive level not accredited", not _st_ref(11)[0]["confirmed"])
check("referral: Investor Level no longer required (Gus: buyer, engagement form, no IQF -> needs IQF only)",
      _st_ref(8)[0]["missing"] == ["IQF"])
check("referral: no 'new to CRM' rule -- a long-standing person still confirms", _st_ref(9)[0]["confirmed"])
check("referral: self-referral never confirms", (lambda r: r["self"] and not r["confirmed"])(_st_ref(13)[0]))
check("referral: unknown person -> pending, not in people list",
      _st_ref(424242)[0]["missing"] == ["not in people list"] and not _st_ref(424242)[0]["confirmed"])
check("referral: same company_id flagged related", _st_ref(6, client="2")[0]["related"])
check("referral: shared corporate email domain flagged related", _st_ref(9, client="2")[0]["related"])
check("referral: shared free-mail domain (gmail) not related", not _st_ref(8, client="2")[0]["related"])
check("referral: unrelated firm not flagged", not _st_ref(5, client="2")[0]["related"])
check("referral: only confirmed count toward Preferred",
      _st_cs(13, {"13": {"referrals": [{"person_id": "14", "confirmed_unrelated": True},
                                       {"person_id": "15", "confirmed_unrelated": True}]}})["tier"] is None)

# --- Household rule: same last name (case-insensitive, both non-blank) never counts without the override
_c = _st_cs(21, {"21": {"referrals": [{"person_id": "22"}]}})
check("household: same last name (case/space-insensitive) flagged, onboarded but not confirmed, not pending",
      _c["referrals"][0]["household"] and _c["referrals"][0]["onboarded"] and not _c["referrals"][0]["confirmed"]
      and _c["confirmed_referrals"] == 0 and _c["pending_referrals"] == 0 and _c["tier"] is None)
_c = _st_cs(21, {"21": {"referrals": [{"person_id": "22", "household_override": True}]}})
check("household: override 'Counts — they invest separately' -> Confirmed, Preferred",
      _c["referrals"][0]["confirmed"] and _c["confirmed_referrals"] == 1 and _c["tier"] == "preferred"
      and _c["record"]["referrals"][0]["household_override"] is True)
check("household: blank last name never matches",
      not _st_cs(21, {"21": {"referrals": [{"person_id": "23"}]}})["referrals"][0]["household"]
      and not lf._standing_household({"last_name": ""}, {"last_name": ""}))
check("household: different last names not flagged", not _st_ref(5)[0]["household"])
_st_put({}, rev=0)
check("household: referral editor search flags the referred person for that client",
      (lambda res: res and res[0]["ref"]["household"] is True)(
          [x for x in lf.standing_search("hana", for_pid="21") if x["id"] == "22"]))
check("household: import rows carry both last names (listed, not dropped) and the page flags them",
      lf._referral_person_brief(21)["last"] == "harlow"
      and lf._suggestion_view({"key": "22|21", "referred_person_id": "22", "referrer_person_id": "21",
                               "referrer_name": "Hal Harlow", "status": "pending", "kind": "reference"})
      ["referred_last"] == "harlow"
      and "Possible household — doesn\\'t count" in lf.STANDING_IMPORT_PAGE_JS)
check("household: scoreboard panel has the flag and the override toggle",
      "Possible household — doesn\\'t count" in lf.STANDING_PAGE_JS
      and "Counts — they invest separately" in lf.STANDING_PAGE_JS and "hhok: 1" in lf.STANDING_PAGE_JS
      and "relationship" not in lf.STANDING_PAGE_JS)
check("household: stored non-true override reads as false",
      _st_cs(21, {"21": {"referrals": [{"person_id": "22", "household_override": "yes"}]}})["record"]["referrals"][0]
      ["household_override"] is False)

# --- Admin gating
def _st_get(q, cookies=None):
    return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": q, "cookies": cookies or []}, None)


def _st_post(body, q=None):
    return lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": dict({"action": "save_standing"}, **(q or {})),
                              "body": json.dumps(body), "cookies": []}, None)


def _st_page_data(body):
    return json.loads(re.search(r"var STANDING = (\{.*?\});</script>", body).group(1))

_st_s3.objs.pop(lf.STANDING_KEY, None)
for _lbl, _q, _ck in (("no key", {"view": "standing"}, None), ("wrong key", {"view": "standing", "key": "nope"}, None),
                      ("tenant cookie", {"view": "standing"}, [tenant_cookie(TENANT_EMAIL)]),
                      ("json no key", {"view": "standing_json", "pid": "2"}, None),
                      ("json tenant", {"view": "standing_json", "pid": "2"}, [tenant_cookie(TENANT_EMAIL)]),
                      ("search tenant", {"view": "standing", "search": "ali"}, [tenant_cookie(TENANT_EMAIL)])):
    _r = _st_get(_q, _ck)
    check(f"gating: {_lbl} -> 403", _r["statusCode"] == 403 and "Alice" not in _r["body"])
check("gating: save_standing without key -> 403", _st_post({"rev": 0, "clients": {}})["statusCode"] == 403)
check("gating: save_standing wrong key -> 403", _st_post({"key": "nope", "rev": 0, "clients": {}})["statusCode"] == 403)
check("gating: save_standing via GET -> 405",
      _st_get({"action": "save_standing", "key": ADMIN_KEY})["statusCode"] == 405)
_st_printed = []
lf.print = lambda *a, **k: _st_printed.append(" ".join(str(x) for x in a))
_st_page = _st_get({"view": "standing", "key": ADMIN_KEY})
del lf.print
check("admin scoreboard: 200, private no-store", _st_page["statusCode"] == 200
      and _st_page["headers"]["Cache-Control"] == "private, no-store")
_st_data = _st_page_data(_st_page["body"])
check("admin scoreboard: rows = interest buy ids + buy-deal people + won-deal people + sellers (unknown ids skipped)",
      sorted(r["id"] for r in _st_data["rows"]) == ["1", "10", "12", "15", "16", "17", "2", "24", "3"])
check("admin scoreboard: logs the row count once", _st_printed.count("standing rows: 9") == 1)
_st_roles = {r["id"]: r["roles"] for r in _st_data["rows"]}
check("admin scoreboard: rows carry roles (Sella both, Bob buyer, Sid seller)",
      _st_roles["1"] == {"seller": True, "buyer": True} and _st_roles["3"] == {"seller": False, "buyer": True}
      and _st_roles["15"] == {"seller": True, "buyer": False}
      and "Buyer + seller" in lf.STANDING_PAGE_JS and "n/a</span>" in lf.STANDING_PAGE_JS)
check("admin scoreboard: Select column header separate from Hidden; bulk buttons start disabled",
      "Select</label></th>" in _st_page["body"] and 'data-bulk="reset_repairs" disabled' in _st_page["body"])
_st_html = _st_page["body"].split("<script>")[0]
check("admin scoreboard: rows embedded as JSON, not one server-rendered <tr> each", _st_html.count("<tr") == 1)
check("admin scoreboard: no global toggles; Hidden everywhere column + filter, no Visible control",
      "Show standing to sellers" not in _st_html and "Show status to buyers" not in _st_html
      and ">Hidden<br>everywhere</th>" in _st_html and ">Hidden everywhere only<" in _st_html
      and ">Not hidden only<" in _st_html and "Visible" not in _st_html and "visible_on" not in _st_html
      and "Make visible" not in lf.STANDING_PAGE_JS and "Set Private" not in _st_html)
check("admin scoreboard: per-row Hidden checkbox with the tooltip, saved as hidden, count of hidden",
      'data-act="hidden"' in lf.STANDING_PAGE_JS
      and 'title="Sensitive client — standing shown nowhere, not even to the client"' in lf.STANDING_PAGE_JS
      and "clients[r.id] = {hidden: !!s.rec.hidden" in lf.STANDING_PAGE_JS
      and "hidden everywhere'" in lf.STANDING_PAGE_JS and "rec.visible" not in lf.STANDING_PAGE_JS)
check("admin scoreboard: repair columns renamed Terms / Payments / Responds",
      "<th>Terms</th><th>Payments</th><th>Responds</th>" in _st_html and "repair</th>" not in _st_html)
check("admin scoreboard: sticky save bar above the table, none at the bottom",
      _st_html.find('class="st-save"') < _st_html.find("<table>") and "position: sticky" in _st_html
      and _st_html.count('id="st-savebtn"') == 1)
check("admin scoreboard: add box titled and right under the search bar",
      _st_html.find('id="st-q"') < _st_html.find("Add someone not on the scoreboard") < _st_html.find("<table>"))
check("admin scoreboard: fonts (Source Serif 4, IBM Plex Sans, IBM Plex Mono)",
      "family=IBM+Plex+Mono" in _st_html and "family=IBM+Plex+Sans" in _st_html and "family=Source+Serif+4" in _st_html)
check("admin scoreboard: repair step and cap sent to the page",
      _st_data["miss_step"] == {"terms_repair": 2, "payments_repair": 1, "respond_repair": 1} and _st_data["repair_max"] == 6)
_st_julio = next(r for r in _st_data["rows"] if r["id"] == "12")
check("admin scoreboard: row carries won deals with sizes for the Trades panel",
      sorted(d["deal_id"] for d in _st_julio["won"]) == ["960", "961", "962", "964"]
      and next(d for d in _st_julio["won"] if d["deal_id"] == "962")["auto_size"] == 7480000
      and _st_data["deal_url"] == "https://app.pipelinecrm.com/deals/{}")
_st_srch = json.loads(_st_get({"view": "standing", "key": ADMIN_KEY, "search": "ALPHACAP", "for": "2"})["body"])
check("admin search: case-insensitive email/company match with referral detail",
      sorted(r["id"] for r in _st_srch["results"]) == ["2", "9"]
      and next(r for r in _st_srch["results"] if r["id"] == "9")["ref"]["related"])


# --- Save: validation, history, rev conflict, backups, migration
def _st_row(**kw):
    row = {"hidden": False, "terms_repair": 0, "payments_repair": 0, "respond_repair": 0, "tier_floor": None,
           "referrals": [], "trade_edits": {}, "manual_trades": [], "notes": ""}
    row.update(kw)
    return row
for _lbl, _row in (("repair 7", _st_row(terms_repair=7)), ("self-referral", _st_row(referrals=[{"person_id": "2"}])),
                   ("hidden not bool", _st_row(hidden="yes")), ("notes over 2000", _st_row(notes="x" * 2001)),
                   ("bad trade edit key", _st_row(trade_edits={"abc": {"size_usd": 1}})),
                   ("negative trade size", _st_row(trade_edits={"953": {"size_usd": -1}})),
                   ("manual trade without label", _st_row(manual_trades=[{"label": " ", "size_usd": 1, "date": ""}])),
                   ("manual trade bad date", _st_row(manual_trades=[{"label": "x", "size_usd": 1, "date": "4/23/21"}]))):
    _r = _st_post({"key": ADMIN_KEY, "rev": 0, "clients": {"2": _row}})
    check(f"save: {_lbl} rejected 400, nothing written", _r["statusCode"] == 400 and lf.STANDING_KEY not in _st_s3.objs)
_st_s3.put_calls.clear()
_r = _st_post({"key": ADMIN_KEY, "rev": 0, "reasons": {"2": "ignored"},
               "clients": {"2": _st_row(terms_repair=6, tier_floor="gold",
                                        referrals=[{"person_id": "5", "confirmed_unrelated": True}])}})
_st_saved = _st_s3.objs.get(lf.STANDING_KEY) or {}
check("save: first save on a missing file -> 200, rev 1, repair 6 allowed",
      _r["statusCode"] == 200 and _st_saved.get("rev") == 1 and _st_saved["clients"]["2"]["terms_repair"] == 6)
check("save: no backup when there was no file to copy", [c["Key"] for c in _st_s3.put_calls] == [lf.STANDING_KEY])
_st_h = _st_saved["clients"]["2"]["history"]
check("save: one history entry per changed field, reason left blank",
      sorted(h["field"] for h in _st_h) == ["referrals", "terms_repair", "tier_floor"]
      and all(h["reason"] == "" for h in _st_h))
check("save: no settings block written", "settings" not in _st_saved)
_r = _st_post({"key": ADMIN_KEY, "rev": 0, "clients": {"2": _st_row()}})
check("save: stale rev -> 409 with the reload message, nothing changed",
      _r["statusCode"] == 409 and json.loads(_r["body"])["error"] == lf.STANDING_CONFLICT_MSG
      and _st_s3.objs[lf.STANDING_KEY]["rev"] == 1)
_st_s3.put_calls.clear()
_r = _st_post({"key": ADMIN_KEY, "rev": 1, "clients": {"2": _st_row(
    terms_repair=6, tier_floor="gold", referrals=[{"person_id": "5", "confirmed_unrelated": True}], hidden=True,
    trade_edits={"955": {"excluded": True, "size_usd": None}, "953": {"size_usd": None, "excluded": False}},
    manual_trades=[{"label": "Old SPV", "size_usd": 500000, "date": "2019-05-01"}], notes="Prefers calls")}})
_st_bkey = f"{lf.STANDING_BACKUP_PREFIX}{lf._iso_utc()[:10]}.json"
_st_c2 = _st_s3.objs[lf.STANDING_KEY]["clients"]["2"]
check("save: day's first write copies the current object to the dated backup first",
      _r["statusCode"] == 200 and [c["Key"] for c in _st_s3.put_calls] == [_st_bkey, lf.STANDING_KEY]
      and _st_s3.objs[_st_bkey]["rev"] == 1)
check("save: hidden, trade edits (no-op edit dropped), manual trades and notes stored + logged",
      _st_c2["hidden"] is True and "visible" not in _st_c2 and _st_c2["trade_edits"] == {"955": {"size_usd": None, "excluded": True}}
      and _st_c2["manual_trades"] == [{"label": "Old SPV", "size_usd": 500000, "date": "2019-05-01"}]
      and _st_c2["notes"] == "Prefers calls"
      and [h["field"] for h in _st_c2["history"]][-4:] == ["hidden", "trade_edits", "manual_trades", "notes"])
_st_s3.put_calls.clear()
_r = _st_post({"key": ADMIN_KEY, "rev": 2, "clients": {"2": _st_row(hidden=False)}})
check("save: later writes the same day never rewrite the backup",
      _r["statusCode"] == 200 and [c["Key"] for c in _st_s3.put_calls] == [lf.STANDING_KEY]
      and _st_s3.objs[_st_bkey]["rev"] == 1)
_st_before = json.dumps(_st_s3.objs[lf.STANDING_KEY], sort_keys=True)
_st_orig_put = _st_s3.put_object


def _st_failing_put(Bucket, Key, Body, ContentType=None):
    if Key == lf.STANDING_KEY:
        raise RuntimeError("boom")
    return _st_orig_put(Bucket=Bucket, Key=Key, Body=Body, ContentType=ContentType)
_st_s3.put_object = _st_failing_put
_r = _st_post({"key": ADMIN_KEY, "rev": 3, "clients": {"2": _st_row(hidden=True)}})
_st_s3.put_object = _st_orig_put
check("save: write failure -> error, stored file untouched",
      _r["statusCode"] == 502 and "error" in json.loads(_r["body"])
      and json.dumps(_st_s3.objs[lf.STANDING_KEY], sort_keys=True) == _st_before)
check("save: cache dropped after a successful write (scoreboard shows the new rev)",
      _st_page_data(_st_get({"view": "standing", "key": ADMIN_KEY})["body"])["rev"] == 3)

# Required: a confirmed referral flips a good-standing client with no trades to Preferred.
_st_put({}, rev=0)
check("referral flip: Tia (good standing, no trades) starts with no tier", lf.compute_client_standing(13)["tier"] is None)
_r = _st_post({"key": ADMIN_KEY, "rev": 0, "clients": {"13": _st_row(referrals=[{"person_id": "5", "confirmed_unrelated": True}])}})
lf._req_cache_reset()
_st_tia = lf.compute_client_standing(13)
check("referral flip: adding Rita (CEF Yes + Accredited, box ticked) -> Preferred 10%",
      _r["statusCode"] == 200 and _st_tia["trades"] == 0 and _st_tia["confirmed_referrals"] == 1
      and _st_tia["tier"] == "preferred" and _st_tia["discount_pct"] == 10)

# --- Seller-facing star (standing_star)
def _st_star(pid, rec, named=False):
    lf._req_cache_reset()
    clients = {str(pid): rec} if rec is not None else {}
    return lf._standing_star_from_cs(lf.compute_client_standing(pid, state=_st_state(clients)), named=named)
check("star: hidden -> None (anonymous and named)", _st_star(2, {"hidden": True}) is None
      and _st_star(2, {"hidden": True, "history": _ST_OPTIN}, named=True) is None)
check("star: no record -> anonymous star by default (not hidden)", _st_star(13, None) == "green")
check("star: legacy visible=false record behaves as not hidden",
      _st_star(2, {"visible": False}) == "gold" and _st_cs(2, {"2": {"visible": False}})["hidden"] is False)
check("star: anonymous star ignores the share switch",
      _st_star(2, {"history": _ST_OPTOUT}) == "gold" and _st_star(2, {}) == "gold")
check("star: named needs the client's opt-in (never chose -> None, opted out -> noshare)",
      _st_star(2, {}, named=True) is None and _st_star(2, {"history": _ST_OPTOUT}, named=True) == "noshare"
      and _st_star(2, {"history": _ST_OPTIN}, named=True) == "gold"
      and _st_star(2, {"history": _ST_OPTIN + [dict(_ST_OPTOUT[0], at="2026-09-20T00:00:00Z")]}, named=True) == "noshare")
check("star: closed a trade + onboarded + clean -> gold", _st_star(2, {}) == "gold")
check("star: payments repair does not affect the star", _st_star(2, {"payments_repair": 3}) == "gold")
check("star: closed a trade but not onboarded (seller without engagement form) -> green",
      _st_star(15, {}) == "green" and lf.compute_client_standing(15)["trades"] >= 1)
check("star: onboarded and clean, no trade -> green", _st_star(13, {}) == "green")
check("star: not onboarded but clean, no trade -> green", _st_star(14, {}) == "green")
check("star: terms repair -> yellow (even with trades + onboarded)", _st_star(2, {"terms_repair": 1}) == "yellow")
check("star: respond repair -> yellow", _st_star(13, {"respond_repair": 2}) == "yellow")
check("star: named, not opted in wins over yellow",
      _st_star(13, {"respond_repair": 2, "history": _ST_OPTOUT}, named=True) == "noshare")
_st_put({"2": {}, "3": {"hidden": True}})
check("standing_star(pid): the public helper reads the stored file", lf.standing_star(2) == "gold"
      and lf.standing_star(2, named=True) is None and lf.standing_star(3) is None
      and lf.standing_star(424242) is None)
_st_s3.objs[lf.STANDING_KEY] = "not a dict"
lf._data_cache.pop(lf.STANDING_KEY, None)

# Household override via save_standing: validated, stored, logged in history.
_st_put({"21": {"share_with_sellers": True, "history": list(_ST_OPTIN), "referrals": [{"person_id": "22"}]}}, rev=30)
_r = _st_post({"key": ADMIN_KEY, "rev": 30, "clients": {"21": _st_row(
    referrals=[{"person_id": "22", "household_override": "yes"}])}})
check("household save: non-bool override rejected 400", _r["statusCode"] == 400
      and _st_s3.objs[lf.STANDING_KEY]["rev"] == 30)
_r = _st_post({"key": ADMIN_KEY, "rev": 30, "clients": {"21": _st_row(
    share_with_sellers=False, referrals=[{"person_id": "22", "household_override": True}])}})
_st_c21 = _st_s3.objs[lf.STANDING_KEY]["clients"]["21"]
_st_h21 = [h for h in _st_c21["history"] if h["field"] == "referrals"]
check("household save: override stored + one referrals history entry showing it",
      _r["statusCode"] == 200 and _st_c21["referrals"][0]["household_override"] is True
      and len(_st_h21) == 1 and _st_h21[0]["from"][0]["household_override"] is False
      and _st_h21[0]["to"][0]["household_override"] is True)
_st_sh21 = [h for h in _st_c21["history"] if h["field"] == "share_with_sellers"]
check("save_standing share change (Client Standing checkbox) is recorded as an admin change",
      _st_c21["share_with_sellers"] is False and _st_sh21[:len(_ST_OPTIN)] == _ST_OPTIN and len(_st_sh21) == len(_ST_OPTIN) + 1
      and _st_sh21[-1]["from"] is True and _st_sh21[-1]["to"] is False
      and _st_sh21[-1]["actor"] == "admin (client permission)"
      and _st_sh21[-1]["reason"] == "set by admin with client permission")
lf._req_cache_reset()
check("household save: Hal now Preferred via the overridden referral", lf.compute_client_standing(21)["tier"] == "preferred")
_st_put({"2": {"terms_repair": 1}}, rev=31)
_r = _st_post({"key": ADMIN_KEY, "rev": 31, "clients": {"13": _st_row(notes="z")}})
check("share default: STANDING_SHARE_DEFAULT is False (opt-in)", lf.STANDING_SHARE_DEFAULT is False
      and lf._standing_default_client()["share_with_sellers"] is False)
check("migration (opt-in): records without a client opt-in read and store share_with_sellers false",
      _r["statusCode"] == 200 and _st_s3.objs[lf.STANDING_KEY]["clients"]["2"]["share_with_sellers"] is False
      and _st_s3.objs[lf.STANDING_KEY]["clients"]["13"]["share_with_sellers"] is False)
check("migration (opt-in): a stored true without a client history entry reads as false",
      _st_cs(2, {"2": {"share_with_sellers": True}})["share_with_sellers"] is False)
check("migration (opt-in): a client-made change to true keeps it true",
      _st_cs(2, {"2": {"history": _ST_OPTIN}})["share_with_sellers"] is True)
check("migration (opt-in): a client-made change to false keeps it false",
      _st_cs(2, {"2": {"share_with_sellers": True, "history": _ST_OPTOUT}})["share_with_sellers"] is False)
check("migration (opt-in): a later client opt-in wins over an earlier opt-out",
      _st_cs(2, {"2": {"history": _ST_OPTOUT + [dict(_ST_OPTOUT[0], at="2026-09-20T00:00:00Z", **{"from": False, "to": True})]}})
      ["share_with_sellers"] is True)
check("migration (opt-in): a non-client entry (other reason) is not an opt-in",
      _st_cs(2, {"2": {"history": [dict(_ST_OPTIN[0], reason="")]}})["share_with_sellers"] is False)
check("migration: legacy visible flag ignored either way (not hidden), dropped from the record",
      _st_cs(2, {"2": {"visible": False}})["hidden"] is False and _st_cs(2, {"2": {"visible": True}})["hidden"] is False
      and "visible" not in _st_cs(2, {"2": {"visible": False}})["record"])

# Migration: old overrides, "private" and global settings stop counting; first save logs the overrides.
_st_put({"2": {"private": False, "trades_override": 7, "volume_override_usd": 7654321, "tier_floor": None},
         "3": {"trades_override": None, "volume_override_usd": 20000000}},
        rev=20, extra={"settings": {"sellers_visible": True, "buyers_visible": True}})
_cs = lf.compute_client_standing(2)
check("migration: overrides ignored (Alice back to 3 Pipeline trades, $4.25M)",
      _cs["trades"] == 3 and _cs["volume"] == 4250000)
check("migration: old global settings + private=false do not hide anyone or opt anyone in",
      _cs["hidden"] is False and _cs["share_with_sellers"] is False and _cs["seller_visible"] is False)
_r = _st_post({"key": ADMIN_KEY, "rev": 20, "clients": {"13": _st_row(notes="x")}})
_st_mig = _st_s3.objs[lf.STANDING_KEY]["clients"]
_st_h2 = [h for h in _st_mig["2"]["history"] if h["field"] == "override removed"]
_st_h3 = [h for h in _st_mig["3"]["history"] if h["field"] == "override removed"]
check("migration: one history entry per client with old values kept",
      _r["statusCode"] == 200 and len(_st_h2) == 1 and _st_h2[0]["from"] == {"trades": 7, "volume_usd": 7654321}
      and _st_h2[0]["reason"] == "override removed: trades 7 / volume 7654321"
      and len(_st_h3) == 1 and _st_h3[0]["from"] == {"trades": None, "volume_usd": 20000000})
check("migration: override fields and private removed from the stored record",
      not any(k in _st_mig["2"] for k in ("trades_override", "volume_override_usd", "private", "legacy_overrides")))
_st_s3.put_calls.clear()
_r = _st_post({"key": ADMIN_KEY, "rev": 21, "clients": {"13": _st_row(notes="y")}})
check("migration: not repeated on the next save",
      len([h for h in _st_s3.objs[lf.STANDING_KEY]["clients"]["2"]["history"] if h["field"] == "override removed"]) == 1)

# --- Seller surfaces (not hidden; named badges need the client's opt-in)
_ST_SECRET_CLIENTS = {
    "2": {"share_with_sellers": True, "terms_repair": 3, "payments_repair": 0, "respond_repair": 0, "tier_floor": "platinum",
          "referrals": [{"person_id": "5", "confirmed_unrelated": True, "added_at": "2026-09-01T00:00:00Z"}],
          "trade_edits": {"953": {"size_usd": 7654321, "excluded": False}},
          "manual_trades": [{"label": "ZZMANUALTRADE", "size_usd": 1234567, "date": "2020-01-01"}],
          "notes": "ZZINTERNALNOTE",
          "history": [{"at": "2026-09-01T00:00:00Z", "field": "terms_repair", "from": 0, "to": 3,
                       "reason": "ZZSECRETREASON"}] + _ST_OPTIN},
    "3": {"share_with_sellers": True, "respond_repair": 2, "tier_floor": "gold",
          "referrals": [{"person_id": "5", "confirmed_unrelated": True}], "history": list(_ST_OPTIN)},
    "10": {"share_with_sellers": True, "history": list(_ST_OPTIN)},
}


def _st_tenant_pages():
    t = [tenant_cookie(TENANT_EMAIL)]
    return {
        "disclosed buyer page": _st_get({"buyer": "2"}, t)["body"],
        "anonymous buyer page": _st_get({"buyer": "3"}, t)["body"],
        "active intros (pending cell)": _st_get({"tab": "intros"}, t)["body"],
        "company page (demand tiles)": _st_get({"company": "Gamma Co"}, t)["body"],
    }


_st_put(_ST_SECRET_CLIENTS)
_st_pages = _st_tenant_pages()
_st_disc = _st_pages["disclosed buyer page"]
check("seller card: opted-in client's disclosed buyer page shows 'Client standing' with the five items",
      ">Client standing<" in _st_disc and all(lbl in _st_disc for _, lbl in lf.STANDING_ITEMS))
check("seller card: in the right column's last slot (after the note inputs)",
      _st_disc.find('class="buyer-col-right"') < _st_disc.find('bp-slot bp-o7') < _st_disc.find(">Client standing<"))
check("seller card: terms item open (grey ring), others done",
      _st_disc.count("border:2px solid #b8bcc4") == 1 and _st_disc.count(">✓</span>") == 4)
check("seller card: closer chip unchanged, no second trades signal",
      "Proven closer with Rainmaker" in _st_disc
      and not re.search(r"trade|closer|\$|\d+ of", _st_disc.split(">Client standing<")[1].split("</ul>")[0].lower()))
_st_anon = _st_pages["anonymous buyer page"]
_st_pend = _st_pages["active intros (pending cell)"]
_st_tiles = _st_pages["company page (demand tiles)"]
_st_tile_divs = [seg.split("</div>\n    </div>")[0] for seg in _st_tiles.split('<div class="buyer-tile">')[1:]]
_bd_key = lf._buyer_demand_key_html()
check("Buyer Demand key: one muted line under the heading, before the tiles",
      _st_tiles.count('<p class="bd-key">') == 1
      and _st_tiles.find(">Buyer Demand</h2>") < _st_tiles.find('<p class="bd-key">') < _st_tiles.find('class="buyer-grid"'))
_bd_key_admin = lf._buyer_demand_key_html(admin=True)
import re as _re_bd
_bd_text = lambda h: " ".join(_re_bd.sub(r"<[^>]+>", " ", h).split())
check("Buyer Demand key (tenant): exactly 'QP Qualified purchaser · ACCREDITED Accredited investor or qualified client', no stars",
      _bd_text(_bd_key) == "QP Qualified purchaser · Accredited Accredited investor or qualified client"
      and 'class="tier-badge tier-qp"' in _bd_key and 'class="tier-badge tier-accredited"' in _bd_key
      and "bd-key-star" not in _bd_key and "bd-key-alert" not in _bd_key and "<svg" not in _bd_key)
check("Buyer Demand key (admin view): the tenant key plus Proven / Ready to transact stars and the orange '!'",
      _bd_text(_bd_key_admin) == ("QP Qualified purchaser · Accredited Accredited investor or qualified client"
                                  " · Proven: closed a trade, onboarding complete, keeps to terms"
                                  " · Ready to transact · ! Missed terms or response")
      and lf.STANDING_STAR_STYLE["gold"][0] in _bd_key_admin and lf.STANDING_STAR_STYLE["green"][0] in _bd_key_admin
      and 'class="bd-key-alert"' in _bd_key_admin and lf.STANDING_STAR_STYLE["yellow"][0] not in _bd_key_admin)
check("Buyer Demand key never uses a buyer standing marker (gs-star) or any buyer data",
      "gs-star" not in _bd_key and "Buyer " not in _bd_key)
_col_src = open(lf.__file__).read()
check("colors: warnings are orange #C2410C on #FDF0E9 (Not set, deadline hint, agreement/ID badges)",
      ".dc-not-set {{ color: #C2410C;" in _col_src and ".dc-hint {{ font-size: 12px; font-weight: 500; color: #C2410C;" in _col_src
      and ".id-status-badge.id-needed {{ background: #FDF0E9; color: #C2410C;" in _col_src
      and ".paperwork-note.needed {{ font-size: 11px; font-weight: 600; color: #C2410C;" in _col_src)
check("colors: no warning still uses the old gold/amber; ACCREDITED pill + gold star stay gold, QP/green unchanged",
      "201,162,39" not in _col_src and "color: #8a6d1f" not in _col_src and "color: var(--accredited" not in _col_src
      and _col_src.count(".tier-badge.tier-accredited {{ background: #c9a227; }}") == 3
      and lf.STANDING_STAR_STYLE["gold"][0] == "#C9A227" and lf.STANDING_STAR_STYLE["green"][0] == "#1f7a4d"
      and ".tier-badge.tier-qp {{ background: var(--qp); }}" in _col_src)
# Before an introduction sellers see only the QP/ACCREDITED pill: nothing
# that reveals standing (star, label, tooltip, colour) or a closer note.
_PRE_INTRO_LEAKS = ("gs-star", "gs-alert", "bd-key-star", "<svg", "Proven", "Ready to transact", "In progress",
                    "Missed", "closer", "Firm has closed", "closed-dot", "Client standing", "standing",
                    "#C9A227", "#E9B949", "Prefers not")
def _pre_intro_clean(fragment):
    return not any(t in fragment for t in _PRE_INTRO_LEAKS)
def _pending_divs(html_text):
    return re.findall(r'<div class="pending-buyer">(.*?)</div>', html_text, re.S)
def _anon_card(html_text):
    m = re.search(r'<div class="card"><div class="buyer-page-code">.*?Identity available after introduction\.</div></div>',
                  html_text, re.S)
    return m.group(0) if m else None
check("anonymous buyer page (Bob, respond repair): no star, label, tooltip or closer note; card still renders",
      _anon_card(_st_anon) is not None and _pre_intro_clean(_anon_card(_st_anon)) and "Client standing" not in _st_anon)
check("pending-introduction cells (Active Intros): Buyer code (+ pill) only, no standing of any kind",
      _pending_divs(_st_pend) and all(_pre_intro_clean(d) and "Buyer " in d for d in _pending_divs(_st_pend)))
_pb_qp = lf._pending_buyer_cell_html([{"id": 2, "custom_fields": {lf.INVESTOR_LEVEL_FIELD: [lf.QP_ID]}}], "x@example.com")
_anon_qp = lf._buyer_page_anonymized_html({"custom_fields": {lf.INVESTOR_LEVEL_FIELD: [lf.QP_ID]}}, "x@example.com", 2)
check("company page pending (pre-introduction) buyer rows: no standing of any kind",
      all(_pre_intro_clean(d) for d in _pending_divs(_st_tiles)))
check("pre-introduction surfaces keep the QP / ACCREDITED pill",
      'class="tier-badge tier-qp"' in _pb_qp and 'class="tier-badge tier-qp"' in _anon_qp
      and _pre_intro_clean(_pb_qp) and _pre_intro_clean(_anon_qp))
check("tenant demand tiles: no stars at all (gold/green/yellow) and no '!'",
      len(_st_tile_divs) >= 2 and not any("gs-star" in d or "gs-alert" in d for d in _st_tile_divs))
_qp_tile = lf._buyer_tile_html({"tier": "qp", "ticket_range": (None, None), "person_id": 99003, "updated_at": None},
                               "x@example.com")
check("tenant demand tile keeps the QP / ACCREDITED pill", 'class="tier-badge tier-qp"' in _qp_tile)
_st_admin_tiles = _st_get({"company": "Gamma Co", "key": ADMIN_KEY})["body"]
_st_admin_divs = [seg.split("</div>\n    </div>")[0] for seg in _st_admin_tiles.split('<div class="buyer-tile admin">')[1:]]
check("admin demand tiles: green star kept; yellow 'In progress' replaced by an orange '!' with the reason",
      any('title="Ready to transact"' in d for d in _st_admin_divs)
      and any('class="gs-alert"' in d and 'title="Missed response"' in d and ">!</span>" in d for d in _st_admin_divs)
      and not any('title="In progress"' in d for d in _st_admin_divs)
      and 'class="bd-key-alert"' in _st_admin_tiles)
check("admin '!' reason names every repair present",
      lf._admin_standing_alert_reason({"terms_repair": 2, "respond_repair": 1}) == "Missed terms; Missed response"
      and lf._admin_standing_alert_reason({"terms_repair": 2, "respond_repair": 0}) == "Missed terms")
_st_demand = _st_tiles.split('id="demand"')[1].split("</section>")[0]
check("tenant Buyer Demand section reveals no standing at all (no star/alert markup, labels, tooltips or data attrs)",
      all(t not in _st_demand for t in ("gs-star", "gs-alert", "bd-key-star", "bd-key-alert", "<svg", "Proven",
                                         "Ready to transact", "In progress", "Missed", "standing", "data-standing",
                                         "#C9A227", "#E9B949"))
      and 'class="bd-key"' in _st_demand)
check("anonymous surfaces: no check-mark ticks anywhere (the star replaced them)",
      all("gs-ticks" not in h and "Good standing" not in h for h in (_st_anon, _st_pend, _st_tiles)))
for _star in ("gold", "green", "yellow", "noshare"):
    _h = lf._standing_star_html(_star)
    check(f"star html ({_star}): no digits beyond colours/sizes, no item text, no name/id",
          not re.search(r"\d", re.sub(r"#[0-9A-Fa-f]{6}|viewBox=\"[^\"]*\"|width=\"\d+\"|height=\"\d+\"|"
                                      r"margin-left:\d+px|font-size:\d+px|d=\"[^\"]*\"", "", _h))
          and not any(lbl in _h for _, lbl in lf.STANDING_ITEMS) and "Bob" not in _h)
def _st_intro_row(html_):
    _m = [r for r in re.findall(r"<tr[^>]*>.*?</tr>", html_, re.S) if "Alice Standing" in r and "buyer-link" in r]
    return _m[0] if _m else ""
_st_ir = _st_intro_row(_st_tiles)
check("company page Introduced row: star next to the buyer name (Alice, terms repair -> yellow)",
      _st_ir and re.search(r'Alice Standing<span class="buyer-link-suffix">[^<]*</span></a>'
                           r'<span class="gs-star" role="img" title="In progress"', _st_ir) is not None)
check("company page Introduced row: no item detail, counts, tier or ticks",
      _st_ir and "gs-ticks" not in _st_ir and "Good standing" not in _st_ir
      and not any(lbl in _st_ir for _, lbl in lf.STANDING_ITEMS) and "platinum" not in _st_ir.lower())
check("company page: no check-mark ticks anywhere", "gs-ticks" not in _st_tiles and "Good standing" not in _st_tiles)
check("star html: None/unknown renders nothing", lf._standing_star_html(None) == "" and lf._standing_star_html("x") == "")
check("anonymous surfaces: no buyer names or ids leak with the star on",
      "Bob Pending" not in _st_anon and "Bob Pending" not in _st_pend and "Ivy Interest" not in _st_tiles
      and not re.search(r'gs-star[^>]*(data-|pid|person)', _st_anon + _st_pend + _st_tiles))
for _name, _html in _st_pages.items():
    _html = _html.replace(lf._rms_disclosure_html(), "")  # fixed legal text ("referrals" etc.), not standing data
    _low = _html.lower()
    check(f"tenant HTML ({_name}): no repair/trade/floor/referral/notes/history values, no tier/discount, no 'CEF'",
          "7654321" not in _html and "7,654,321" not in _html and "1234567" not in _html and "ZZMANUALTRADE" not in _html
          and "ZZSECRETREASON" not in _html and "ZZINTERNALNOTE" not in _html and "Rita" not in _html
          and "platinum" not in _low and "repair" not in _low and "override" not in _low and "tier_floor" not in _low
          and "trade_edits" not in _low and "referral" not in _low and "discount" not in _low and "CEF" not in _html
          and "to go" not in _low)

def _st_noshare_checks(label, pages, explicit):
    """Not hidden, not sharing. Anonymous surfaces keep the star; named
    surfaces show the opt-out text only after an explicit opt-out."""
    _tiles = pages["company page (demand tiles)"]
    _tile_divs = [seg.split("</div>\n    </div>")[0] for seg in _tiles.split('<div class="buyer-tile">')[1:]]
    check(f"{label}: anonymous buyer page + Pending-introduction cells show no standing (share switch ignored)",
          _anon_card(pages["anonymous buyer page"]) is not None
          and _pre_intro_clean(_anon_card(pages["anonymous buyer page"]))
          and all(_pre_intro_clean(d) for d in _pending_divs(pages["active intros (pending cell)"])))
    check(f"{label}: tenant Buyer Demand tiles show no star (stars are admin-only there)",
          _tile_divs and not any("gs-star" in d or "Prefers not" in d for d in _tile_divs))
    check(f"{label}: disclosed buyer page has no card or star",
          ">Client standing<" not in pages["disclosed buyer page"] and "gs-star" not in pages["disclosed buyer page"]
          and "gs-ticks" not in pages["disclosed buyer page"])
    _ir = _st_intro_row(_tiles)
    if explicit:
        check(f"{label}: company page Introduced row shows 'Prefers not to share', no star",
              "Prefers not to share" in _ir and "gs-star" not in _ir)
        check(f"{label}: disclosed buyer page shows the muted line instead of the card",
              "Client prefers not to share this information." in pages["disclosed buyer page"])
    else:
        check(f"{label}: company page Introduced row shows nothing (no star, no text)",
              _ir and "Prefers not" not in _ir and "gs-star" not in _ir)
        check(f"{label}: disclosed buyer page shows nothing (no card, no text)",
              "prefers not to share" not in pages["disclosed buyer page"].lower())


_st_noshare = json.loads(json.dumps(_ST_SECRET_CLIENTS))
for _c in _st_noshare.values():
    _c["history"] = list(_c.get("history") or []) + _ST_OPTOUT
_st_put(_st_noshare)
_st_noshare_checks("opted out", _st_tenant_pages(), explicit=True)
check("opted out: admin buyer page says the client has not opted in",
      "Client standing (hidden from sellers — client has not opted in to sharing)"
      in _st_get({"buyer": "2", "key": ADMIN_KEY, "view_as": TENANT_EMAIL})["body"])
check("share_with_sellers=false: standing_json still visible (own desk card), reports share false",
      (lambda d: d["visible"] is True and d["share_with_sellers"] is False)(
          json.loads(_st_get({"view": "standing_json", "pid": "2", "key": ADMIN_KEY})["body"])))

# Default (not hidden, never opted in): own desk card + anonymous star; named surfaces get the opt-out text.
_st_default = json.loads(json.dumps(_ST_SECRET_CLIENTS))
for _c in _st_default.values():
    _c["history"] = [h for h in (_c.get("history") or []) if h["field"] != "share_with_sellers"]
_st_put(_st_default)
_st_noshare_checks("never chose", _st_tenant_pages(), explicit=False)
check("never chose: own desk card shows",
      (lambda d: d["visible"] is True and d["share_with_sellers"] is False and d["items"])(
          json.loads(_st_get({"view": "standing_json", "pid": "2", "key": ADMIN_KEY})["body"])))

# Legacy visible=false records behave as not hidden (default rules).
_st_legacy = json.loads(json.dumps(_st_default))
for _c in _st_legacy.values():
    _c["visible"] = False
_st_put(_st_legacy)
_st_noshare_checks("legacy visible=false", _st_tenant_pages(), explicit=False)
check("legacy visible=false: own desk card shows",
      json.loads(_st_get({"view": "standing_json", "pid": "2", "key": ADMIN_KEY})["body"])["visible"] is True)

# hidden=True removes all three surfaces (own card, named badges, anonymous star), opted in or not.
_st_hidden = json.loads(json.dumps(_ST_SECRET_CLIENTS))
for _c in _st_hidden.values():
    _c["hidden"] = True
_st_put(_st_hidden)
check("hidden: company page Introduced row unchanged (no star, no opt-out text)",
      (lambda r: r and "gs-star" not in r and "Prefers not" not in r)(
          _st_intro_row(_st_get({"company": "Gamma Co"}, [tenant_cookie(TENANT_EMAIL)])["body"])))
for _name, _html in _st_tenant_pages().items():
    check(f"hidden (opted in): {_name} renders no standing at all (incl. demand-tile star)",
          "Client standing" not in _html and "gs-star" not in _html and "Good standing" not in _html
          and "Prefers not to share" not in _html and "prefers not to share" not in _html)
check("hidden: no desk card for the client",
      json.loads(_st_get({"view": "standing_json", "pid": "2", "key": ADMIN_KEY})["body"]) == {"visible": False})
_st_put({"2": {"hidden": True}, "3": {"hidden": True, "history": _ST_OPTOUT}, "10": {"hidden": True}})
for _name, _html in _st_tenant_pages().items():
    check(f"hidden (default or opted out): {_name} renders nothing (not even the opt-out text)",
          "Client standing" not in _html and "gs-star" not in _html and "Prefers not to share" not in _html
          and "prefers not to share" not in _html)
_st_put({}, extra={"settings": {"sellers_visible": True, "buyers_visible": True}})
_st_nr = _st_tenant_pages()
check("no record (not hidden, never chose, old global setting ignored): no named card/star/text, no anonymous star anywhere",
      all("Client standing" not in h and "Prefers not" not in h and "prefers not" not in h for h in _st_nr.values())
      and "gs-star" not in _st_nr["disclosed buyer page"] and "gs-star" not in _st_nr["anonymous buyer page"]
      and all(_pre_intro_clean(d) for d in _pending_divs(_st_nr["active intros (pending cell)"]))
      and "gs-star" not in _st_nr["company page (demand tiles)"])
_st_s3.objs[lf.STANDING_KEY] = "not a dict"
lf._data_cache.pop(lf.STANDING_KEY, None)
_st_real_get = _st_s3.get_object
_st_s3.get_object = lambda Bucket, Key: (_ for _ in ()).throw(RuntimeError("s3 down")) if Key == lf.STANDING_KEY \
    else _st_real_get(Bucket=Bucket, Key=Key)
check("load error: every seller surface renders nothing",
      all("gs-star" not in h and "Client standing" not in h and "Prefers not" not in h
          for h in _st_tenant_pages().values()))
check("load error: desk JSON hides",
      json.loads(_st_get({"view": "standing_json", "pid": "2", "key": ADMIN_KEY})["body"]) == {"visible": False})
check("load error: scoreboard shows a banner and disables saving",
      "could not be loaded" in _st_get({"view": "standing", "key": ADMIN_KEY})["body"])
_st_s3.get_object = _st_real_get

# --- Admin preview on buyer pages
_st_put(_st_hidden)
check("admin buyer page: full card labeled hidden everywhere when the client is hidden",
      "Client standing (hidden everywhere)" in _st_get({"buyer": "2", "key": ADMIN_KEY, "view_as": TENANT_EMAIL})["body"])
_st_put(_ST_SECRET_CLIENTS)
check("admin buyer page (edit mode): labeled 'sellers see this' when not hidden and opted in",
      "Client standing (sellers see this)" in _st_get({"buyer": "2", "key": ADMIN_KEY, "view_as": TENANT_EMAIL,
                                                       "edit": "1"})["body"])
check("admin anonymized preview: full card shown too",
      "Client standing (sellers see this)" in _st_get({"buyer": "3", "key": ADMIN_KEY, "view_as": TENANT_EMAIL})["body"])


# --- Client consent: POST ?action=standing_share (admin key; desk calls it for the client)
def _st_share(body, method="POST"):
    return lf.lambda_handler({"requestContext": {"http": {"method": method}}, "rawPath": "/",
                              "queryStringParameters": {"action": "standing_share"},
                              "body": json.dumps(body), "cookies": []}, None)

_st_put({"2": {"notes": "keep", "terms_repair": 3, "visible": False}, "3": {"hidden": True}}, rev=40)
check("standing_share: no key -> 403", _st_share({"pid": "2", "share": True})["statusCode"] == 403)
check("standing_share: wrong key -> 403", _st_share({"key": "nope", "pid": "2", "share": True})["statusCode"] == 403)
check("standing_share: tenant cookie is not enough -> 403",
      lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                         "queryStringParameters": {"action": "standing_share"},
                         "body": json.dumps({"pid": "2", "share": True}),
                         "cookies": [tenant_cookie(TENANT_EMAIL)]}, None)["statusCode"] == 403)
check("standing_share: GET -> 405", _st_share({"key": ADMIN_KEY, "pid": "2", "share": True}, "GET")["statusCode"] == 405)
check("standing_share: non-numeric pid -> 400", _st_share({"key": ADMIN_KEY, "pid": "x2", "share": True})["statusCode"] == 400)
check("standing_share: share not bool -> 400", _st_share({"key": ADMIN_KEY, "pid": "2", "share": "yes"})["statusCode"] == 400)
check("standing_share: unknown pid -> 404", _st_share({"key": ADMIN_KEY, "pid": "424242", "share": True})["statusCode"] == 404)
check("standing_share: hidden client -> 409", _st_share({"key": ADMIN_KEY, "pid": "3", "share": True})["statusCode"] == 409
      and _st_share({"key": ADMIN_KEY, "pid": "3", "share": False})["statusCode"] == 409)
check("standing_share: refusals write nothing", _st_s3.objs[lf.STANDING_KEY]["rev"] == 40)
check("standing_share: sharing is off by default (opt-in, legacy visible=false = not hidden), never chose = no text",
      (lambda b: ">Client standing<" not in b and "prefers not to share" not in b.lower())(
          _st_get({"buyer": "2"}, [tenant_cookie(TENANT_EMAIL)])["body"]))
_st_s3.put_calls.clear()
_r = _st_share({"key": ADMIN_KEY, "pid": "2", "share": False})
check("standing_share: unchanged value (default not sharing) writes nothing", _r["statusCode"] == 200
      and not _st_s3.put_calls and _st_s3.objs[lf.STANDING_KEY]["rev"] == 40)
_r = _st_share({"key": ADMIN_KEY, "pid": "2", "share": True})
_st_obj = _st_s3.objs[lf.STANDING_KEY]
_st_c = _st_obj["clients"]["2"]
_st_sh = [h for h in _st_c["history"] if h["field"] == "share_with_sellers"]
check("standing_share: opt in -> 200, returns standing_json with share true",
      _r["statusCode"] == 200 and (lambda d: d["visible"] is True and d["share_with_sellers"] is True
                                   and "items" in d)(json.loads(_r["body"])))
check("standing_share: opt-in history entry with timestamp and reason",
      len(_st_sh) == 1 and _st_sh[0]["from"] is False and _st_sh[0]["to"] is True
      and _st_sh[0]["reason"] == "set by client on desk" and re.match(r"^\d{4}-\d{2}-\d{2}T", _st_sh[0]["at"]))
check("standing_share: toggles only that field, rev+1, legacy visible key dropped",
      _st_c["share_with_sellers"] is True and _st_c["hidden"] is False and "visible" not in _st_c
      and _st_c["notes"] == "keep" and _st_c["terms_repair"] == 3 and _st_obj["rev"] == 41
      and _st_obj["clients"]["3"]["share_with_sellers"] is False and _st_obj["clients"]["3"]["hidden"] is True)
lf._req_cache_reset()
check("standing_share: opt-in survives a reload (history is the record), seller card shows",
      lf.compute_client_standing(2)["share_with_sellers"] is True
      and ">Client standing<" in _st_get({"buyer": "2"}, [tenant_cookie(TENANT_EMAIL)])["body"])
_r = _st_share({"key": ADMIN_KEY, "pid": "2", "share": False})
_st_c = _st_s3.objs[lf.STANDING_KEY]["clients"]["2"]
_st_sh = [h for h in _st_c["history"] if h["field"] == "share_with_sellers"]
check("standing_share: opt back out -> second history entry, muted line shows again",
      _r["statusCode"] == 200 and json.loads(_r["body"])["share_with_sellers"] is False
      and [h["to"] for h in _st_sh] == [True, False]
      and "Client prefers not to share this information." in _st_get({"buyer": "2"}, [tenant_cookie(TENANT_EMAIL)])["body"])
_st_sb = _st_get({"view": "standing", "key": ADMIN_KEY})["body"]
_st_row2 = [x for x in _st_page_data(_st_sb)["rows"] if x["id"] == "2"][0]
check("scoreboard: read-only 'Shared with sellers' column shows the opt-out date",
      ">Shared<br>w/ sellers</th>" in _st_sb and _st_row2["share"] is False and _st_row2["share_at"] == _st_sh[-1]["at"]
      and "'Opted out'" not in _st_sb and "Opted out" in lf.STANDING_PAGE_JS and "Not shared" in lf.STANDING_PAGE_JS
      and "share_with_sellers" not in _st_row2["rec"] and _st_row2["rec"]["hidden"] is False)
_st_s3.put_calls.clear()
_r = _st_share({"key": ADMIN_KEY, "pid": "13", "share": True})
check("standing_share: no record (not hidden) -> record created with the opt-in",
      _r["statusCode"] == 200 and json.loads(_r["body"])["share_with_sellers"] is True
      and _st_s3.objs[lf.STANDING_KEY]["clients"]["13"]["share_with_sellers"] is True
      and _st_s3.objs[lf.STANDING_KEY]["clients"]["13"]["hidden"] is False)

# --- Admin share changes (with client permission): latest change wins, actor recorded
_st_put({"2": {}, "3": {"hidden": True}}, rev=50)
_r = _st_share({"key": ADMIN_KEY, "pid": "2", "share": True, "actor": "nobody"})
check("standing_share: unknown actor -> 400, nothing written", _r["statusCode"] == 400
      and _st_s3.objs[lf.STANDING_KEY]["rev"] == 50)
check("standing_share: hidden blocks an admin change too (409)",
      _st_share({"key": ADMIN_KEY, "pid": "3", "share": True, "actor": "admin"})["statusCode"] == 409)
_r = _st_share({"key": ADMIN_KEY, "pid": "2", "share": True, "actor": "admin"})
lf._req_cache_reset()
_st_sh = [h for h in _st_s3.objs[lf.STANDING_KEY]["clients"]["2"]["history"] if h["field"] == "share_with_sellers"]
check("admin share change takes effect (seller card shows) and records the actor",
      _r["statusCode"] == 200 and json.loads(_r["body"])["share_with_sellers"] is True
      and lf.compute_client_standing(2)["share_with_sellers"] is True
      and _st_sh[-1]["actor"] == "admin (client permission)" and _st_sh[-1]["reason"] == "set by admin with client permission"
      and ">Client standing<" in _st_get({"buyer": "2"}, [tenant_cookie(TENANT_EMAIL)])["body"])
_r = _st_share({"key": ADMIN_KEY, "pid": "2", "share": False})
lf._req_cache_reset()
_st_sh = [h for h in _st_s3.objs[lf.STANDING_KEY]["clients"]["2"]["history"] if h["field"] == "share_with_sellers"]
check("client change after an admin change wins; client actor recorded",
      lf.compute_client_standing(2)["share_with_sellers"] is False
      and [h["actor"] for h in _st_sh] == ["admin (client permission)", "client"])
_r = _st_share({"key": ADMIN_KEY, "pid": "2", "share": True, "actor": "admin"})
lf._req_cache_reset()
check("admin change after a client change wins", lf.compute_client_standing(2)["share_with_sellers"] is True)
check("latest change wins from stored history regardless of actor",
      _st_cs(2, {"2": {"history": [
          {"at": "2026-09-01T00:00:00Z", "field": "share_with_sellers", "from": False, "to": True,
           "reason": "set by client on desk", "actor": "client"},
          {"at": "2026-09-02T00:00:00Z", "field": "share_with_sellers", "from": True, "to": False,
           "reason": "set by admin with client permission", "actor": "admin (client permission)"}]}})
      ["share_with_sellers"] is False)
_st_rev = _st_s3.objs[lf.STANDING_KEY]["rev"]
_r = _st_post({"key": ADMIN_KEY, "rev": _st_rev, "clients": {"3": _st_row(hidden=True, share_with_sellers=True)}})
check("save_standing: share change on a hidden client -> 409, nothing written",
      _r["statusCode"] == 409 and _st_s3.objs[lf.STANDING_KEY]["rev"] == _st_rev)
_r = _st_post({"key": ADMIN_KEY, "rev": _st_rev, "clients": {"2": _st_row(share_with_sellers="yes")}})
check("save_standing: non-bool share -> 400", _r["statusCode"] == 400)
_r = _st_post({"key": ADMIN_KEY, "rev": _st_rev, "clients": {"2": _st_row(share_with_sellers=False)}})
lf._req_cache_reset()
check("save_standing: admin share change saved through the same path (actor admin, takes effect)",
      _r["statusCode"] == 200 and lf.compute_client_standing(2)["share_with_sellers"] is False
      and _st_s3.objs[lf.STANDING_KEY]["clients"]["2"]["history"][-1]["actor"] == "admin (client permission)")
check("scoreboard: share is an editable checkbox posted with Save",
      'data-act="share"' in lf.STANDING_PAGE_JS and "share: 1" in lf.STANDING_PAGE_JS
      and "clients[r.id].share_with_sellers" in lf.STANDING_PAGE_JS)

# --- Admin form overrides + desk admin editor (?view/action=standing_client)
def _st_client_get(pid, key=ADMIN_KEY, cookies=None):
    q = {"view": "standing_client", "pid": str(pid)}
    if key is not None:
        q["key"] = key
    return _st_get(q, cookies)


def _st_client_post(body, method="POST"):
    return lf.lambda_handler({"requestContext": {"http": {"method": method}}, "rawPath": "/",
                              "queryStringParameters": {"action": "standing_client"},
                              "body": json.dumps(body), "cookies": []}, None)

_st_put({"2": {"notes": "keep"}}, rev=60)
check("standing_client: GET without key -> 403", _st_client_get(2, key=None)["statusCode"] == 403)
check("standing_client: GET wrong key -> 403", _st_client_get(2, key="nope")["statusCode"] == 403)
check("standing_client: tenant cookie is not enough -> 403",
      _st_client_get(2, key=None, cookies=[tenant_cookie(TENANT_EMAIL)])["statusCode"] == 403)
check("standing_client: POST without key -> 403", _st_client_post({"pid": "2", "rev": 60, "fields": {"notes": "x"}})["statusCode"] == 403)
check("standing_client: GET on the action -> 405", _st_get({"action": "standing_client", "key": ADMIN_KEY})["statusCode"] == 405)
check("standing_client: bad / unknown pid -> 400 / 404",
      _st_client_get("x2")["statusCode"] == 400 and _st_client_get(424242)["statusCode"] == 404)
_r = _st_client_get(2)
_d = json.loads(_r["body"])
check("standing_client: GET returns desk JSON + admin-only fields incl. rev and override defaults",
      _r["statusCode"] == 200 and _d["standing"]["visible"] is True and _d["admin"]["rev"] == 60
      and _d["admin"]["notes"] == "keep" and _d["admin"]["qualification_override"] is None
      and _d["admin"]["id_forms_override_note"] == "Please resubmit \u2014 an update is needed"
      and _d["admin"]["id_forms_override_reason"] == "" and _d["admin"]["pipeline_qualification_done"] is True)
lf._req_cache_reset()
_st_alice = lf.compute_client_standing(2)
check("override fixture: Alice is Pipeline-done on both forms, gold star",
      _st_alice["qualification_done"] and _st_alice["id_forms_done"] and lf.standing_star(2) == "gold")

for _lbl, _fields in (("repair 7", {"terms_repair": 7}), ("hidden not bool", {"hidden": "yes"}),
                      ("bad tier floor", {"tier_floor": "diamond"}), ("notes too long", {"notes": "x" * 2001}),
                      ("bad override value", {"qualification_override": "maybe"}),
                      ("reason too long", {"id_forms_override_reason": "x" * 501}),
                      ("note not text", {"id_forms_override_note": 5}),
                      ("share not bool", {"share_with_sellers": "yes"}), ("unknown field", {"referrals": []}),
                      ("empty fields", {})):
    _r = _st_client_post({"key": ADMIN_KEY, "pid": "2", "rev": 60, "fields": _fields})
    check(f"standing_client: {_lbl} -> 400, nothing written",
          _r["statusCode"] == 400 and _st_s3.objs[lf.STANDING_KEY]["rev"] == 60)
check("standing_client: stale rev -> 409 with the reload message",
      (lambda r: r["statusCode"] == 409 and json.loads(r["body"])["error"] == lf.STANDING_CONFLICT_MSG)(
          _st_client_post({"key": ADMIN_KEY, "pid": "2", "rev": 59, "fields": {"notes": "x"}})))

_st_fields = {"hidden": False, "respond_repair": 1, "terms_repair": 2, "payments_repair": 3, "tier_floor": "gold",
              "notes": "Desk note", "share_with_sellers": True}
_r = _st_client_post({"key": ADMIN_KEY, "pid": "2", "rev": 60, "fields": _st_fields})
_d = json.loads(_r["body"])
_st_c2 = _st_s3.objs[lf.STANDING_KEY]["clients"]["2"]
_st_hist = {h["field"]: h for h in _st_c2["history"]}
check("standing_client: each field saves through the shared path (rev+1, values stored)",
      _r["statusCode"] == 200 and _st_s3.objs[lf.STANDING_KEY]["rev"] == 61 and _d["admin"]["rev"] == 61
      and all(_st_c2[k] == v for k, v in _st_fields.items()))
check("standing_client: one history entry per changed field, actor admin",
      all(_st_hist[k]["actor"] in ("admin", "admin (client permission)") for k in _st_fields if k != "hidden")
      and _st_hist["notes"]["from"] == "keep" and _st_hist["notes"]["to"] == "Desk note"
      and _st_hist["notes"]["actor"] == "admin" and _st_hist["share_with_sellers"]["actor"] == "admin (client permission)"
      and "hidden" not in _st_hist)
check("standing_client: response carries the recomputed desk JSON (yellow, gold floor)",
      _d["standing"]["tier"] == "gold" and _d["standing"]["good_standing"] is False)
check("standing_client: untouched stored fields kept (referrals/trade edits)",
      _st_c2["referrals"] == [] and _st_c2["trade_edits"] == {})

# Overrides flip Pipeline-done forms to not done and recompute everything
_st_put({"2": {}, "13": {}}, rev=70)
lf._req_cache_reset()
check("override fixture: Tia good standing, green star before the override",
      lf.compute_client_standing(13)["good_standing"] and lf.standing_star(13) == "green")
_r = _st_client_post({"key": ADMIN_KEY, "pid": "13", "rev": 70, "fields": {
    "qualification_override": "needs_update", "qualification_override_note": "Please re-sign the IQF",
    "qualification_override_reason": "ZZPRIVATEREASON expired accreditation"}})
_d = json.loads(_r["body"])
lf._req_cache_reset()
_cs13 = lf.compute_client_standing(13)
_q13 = [i for i in _d["standing"]["items"] if i["key"] == "qualification"][0]
check("override: Pipeline-done IQF becomes not done, good standing drops",
      _r["statusCode"] == 200 and _cs13["qualification_done"] is False and _cs13["pipeline_qualification_done"] is True
      and _cs13["good_standing"] is False and _d["standing"]["good_standing"] is False)
check("override: desk item shows the client-facing note, flagged as an override",
      _q13["done"] is False and _q13["note"] == "Please re-sign the IQF" and _q13.get("override") is True)
check("override: history records the override fields with actor admin",
      {h["field"] for h in _st_s3.objs[lf.STANDING_KEY]["clients"]["13"]["history"] if h.get("actor") == "admin"}
      >= {"qualification_override", "qualification_override_note", "qualification_override_reason"})
_st_put({"2": {}, "13": {"referrals": [{"person_id": "5"}], "qualification_override": "needs_update"}}, rev=71)
lf._req_cache_reset()
check("override: a confirmed referral no longer earns Preferred (not in good standing)",
      lf.compute_client_standing(13)["tier"] is None
      and _st_cs(13, {"13": {"referrals": [{"person_id": "5"}]}})["tier"] == "preferred")
_st_put({"2": {"id_forms_override": "needs_update", "share_with_sellers": True,
               "id_forms_override_reason": "ZZPRIVATEREASON",
               "history": [dict(_ST_OPTIN[0])] if _ST_OPTIN else []}}, rev=72)
lf._req_cache_reset()
check("override: CEF override turns Alice's gold star green (onboarding no longer complete)",
      lf.standing_star(2) == "green" and lf.compute_client_standing(2)["id_forms_done"] is False)
_st_idf = [i for i in json.loads(_st_get({"view": "standing_json", "pid": "2", "key": ADMIN_KEY})["body"])["items"]
           if i["key"] == "id_forms"][0]
check("override: CEF item carries the default note and the engagement form link",
      _st_idf["done"] is False and _st_idf["note"] == "Please resubmit \u2014 an update is needed"
      and _st_idf["form_url"] == lf.CEF_FORM_URL)
_st_np2 = _st_tenant_pages()
check("override: seller-facing card ticks recompute (ID forms item open)",
      ">Client standing<" in _st_np2["disclosed buyer page"] and
      _st_np2["disclosed buyer page"].split(">Client standing<")[1].split("</ul>")[0].count("border:2px solid #b8bcc4") == 1)
_st_all = (json.dumps(json.loads(_st_get({"view": "standing_json", "pid": "2", "key": ADMIN_KEY})["body"]))
           + json.dumps(json.loads(_st_get({"view": "standing_json", "pid": "13", "key": ADMIN_KEY})["body"]))
           + "".join(_st_np2.values()))
check("override reason never appears in desk JSON or seller output", "ZZPRIVATEREASON" not in _st_all)
_st_q13_off = [i for i in json.loads(_st_get({"view": "standing_json", "pid": "13", "key": ADMIN_KEY})["body"])["items"]
              if i["key"] == "qualification"]
_st_put({"2": {}, "13": {"qualification_override": "needs_update"}}, rev=74)
lf._req_cache_reset()
_st_q13_on = [i for i in json.loads(_st_get({"view": "standing_json", "pid": "13", "key": ADMIN_KEY})["body"])["items"]
              if i["key"] == "qualification"][0]
check("override: IQF note links IQF_FORM_URL only while the override is on",
      lf.IQF_FORM_URL == "https://www.rainmakersecurities.com/investor-qualification-form-for-natural-persons"
      and _st_q13_on.get("override") is True and _st_q13_on.get("form_url") == lf.IQF_FORM_URL
      and all(i.get("form_url") != lf.IQF_FORM_URL for i in _st_q13_off)
      and lf.IQF_FORM_URL not in _st_idf.get("form_url", ""))
_st_put({"2": {}, "13": {"qualification_override": "needs_update", "qualification_override_reason": "r"}}, rev=73)
_r = _st_client_post({"key": ADMIN_KEY, "pid": "13", "rev": 73, "fields": {"qualification_override": None}})
lf._req_cache_reset()
check("clearing the override restores Pipeline (done again, good standing back)",
      _r["statusCode"] == 200 and lf.compute_client_standing(13)["qualification_done"] is True
      and lf.compute_client_standing(13)["good_standing"] is True
      and _st_s3.objs[lf.STANDING_KEY]["clients"]["13"]["qualification_override"] is None)
_st_rev = _st_s3.objs[lf.STANDING_KEY]["rev"]
_r = _st_post({"key": ADMIN_KEY, "rev": _st_rev, "clients": {"13": _st_row(notes="scoreboard save")}})
check("scoreboard save without override keys keeps the stored override values",
      _r["statusCode"] == 200 and _st_s3.objs[lf.STANDING_KEY]["clients"]["13"]["qualification_override_reason"] == "r")
_st_put({"3": {"hidden": True}}, rev=80)
check("standing_client: hidden blocks a share change (409)",
      _st_client_post({"key": ADMIN_KEY, "pid": "3", "rev": 80, "fields": {"share_with_sellers": True}})["statusCode"] == 409)
_st_put({"13": {"id_forms_override": "needs_update"}}, rev=81)
_st_sb = _st_get({"view": "standing", "key": ADMIN_KEY, "pid": "13"})["body"]
_st_r13 = [x for x in _st_page_data(_st_sb)["rows"] if x["id"] == "13"][0]
check("scoreboard: deep link pid passed to the page, row shows the override state",
      _st_page_data(_st_sb)["focus_pid"] == "13" and _st_r13["overrides"]["id_forms"] == "needs_update"
      and "Needs update (override)" in lf.STANDING_PAGE_JS and "st-focus" in lf.STANDING_PAGE_JS
      and "id_forms_override_reason" not in json.dumps(_st_r13))
check("scoreboard: non-numeric pid ignored", _st_page_data(_st_get({"view": "standing", "key": ADMIN_KEY,
                                                                   "pid": "<x>"})["body"])["focus_pid"] == "")

# Scoreboard cell renderers (rep / tierHtml) run in node against stub data
def _st_js_fn(name):
    src = lf.STANDING_PAGE_JS
    start = src.index("  function " + name + "(")
    return src[start:src.index("\n  function ", start + 1)]
_st_js = ("var D={repair_max:6,tier_labels:{preferred:'Preferred',gold:'Gold',platinum:'Platinum'},"
          "discounts:{preferred:10,gold:15,platinum:20}};var ST={};"
          "function esc(s){return String(s);}function cur(r){return {rec:r.rec};}function standing(r){return ST[r.id];}"
          + "\n" + _st_js_fn("rep") + "\n" + _st_js_fn("tierHtml") + "\n" +
          "ST.a={good:true,tier:null};ST.b={good:false,tier:null};ST.c={good:true,tier:'gold'};ST.d={good:false,tier:'gold'};"
          "var R={rep0:rep({rec:{terms_repair:0}},'terms_repair'),rep2:rep({rec:{terms_repair:2}},'terms_repair'),"
          "a:tierHtml({id:'a'}),b:tierHtml({id:'b'}),c:tierHtml({id:'c'}),d:tierHtml({id:'d'})};"
          "process.stdout.write(JSON.stringify(R));")
import subprocess
_st_jr = json.loads(subprocess.run(["node", "-e", _st_js], capture_output=True, text=True, check=True).stdout)
check("scoreboard: ✓ item shows only the ✓ and Missed (no Cleared)",
      "✓" in _st_jr["rep0"] and ">Missed<" in _st_jr["rep0"] and "Cleared" not in _st_jr["rep0"]
      and "to go" not in _st_jr["rep0"])
check("scoreboard: repair count shows N to go, Missed and Cleared",
      "2 to go" in _st_jr["rep2"] and ">Missed<" in _st_jr["rep2"] and 'data-act="clear"' in _st_jr["rep2"]
      and ">Cleared<" in _st_jr["rep2"] and "✓" not in _st_jr["rep2"])
check("scoreboard: 'no referral yet' only for good standing with no tier",
      _st_jr["a"].startswith("—") and "no referral yet" in _st_jr["a"]
      and "no referral yet" not in _st_jr["b"] + _st_jr["c"] + _st_jr["d"]
      and "not in good standing" in _st_jr["b"] and "not in good standing" in _st_jr["d"]
      and _st_jr["c"] == "Gold · 15%")

# CEF / IQF marks: red ✗ (raw Pipeline status tooltip) when applicable and not done
_st_fm = ("function esc(s){return String(s);}\n" + _st_js_fn("formMark") + "\n"
          "process.stdout.write(JSON.stringify({"
          "done:formMark({},'qualification',true,'IQF','Yes'),"
          "pend:formMark({},'qualification',false,'IQF','Pending'),"
          "no:formMark({},'id_forms',false,'CEF','No'),"
          "blank:formMark({},'id_forms',false,'CEF',''),"
          "ov:formMark({overrides:{qualification:'needs_update'}},'qualification',false,'IQF','Yes')}));")
_st_fmr = json.loads(subprocess.run(["node", "-e", _st_fm], capture_output=True, text=True, check=True).stdout)
check("scoreboard: applicable-not-done CEF/IQF shows a red ✗ with the raw Pipeline status tooltip",
      _st_fmr["pend"] == 'st-no" title="Pipeline IQF status: Pending">✗'
      and _st_fmr["no"] == 'st-no" title="Pipeline CEF status: No">✗'
      and _st_fmr["blank"] == 'st-no" title="Pipeline CEF status: Blank">✗'
      and ".st-no { color: #B42318;" in lf.STANDING_PAGE_HTML)
check("scoreboard: done keeps ✓; override wins over the ✗; n/a and 'Needs update (override)' unchanged",
      _st_fmr["done"] == 'st-yes">✓' and "✗" not in _st_fmr["ov"] and "○" not in lf.STANDING_PAGE_JS
      and "Needs update (override)" in lf.STANDING_PAGE_JS and '<span class="st-muted">n/a</span>' in lf.STANDING_PAGE_JS)
check("scoreboard: raw form status labels from Pipeline option ids",
      lf._standing_form_status({"custom_fields": {lf.IQF_FIELD: 6496842}}, lf.IQF_FIELD, lf.IQF_STATUS_LABELS) == "Pending"
      and lf._standing_form_status({"custom_fields": {lf.IQF_FIELD: [6496841]}}, lf.IQF_FIELD, lf.IQF_STATUS_LABELS) == "No"
      and lf._standing_form_status({"custom_fields": {}}, lf.IQF_FIELD, lf.IQF_STATUS_LABELS) == "Blank"
      and lf._standing_form_status({"custom_fields": {lf.CEF_FIELD: 6600514}}, lf.CEF_FIELD, lf.CEF_LABELS) == "Pending"
      and lf._standing_form_status({"custom_fields": {lf.CEF_FIELD: 6600513}}, lf.CEF_FIELD, lf.CEF_LABELS) == "No")
_st_rows_fm = _st_page_data(_st_get({"view": "standing", "key": ADMIN_KEY})["body"])["rows"]
check("scoreboard: rows carry qual_status / id_forms_status alongside unchanged qual / id_forms",
      _st_rows_fm and all(isinstance(x.get("qual_status"), str) and isinstance(x.get("id_forms_status"), str)
                          and isinstance(x.get("qual"), bool) and isinstance(x.get("id_forms"), bool) for x in _st_rows_fm))
_st_sbh = _st_get({"view": "standing", "key": ADMIN_KEY})["body"]
check("scoreboard: Notes header reads Private notes (two lines)",
      "<th>Private<br>notes</th>" in _st_sbh and "<th>Notes</th>" not in _st_sbh)

# Sellers on the scoreboard: Sell-deal-only and Sell-Interest-only people, de-duplicated, blocklist skipped
_sr_saved = (FakeBoto3.S3, FakeBoto3.TABLE, FakeBoto3.SES, set(lf.TENANT_BLOCKLIST))
_sr_people = {"people": _st_people["people"] + [
    {"id": 25, "full_name": "Stan Sellonly", "email": "stan@stanco.com", "custom_fields": {}},
    {"id": 26, "full_name": "Ida Interestonly", "email": "ida@idaco.com",
     "custom_fields": {lf.SELL_INTEREST_FIELD: [7300001]}},
    {"id": 27, "full_name": "Bart Blocked", "email": "bart@bartco.com",
     "custom_fields": {lf.SELL_INTEREST_FIELD: [7300001]}},
    {"id": 28, "full_name": "Ned Noone", "email": "ned@nedco.com", "custom_fields": {lf.SELL_INTEREST_FIELD: []}},
]}
_sr_deals = _st_deals + [
    {"id": 970, "name": "Stan Sell", "company": {"name": "Stan Target"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(), "people": [{"id": 25}], "updated_at": "2026-08-01T00:00:00Z"},
    {"id": 971, "name": "Stan Sell 2", "company": {"name": "Stan Target 2"}, "deal_stage": {"id": lf.STAGE_FIRM},
     "custom_fields": cf_sell(), "people": [{"id": 25}], "updated_at": "2026-08-01T00:00:00Z"},
]
use_fixture({lf.PEOPLE_KEY: _sr_people,
             lf.INTEREST_KEY: {"buy": {"Gamma Co": [3, 10], "Other": [999], "Delta Co": [17, 24]}},
             lf.DEALS_KEY: {"deals": _sr_deals}, lf.STANDING_KEY: dict(_st_s3.objs[lf.STANDING_KEY])})
lf.TENANT_BLOCKLIST = set(lf.TENANT_BLOCKLIST) | {"bart@bartco.com"}
_sr_rows = _st_page_data(_st_get({"view": "standing", "key": ADMIN_KEY})["body"])["rows"]
_sr_ids = [r["id"] for r in _sr_rows]
_sr_roles = {r["id"]: r["roles"] for r in _sr_rows}
FakeBoto3.S3, FakeBoto3.TABLE, FakeBoto3.SES, lf.TENANT_BLOCKLIST = _sr_saved
reset_caches()
lf._req_cache_reset()
check("scoreboard sellers: seller-only person from a non-won Sell deal appears (role Seller)",
      "25" in _sr_ids and _sr_roles["25"] == {"seller": True, "buyer": False})
check("scoreboard sellers: Sell-Interest-only people appear",
      "26" in _sr_ids and "16" in _sr_ids and _sr_roles["26"] == {"seller": True, "buyer": False})
check("scoreboard sellers: no duplicate rows (Stan on two Sell deals, Sella on Sell + Buy deals)",
      len(_sr_ids) == len(set(_sr_ids)) and _sr_ids.count("25") == 1 and _sr_ids.count("1") == 1)
check("scoreboard sellers: TENANT_BLOCKLIST and empty Sell Interest skipped",
      "27" not in _sr_ids and "28" not in _sr_ids)

# Role filter (Buyers and sellers / Buyers / Sellers) drives filtered() and the "N of M people" count
_st_rf = ("var focusOnly=false,focusPid='';var SEL={'st-q':'','st-tier':'','st-bad':false,'st-vis':'','st-sort':'name','st-role':''};"
          "var document={getElementById:function(id){return {value:SEL[id],checked:SEL[id]};}};"
          "function standing(r){return {tier:null,good:true};}function cur(r){return {rec:{hidden:false}};}\n"
          + _st_js_fn("filtered") + "\n" + _st_js_fn("roleOf") + "\n" +
          "var rows=" + json.dumps(_sr_rows) + ";var out={};"
          "['','buyer','seller'].forEach(function(v){SEL['st-role']=v;out[v||'all']=filtered().map(function(r){return r.id;});});"
          "process.stdout.write(JSON.stringify(out));")
_st_rfr = json.loads(subprocess.run(["node", "-e", _st_rf], capture_output=True, text=True, check=True).stdout)
_sr_b = sorted(i for i, ro in _sr_roles.items() if ro["buyer"])
_sr_s = sorted(i for i, ro in _sr_roles.items() if ro["seller"])
check("role filter: default shows everyone; Buyers / Sellers match the row roles; Buyer + seller in both",
      len(_st_rfr["all"]) == len(_sr_rows) and sorted(_st_rfr["buyer"]) == _sr_b and sorted(_st_rfr["seller"]) == _sr_s
      and "1" in _st_rfr["buyer"] and "1" in _st_rfr["seller"] and "25" not in _st_rfr["buyer"]
      and "3" not in _st_rfr["seller"] and 0 < len(_st_rfr["seller"]) < len(_sr_rows))
_st_sbh2 = _st_get({"view": "standing", "key": ADMIN_KEY})["body"]
check("role filter: select next to the tier filter, default 'Buyers and sellers'; count uses the filtered list",
      '<select id="st-role"><option value="">Buyers and sellers</option><option value="buyer">Buyers</option>' in _st_sbh2
      and _st_sbh2.index('id="st-tier"') < _st_sbh2.index('id="st-role"') < _st_sbh2.index('id="st-vis"')
      and "list.length + ' of ' + rows.length + ' people" in lf.STANDING_PAGE_JS
      and "'st-role'" in lf.STANDING_PAGE_JS)

# --- Desk JSON
def _st_json(pid):
    r = _st_get({"view": "standing_json", "pid": str(pid), "key": ADMIN_KEY})
    return r, json.loads(r["body"])

_st_put(_st_hidden)
_r, _d = _st_json(2)
check("standing_json: hidden -> visible false only",
      _d == {"visible": False} and _r["headers"]["Cache-Control"] == "private, no-store")
_st_put(_ST_SECRET_CLIENTS)
check("standing_json: unknown pid -> visible false", _st_json(424242)[1] == {"visible": False})
check("standing_json: blank pid -> visible false", _st_json("")[1] == {"visible": False})
check("standing_json: record-less person -> own card (not hidden), share false",
      (lambda d: d["visible"] is True and d["share_with_sellers"] is False)(_st_json(13)[1]))
_r, _d = _st_json(2)
check("standing_json: floor platinum without good standing", _d["visible"] and _d["tier"] == "platinum"
      and _d["tier_label"] == "Platinum" and _d["discount_pct"] == 20 and _d["good_standing"] is False
      and _d["tiers_url"] == "https://desk.graciagroup.com/?view=commission-tiers")
check("standing_json: buyer + seller -> all five items, then referral + trades",
      [i["label"] for i in _d["items"]] == [lbl for _, lbl in lf.STANDING_ITEMS]
      + ["Introduced a new client who completed onboarding with Rainmaker", "Completed trades"])
check("standing_json: terms note keyed to the number",
      _d["items"][2] == {"key": "terms", "label": "Honors agreed terms through closing", "done": False,
                         "note": "Complete your next 3 trades on the agreed terms."})
check("standing_json: referral note '1 confirmed'",
      _d["items"][5] == {"key": "referral", "label": lf.STANDING_REFERRAL_LABEL, "done": True, "note": "1 confirmed"})
check("standing_json: every item carries its key, in order",
      [i["key"] for i in _d["items"]] == ["id_forms", "qualification", "terms", "payments", "respond", "referral", "trades"])
check("standing_json: trades include edited size and manual trade (4 trades)",
      _d["items"][6] == {"key": "trades", "label": "Completed trades", "done": True, "note": "4 trades · $10.1M",
                         "volume_usd": _d["items"][6].get("volume_usd")}
      and isinstance(_d["items"][6].get("volume_usd"), int) and 10_050_000 <= _d["items"][6]["volume_usd"] < 10_150_000)
check("standing_json: no internal fields (history/notes/manual labels/repairs)",
      "ZZSECRETREASON" not in _r["body"] and "ZZINTERNALNOTE" not in _r["body"] and "ZZMANUALTRADE" not in _r["body"]
      and "repair" not in _r["body"] and "history" not in _r["body"] and "Rita" not in _r["body"])
_r, _d = _st_json(3)
_st_lbl = {i["label"]: i for i in _d["items"]}
check("standing_json: buyer -> engagement form item omitted (not applicable)",
      "Identity and compliance forms complete" not in _st_lbl and len(_d["items"]) == 6)
check("standing_json: qualification open note",
      _st_lbl["Investor qualification on file"] == {"key": "qualification", "label": "Investor qualification on file", "done": False,
                                                     "note": "Rainmaker's qualification form is still needed."})
check("standing_json: respond note plural",
      _st_lbl["Responds promptly after an introduction"]["note"]
      == "Reply within 3 business days on your next 2 introductions.")
_st_put(dict(_ST_SECRET_CLIENTS, **{"15": {}}))
_st_sid = _st_json(15)[1]
check("standing_json: seller -> ID forms open note + form_url; 'Investor qualification' done 'Not needed for sellers'",
      _st_sid["items"][0] == {"key": "id_forms", "label": "Identity and compliance forms complete", "done": False,
                              "note": "Rainmaker's engagement form is still needed.", "form_url": lf.CEF_FORM_URL}
      and _st_sid["items"][1] == {"key": "qualification", "label": "Investor qualification", "done": True,
                                  "note": "Not needed for sellers"}
      and [i["key"] for i in _st_sid["items"]] == ["id_forms", "qualification", "terms", "payments", "respond",
                                                   "referral", "trades"])
_st_put(_ST_SECRET_CLIENTS)
check("standing_json: Bob's floor gold applies without good standing", _d["tier"] == "gold" and _d["discount_pct"] == 15)
_st_put({"2": {"payments_repair": 1, "terms_repair": 1, "respond_repair": 1,
               "referrals": [{"person_id": "5", "confirmed_unrelated": True}, {"person_id": "7", "confirmed_unrelated": True}]},
         "12": {"referrals": [{"person_id": "7", "confirmed_unrelated": True}]},
         "13": {}})
_d = _st_json(2)[1]
check("standing_json: count 1 drops the number; Pipeline trades/volume note",
      _d["items"][3]["note"] == "Meet the payment deadlines on your next trade."
      and _d["items"][2]["note"] == "Complete your next trade on the agreed terms."
      and _d["items"][4]["note"] == "Reply within 3 business days on your next introduction."
      and _d["items"][6]["note"] == "3 trades · $4.2M" and _d["tier"] is None)
check("standing_json: referral note '1 confirmed, 1 pending onboarding'",
      _d["items"][5] == {"key": "referral", "label": lf.STANDING_REFERRAL_LABEL, "done": True,
                         "note": "1 confirmed, 1 pending onboarding"})
check("standing_json: referral note '1 pending onboarding' only",
      _st_json(12)[1]["items"][5] == {"key": "referral", "label": lf.STANDING_REFERRAL_LABEL, "done": False,
                                      "note": "1 pending onboarding"})
check("standing_json: Julio gets credit for all 4 won deals",
      _st_json(12)[1]["items"][6]["note"] == "4 trades · $8.6M")
check("standing_json: no referrals -> done false and no note; no trades",
      _st_json(13)[1]["items"][4] == {"key": "referral", "label": lf.STANDING_REFERRAL_LABEL, "done": False}
      and _st_json(13)[1]["items"][5]["note"] == "0 trades · $0.0M")
_st_s3.objs.pop(lf.STANDING_KEY, None)
lf._data_cache.pop(lf.STANDING_KEY, None)
check("standing_json: missing file -> defaults (own card shows, not shared)",
      (lambda d: d["visible"] is True and d["share_with_sellers"] is False)(_st_json(2)[1]))

# --- Roles: which onboarding forms apply
lf._req_cache_reset()
check("roles: Sell deal only -> seller", lf._standing_roles(15) == {"seller": True, "buyer": False})
check("roles: Sell Interest (custom_label_3759156) only -> seller", lf._standing_roles(16) == {"seller": True, "buyer": False})
check("roles: Buy Interest only -> buyer", lf._standing_roles(17) == {"seller": False, "buyer": True})
check("roles: Buy deal only -> buyer", lf._standing_roles(3) == {"seller": False, "buyer": True})
check("roles: IQF Unnecessary -> seller-only even with a Buy Interest",
      lf._standing_roles(24) == {"seller": True, "buyer": False} and 24 in [int(x) for x in lf._standing_interest_buy_ids()])
check("roles: IQF Unnecessary -> seller-only even on Buy deals",
      lf._standing_roles(3, dict(_st_people["people"][2], custom_fields={lf.IQF_FIELD: [6596073]}))
      == {"seller": True, "buyer": False})
check("roles: nothing found -> buyer (default)", lf._standing_roles(13) == {"seller": False, "buyer": True})
check("roles: Sell + Buy deals -> both", lf._standing_roles(1) == {"seller": True, "buyer": True}
      and lf._standing_roles(12) == {"seller": True, "buyer": True})
check("slim: Sell Interest field kept in the slim index", lf.SELL_INTEREST_FIELD in lf.PEOPLE_SLIM_CUSTOM_FIELDS)
_st_put({"16": {"history": list(_ST_OPTIN)}, "17": {"history": list(_ST_OPTIN)}})
_cs = lf.compute_client_standing(16)
check("not applicable: seller with engagement form only is in good standing (IQF not required)",
      _cs["good_standing"] and [i["key"] for i in _cs["items"]] == ["id_forms", "terms", "payments", "respond"])
check("not applicable: buyer with IQF only is in good standing (engagement form not required)",
      lf.compute_client_standing(17)["good_standing"])
check("not applicable: seller with engagement form only, clean, no trade -> green star",
      lf.standing_star(16) == "green" and 'title="Ready to transact"' in lf._standing_star_for(16))
_st_card = lf._standing_card_html(lf._standing_seller_items(16))
check("not applicable: seller card omits the qualification item",
      "Identity and compliance forms complete" in _st_card and "Investor qualification on file" not in _st_card)
check("standing_json: seller-only -> 'Investor qualification' done 'Not needed for sellers', after ID forms",
      (lambda it: [i["label"] for i in it][:2] == ["Identity and compliance forms complete", "Investor qualification"]
       and it[1] == {"key": "qualification", "label": "Investor qualification", "done": True,
                     "note": "Not needed for sellers"})(_st_json(16)[1]["items"]))
check("standing_json: buyer-only -> engagement form omitted, qualification wording unchanged",
      "Identity and compliance forms complete" not in [i["label"] for i in _st_json(17)[1]["items"]]
      and "Investor qualification on file" in [i["label"] for i in _st_json(17)[1]["items"]]
      and "Not needed for sellers" not in json.dumps(_st_json(17)[1]))
check("standing_json: buyer + seller keeps 'Investor qualification on file' (no seller note)",
      (lambda d: "Investor qualification on file" in [i["label"] for i in d["items"]]
       and "Not needed for sellers" not in json.dumps(d))(_st_json(12)[1]))
check("standing_json: carries roles",
      _st_json(16)[1]["roles"] == {"seller": True, "buyer": False}
      and _st_json(17)[1]["roles"] == {"seller": False, "buyer": True}
      and _st_json(24)[1]["roles"] == {"seller": True, "buyer": False})
check("standing_json: IQF Unnecessary + Buy Interest -> seller items, qualification 'Not needed for sellers'",
      (lambda it: it[0]["label"] == "Identity and compliance forms complete" and it[0]["done"]
       and it[1]["label"] == "Investor qualification" and it[1]["note"] == "Not needed for sellers")(
          _st_json(24)[1]["items"]))
_st_s3.put_calls.clear()
_r = _st_share({"key": ADMIN_KEY, "pid": "24", "share": True})
check("standing_share: a seller-only client's choice is stored with the same mechanism",
      _r["statusCode"] == 200 and json.loads(_r["body"])["share_with_sellers"] is True
      and [h["to"] for h in _st_s3.objs[lf.STANDING_KEY]["clients"]["24"]["history"]
           if h["field"] == "share_with_sellers"] == [True])

# --- Slim index rebuilds when its field set changes (new custom_label)
_st_s3.last_modified[lf.PEOPLE_KEY] = datetime(2026, 9, 30, tzinfo=timezone.utc)
check("slim: rebuild_slim builds the slim file", lf._task_rebuild_slim()["rebuilt"] is True)
check("slim: rebuild_slim is a no-op when version and field set match", lf._task_rebuild_slim()["rebuilt"] is False)
_st_s3.objs[lf.PEOPLE_SLIM_KEY]["fields_schema"] = "old-field-set"
check("slim: rebuild_slim rebuilds when the field set changed", lf._task_rebuild_slim()["rebuilt"] is True
      and _st_s3.objs[lf.PEOPLE_SLIM_KEY]["fields_schema"] == lf._people_slim_schema())
_st_s3.last_modified.pop(lf.PEOPLE_KEY, None)
reset_caches()
lf.boto3 = FakeBoto3
FakeBoto3.S3 = _st_s3

# --- Slim index carries all three Pipeline email slots (deal gate / access queue)
check("slim: PEOPLE_SLIM_FIELDS has email, email2 and home_email",
      {"email", "email2", "home_email"} <= set(lf.PEOPLE_SLIM_FIELDS))
check("slim: schema fingerprint changed vs the old field set (next rebuild_slim rebuilds)",
      lf._people_slim_schema() != ",".join(sorted(set(lf.PEOPLE_SLIM_FIELDS) - {"email2", "home_email"}))
      + "|" + ",".join(sorted(lf.PEOPLE_SLIM_CUSTOM_FIELDS)))
check("slim: _slim_person keeps email2 / home_email",
      lf._slim_person({"id": 1, "email": "a@x.com", "email2": "b@x.com", "home_email": "c@y.com", "summary": "s"})
      == {"id": 1, "email": "a@x.com", "email2": "b@x.com", "home_email": "c@y.com"})
check("slim: Blockbook tenancy still reads only email + emails (no behaviour change)",
      lf._person_all_emails({"email": "a@x.com", "email2": "b@x.com", "home_email": "c@y.com"}) == ["a@x.com"])

# --- Manual referral editor: same-firm referrals are blocked
_st_put({}, rev=0)
_r = _st_post({"key": ADMIN_KEY, "rev": 0, "clients": {"2": _st_row(referrals=[{"person_id": "9", "confirmed_unrelated": True}])}})
check("referral editor: adding a same-domain person is refused with the reason",
      _r["statusCode"] == 400 and "same-firm" in json.loads(_r["body"])["error"])
_st_put({"2": {"referrals": [{"person_id": "9", "confirmed_unrelated": True}]}}, rev=3)
_r = _st_post({"key": ADMIN_KEY, "rev": 3, "clients": {"2": _st_row(notes="x", referrals=[{"person_id": "9", "confirmed_unrelated": True}])}})
check("referral editor: an already-stored same-firm referral does not block saving the row", _r["statusCode"] == 200)
check("referral editor: page blocks the Add button for same-firm people",
      "Can\\'t add: same company or email domain as the client" in lf.STANDING_PAGE_JS)

# --- Referral-suggestions import
_IMP_HEADER = "referred_person_id,referred_name,referred_company,referrer_person_id,referrer_name,referrer_email,kind,evidence"
_IMP_CSV = "﻿" + _IMP_HEADER + "\n" + "\n".join([
    '5,Rita Referred,Rita Fund,,Tia Tiers,TIA@tiaco.com,Reference,"Tia said ""great fit"", intro\'d by email"',
    '7,Nina Pending,,,Bertan İlbak,,Reference,Bertan introduced Nina',
    '8,Gus Gmail,,12,Wrong Name,,Reference,from Julio',
    '14,Nora Nolevel,,,sam same,,Reference,Sam sent her',
    '11,Sam Substantive,,,Nobody Here,,Reference,someone',
    '2,Alice Standing,Alpha Cap,,Dee Domain,,Reference,colleague',
    '13,Tia Tiers,,,Tia Tiers,tia@tiaco.com,Reference,self mention',
    '10,Ivy Interest,,,Rita Referred,,CC\'ed,cc on thread',
    '6,Ron Related,,,Nobody Two,,Reference,unknown',
])
_imp_rows, _imp_err = lf.parse_referral_suggestions_csv(_IMP_CSV)
check("import CSV: BOM, quotes, embedded commas/quotes and UTF-8 names parse",
      _imp_err is None and len(_imp_rows) == 9 and _imp_rows[1]["referrer_name"] == "Bertan İlbak"
      and _imp_rows[0]["evidence"] == 'Tia said "great fit", intro\'d by email' and _imp_rows[0]["referrer_email"] == "tia@tiaco.com"
      and _imp_rows[2]["referrer_person_id"] == "12" and _imp_rows[7]["kind"] == "cc" and _imp_rows[0]["kind"] == "reference")
check("import CSV: bad header rejected with the expected header in the message",
      (lambda r: r[0] is None and _IMP_HEADER in r[1])(lf.parse_referral_suggestions_csv("a,b,c\n1,2,3")))
check("import CSV: old header with same_firm_flag rejected",
      lf.parse_referral_suggestions_csv(_IMP_HEADER.replace("referrer_person_id", "same_firm_flag") + "\n")[0] is None)
check("import CSV: non-numeric referred_person_id rejects the whole paste",
      lf.parse_referral_suggestions_csv(_IMP_HEADER + "\nabc,x,,,y,,Reference,e")[0] is None)
check("import CSV: more than 1,000 rows rejected",
      lf.parse_referral_suggestions_csv(_IMP_HEADER + "\n" + "\n".join(f"{i},n,,,r,,Reference,e" for i in range(1, 1002)))[0] is None)


def _imp_post(action, body):
    return lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": {"action": action}, "body": json.dumps(body), "cookies": []}, None)


def _imp_view():
    r = _st_get({"view": "standing_import", "key": ADMIN_KEY})
    return r, json.loads(re.search(r"var IMPORT = (\{.*?\});</script>", r["body"]).group(1))

for _lbl, _q, _ck in (("no key", {"view": "standing_import"}, None), ("wrong key", {"view": "standing_import", "key": "x"}, None),
                      ("tenant", {"view": "standing_import"}, [tenant_cookie(TENANT_EMAIL)])):
    check(f"import gating: {_lbl} -> 403", _st_get(_q, _ck)["statusCode"] == 403)
check("import gating: load without key -> 403", _imp_post("standing_import_load", {"rev": 0, "csv": _IMP_CSV})["statusCode"] == 403)
check("import gating: save without key -> 403",
      _imp_post("standing_import_save", {"standing_rev": 0, "suggestions_rev": 0, "decisions": [{"key": "x", "action": "skip"}]})["statusCode"] == 403)
check("import gating: GET load -> 405", _st_get({"action": "standing_import_load", "key": ADMIN_KEY})["statusCode"] == 405)
check("scoreboard links to the import page",
      'view=standing_import">Import referral suggestions</a>' in _st_get({"view": "standing", "key": ADMIN_KEY})["body"])

_st_put({}, rev=0)
_st_s3.objs.pop(lf.REFERRAL_SUGGESTIONS_KEY, None)
_r = _imp_post("standing_import_load", {"key": ADMIN_KEY, "rev": 0, "csv": "bad,header\n1,2"})
check("import load: bad header -> 400, nothing stored", _r["statusCode"] == 400 and lf.REFERRAL_SUGGESTIONS_KEY not in _st_s3.objs)
_r = _imp_post("standing_import_load", {"key": ADMIN_KEY, "rev": 0, "csv": _IMP_CSV})
_d = json.loads(_r["body"])
check("import load: 8 added, 1 same-firm pair dropped", _r["statusCode"] == 200 and _d["added"] == 8 and _d["same_firm"] == 1
      and _st_s3.objs[lf.REFERRAL_SUGGESTIONS_KEY]["rev"] == 1)
_r = _imp_post("standing_import_load", {"key": ADMIN_KEY, "rev": 1, "csv": _IMP_CSV})
_d = json.loads(_r["body"])
check("import load: re-loading the same CSV adds nothing (dedupe)", _r["statusCode"] == 200 and _d["added"] == 0
      and _d["duplicates"] == 8 and len(_st_s3.objs[lf.REFERRAL_SUGGESTIONS_KEY]["suggestions"]) == 8)
check("import load: stale rev -> 409", _imp_post("standing_import_load", {"key": ADMIN_KEY, "rev": 0, "csv": _IMP_CSV})["statusCode"] == 409)
check("import load: second write of the day backed up the first version",
      _st_s3.objs[f"{lf.REFERRAL_SUGGESTIONS_BACKUP_PREFIX}{lf._iso_utc()[:10]}.json"]["rev"] == 1)
_r, _v = _imp_view()
_vr = {r["referred_id"]: r for r in _v["rows"]}
check("import view: 200 and same-firm pair never listed", _r["statusCode"] == 200 and "2" not in _vr and len(_v["rows"]) == 8)
check("import view: email resolves first (Tia via TIA@tiaco.com)",
      _vr["5"]["state"] == "resolved" and _vr["5"]["referrer"]["id"] == "13" and _vr["5"]["via"] == "email")
check("import view: referrer_person_id resolves before name",
      _vr["8"]["referrer"]["id"] == "12" and _vr["8"]["via"] == "person_id")
check("import view: UTF-8 name resolves case-insensitively", _vr["7"]["referrer"]["id"] == "18" and _vr["7"]["via"] == "name")
check("import view: two people with the name -> Ambiguous with both candidates",
      _vr["14"]["state"] == "ambiguous" and sorted(c["id"] for c in _vr["14"]["candidates"]) == ["19", "20"]
      and {c["firm"] for c in _vr["14"]["candidates"]} == {"Firm One", "Firm Two"})
check("import view: no match -> Not found", _vr["11"]["state"] == "not_found" and _vr["11"]["referrer"] is None)
check("import view: never resolves to the referred person themself", _vr["13"]["state"] == "not_found")
check("import view: Approve all clean = pending Reference/intro uniquely resolved only",
      sorted(k for k, r in _vr.items() if r["clean"]) == ["5", "7", "8"] and _vr["10"]["state"] == "resolved"
      and not _vr["10"]["clean"] and _vr["10"]["kind"] == "cc")
check("import page: review by exception -- resolved rows start Approved, Un-approve, Needs a referrer first, no bulk button",
      "CC\\'ed — check" in lf.STANDING_IMPORT_PAGE_JS and "Un-approve" in lf.STANDING_IMPORT_PAGE_JS
      and "Needs a referrer (" in lf.STANDING_IMPORT_PAGE_JS and "will be added" in lf.STANDING_IMPORT_PAGE_JS
      and "r.state === 'resolved' && r.referrer) queued[r.key] = {action: 'approve'" in lf.STANDING_IMPORT_PAGE_JS
      and "Approve all clean" not in _st_get({"view": "standing_import", "key": ADMIN_KEY})["body"]
      and '<option value="">All</option>' in _st_get({"view": "standing_import", "key": ADMIN_KEY})["body"].split('id="st-status"')[1][:40]
      and "confirm(" not in lf.STANDING_IMPORT_PAGE_JS)

_imp_sr = _st_s3.objs[lf.STANDING_KEY]["rev"]
_imp_key = {r["referred_id"]: r["key"] for r in _v["rows"]}
_r = _imp_post("standing_import_save", {"key": ADMIN_KEY, "standing_rev": _imp_sr, "suggestions_rev": 2, "decisions": [
    {"key": _imp_key["13"], "action": "approve", "referrer_id": "13"}]})
check("import save: self as referrer refused, nothing written",
      _r["statusCode"] == 400 and _st_s3.objs[lf.REFERRAL_SUGGESTIONS_KEY]["rev"] == 2)
_r = _imp_post("standing_import_save", {"key": ADMIN_KEY, "standing_rev": _imp_sr, "suggestions_rev": 2, "decisions": [
    {"key": _imp_key["6"], "action": "approve", "referrer_id": "2"}]})
check("import save: a picked same-firm referrer is refused", _r["statusCode"] == 400 and "same" in json.loads(_r["body"])["error"])
_r = _imp_post("standing_import_save", {"key": ADMIN_KEY, "standing_rev": _imp_sr, "suggestions_rev": 1, "decisions": [
    {"key": _imp_key["5"], "action": "skip"}]})
check("import save: stale suggestions rev -> 409", _r["statusCode"] == 409)
_r = _imp_post("standing_import_save", {"key": ADMIN_KEY, "standing_rev": _imp_sr + 5, "suggestions_rev": 2, "decisions": [
    {"key": _imp_key["5"], "action": "skip"}]})
check("import save: stale standing rev -> 409", _r["statusCode"] == 409)
_r = _imp_post("standing_import_save", {"key": ADMIN_KEY, "standing_rev": _imp_sr, "suggestions_rev": 2, "decisions": [
    {"key": _imp_key["5"], "action": "approve", "referrer_id": "13"},
    {"key": _imp_key["14"], "action": "approve", "referrer_id": "19"},
    {"key": _imp_key["11"], "action": "skip"}]})
_st_c13 = _st_s3.objs[lf.STANDING_KEY]["clients"]["13"]
check("import save: approve adds a ticked referral to the referrer's record (created, not hidden) + history",
      _r["statusCode"] == 200 and _st_c13["referrals"][0]["person_id"] == "5" and _st_c13["referrals"][0]["confirmed_unrelated"] is True
      and _st_c13["hidden"] is False and "visible" not in _st_c13 and _st_c13["history"][-1]["reason"] == "referral imported from summary")
check("import save: ambiguous row approved with the picked candidate",
      _st_s3.objs[lf.STANDING_KEY]["clients"]["19"]["referrals"][0]["person_id"] == "14")
_imp_status = {s["referred_person_id"]: s["status"] for s in _st_s3.objs[lf.REFERRAL_SUGGESTIONS_KEY]["suggestions"]}
check("import save: statuses stored (approved / skipped / pending)",
      _imp_status["5"] == "approved" and _imp_status["14"] == "approved" and _imp_status["11"] == "skipped" and _imp_status["7"] == "pending")
lf._req_cache_reset()
check("import: approved referral counts under the role rule (Rita: seller-only, engagement form -> Tia Preferred)",
      lf.compute_client_standing(13)["confirmed_referrals"] == 1 and lf.compute_client_standing(13)["tier"] == "preferred")
check("import: Nora (needs IQF) approved but still Pending onboarding for Sam",
      lf.compute_client_standing(19)["confirmed_referrals"] == 0 and lf.compute_client_standing(19)["pending_referrals"] == 1)
_r = _imp_post("standing_import_save", {"key": ADMIN_KEY, "standing_rev": _st_s3.objs[lf.STANDING_KEY]["rev"], "suggestions_rev": 3,
                                        "decisions": [{"key": _imp_key["5"], "action": "approve"}]})
check("import save: approving an already-approved row is refused", _r["statusCode"] == 400)
_r = _imp_post("standing_import_save", {"key": ADMIN_KEY, "standing_rev": _st_s3.objs[lf.STANDING_KEY]["rev"], "suggestions_rev": 3,
                                        "decisions": [{"key": _imp_key["5"], "action": "undo"}, {"key": _imp_key["11"], "action": "undo"}]})
_st_c13 = _st_s3.objs[lf.STANDING_KEY]["clients"]["13"]
_imp_status = {s["referred_person_id"]: s["status"] for s in _st_s3.objs[lf.REFERRAL_SUGGESTIONS_KEY]["suggestions"]}
check("import undo: removes the referral again with a history entry; both rows back to Pending",
      _r["statusCode"] == 200 and _st_c13["referrals"] == [] and _st_c13["history"][-1]["reason"] == "imported referral undone"
      and _imp_status["5"] == "pending" and _imp_status["11"] == "pending")
_r, _v = _imp_view()
check("import view: undone row is clean again", {r["referred_id"]: r for r in _v["rows"]}["5"]["clean"] is True)

# --- A save in one Lambda container must show on reload in another: admin
# reads ignore the 60s HEAD reuse; tenant surfaces may lag up to 60s.
_st_put({}, rev=10)
_st_s3.last_modified[lf.STANDING_KEY] = datetime(2026, 10, 1, tzinfo=timezone.utc)
lf.S3_VERSION_TTL_SECONDS = 60
try:
    lf._req_cache_reset()
    lf._load_client_standing()
    _st_s3.objs[lf.STANDING_KEY]["rev"] = 11
    _st_s3.last_modified[lf.STANDING_KEY] = datetime(2026, 10, 2, tzinfo=timezone.utc)
    lf._req_cache_reset()
    check("stale container: tenant read may reuse the cached copy within 60s", lf._load_client_standing()["rev"] == 10)
    _st_body = _st_get({"view": "standing", "key": ADMIN_KEY})["body"]
    check("stale container: admin scoreboard re-checks S3 and shows the saved rev", _st_page_data(_st_body)["rev"] == 11)
    check("scoreboard: name links to the Pipeline person record, not the buyer page",
          "D.person_url.replace" in _st_body and "'?buyer='" not in _st_body)
finally:
    lf.S3_VERSION_TTL_SECONDS = 0
    _st_s3.last_modified.pop(lf.STANDING_KEY, None)

# ======================================================================
# SECTION: Add deal -- deal-update-form ?action=new + trades sso handoff
# ======================================================================
import hashlib as _ad_hashlib
import hmac as _ad_hmac
import urllib.parse as _ad_up

_ad_email = "adam@adddeal.com"
use_fixture({"people.json": {"people": [{"id": 5601, "full_name": "Adam Add", "email": _ad_email,
                                         "company_name": "AddCo", "custom_fields": {}}]},
             "interest_people.json": {"buy": {}},
             "deals.json": {"deals": [{"id": 56010, "name": "AddCo sell", "company": {"name": "AddCo"},
                                       "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                                       "people": [{"id": 5601}], "updated_at": "2026-08-01T00:00:00Z"}]}})


def _ad_trades_verify(token):
    """chadgracia/trades handoff verify, inline: sig match + unexpired."""
    raw = _b64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
    email, exp, sig = raw.split("|")
    expected = _ad_hmac.new(b"test-secret", f"{email}|{exp}".encode(), _ad_hashlib.sha256).hexdigest()
    return email, int(exp), _ad_hmac.compare_digest(expected, sig)


def _ad_tokens(html):
    return [_ad_up.unquote(m) for m in re.findall(
        r'href="https://desk\.graciagroup\.com/update/\?action=new&amp;sso=([^"&]+)"', html)]


_ad_tok = lf._make_handoff_token(_ad_email)
_ad_e, _ad_exp, _ad_ok = _ad_trades_verify(_ad_tok)
check("Add deal: handoff token round-trips trades verify (email, sig match)",
      _ad_e == _ad_email and _ad_ok and "=" not in _ad_tok)
check("Add deal: handoff exp is ~1h ahead", abs(_ad_exp - (int(time.time()) + 3600)) <= 5)
check("Add deal: this repo's _verify_sso_handoff accepts the token", lf._verify_sso_handoff(_ad_tok) == _ad_email)

_ad_tenant = _tl_get({"tab": "mydeals"}, cookies=[tenant_cookie(_ad_email)])["body"]
_ad_tt = _ad_tokens(_ad_tenant)
check("Add deal: tenant My Deals renders dropdown item + header button, both sso for the viewer",
      len(_ad_tt) == 2 and all(_ad_trades_verify(t)[0] == _ad_email and _ad_trades_verify(t)[2] for t in _ad_tt))
check("Add deal: dropdown item is the first menu entry, new tab",
      re.search(r'<div class="gg-mydeals-menu" role="menu"><a class="gg-mydeals-menu-item gg-mydeals-menu-add" '
                r'href="[^"]+" target="_blank" rel="noopener" role="menuitem">\+ Add deal</a>', _ad_tenant) is not None)
check("Add deal: header button + helper text, new tab, no tenant tooltip",
      re.search(r'<a class="add-deal-btn" href="[^"]+" target="_blank" rel="noopener">\+ Add deal</a>'
                r'<div class="add-deal-help">New deals appear here within the hour\.</div>', _ad_tenant) is not None)
check("Add deal: other tenant tabs carry the dropdown item too",
      len(_ad_tokens(_tl_get({"tab": "overview"}, cookies=[tenant_cookie(_ad_email)])["body"])) == 1)

_ad_empty = lf.render_my_deals_page("Adam Add", deals=[], key=None, view_as=None, account_email=_ad_email)
check("Add deal: empty state says 'You have no deals yet.' plus the button",
      re.search(r'<div class="gg-placeholder"><p>You have no deals yet\.</p><a class="add-deal-btn" href="[^"]+" '
                r'target="_blank" rel="noopener">\+ Add deal</a></div>', _ad_empty) is not None)

_ad_admin = _tl_get({"tab": "mydeals", "key": ADMIN_KEY, "view_as": _ad_email.upper()})["body"]
_ad_at = _ad_tokens(_ad_admin)
check("Add deal: admin view_as mints for the view_as tenant email",
      len(_ad_at) == 2 and all(_ad_trades_verify(t)[0] == _ad_email and _ad_trades_verify(t)[2] for t in _ad_at))
check("Add deal: admin view_as carries the 'Opens as <email>' tooltip",
      _ad_admin.count(f'title="Opens as {_ad_email}"') == 2)
check("Add deal: ADMIN_KEY never in the Add deal links",
      all(ADMIN_KEY not in _b64.urlsafe_b64decode(t + "=" * (-len(t) % 4)).decode() for t in _ad_at)
      and not re.search(r'action=new[^"]*' + re.escape(ADMIN_KEY), _ad_admin))

_ad_plain = _tl_get({"tab": "mydeals", "key": ADMIN_KEY})["body"]
check("Add deal: plain admin (no view_as) renders no Add deal link",
      "+ Add deal" not in _ad_plain and "action=new" not in _ad_plain)
check("Add deal: ADMIN_KEY never appears in rendered tenant HTML",
      ADMIN_KEY not in _ad_tenant and ADMIN_KEY not in _ad_empty)

_ad_saved = lf.IDENTITY_SECRET
lf.IDENTITY_SECRET = ""
check("Add deal: no IDENTITY_SECRET -> no token, no link",
      lf._make_handoff_token(_ad_email) is None
      and "+ Add deal" not in lf.render_my_deals_page("Adam Add", deals=[], account_email=_ad_email))
lf.IDENTITY_SECRET = _ad_saved


# ======================================================================
# SECTION: SSO arrival cookie domain, welcome page, Anthropic Re-Open -> Hold
# ======================================================================
use_fixture({"people.json": {"people": [{"id": 5601, "full_name": "Adam Add", "email": _ad_email,
                                         "company_name": "AddCo", "custom_fields": {}}]},
             "interest_people.json": {"buy": {}},
             "deals.json": {"deals": [{"id": 56010, "name": "AddCo sell", "company": {"name": "AddCo"},
                                       "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(),
                                       "people": [{"id": 5601}], "updated_at": "2026-08-01T00:00:00Z"}]}})
_wl_new = "newseller@freshco.com"
_wl_r = _tl_path("/blockbook/", {"sso": lf._make_handoff_token(_wl_new), "welcome": "1", "tab": "overview"})
check("sso arrival via public: 302, Domain=.graciagroup.com HttpOnly cookie, welcome=1 kept",
      _wl_r["statusCode"] == 302 and len(_wl_r["cookies"]) == 1
      and "Domain=.graciagroup.com" in _wl_r["cookies"][0] and "HttpOnly" in _wl_r["cookies"][0]
      and _wl_r["headers"]["Location"] == f"{lf.PUBLIC_BASE_URL}/?tab=overview&welcome=1")
_wl_raw = _tl_get({"sso": lf._make_handoff_token(_wl_new), "welcome": "1"})
check("sso arrival via raw Function URL: host-only cookie, welcome=1 kept",
      _wl_raw["statusCode"] == 302 and "Domain=" not in _wl_raw["cookies"][0]
      and _wl_raw["headers"]["Location"] == "/?welcome=1")
_wl_page = _tl_get({"welcome": "1"}, cookies=[tenant_cookie(_wl_new)])["body"]
check("non-tenant with welcome=1: welcome page, trades button, Sign out",
      "Welcome to Blockbook" in _wl_page
      and "Your first deal is being set up and will appear here within the hour. We&#x27;ll keep you posted by email."
      in _wl_page.replace("We'll", "We&#x27;ll")
      and '<a class="gg-btn" href="https://trades.graciagroup.com/">While you wait, explore what&#x27;s trading now →</a>'
      in _wl_page.replace("what's", "what&#x27;s")
      and ">Sign out</a>" in _wl_page and lf.NOT_ENABLED_MESSAGE not in _wl_page)
_wl_old = _tl_get({}, cookies=[tenant_cookie(_wl_new)])["body"]
check("non-tenant without welcome=1: old not-enabled message unchanged",
      lf.NOT_ENABLED_MESSAGE in _wl_old and "Welcome to Blockbook" not in _wl_old
      and "While you wait, explore" not in _wl_old)
check("tenant with welcome=1 still gets the dashboard",
      "Welcome to Blockbook" not in _tl_get({"welcome": "1"}, cookies=[tenant_cookie(_ad_email)])["body"])

_an_s3, _an_table = _ro_fixture(_ro_deals + [_ro_sell(960061, "Anthropic", lf.OBSOLETE_STAGE_ID)])
_an_calls = []
_an_saved = lf._pipeline_update_deal_stage, lf._read_identity_email
lf._pipeline_update_deal_stage = lambda deal_id, stage_id: (_an_calls.append((deal_id, stage_id, len(_an_table.puts)))
                                                           or (True, None))
lf._read_identity_email = lambda event: RO_EMAIL
ses_calls.clear()
_an_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960061", "target": "reopen", "key": ADMIN_KEY})})
_an_audit = [it for it in _an_table.puts if str(it.get("sk", "")).startswith("audit#960061#")]
check("Anthropic Re-Open: Pipeline PUT to Hold (not Inquiry) before any Dynamo write",
      _an_resp["statusCode"] == 200 and _an_calls == [("960061", lf.HOLD_STAGE_ID, 0)])
check("Anthropic Re-Open: Hold override + audit, tenant message, Chad's email notes it",
      any(u["Key"]["sk"] == "intro#960061" and u["ExpressionAttributeValues"][":s"] == lf.HOLD_STAGE_ID
          for u in _an_table.updates)
      and len(_an_audit) == 1 and _an_audit[0]["new"] == {"stage": lf.HOLD_STAGE_ID}
      and json.loads(_an_resp["body"]) == {"ok": True, "message": "Received — we'll review and confirm before listing."}
      and len(ses_calls) == 1 and "Anthropic sell: kept on Hold" in ses_calls[0]["Message"]["Body"]["Text"]["Data"])
_an_calls.clear()
_an_resp = lf._handle_deal_stage({"body": json.dumps({"deal_id": "960001", "target": "reopen", "key": ADMIN_KEY})})
check("non-Anthropic Re-Open still goes to Inquiry with a plain ok",
      [c[:2] for c in _an_calls] == [("960001", lf.STAGE_INQUIRY)] and json.loads(_an_resp["body"]) == {"ok": True})
lf._pipeline_update_deal_stage, lf._read_identity_email = _an_saved


# ======================================================================
# SECTION: Re-Open confirmation wording (Anthropic -> review, others -> Inquiry)
# ======================================================================
_rc_an = lf._reopen_deal_button_html(_ro_sell(960071, "Anthropic PBC", lf.OBSOLETE_STAGE_ID), lf.OBSOLETE_STAGE_ID,
                                     key=ADMIN_KEY)
_rc_other = lf._reopen_deal_button_html(_ro_sell(960072, "Paused Co", lf.OBSOLETE_STAGE_ID), lf.OBSOLETE_STAGE_ID,
                                        key=ADMIN_KEY)
check("Re-Open confirm: Anthropic deal says it goes to Gracia Group for review, never Inquiry",
      'data-confirm="Re-open Anthropic PBC block? This sends the deal to Gracia Group for review before it&#x27;s '
      'listed again."' in _rc_an.replace("it's", "it&#x27;s") and "Inquiry" not in _rc_an)
check("Re-Open confirm: other deals keep the Inquiry wording",
      'data-confirm="Re-open Paused Co block? This sets the deal back to Inquiry and returns it to your active '
      'pipeline."' in _rc_other)
check("Re-Open confirm: script reads the server-built wording",
      "window.confirm(btn.getAttribute('data-confirm'))" in lf._reopen_deal_script_html())

# ======================================================================
# SECTION: Client Standing — "See card" link under each name
# ======================================================================
_sc_saved = (lf._load_client_standing, lf.standing_admin_rows)
lf._load_client_standing = lambda fresh=False: {"rev": 3, "clients": {}}
lf.standing_admin_rows = lambda state: [
    {"id": "41001", "name": "Normal Client", "has_record": True, "rec": {"hidden": False}},
    {"id": "41002", "name": "No Record Client", "has_record": False, "rec": {"hidden": False}},
    {"id": "41003", "name": "Hidden Client", "has_record": True, "rec": {"hidden": True}},
]
try:
    _sc_page = lf.render_standing_page(ADMIN_KEY)
finally:
    lf._load_client_standing, lf.standing_admin_rows = _sc_saved
_sc_rows = {r["id"]: r for r in _st_page_data(_sc_page)["rows"]}
check("See card: normal, no-record and hidden rows each link the desk view-as Profile for their person_id",
      all(_sc_rows[pid]["card_url"] == f"https://desk.graciagroup.com/?as={pid}&view=profile"
          for pid in ("41001", "41002", "41003")))
check("See card: link rendered under the role line, new tab, muted, on every row (no has_record/hidden gate)",
      "'<div class=\"st-muted\">' + roleLabel(r) + '</div>' +\n"
      "        '<div class=\"st-muted\"><a target=\"_blank\" rel=\"noopener\" href=\"' + esc(r.card_url) + '\">See card</a>' +"
      in lf.STANDING_PAGE_JS)
check("See card: hidden rows get the muted 'client sees nothing' note",
      "(rec.hidden ? ' (hidden — client sees nothing)' : '') + '</div></td>'" in lf.STANDING_PAGE_JS)
check("See card: no admin key in the card URL", ADMIN_KEY not in "".join(r["card_url"] for r in _sc_rows.values()))

# ======================================================================
# SECTION: Research gaps (?view=research_gaps)
# ======================================================================
_NP, _VC = lf.NATURAL_PERSON_ID, 6484808
_rg_names = {901: "Covenant", 902: "Alpha Co", 903: "Beta Co", 904: "Gamma Co", 905: "Delta Co"}
def _rg_p(pid, hold, tt):
    cf = {lf.HOLDING_FIELD: hold}
    if tt is not None:
        cf[lf.TRANSACTOR_TYPE_FIELD] = [tt]
    return {"id": pid, "custom_fields": cf}
_rg_people = [_rg_p(1, [902], _NP), _rg_p(2, [902, 903], _NP),  # Alpha: 2 natural
              _rg_p(3, [903], _VC),                                # Beta: 1 natural + 1 entity
              _rg_p(4, [904], _VC), _rg_p(5, [904], _VC)]          # Gamma: entities only
_rg_people += [_rg_p(10 + i, [905], _NP) for i in range(5)]       # Delta: 5 holders -> dropped
_rg_buy = {"Covenant": [100], "Alpha Co": [100, 101, 102], "Beta Co": [100], "Gamma Co": [100, 101],
           "Delta Co": [100], "Public Inc$": [100], "Empty Co": []}
_rg = {r["company"]: r for r in lf.compute_research_gaps(_rg_people, _rg_buy, _rg_names, 5)}
check("research gaps: zero holders -> PitchBook + LinkedIn", _rg["Covenant"]["holders"] == 0
      and _rg["Covenant"]["next_step"] == "PitchBook + LinkedIn")
check("research gaps: natural-only holders -> PitchBook", _rg["Alpha Co"]["natural"] == 2
      and _rg["Alpha Co"]["next_step"] == "PitchBook")
check("research gaps: entity-only holders -> LinkedIn employees", _rg["Gamma Co"]["next_step"] == "LinkedIn employees")
check("research gaps: mixed holders -> both", _rg["Beta Co"]["next_step"] == "PitchBook + LinkedIn")
check("research gaps: 5+ holders, public $ and empty buy lists excluded",
      not ({"Delta Co", "Public Inc$", "Empty Co"} & set(_rg)))
check("research gaps: LinkedIn-needed group comes first (Gamma, 2 buyers, before PitchBook-only Alpha, 3)",
      [r["company"] for r in lf.compute_research_gaps(_rg_people, _rg_buy, _rg_names, 5)][0] == "Gamma Co")
_rg_names2 = {801: "1X", 802: "Aalo", 803: "OpenAI", 804: "Open"}
_rg_people2 = [_rg_p(31, [801], _NP), _rg_p(32, [802], _VC), _rg_p(33, [803], _VC)]
_rg2 = {r["company"]: r for r in lf.compute_research_gaps(
    _rg_people2, {"1X (US HoldCo)": [1], "Aalo Atomics": [1], "OpenRoad": [1]}, _rg_names2, 5)}
check("research gaps: '1X' holding counts for '1X (US HoldCo)'", _rg2["1X (US HoldCo)"]["natural"] == 1
      and _rg2["1X (US HoldCo)"]["matched"] == "1X")
check("research gaps: 'Aalo' holding counts for 'Aalo Atomics'", _rg2["Aalo Atomics"]["entity"] == 1)
check("research gaps: no partial-word match (OpenAI/Open never count for OpenRoad)",
      _rg2["OpenRoad"]["holders"] == 0)
_rg3 = lf.compute_research_gaps([_rg_p(41, [902], _NP)],
    {"OpenEvidence": [1, 2, 3, 4, 5, 6], "Restricted Co": [1, 2, 3], "Alpha Co": [1, 2, 3, 4, 5], "Zed Co": [1, 2], "Yak Co": [1]},
    _rg_names, 5, restricted={"restricted co"})
check("research gaps: OpenEvidence and RMS Restricted companies removed",
      not ({"OpenEvidence", "Restricted Co"} & {r["company"] for r in _rg3}))
check("research gaps: LinkedIn-needed rows first, each group by buyers desc",
      [r["company"] for r in _rg3] == ["Zed Co", "Yak Co", "Alpha Co"])
_rg4 = {r["company"]: r for r in lf.compute_research_gaps([_rg_p(51, [904], _VC)],
    {"Gamma Co": [1], "Covenant": [1, 2]}, _rg_names, 5, direct_blocked={"gamma co"})}
check("research gaps: blocks-direct company -> LinkedIn senior only",
      _rg4["Gamma Co"]["next_step"] == "LinkedIn employees" + lf.RESEARCH_SENIOR_ONLY_SUFFIX
      and _rg4["Gamma Co"]["direct_blocked"])
check("research gaps: non-blocked company keeps the plain step", _rg4["Covenant"]["next_step"] == "PitchBook + LinkedIn")
_rg_nav_admin = lf._nav_html("mydeals", "Admin", key="K1")
_rg_nav_tenant = lf._nav_html("mydeals", "Tenant")
_rg_nav_preview = lf._nav_html("mydeals", "Admin", key="K1", view_as="t@example.com", edit_flag=False)
check("research gaps: no nav tab anywhere (admin, tenant, Tenant-view preview); page stays at its URL",
      "research_gaps" not in _rg_nav_admin and "research_gaps" not in _rg_nav_tenant
      and "research_gaps" not in _rg_nav_preview and callable(lf._handle_research_gaps))
_TS = lf.TICKET_SIZE_FIELD
_rg5_people = [{"id": 61, "custom_fields": {_TS: [5014561]}},   # $10M-$25M
               {"id": 62, "custom_fields": {_TS: [5014570]}},   # $100M+
               {"id": 63, "custom_fields": {}}]
_rg5 = {r["company"]: r for r in lf.compute_research_gaps(_rg5_people,
        {"Big Co": [61], "Many Co": [63, 64, 65, 66, 67], "Open Co": [62, 63]}, {}, 5)}
check("research gaps: ticket sums (min/max, open-ended +, buyers with a ticket)",
      (_rg5["Big Co"]["ticket_min"], _rg5["Big Co"]["ticket_max"]) == (10_000_000, 25_000_000)
      and _rg5["Open Co"]["ticket_plus"] and _rg5["Open Co"]["with_ticket"] == 1
      and _rg5["Many Co"]["with_ticket"] == 0)
check("research gaps: one $10-25M buyer outranks five buyers with no ticket",
      [r["company"] for r in lf.compute_research_gaps(_rg5_people,
        {"Big Co": [61], "Many Co": [63, 64, 65, 66, 67]}, {}, 5)] == ["Big Co", "Many Co"])
check("research gaps: Holding field kept in the slim index", lf.HOLDING_FIELD in lf.PEOPLE_SLIM_CUSTOM_FIELDS)

# Watchlist nav tab -> desk Portfolio & Watchlist
def _wt_hrefs(html):
    return re.findall(r'<a class="gg-tab" href="([^"]+)" target="_blank" rel="noopener">Watchlist</a>', html)


_wt_email = "watch.tenant@example.com"
_wt_tenant = lf._nav_html("overview", "Watch Tenant", account_email=_wt_email)
_wt_th = _wt_hrefs(_wt_tenant)
_wt_ok = False
if len(_wt_th) == 1 and _wt_th[0].startswith("https://desk.graciagroup.com/?sso="):
    _wt_tok = _ad_up.unquote(_wt_th[0].split("?sso=", 1)[1])
    _wt_e, _wt_exp, _wt_sig = _ad_trades_verify(_wt_tok)
    _wt_ok = _wt_e == _wt_email and _wt_sig and lf._verify_sso_handoff(_wt_tok) == _wt_email
check("Watchlist: tenant nav has the tab with a desk ?sso= handoff for the viewer", _wt_ok)
check("Watchlist: tab sits after Demand Board, never active",
      _wt_tenant.index(">Demand Board<") < _wt_tenant.index(">Watchlist<")
      and 'gg-tab active" href="https://desk' not in _wt_tenant)
for _wt_label, _wt_nav in [
        ("admin", lf._nav_html("mydeals", "Admin", key=ADMIN_KEY, edit_flag=True)),
        ("admin view_as Admin view", lf._nav_html("overview", "Admin", key=ADMIN_KEY, view_as=_wt_email,
                                                   edit_flag=True, account_email=_wt_email)),
        ("admin view_as Tenant view", lf._nav_html("overview", "Admin", key=ADMIN_KEY, view_as=_wt_email,
                                                    edit_flag=False, account_email=_wt_email))]:
    _wt_h = _wt_hrefs(_wt_nav)
    check(f"Watchlist: {_wt_label} nav has the plain link (no sso, no admin key)",
          _wt_h == ["https://desk.graciagroup.com/"] and "sso=" not in _wt_h[0] and ADMIN_KEY not in _wt_h[0])
check("Watchlist: company detail nav (show_viewer=False) still has the tab",
      _wt_hrefs(lf._nav_html("overview", "X", show_viewer=False)) == ["https://desk.graciagroup.com/"])
_wt_saved = lf.IDENTITY_SECRET
lf.IDENTITY_SECRET = ""
check("Watchlist: no IDENTITY_SECRET -> tenant nav keeps the tab with the plain URL",
      _wt_hrefs(lf._nav_html("overview", "Watch Tenant", account_email=_wt_email)) == ["https://desk.graciagroup.com/"])
lf.IDENTITY_SECRET = _wt_saved

# --- Tenant picker: hrefFor builds a clean URL (key + view_as + tab=overview only)
_hf_html, _hf_js = lf._tenant_search_html(ADMIN_KEY, "alice@acmecap.com")
_hf_fn = _hf_js[_hf_js.index("function hrefFor(email)"):_hf_js.index("function render(")]
check("tenant picker hrefFor: no longer mutates the current URL", "new URL(window.location.href)" not in _hf_fn)
check("tenant picker hrefFor: tenant selection sets tab=overview",
      "params.set('view_as', email); params.set('tab', 'overview');" in _hf_fn)
check("tenant picker hrefFor: only 'key' carried over from the current URL",
      _hf_fn.count("cur.get(") == 1 and "cur.get('key')" in _hf_fn
      and "window.location.origin + window.location.pathname" in _hf_fn
      and not any(f"'{p}'" in _hf_fn for p in ("company", "ref", "buyer", "photo", "edit", "debug")))

# ======================================================================
# Compare SPV offerings (?view=compare)
# ======================================================================
check("compare math: 4/0/0 at 5x/5yrs -> 4.80x", f"{lf.compare_net_multiple(4, 0, 0, 5, 5):.2f}" == "4.80")
check("compare math: 7/0/15 at 5x/5yrs -> 4.10x", f"{lf.compare_net_multiple(7, 0, 15, 5, 5):.2f}" == "4.10")
check("compare math: 4/0/0 at 2x -> 1.92x", f"{lf.compare_net_multiple(4, 0, 0, 2, 5):.2f}" == "1.92")
check("compare math: 7/0/15 at 2x -> 1.73x", f"{lf.compare_net_multiple(7, 0, 15, 2, 5):.2f}" == "1.73")
check("compare math: mgmt 2%/yr x 5 yrs at 5x, no fees otherwise -> (500-10-0)/100 = 4.90x",
      abs(lf.compare_net_multiple(0, 2, 0, 5, 5) - 4.90) < 1e-9)
check("compare math: explicit 0 fees stay 0; carry never applies to a loss",
      lf.compare_net_multiple(0, 0, 0, 2, 3) == 2.0
      and abs(lf.compare_net_multiple(0, 0, 20, 1, 1) - 1.0) < 1e-9)
check("compare math: blank fees count as 0 in the formula (None == 0)",
      lf.compare_net_multiple(4, None, None, 5, 5) == lf.compare_net_multiple(4, 0, 0, 5, 5))
check("compare fee status: all provided / partial / none; an explicit 0 counts as provided",
      lf.compare_fee_status(4, 0, 0) == "complete" and lf.compare_fee_status(0, 0, 0) == "complete"
      and lf.compare_fee_status(4, None, "") == "partial" and lf.compare_fee_status(None, None, None) == "none"
      and lf.compare_fee_status(None, 0, None) == "partial")
check("compare: no ASSUMED_FEES / assumed-fee helpers left", not hasattr(lf, "ASSUMED_FEES")
      and not hasattr(lf, "compare_effective_fees") and "(assumed)" not in lf.COMPARE_SCRIPT)
check("compare math: row at 2x the reference valuation halves the exit; blank row valuation = reference",
      abs(lf.compare_net_multiple(0, 0, 0, 5, 5, 5.0, 10.0) - 2.5) < 1e-9
      and lf.compare_net_multiple(0, 0, 0, 5, 5, 5.0, None) == 5.0)
check("compare ref valuation: most common, ties -> lowest, blanks/zeros ignored",
      lf.compare_ref_valuation([5.0, 5.0, 8.0, None, 0]) == 5.0
      and lf.compare_ref_valuation([8.0, 3.0]) == 3.0 and lf.compare_ref_valuation([None, 0]) is None)

CMP_SELLER = "cmp-seller@example.com"
CMP_OTHER = "cmp-other@example.com"
CMP_BUYER = "cmp-buyer@example.org"
_cmp_people = {"people": [
    {"id": 501, "full_name": "Sally Seller", "email": CMP_SELLER, "company_id": 9001, "company_name": "Alpha Capital",
     "custom_fields": {}},
    {"id": 502, "full_name": "Otto Other", "email": CMP_OTHER, "company_id": 9002, "company_name": "Beta Partners",
     "custom_fields": {}},
    {"id": 503, "full_name": "Bea Buyer", "email": CMP_BUYER, "company_id": 9003, "company_name": "Buyer LLC",
     "custom_fields": {}}]}


def _cmp_ts(days_ago):
    """Pipeline-format updated_at relative to today, so the Compare fixtures
    stay inside the Unconfirmed thresholds whatever day the suite runs."""
    return (datetime.now(timezone.utc) - timedelta(days=days_ago)).strftime("%Y/%m/%d %H:%M:%S +0000")


def _cmp_deal(did, company, cid, pid, stage, extra):
    cf = {lf.STRUCTURE_FIELD: [lf.SPV_STRUCTURE_ID]}
    cf.update(extra)
    return {"id": did, "name": f"{company} deal {did}", "company": {"id": cid, "name": company},
            "deal_stage": {"id": stage}, "custom_fields": cf_sell(cf), "people": [{"id": pid}],
            "value": 99999, "value_in_cents": 9999900, "updated_at": _cmp_ts(27)}


_cmp_d1 = _cmp_deal(6001, "Varda Space", 7001, 501, lf.STAGE_FIRM,
                    {lf.SELLER_FEE_FIELD: 4, lf.MGMT_FEE_FIELD: 0, lf.CARRY_FIELD: 0, lf.EST_VAL_FIELD: 5.0,
                     lf.NET_FIELD: 30, lf.GROSS_FIELD: 33, lf.SELLER_ROLE_FIELD: [7000231],
                     lf.SHARE_CLASS_FIELD: [5077834], lf.EXEMPTION_FIELD: [7200028],
                     lf.TICKET_MIN_FIELD: 100000, lf.TICKET_MAX_FIELD: 2000000})
_cmp_d2 = _cmp_deal(6002, "Varda Space", 7001, 502, lf.STAGE_INQUIRY,
                    {lf.SELLER_FEE_FIELD: 7, lf.MGMT_FEE_FIELD: 0, lf.CARRY_FIELD: 15, lf.EST_VAL_FIELD: 5.0,
                     lf.LAYERS_FIELD: [7000229], lf.NET_FIELD: 31, lf.GROSS_FIELD: 34})
_cmp_hold = _cmp_deal(6003, "Varda Space", 7001, 502, lf.STAGE_HOLD, {lf.SELLER_FEE_FIELD: 1})
_cmp_direct = _cmp_deal(6004, "Varda Space", 7001, 502, lf.STAGE_FIRM, {lf.STRUCTURE_FIELD: [6250090]})
_cmp_noval = _cmp_deal(6005, "Varda Space", 7001, 502, lf.STAGE_MATCHED,
                       {lf.SELLER_ROLE_FIELD: [lf.SR_NEW_ALLOCATION_ID]})
_cmp_restr1 = _cmp_deal(6006, "Secret Co", 7002, 502, lf.STAGE_FIRM, {})
_cmp_restr2 = _cmp_deal(6007, "Secret Co", 7002, 501, lf.STAGE_FIRM, {})
_cmp_public = _cmp_deal(6008, "Pubco$", 7003, 502, lf.STAGE_FIRM, {})
_cmp_solo = _cmp_deal(6009, "Solo Co", 7004, 501, lf.STAGE_FIRM, {})
_cmp_fresh_d2 = json.loads(json.dumps(_cmp_d2))
_cmp_fresh_d2["custom_fields"][lf.SELLER_FEE_FIELD] = 6
_cmp_fresh_d2["updated_at"] = _cmp_ts(18)


class FakeS3List(FakeS3):
    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        return {"Contents": [{"Key": k, "LastModified": datetime.now(timezone.utc)}
                             for k in sorted(self.objs) if k.startswith(Prefix)], "IsTruncated": False}


def _cmp_fixture():
    objs = {"people.json": _cmp_people, "interest_people.json": {"buy": {}},
            "companies.json": {"companies": [{"id": 7002, "name": "Secret Co", "custom_fields": {
                lf.RMS_RESTRICTED_FIELD: [lf.RMS_RESTRICTED_ID]}}]},
            "deals.json": {"deals": [_cmp_d1, _cmp_d2, _cmp_hold, _cmp_direct, _cmp_noval, _cmp_restr1,
                                     _cmp_restr2, _cmp_public, _cmp_solo]},
            "deal-fresh/6002.json": {"fetched_at": "2026-10-29T13:00:00+00:00", "deal": _cmp_fresh_d2}}
    s3, table = use_fixture(objs, ses=FakeSES())
    s3 = FakeS3List(objs)
    FakeBoto3.S3 = s3
    reset_caches()
    return s3, table


def _cmp_get(query, cookies=None):
    lf._req_cache_reset()
    return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": query, "cookies": cookies or []}, None)


_cmp_s3, _cmp_table = _cmp_fixture()
# Buyers go to the gated page on trades; sellers and admin stay here.
_cb_r = [_cmp_get(q, [tenant_cookie(CMP_BUYER)]) for q in
         ({"view": "compare"}, {"view": "compare", "company": "7001"}, {"view": "compare", "company": "A&b=1"})]
check("compare: a signed-in non-tenant is redirected to trades, with no terms in the response",
      [(r["statusCode"], r["headers"]["Location"], r["body"]) for r in _cb_r] == [
          (302, lf.COMPARE_TRADES_URL + x, "") for x in ("", "&company=7001", "&company=A%26b%3D1")])
check("compare: seller, admin and admin view_as a buyer keep this view",
      all(_cmp_get(dict({"view": "compare", "company": "7001"}, **q), c)["statusCode"] == 200 for q, c in (
          ({}, [tenant_cookie(CMP_SELLER)]), ({"key": ADMIN_KEY}, []), ({"key": ADMIN_KEY, "view_as": CMP_BUYER}, []))))
lf._req_cache_reset()
check("compare beat: a buyer's own post is refused here (trades has its own)",
      lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                         "queryStringParameters": {"action": "compare_beat"}, "cookies": [tenant_cookie(CMP_BUYER)],
                         "body": json.dumps({"company": "7001"})}, None)["statusCode"] == 403)
lf.COMPARE_BUYERS_TO_TRADES = False   # the checks below cover the buyer rendering admin view_as still uses
_cmp_s3, _cmp_table = _cmp_fixture()
_cmp_admin_idx = _cmp_get({"key": ADMIN_KEY, "view": "compare"})["body"]
check("compare index (admin): Varda Space with 4 offerings (Hold included), searchable",
      "Varda Space" in _cmp_admin_idx and "4 offerings" in _cmp_admin_idx and 'id="cmp-search"' in _cmp_admin_idx)
check("compare index: RMS Restricted and public ($) companies excluded; Direct deal not counted",
      "Secret Co" not in _cmp_admin_idx and "Pubco" not in _cmp_admin_idx)
_cmp_ten_idx = _cmp_get({"view": "compare"}, [tenant_cookie(CMP_SELLER)])["body"]
check("compare index (tenant): Hold excluded -> 3 offerings; Solo Co '1 offering'; company link by id",
      "3 offerings" in _cmp_ten_idx and "1 offering<" in _cmp_ten_idx
      and "?view=compare&amp;company=7001" in _cmp_ten_idx)
check("compare: nav carries the 'Compare SPVs' tab, active on this view",
      '<a class="gg-tab active" href="?view=compare">Compare SPVs</a>' in _cmp_ten_idx)

# Access gating: a non-tenant identity may open ONLY this view.
_cmp_buyer_ck = [tenant_cookie(CMP_BUYER)]
_cmp_b_idx = _cmp_get({"view": "compare"}, _cmp_buyer_ck)
_cmp_b_page = _cmp_get({"view": "compare", "company": "7001"}, _cmp_buyer_ck)
check("compare gating: non-tenant identity can open the index and company view (200)",
      _cmp_b_idx["statusCode"] == 200 and "Varda Space" in _cmp_b_idx["body"]
      and _cmp_b_page["statusCode"] == 200 and "Varda Space SPV offerings" in _cmp_b_page["body"])
for _q in ({"tab": "overview"}, {"tab": "mydeals"}, {"tab": "demand"}, {"company": "Varda Space"}, {"buyer": "501"}):
    _r = _cmp_get(_q, _cmp_buyer_ck)
    check(f"compare gating: non-tenant identity still gets Not enabled on {_q}",
          "Not enabled" in _r["body"] and "cmp-table" not in _r["body"] and "Offering A" not in _r["body"])
_cmp_anon = _cmp_get({"view": "compare", "company": "7001"})
check("compare gating: unidentified visitor -> existing sign-in prompt (403), returning to the compare view",
      _cmp_anon["statusCode"] == 403 and "Sign in to your dashboard" in _cmp_anon["body"]
      and "cmp-table" not in _cmp_anon["body"]
      and lf._compare_return_qs({"view": "compare", "company": "7001"}) == "?view=compare&company=7001"
      and lf._compare_return_qs({"tab": "demand"}) == "?tab=overview")
_cmp_sso = lf._make_handoff_token(CMP_BUYER)
if True:
    _r = _cmp_get({"sso": _cmp_sso, "view": "compare", "company": "7001"})
    check("compare: ?sso= handoff redirect keeps view=compare&company",
          _r["statusCode"] == 302 and "view=compare" in _r["headers"]["Location"]
          and "company=7001" in _r["headers"]["Location"])

# Buyer view: anonymous, gross price, read-only, commission nudge.
_cb = _cmp_b_page["body"]
check("compare buyer view: rows labelled Offering A/B/C, no 'Your offering', no edit controls",
      all(f">Offering {c}<" in _cb for c in "ABC") and ">Your offering<" not in _cb
      and 'class="cmp-edit-btn"' not in _cb)
def _no_ids_outside_trades(html, ids):
    stripped = re.sub(r'https://trades\.graciagroup\.com/deal/\d+', "", html)
    return not any(i in stripped for i in ids)


check("compare buyer view: no deal ids (outside trades deal links), firm/person names, emails or deal value",
      _no_ids_outside_trades(_cb, ("6001", "6002", "6005"))
      and not any(s in _cb for s in ("Alpha Capital", "Beta Partners", "Sally", "Otto",
                                     "@example.com", "99999", "Pipeline #", 'data-deal-id="', "data-key="))
      and _cb.count("6005") == 2 and 'href="https://trades.graciagroup.com/deal/6005"' in _cb)
check("compare buyer view: gross price shown, never net",
      "$33.00" in _cb and "$30.00" not in _cb and "$31.00" not in _cb)
check("compare buyer view: old one-line commission note is gone (the RMS commission box replaces it)",
      "Chad's commission is charged on top" not in _cb and "15–20% off commission" not in _cb
      and 'class="cmp-nudge"' not in _cb and not hasattr(lf, "COMPARE_BUYER_NUDGE_HTML")
      and 'id="cmp-commission"' in _cb)
check("compare buyer view: Hold row hidden", ">Hold<" not in _cb and "6003" not in _cb)
check("compare: Direct deal never listed; new allocation without valuation shows 'Not provided' + assumed note",
      "Not provided" in _cb and "valuation assumed" in _cb)
check("compare: fresh-copy overlay wins (offering 6002 upfront 7% -> 6% from deal-fresh)",
      'data-upfront="6.0"' in _cb or 'data-upfront="6"' in _cb)
check("compare: ranked rows by net multiple (4.80x, 4.14x); all-blank row unranked below the divider",
      _cb.index(">4.80x<") < _cb.index(">4.14x<") < _cb.index('<tr class="cmp-divider" data-divider="2"><td colspan="9">Fees not yet provided</td></tr>')
      < _cb.index(">Offering C<") and "~" not in _cb[_cb.index("<tbody>"):_cb.index("</tbody>")])
check("compare: short labels — '2-Layer', 'GP – selling own units', 'L1 SPV' map; Last confirmed line",
      "2-Layer" in _cb and "Preferred" in _cb and "3(c)(7)" in _cb and "GP – selling own units" in _cb
      and "GP — selling own units" not in _cb and lf.COMPARE_LAYER_LABELS[7000228] == "L1 SPV"
      and re.search(r'<div class="cmp-updated">Last confirmed [A-Z][a-z]{2} \d{1,2}, \d{4}</div>', _cb) is not None
      and "days ago" not in _cb)
_cb_c = _cb[_cb.rindex("<tr", 0, _cb.index(">Offering C<")):]
_cb_c = _cb_c[:_cb_c.index("</tr>")]
check("compare: all-blank row -> Net multiple '—', fee cells muted '—' (not 'Not provided'), unranked, Ask link",
      'data-unranked="1"' in _cb_c and '<div class="cmp-nm" data-v=""></div>' in _cb_c
      and _cb_c.count('<span class="cmp-fee-v cmp-fee-blank">—</span>') == 3 and "Not provided</span>" not in _cb_c
      and ".cmp-fee-blank { color: var(--muted); }" in _cb
      and ".cmp-table td.cmp-fee .cmp-edit-btn { display: block;" in _cb
      and '<a class="cmp-ask" href="https://trades.graciagroup.com/deal/6005" target="_blank" rel="noopener">'
          'Ask about fees →</a>' in _cb_c
      and '<div class="cmp-partial" hidden>' in _cb_c)
check("compare: explicit 0 fees render 0% with no 'Full fees not confirmed' note (Offering A 4% / 0% / 0%)",
      '<span class="cmp-fee-v">0%/yr</span>' in _cb and '<span class="cmp-fee-v">0%</span>' in _cb
      and '<div class="cmp-partial">' not in _cb)
check("compare: subtitle states the new blank-fee rule",
      "Offerings marked 'Full fees not confirmed' count missing fees as 0%; offerings with no fees provided are listed at the bottom." in _cb
      and "assumed at 5%" not in _cb)
_cb_a = _cb[_cb.rindex("<tr", 0, _cb.index(">Offering A<")):]
_cb_a = _cb_a[:_cb_a.index("</tr>")]
_cb_tbody = _cb[_cb.index("<tbody>"):_cb.index("</tbody>")]
check("compare: paperwork never affects ranking — no agent agreement / no ID still ranks normally, no note",
      lf.AGENT_AGREEMENT_FIELD not in _cmp_d1["custom_fields"]
      and not _cmp_people["people"][0]["custom_fields"].get(lf.CEF_FIELD)
      and ">4.80x<" in _cb_a and 'data-unranked="0"' in _cb_a and '<div class="cmp-partial" hidden>' in _cb_a
      and not any(w in _cb_tbody for w in ("ID needed", "FINRA", "paperwork", "awaiting deal terms",
                                           "Terms incomplete", "deal terms")))
_cmp_src = open(lf.__file__).read()
_cmp_mod = _cmp_src[_cmp_src.index("# ── Compare SPV offerings"):_cmp_src.index("def _perf_infer_page")]
check("compare module never reads paperwork / terms-completeness helpers",
      not any(h in _cmp_mod for h in ("deal_paperwork_status", "CEF_FIELD", "_deal_id_status",
                                      "_deal_terms_missing", "_deal_terms_complete", "_my_deal_visibility_state",
                                      "_pending_block_items", "_tenant_cef_state")))
check("compare script: unranked rows stay below the divider under every sort (ranked/unranked partition)",
      "if (ga !== gb) return ga < gb ? -1 : 1;" in lf.COMPARE_SCRIPT
      and "if (dv) { tbody.appendChild(dv); dv.hidden = below.length === 0; }" in lf.COMPARE_SCRIPT
      and "['2', '3', '4'].forEach(function(g) {" in lf.COMPARE_SCRIPT
      and "tr.setAttribute('data-group', groupOf(st));" in lf.COMPARE_SCRIPT
      and "none: '2', unconfirmed: '3', intermediary: '4'" in lf.COMPARE_SCRIPT)
check("compare: new allocation valuation 'Round est. $X' + grey 'from news' line",
      lf._fmt_valuation_billions(2.25) == "$2.25B")
check("compare: table scrolls horizontally with Offering + Net multiple sticky on the left",
      ".cmp-scroll { overflow-x: auto;" in _cb and "position: sticky; left: 0;" in _cb
      and "position: sticky; left: 142px;" in _cb and "white-space: nowrap; user-select: none;" in _cb)

# Tenant view: own row highlighted + editable; others anonymous.
_ct = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
check("compare tenant view: own firm row = 'Your offering' (highlighted) with a rank line",
      _ct.count(">Your offering<") == 1 and 'class="cmp-own cmp-top"' in _ct
      and "Your offering ranks #1 of 2 for a $100K investment at 5x." in _ct)
check("compare tenant view: net price (not gross), other sellers anonymous, no value",
      "$30.00" in _ct and "$33.00" not in _ct and "Beta Partners" not in _ct
      and _no_ids_outside_trades(_ct, ("6002", "6005"))
      and _ct.count("6005") == 2 and "99999" not in _ct and "Otto" not in _ct)
check("compare tenant view: edit controls only on own row (3 fee cells), own deal id only",
      _ct.count('class="cmp-edit-btn"') == 3 and 'data-deal-id="6001"' in _ct and _ct.count("data-deal-id=") == 1)
check("compare tenant view: Hold hidden, no buyer nudge", ">Hold<" not in _ct and "commission-tiers" not in _ct)
check("compare tenant view: complete own row -> no partial note, prompts hidden",
      '<div class="cmp-partial">' not in _ct
      and '<div class="cmp-prompt cmp-prompt-confirm" hidden>Confirm your remaining fees to rank accurately.</div>' in _ct)
_cmp_blank_own = json.loads(json.dumps(_cmp_d1))
_cmp_blank_own["custom_fields"].pop(lf.MGMT_FEE_FIELD)
_cmp_blank_own["updated_at"] = _cmp_ts(0)
_cmp_s3.objs["deal-fresh/6001.json"] = {"fetched_at": "2026-10-29T14:00:00+00:00", "deal": _cmp_blank_own}
_ctb = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
_ctb_own = _ctb[_ctb.rindex("<tr", 0, _ctb.index(">Your offering<")):]
_ctb_own = _ctb_own[:_ctb_own.index("</tr>")]
check("compare: partial-blank row is ranked with blanks as 0 (4/—/0 -> 4.80x) and shows the note + '—'",
      ">4.80x<" in _ctb_own and '<div class="cmp-partial">Full fees not confirmed</div>' in _ctb_own
      and '<span class="cmp-fee-v">—</span>' in _ctb_own and 'data-unranked="0"' in _ctb_own)
check("compare: seller's partial row -> rank line + 'Confirm your remaining fees to rank accurately.'",
      '<div class="cmp-rank">Your offering ranks #1 of 2 for a $100K investment at 5x.</div>' in _ctb_own
      and '<div class="cmp-prompt cmp-prompt-confirm">Confirm your remaining fees to rank accurately.</div>' in _ctb_own)
_cmp_none_own = json.loads(json.dumps(_cmp_d1))
for _f in (lf.SELLER_FEE_FIELD, lf.MGMT_FEE_FIELD, lf.CARRY_FIELD):
    _cmp_none_own["custom_fields"].pop(_f)
_cmp_none_own["updated_at"] = _cmp_ts(0)
_cmp_s3.objs["deal-fresh/6001.json"] = {"fetched_at": "2026-10-29T14:00:00+00:00", "deal": _cmp_none_own}
_ctn = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
_ctn_own = _ctn[_ctn.rindex("<tr", 0, _ctn.index(">Your offering<")):]
_ctn_own = _ctn_own[:_ctn_own.index("</tr>")]
check("compare: seller's all-blank row -> no rank line, 'Add your fees to be ranked…', below the divider",
      '<div class="cmp-prompt cmp-prompt-add">Add your fees to be ranked against the other offerings.</div>' in _ctn_own
      and '<div class="cmp-rank" hidden>' in _ctn_own and "ranks #" not in _ctn_own
      and _ctn.index("Fees not yet provided") < _ctn.index(">Your offering<")
      and 'href="https://trades.graciagroup.com/deal/6001"' in _ctn_own)
del _cmp_s3.objs["deal-fresh/6001.json"]

# Admin: everything incl. Hold, firm names, Pipeline links.
_ca = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"]
check("compare admin view: Hold row labelled, firm names and Pipeline links",
      ">Hold<" in _ca and "Beta Partners" in _ca and "Alpha Capital" in _ca
      and "https://app.pipelinecrm.com/deals/6003" in _ca and "99999" not in _ca)
_cv = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "Varda Space", "view_as": CMP_SELLER})["body"]
check("compare admin Tenant-view preview (&view_as): tenant view, company resolved by name, impersonated edits",
      ">Your offering<" in _cv and ">Hold<" not in _cv and "Beta Partners" not in _cv[_cv.index('id="cmp-table"'):]
      and f'data-view-as="{CMP_SELLER}"' in _cv)
_cvb = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001", "view_as": CMP_BUYER})["body"]
check("compare admin preview of a non-tenant email = buyer view",
      'id="cmp-commission"' in _cvb and 'class="cmp-edit-btn"' not in _cvb and ">Hold<" not in _cvb)

# Entry points.
check("compare entry: 'Compare all 3 Varda Space offerings' (non-Hold count) linking to the company view",
      lf._compare_entry_html(_cmp_d1) == '<a class="cmp-entry-btn" href="?view=compare&amp;company=7001">'
                                         'Compare all 3 Varda Space offerings</a>')
check("compare entry: hidden when the company has fewer than 2 offerings", lf._compare_entry_html(_cmp_solo) == "")
_cmd = _cmp_get({"tab": "mydeals"}, [tenant_cookie(CMP_SELLER)])["body"]
check("compare entry: My Deals row shows the button for Varda, not Solo Co",
      "Compare all 3 Varda Space offerings" in _cmd and "Solo Co offerings" not in _cmd)
_ccp = _cmp_get({"company": "Varda Space"}, [tenant_cookie(CMP_SELLER)])["body"]
check("compare entry: company page Deal Details card shows the button",
      "Compare all 3 Varda Space offerings" in _ccp)

# Inline fee edits.
_cmp_pipe = []
_cmp_put_fail = {"on": False}


class _CmpResp:
    def __init__(self, status, payload):
        self.status, self.payload = status, payload

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return json.dumps(self.payload).encode()


def _cmp_urlopen(req, timeout=15):
    m = re.search(r"/deals/(\d+)\.json", req.full_url)
    did = m.group(1) if m else ""
    method = req.get_method()
    _cmp_pipe.append({"method": method, "id": did, "data": json.loads(req.data.decode()) if req.data else None})
    if method == "PUT":
        if _cmp_put_fail["on"]:
            raise lf.urllib.error.HTTPError(req.full_url, 502, "boom", {}, None)
        src = next(d for d in _cmp_live if str(d["id"]) == did)
        src["custom_fields"].update(_cmp_pipe[-1]["data"]["deal"]["custom_fields"])
        return _CmpResp(200, {})
    src = next(d for d in _cmp_live if str(d["id"]) == did)
    return _CmpResp(200, src)


_cmp_live = [json.loads(json.dumps(d)) for d in (_cmp_d1, _cmp_d2, _cmp_hold)]
lf.urllib.request.urlopen = _cmp_urlopen


def _cmp_post(body, email=CMP_SELLER):
    lf._req_cache_reset()
    return lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": {"action": "compare_fee"},
                              "cookies": [tenant_cookie(email)] if email else [], "body": json.dumps(body)}, None)


ses_calls.clear()
_r = _cmp_post({"deal_id": "6001", "field": "upfront", "value": 5})
check("compare fee: increase refused (409) with the Update deal link, no Pipeline write",
      _r["statusCode"] == 409 and json.loads(_r["body"])["error"] == "To raise fees, use Update deal"
      and "desk.graciagroup.com/update/?deal_id=6001" in json.loads(_r["body"])["update_url"]
      and not any(c["method"] == "PUT" for c in _cmp_pipe) and not ses_calls)
_cmp_pipe.clear(); _cmp_table.puts.clear(); _cmp_s3.put_calls.clear()
_r = _cmp_post({"deal_id": "6001", "field": "upfront", "value": "3"})
check("compare fee: decrease saves -> 200, ONE Pipeline PUT of only that field",
      _r["statusCode"] == 200 and json.loads(_r["body"]).get("value") == 3.0
      and [c for c in _cmp_pipe if c["method"] == "PUT"] == [
          {"method": "PUT", "id": "6001", "data": {"deal": {"custom_fields": {lf.SELLER_FEE_FIELD: 3.0}}}}])
check("compare fee: Dynamo audit (actor = authenticated email, old 4 -> new 3)",
      len(_cmp_table.puts) == 1 and _cmp_table.puts[0]["actor"] == CMP_SELLER
      and _cmp_table.puts[0]["sk"].startswith("audit#6001#")
      and _cmp_table.puts[0]["old"] == {"upfront": lf.Decimal("4.0")}
      and _cmp_table.puts[0]["new"] == {"upfront": lf.Decimal("3.0")})
check("compare fee: deal-fresh overlay written with the new value",
      [c["Key"] for c in _cmp_s3.put_calls] == ["deal-fresh/6001.json"]
      and _cmp_s3.objs["deal-fresh/6001.json"]["deal"]["custom_fields"][lf.SELLER_FEE_FIELD] == 3.0
      and "fetched_at" in _cmp_s3.objs["deal-fresh/6001.json"])
check("compare fee: Chad emailed '<firm> lowered <company> upfront fee from 4% to 3%'",
      len(ses_calls) == 1 and ses_calls[0]["Destination"]["ToAddresses"] == ["cgracia@rainmakersecurities.com"]
      and "Alpha Capital lowered Varda Space upfront fee from 4% to 3%" in ses_calls[0]["Message"]["Body"]["Text"]["Data"])
_ct2 = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
check("compare fee: the page reflects the saved value at once (overlay)", 'data-upfront="3.0"' in _ct2)
_cmp_pipe.clear(); ses_calls.clear(); _cmp_table.puts.clear()
_r_other = _cmp_post({"deal_id": "6002", "field": "upfront", "value": 1})
_r_buyer = _cmp_post({"deal_id": "6001", "field": "upfront", "value": 1}, email=CMP_BUYER)
_r_anon = _cmp_post({"deal_id": "6001", "field": "upfront", "value": 1}, email=None)
_r_extra = _cmp_post({"deal_id": "6001", "field": "upfront", "value": 1, "carry": 0})
check("compare fee: another firm's offering 403; buyer, anonymous and extra-key posts 403; nothing written",
      _r_other["statusCode"] == 403 and _r_buyer["statusCode"] == 403 and _r_anon["statusCode"] == 403
      and _r_extra["statusCode"] == 403 and not any(c["method"] == "PUT" for c in _cmp_pipe)
      and not _cmp_table.puts and not ses_calls)
_r_bad = _cmp_post({"deal_id": "6001", "field": "partner", "value": 1})
_r_badv = _cmp_post({"deal_id": "6001", "field": "carry", "value": "abc"})
check("compare fee: unknown field / bad value -> 400", _r_bad["statusCode"] == 400 and _r_badv["statusCode"] == 400)
_cmp_put_fail["on"] = True
_cmp_table.puts.clear(); _cmp_s3.put_calls.clear()
_r = _cmp_post({"deal_id": "6001", "field": "mgmt", "value": 0}, email=CMP_SELLER)
check("compare fee: setting a blank... (mgmt 0 == 0) is a no-op 200 without a PUT",
      _r["statusCode"] == 200 and json.loads(_r["body"]).get("unchanged") is True)
_r = _cmp_post({"deal_id": "6001", "field": "upfront", "value": 2})
check("compare fee: Pipeline PUT failure -> 502, no audit, no overlay, no email",
      _r["statusCode"] == 502 and not _cmp_table.puts and not _cmp_s3.put_calls and not ses_calls)
_cmp_put_fail["on"] = False
_cmp_live[0]["custom_fields"].pop(lf.CARRY_FIELD, None)
ses_calls.clear()
_r = _cmp_post({"deal_id": "6001", "field": "carry", "value": 10})
check("compare fee: setting a blank fee to a number saves", _r["statusCode"] == 200 and len(ses_calls) == 1)
ses_calls.clear(); _cmp_table.puts.clear()
lf._req_cache_reset()
_r = lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                        "queryStringParameters": {"action": "compare_fee"},
                        "body": json.dumps({"key": ADMIN_KEY, "deal_id": "6002", "field": "carry", "value": 10})}, None)
check("compare fee: admin may lower any offering; audited as admin, no email",
      _r["statusCode"] == 200 and _cmp_table.puts[-1]["actor"] == "admin" and not ses_calls)
_r = lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                        "queryStringParameters": {"action": "compare_fee"},
                        "body": json.dumps({"key": ADMIN_KEY, "deal_id": "6002", "field": "carry", "value": 12})}, None)
check("compare fee: admin can raise an entered fee (10 -> 12), Pipeline PUT, no email",
      _r["statusCode"] == 200 and not ses_calls
      and _cmp_live[1]["custom_fields"][lf.CARRY_FIELD] == 12.0)
ses_calls.clear(); _cmp_table.puts.clear()
lf._req_cache_reset()
_r = lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                        "queryStringParameters": {"action": "compare_fee"},
                        "body": json.dumps({"key": ADMIN_KEY, "view_as": CMP_SELLER, "deal_id": "6001",
                                            "field": "upfront", "value": 2})}, None)
check("compare fee: admin Tenant-view save runs as the tenant, audited 'cgracia@… (as <tenant>)', no email",
      _r["statusCode"] == 200 and not ses_calls
      and _cmp_table.puts[-1]["actor"] == f"cgracia@rainmakersecurities.com (as {CMP_SELLER})")
lf._req_cache_reset()
_r = lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                        "queryStringParameters": {"action": "compare_fee"},
                        "body": json.dumps({"key": ADMIN_KEY, "view_as": CMP_SELLER, "deal_id": "6002",
                                            "field": "upfront", "value": 1})}, None)
check("compare fee: admin Tenant-view preview may edit any row (admin rights), no email",
      _r["statusCode"] == 200 and not ses_calls)
lf._req_cache_reset()
_r = lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                        "queryStringParameters": {"action": "compare_fee"},
                        "body": json.dumps({"key": ADMIN_KEY, "view_as": CMP_SELLER, "deal_id": "6002",
                                            "field": "upfront", "value": 9})}, None)
check("compare fee: admin Tenant-view preview may raise (1 -> 9)", _r["statusCode"] == 200)
check("compare entry button styled on every nav page (shared NAV_CSS)", ".cmp-entry-btn {" in lf.NAV_CSS)
_r = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                        "queryStringParameters": {"action": "compare_fee"}}, None)
check("compare fee: GET -> 405", _r["statusCode"] == 405)

# Blank-fee rule after saves (server re-render reflects the overlay).
ses_calls.clear()
_cmp_live[0]["custom_fields"].pop(lf.MGMT_FEE_FIELD, None)
_cmp_s3.objs["deal-fresh/6001.json"] = {"fetched_at": "2026-10-30T14:00:00+00:00",
                                        "deal": dict(json.loads(json.dumps(_cmp_live[0])),
                                                     updated_at=_cmp_ts(0))}
_ctp = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
_r = _cmp_post({"deal_id": "6001", "field": "mgmt", "value": 1})
_ctf = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
check("compare: filling the last blank fee removes the 'Full fees not confirmed' note",
      '<div class="cmp-partial">Full fees not confirmed</div>' in _ctp and _r["statusCode"] == 200
      and '<div class="cmp-partial">Full fees not confirmed</div>' not in _ctf.split(">Your offering<")[1].split("</tr>")[0]
      and ">1%/yr<" in _ctf)
_cmp_live.append(json.loads(json.dumps(_cmp_noval)))
_r = _cmp_post({"deal_id": "6005", "field": "upfront", "value": 3}, email=CMP_OTHER)
_cbf = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"]
_cbf_c = _cbf[_cbf.rindex("<tr", 0, _cbf.index(">Offering C<")):]
_cbf_c = _cbf_c[:_cbf_c.index("</tr>")]
check("compare: filling one fee on an all-blank row moves it into the ranked group (with the note, no Ask link)",
      _r["statusCode"] == 200 and 'data-unranked="0"' in _cbf_c
      and '<div class="cmp-partial">Full fees not confirmed</div>' in _cbf_c and "cmp-ask" not in _cbf_c
      and '<tr class="cmp-divider" data-divider="2" hidden>' in _cbf and _no_ids_outside_trades(_cbf, ("6005",))
      and '<a class="cmp-view" href="https://trades.graciagroup.com/deal/6005"' in _cbf_c
      and 'View deal →</a>' in _cbf_c)
for _k in ("deal-fresh/6001.json", "deal-fresh/6005.json"):
    _cmp_s3.objs.pop(_k, None)

# Investment amount, rank, You get back, Fees cost.
check("compare amount parsing: '300000', '300k', '1.5m', '$100K', '1,000,000'; junk/zero rejected",
      [lf.parse_investment_amount(v) for v in ("300000", "300k", "1.5m", "$100K", "1,000,000", " 250K ")]
      == [300_000, 300_000, 1_500_000, 100_000, 1_000_000, 250_000]
      and all(lf.parse_investment_amount(v) is None for v in ("", "abc", "0", "-5k", "1.5b", None, "k")))
check("compare money format: $480K / $437.5K / $1.25M / $20K / $62.5K",
      [lf.compare_fmt_money(v) for v in (480_000, 437_500, 1_250_000, 20_000, 62_500)]
      == ["$480K", "$437.5K", "$1.25M", "$20K", "$62.5K"])
_pa = lf.compare_proceeds(100_000, 4, 0, 0, 5, 5)
_pb = lf.compare_proceeds(100_000, 5, 0, 10, 5, 5)
check("compare $100K, 5x, 5 yrs: 4/0/0 -> back $480K, fees $20K; 5/0/10 -> back $437.5K, fees $62.5K",
      [lf.compare_fmt_money(v) for v in (_pa[0], _pa[1], _pb[0], _pb[1])] == ["$480K", "$20K", "$437.5K", "$62.5K"]
      and abs(_pa[0] - 480_000) < 1e-6 and abs(_pb[0] - 437_500) < 1e-6
      and abs(_pa[1] - 20_000) < 1e-6 and abs(_pb[1] - 62_500) < 1e-6)
check("compare ranks: ties share a rank and the next skips (#1, #1, #3)",
      lf.compare_competition_ranks({"a": 480_000, "b": 480_000, "c": 437_500}) == {"a": 1, "b": 1, "c": 3})
check("compare ranks: rounding to the nearest $100 decides ties",
      lf.compare_competition_ranks({"a": 480_020, "b": 479_960, "c": 479_940}) == {"a": 1, "b": 1, "c": 3}
      and lf.compare_competition_ranks({"a": 480_049, "b": 480_051}) == {"a": 2, "b": 1})


def _cmp_row(fees, hold=False, mn=None, mx=None, label="X"):
    up, mg, ca = fees
    return {"label": label, "hold": hold, "upfront": up, "mgmt": mg, "carry": ca, "valuation": None,
            "min": mn, "max": mx, "fee_status": lf.compare_fee_status(up, mg, ca)}


_rr = [_cmp_row((5, 0, 10), label="B"), _cmp_row((None, None, None), label="N"),
       _cmp_row((4, 0, 0), mn=250_000, label="MIN"), _cmp_row((4, 0, 0), mx=50_000, label="MAX"),
       _cmp_row((0, 0, 0), hold=True, label="H"), _cmp_row((4, 0, 0), label="A"), _cmp_row((4, 0, 0), label="A2")]
lf._compare_rank_rows(_rr, 100_000, 5, 5, None)
_rrl = {r["label"]: r for r in _rr}
check("compare rank rows: ranked group by rank (A, A2 tie #1, B #3), then min/max/hold, then no-fees last",
      [r["label"] for r in _rr][:3] in (["A", "A2", "B"], ["A2", "A", "B"])
      and [_rrl[k]["rank"] for k in ("A", "A2", "B")] == [1, 1, 3]
      and set(r["label"] for r in _rr[3:6]) == {"MIN", "MAX", "H"} and _rr[-1]["label"] == "N")
check("compare rank rows: below-min / above-max / Hold / all-blank are never ranked",
      [_rrl[k]["rank"] for k in ("MIN", "MAX", "H", "N")] == [None, None, None, None]
      and [_rrl[k]["status"] for k in ("MIN", "MAX", "H", "N")] == ["min", "max", "hold", "none"]
      and _rrl["MIN"]["proceeds"] is not None and _rrl["N"]["proceeds"] is None)
check("compare limit labels: 'Min $250K' / 'Max $50K'",
      lf._compare_limit_text("min", _rrl["MIN"]) == "Min $250K" and lf._compare_limit_text("max", _rrl["MAX"]) == "Max $50K")
_rr2 = [_cmp_row((4, 0, 0), mn=250_000, label="MIN")]
lf._compare_rank_rows(_rr2, 250_000, 5, 5, None)
check("compare rank rows: investment at/over the min ranks the row", _rr2[0]["rank"] == 1)

_cb2 = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"]
check("compare page: Investment control before Outcome, $100K default, quick picks $50K…$1M",
      _cb2.index('id="cmp-inv"') < _cb2.index('id="cmp-outcome"') and 'value="$100K"' in _cb2
      and all(f'data-v="{v}">{t}</button>' in _cb2 for v, t in ((50000, "$50K"), (100000, "$100K"),
                                                            (250000, "$250K"), (500000, "$500K"), (1000000, "$1M")))
      and "localStorage" in lf.COMPARE_SCRIPT and "try { window.localStorage.setItem" in lf.COMPARE_SCRIPT)
check("compare page: columns Offering | Rank | You get back | Fees cost | Upfront | Mgmt fee | Carry | Vehicle | "
      "Valuation; default sort Rank ascending; only the six numeric columns sortable",
      '<thead><tr><th class="cmp-th-static">Offering</th><th data-col="rank" aria-sort="ascending">Rank</th>'
      '<th data-col="back">You get back</th><th data-col="fees">Fees cost</th><th data-col="upfront">Upfront</th>'
      '<th data-col="mgmt">Mgmt fee</th><th data-col="carry">Carry</th><th class="cmp-th-static">Vehicle</th>'
      '<th class="cmp-th-static">Valuation</th></tr></thead>' in _cb2)
_cb2_a = _cb2[_cb2.rindex("<tr", 0, _cb2.index(">Offering A<")):]
_cb2_a = _cb2_a[:_cb2_a.index("</tr>")]
check("compare page: #1 row gets the green highlight + 'Best' chip, You get back $480K, Fees cost $20K",
      'class="cmp-top"' in _cb2_a and '<span class="cmp-rank-v">#1</span><span class="cmp-best">Best</span>' in _cb2_a
      and '<span class="cmp-back">$480K</span>' in _cb2_a and "<span>$20K</span>" in _cb2_a)
check("compare page: subtitle leads with the new ranking sentence",
      "Ranked by what your investment returns after upfront, management and carry fees "
      "(commission excluded — it is the same on every offering)." in _cb2)
check("compare page: all-blank row stays below the divider with no rank or calculation",
      _cb2.index("Fees not yet provided") < _cb2.index(">Offering C<")
      and re.search(r'data-group="2"[^>]*>.*?<span class="cmp-rank-v">—</span>', _cb2) is not None)
# Best chip / green highlight only on rank #1 (incl. ties); [hidden] always wins in CSS.
def _cmp_rows_html(html):
    tb = html[html.index("<tbody>"):html.index("</tbody>")]
    return [r for r in re.findall(r"<tr[^>]*>.*?</tr>", tb, flags=re.S) if "cmp-divider" not in r]


def _best_ok(html):
    ok = True
    for tr in _cmp_rows_html(html):
        top = '<span class="cmp-rank-v">#1</span>' in tr
        ok &= (('<span class="cmp-best">Best</span>' in tr) == top) and (("cmp-top" in tr.split(">", 1)[0]) == top)
        ok &= top or '<span class="cmp-best" hidden>Best</span>' in tr
    return ok


check("compare Best chip: server render puts chip + highlight only on #1 rows; hidden elsewhere",
      _best_ok(_cb2) and _cb2.count('<span class="cmp-best">Best</span>') == 1)
check("compare Best chip: [hidden] beats the chip/warning/Ask display rules in CSS",
      ".cmp-wrap [hidden] { display: none !important; }" in lf.COMPARE_CSS)
check("compare Best chip: client script applies chip/highlight only to rank 1 (ranked rows only)",
      "var r = tr.__st === 'ranked' ? tr.__rank : null;" in lf.COMPARE_SCRIPT
      and "if (best) best.hidden = !showBest(r, ent);" in lf.COMPARE_SCRIPT
      and "tr.classList.toggle('cmp-top', showBest(r, ent));" in lf.COMPARE_SCRIPT
      and "function showBest(r, isEntry) { return r === 1 && !isEntry; }" in lf.COMPARE_SCRIPT)
_cmp_tie = json.loads(json.dumps(_cmp_d2))
_cmp_tie["custom_fields"].update({lf.SELLER_FEE_FIELD: 4, lf.MGMT_FEE_FIELD: 0, lf.CARRY_FIELD: 0})
_cmp_tie["updated_at"] = _cmp_ts(0)
_cmp_s3.objs["deal-fresh/6002.json"] = {"fetched_at": "2026-10-31T14:00:00+00:00", "deal": _cmp_tie}
_cbt = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"]
_cat = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"]
_cat_hold = [tr for tr in _cmp_rows_html(_cat) if ">Hold<" in tr][0]
_cbt_none = [tr for tr in _cmp_rows_html(_cbt) if 'data-group="2"' in tr][0]
check("compare Best chip: a #1 tie shows the chip on both tied rows (and only those)",
      _best_ok(_cbt) and _cbt.count('<span class="cmp-best">Best</span>') == 2 and _cbt.count(">#1<") == 2)
check("compare Best chip: never on admin Hold or all-blank rows",
      _best_ok(_cat) and '<span class="cmp-best" hidden>Best</span>' in _cat_hold and "cmp-top" not in _cat_hold.split(">", 1)[0]
      and '<span class="cmp-best" hidden>Best</span>' in _cbt_none and "cmp-top" not in _cbt_none.split(">", 1)[0])
_cmp_s3.objs.pop("deal-fresh/6002.json", None)

# Investment warning only when the input fails to parse.
check("compare amount warning: '$1M', '1,000,000', '1m' and the quick picks parse; 'abc' does not",
      [lf.parse_investment_amount(v) for v in ("$1M", "1,000,000", "1m")] == [1_000_000] * 3
      and all(lf.parse_investment_amount(v) == v for v in lf.COMPARE_INVESTMENT_PICKS)
      and lf.parse_investment_amount("abc") is None)
check("compare amount warning: starts hidden, cleared on every successful parse/quick pick, shown only on failure",
      '<span class="cmp-msg error" id="cmp-inv-msg" hidden>' in _cb2
      and "function setInvestment(v, save) {\n    investment = v;\n    updateCommission();\n    if (invMsg) invMsg.hidden = true;"
          in lf.COMPARE_SCRIPT
      and "if (v === null) { if (invMsg && invInput.value.trim()) invMsg.hidden = false; return; }" in lf.COMPARE_SCRIPT
      and "setInvestment(v, true);" in lf.COMPARE_SCRIPT.split("picks.forEach(function(b) {\n    b.addEventListener")[1][:300]
      and "var t = String(raw || '').trim().toLowerCase().replace(/[$,\\s]/g, '');" in lf.COMPARE_SCRIPT)

# Narrower table: Vehicle, net multiple under You get back, price line, removed columns.
check("compare Vehicle: 'L1 SPV · Preferred · 3(c)(1)' + muted seller role; blanks skipped",
      lf._compare_vehicle_html({"structure": "L1 SPV", "share_class": "Preferred", "exemption": "3(c)(1)",
                                "seller_role": "GP – new allocation"})
      == 'L1 SPV · Preferred · 3(c)(1)<div class="cmp-note">GP – new allocation</div>'
      and lf._compare_vehicle_html({"structure": "Fund", "share_class": "—", "exemption": "—",
                                    "seller_role": "—"}) == "Fund")
_cb2_rows = {re.search(r'data-v="([^"]+)"', tr).group(1): tr for tr in _cmp_rows_html(_cb2)}
check("compare You get back: '$480K' with the net multiple '4.80x' beneath; no Net multiple column",
      '<span class="cmp-back">$480K</span><div class="cmp-nm" data-v="4.8000">4.80x</div>' in _cb2_rows["Offering A"]
      and 'data-col="nm"' not in _cb2 and ">Net multiple<" not in _cb2)
check("compare Valuation: buyer price line 'Gross $33.00'; no price line when the price is blank",
      '<div class="cmp-price-line">Gross $33.00</div>' in _cb2_rows["Offering A"]
      and "cmp-price-line" not in _cb2_rows["Offering C"] and "Net —" not in _cb2 and "Gross —" not in _cb2)
_ct3 = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
_ca3 = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"]
check("compare Valuation: seller sees 'Net $30.00', admin sees 'Net $30.00 · Gross $33.00'",
      '<div class="cmp-price-line">Net $30.00</div>' in _ct3 and "Gross $33.00" not in _ct3
      and '<div class="cmp-price-line">Net $30.00 · Gross $33.00</div>' in _ca3)
check("compare: removed columns absent (min/max ticket, updated, net multiple, structure, role, class, exemption, price)",
      not any(f'data-col="{c}"' in _cb2 for c in ("min", "max", "updated", "nm", "structure", "role", "class",
                                                   "exemption", "price"))
      and not any(h in _cb2 for h in (">Min ticket<", ">Max ticket<", ">Seller role<", ">Structure<", ">Price<",
                                      ">Net price<", ">Exemption<", ">Class<", ">Updated<")))
check("compare: Offering cell carries 'Last confirmed <date>'; fee cells compact ('0%/yr') with per-cell Edit kept",
      re.search(r'<div class="cmp-updated">Last confirmed [A-Z][a-z]{2} \d{1,2}, \d{4}</div>', _cb2_rows["Offering A"]) is not None
      and '<span class="cmp-fee-v">0%/yr</span>' in _cb2_rows["Offering A"]
      and _ct3.count('class="cmp-edit-btn"') == 3 and 'class="num cmp-fee" data-col="upfront" data-field="upfront"' in _ct3
      and ".cmp-table td.cmp-fee { width: 64px;" in lf.COMPARE_CSS)

_cmp_min_deal = json.loads(json.dumps(_cmp_d2))
_cmp_min_deal["custom_fields"][lf.TICKET_MIN_FIELD] = 250_000
_cmp_min_deal["updated_at"] = _cmp_ts(0)
_cmp_s3.objs["deal-fresh/6002.json"] = {"fetched_at": "2026-10-31T14:00:00+00:00", "deal": _cmp_min_deal}
_cb3 = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"]
_cb3_b = _cb3[_cb3.rindex("<tr", 0, _cb3.index(">Offering B<")):]
_cb3_b = _cb3_b[:_cb3_b.index("</tr>")]
check("compare page: below-min row unranked at $100K — '—' rank, muted 'Min $250K', grey values, group 1",
      'data-group="1"' in _cb3_b and '<span class="cmp-rank-v">—</span>' in _cb3_b
      and '<div class="cmp-limit">Min $250K</div>' in _cb3_b and 'class="num cmp-dim"' in _cb3_b
      and _cb3.index(">Offering A<") < _cb3.index(">Offering B<") < _cb3.index("Fees not yet provided"))
_cmp_s3.objs.pop("deal-fresh/6002.json", None)
_ca2 = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"]
_ca2_h = _ca2[_ca2.rindex("<tr", 0, _ca2.index(">Hold<")):]
_ca2_h = _ca2_h[:_ca2_h.index("</tr>")]
check("compare page: admin Hold row never ranked (rank '—', group 1)",
      '<span class="cmp-rank-v">—</span>' in _ca2_h and 'data-group="1"' in _ca2_h and "cmp-best\">" not in _ca2_h)

# RMS commission box (buyers) / seller line (tenants).
check("compare commission bands: $1,000,000 -> 5%, $1,000,001 -> 4%, $5M -> 4%, $5,000,001 -> 3.5%, "
      "$10M -> 3.5%, $10,000,001 -> 2.5%",
      [lf.compare_commission_base_rate(v) for v in (1_000_000, 1_000_001, 5_000_000, 5_000_001, 10_000_000,
                                                     10_000_001, 50_000)] == [5.0, 4.0, 4.0, 3.5, 3.5, 2.5, 5.0])
check("compare commission discounts: $1M Preferred 4.5% / Gold 4.25% = $42,500 / Platinum 4%",
      lf.compare_commission_lines(1_000_000, "preferred")[0]
      == "Your RMS commission on $1M: 4.5% = $45,000 (Preferred rate) · Total cash out $1,045,000"
      and lf.compare_commission_lines(1_000_000, "gold")[0]
      == "Your RMS commission on $1M: 4.25% = $42,500 (Gold rate) · Total cash out $1,042,500"
      and lf._compare_rate_text(lf.compare_commission_rate(1_000_000, "platinum")) == "4%"
      and lf.compare_commission_lines(100_000)[0]
      == "Your RMS commission on $100K: 5% = $5,000 (standard rate) · Total cash out $105,000")
check("compare commission nudge: only higher tiers; Platinum gets none",
      lf.compare_commission_lines(1_000_000, "preferred")[1] == [("Gold", 2500), ("Platinum", 5000)]
      and lf.compare_commission_lines(1_000_000, "gold")[1] == [("Platinum", 2500)]
      and lf.compare_commission_lines(1_000_000, "platinum")[1] == []
      and [t for t, _ in lf.compare_commission_lines(1_000_000)[1]] == ["Preferred", "Gold", "Platinum"]
      and lf._compare_nudge_text([("Gold", 2500), ("Platinum", 5000)])
      == "Gold saves you $2,500 · Platinum saves you $5,000")
check("compare commission schedule is this module's own constant (not deal-update-form's helper)",
      lf.COMPARE_COMMISSION_BANDS == ((1_000_000, 5.0), (5_000_000, 4.0), (10_000_000, 3.5), (None, 2.5))
      and "commission_rate_for_size" not in _cmp_mod)


def _comm_box(html):
    i = html.find('<div class="cmp-commission"')
    return "" if i < 0 else html[i:html.index('<div class="cmp-scroll">', i)]


_cmp_s3.objs[lf.STANDING_KEY] = {"rev": 1, "updated_at": "", "clients": {"503": {"tier_floor": "gold"}}}
_cbc = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"]
_cbc_box = _comm_box(_cbc)
check("compare commission: buyer box between the controls and the table at the viewer's tier (Gold, $100K)",
      _cbc.index('id="cmp-years"') < _cbc.index('id="cmp-commission"') < _cbc.index('<div class="cmp-scroll">')
      and "Your RMS commission on $100K: 4.25% = $4,250 (Gold rate) · Total cash out $104,250" in _cbc_box
      and '<span id="cmp-comm-nudge">Platinum saves you $250</span>' in _cbc_box
      and "RMS commission is added on top of your investment and is the same on every offering, so it does not "
          "change the ranking." in _cbc_box)
check("compare commission: box shows no standing detail beyond the tier name",
      not any(w in _cbc_box.lower() for w in ("trade", "volume", "referral", "good standing", "repair", "missed",
                                                "onboarding", "qualification")))
check("compare commission: client script recalculates the box on every investment change",
      "function setInvestment(v, save) {\n    investment = v;\n    updateCommission();" in lf.COMPARE_SCRIPT
      and "'Your RMS commission on ' + fmtMoney(investment)" in lf.COMPARE_SCRIPT)
_cmp_s3.objs[lf.STANDING_KEY] = {"rev": 1, "updated_at": "",
                                 "clients": {"503": {"tier_floor": "gold", "hidden": True}}}
lf._data_cache.clear()
_cbh_box = _comm_box(_cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"])
check("compare commission: admin-hidden standing -> standard rate, no tier name",
      re.search(r'<span id="cmp-comm-line">Your RMS commission on \$100K: 5% = \$5,000 \(standard rate\) · '
                r'Total cash out \$105,000</span>', _cbh_box) is not None
      and "&quot;label&quot;: &quot;&quot;" in _cbh_box and " rate)" not in _cbh_box.replace("(standard rate)", ""))
_cmp_s3.objs[lf.STANDING_KEY] = {"rev": 1, "updated_at": "", "clients": {"503": {"tier_floor": "platinum"}}}
lf._data_cache.clear()
_cbp_box = _comm_box(_cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"])
check("compare commission: Platinum viewer gets no nudge line", "(Platinum rate)" in _cbp_box
      and "cmp-comm-nudge" not in _cbp_box)
_cts = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
check("compare commission: tenant/seller view -> no box, no commission figures, the muted seller line",
      'id="cmp-commission"' not in _cts and 'id="cmp-comm-line"' not in _cts and 'id="cmp-comm-nudge"' not in _cts
      and "Total cash out" not in _cts.replace(lf.COMPARE_SCRIPT, "")
      and '<p class="cmp-comm-seller">Buyers pay a separate RMS commission on top, the same on every offering — '
          'your fees are what set the ranking.</p>' in _cts)
_cvs = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001", "view_as": CMP_SELLER})["body"]
_cvb = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001", "view_as": CMP_BUYER})["body"]
_cva = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"]
check("compare commission: view_as a tenant -> seller line; view_as a buyer -> their tier box",
      'id="cmp-commission"' not in _cvs and "cmp-comm-seller" in _cvs.split("<style>")[0] + _cvs.split("</style>")[1]
      and "(Platinum rate)" in _comm_box(_cvb))
check("compare commission: plain admin -> standard box + '(standard — use view_as to preview a client)'",
      "(standard rate)" in _comm_box(_cva) and "(standard — use view_as to preview a client)" in _comm_box(_cva)
      and "Preferred saves you $500 · Gold saves you $750 · Platinum saves you $1,000" in _comm_box(_cva))
# "Reduce your commission" button (signed desk profile link).
def _btn(box):
    m = re.search(r'<a class="cmp-comm-btn" href="([^"]*)" target="_blank" rel="noopener">([^<]*)</a>', box)
    return (lf._html_unescape(m.group(1)) if hasattr(lf, "_html_unescape") else m.group(1).replace("&amp;", "&"),
            m.group(2)) if m else (None, None)


_cmp_s3.objs[lf.STANDING_KEY] = {"rev": 1, "updated_at": "", "clients": {"503": {"tier_floor": "gold"}}}
lf._data_cache.clear()
_rb_gold = _comm_box(_cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"])
_rb_url, _rb_label = _btn(_rb_gold)
_rb_tok = _rb_url.split("?sso=", 1)[1].split("&", 1)[0] if _rb_url and "?sso=" in _rb_url else ""
check("compare 'Reduce your commission' button: buyer gets a signed ?sso=…&view=profile desk link (new tab)",
      _rb_label == "Reduce your commission →" and _rb_url.startswith("https://desk.graciagroup.com/?sso=")
      and _rb_url.endswith("&view=profile")
      and lf._verify_sso_handoff(lf.urllib.parse.unquote(_rb_tok)) == CMP_BUYER
      and _rb_gold.index('id="cmp-comm-nudge"') < _rb_gold.index('class="cmp-comm-btn"'))
check("compare commission box: STANDING_TIERS_URL no longer used (no commission-tiers link)",
      "commission-tiers" not in _rb_gold and "STANDING_TIERS_URL" not in
      _cmp_mod[_cmp_mod.index("def _compare_commission_html"):_cmp_mod.index("def render_compare_company")])
_cmp_s3.objs[lf.STANDING_KEY] = {"rev": 1, "updated_at": "", "clients": {"503": {"tier_floor": "platinum"}}}
lf._data_cache.clear()
_rb_plat = _comm_box(_cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"])
check("compare button: Platinum viewer -> 'View your standing →' (same signed link), no savings line",
      _btn(_rb_plat)[1] == "View your standing →" and "&view=profile" in _btn(_rb_plat)[0]
      and "?sso=" in _btn(_rb_plat)[0] and "cmp-comm-nudge" not in _rb_plat)
_rb_saved_secret = lf.IDENTITY_SECRET
lf.IDENTITY_SECRET = ""
check("compare button: token creation fails -> plain https://desk.graciagroup.com/?view=profile",
      lf._compare_profile_url(CMP_BUYER) == "https://desk.graciagroup.com/?view=profile")
lf.IDENTITY_SECRET = _rb_saved_secret
_rb_admin = _comm_box(_cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"])
_rb_va = _comm_box(_cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001", "view_as": CMP_BUYER})["body"])
check("compare button: plain admin and admin view_as get the untokened link (no buyer token minted)",
      _btn(_rb_admin)[0] == "https://desk.graciagroup.com/?view=profile"
      and _btn(_rb_va)[0] == "https://desk.graciagroup.com/?view=profile" and "sso=" not in _rb_va
      and _btn(_rb_va)[1] == "View your standing →")
_rb_ten = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
check("compare button: tenants see no box and no button",
      'class="cmp-comm-btn"' not in _rb_ten and 'id="cmp-commission"' not in _rb_ten)
check("compare button: prominent, right end of the box, wraps below on narrow screens",
      ".cmp-commission {" in lf.COMPARE_CSS and "flex-wrap: wrap;" in lf.COMPARE_CSS.split(".cmp-commission {")[1][:300]
      and "margin-left: auto;" in lf.COMPARE_CSS.split(".cmp-comm-btn {")[1][:120])
_cmp_s3.objs.pop(lf.STANDING_KEY, None)
lf._data_cache.clear()

# RMS disclosure footer on every HTML page; compare info note.
def _req(query, cookies=None, method="GET", body=None, path="/"):
    lf._req_cache_reset()
    ev = {"requestContext": {"http": {"method": method}}, "rawPath": path,
          "queryStringParameters": query, "cookies": cookies or []}
    if body is not None:
        ev["body"] = json.dumps(body)
    return lf.lambda_handler(ev, None)


check("disclosure: six paragraphs in RMS_DISCLOSURE_PARAGRAPHS, one escaped <p> each, curly quotes kept",
      len(lf.RMS_DISCLOSURE_PARAGRAPHS) == 6
      and lf.RMS_DISCLOSURE_PARAGRAPHS[0].startswith("DISCLOSURE: Chad Gracia (“Gracia”) is a principal")
      and lf.RMS_DISCLOSURE_PARAGRAPHS[-1].endswith("will be conducted via RMS.")
      and lf._rms_disclosure_html().count("<p ") == 6
      and all(lf._esc(t) in lf._rms_disclosure_html() for t in lf.RMS_DISCLOSURE_PARAGRAPHS)
      and "client or client's affiliate." in lf._rms_disclosure_html()
      and "(“RMS”)" in lf._rms_disclosure_html())
check("disclosure: small, muted, thin divider above, content-width",
      all(x in lf._rms_disclosure_html() for x in ("font-size:11.5px", "color:#6b7280", "border-top:1px solid",
                                                   "max-width:1000px", "margin:48px auto 0")))
_seller_ck, _buyer_ck = [tenant_cookie(CMP_SELLER)], [tenant_cookie(CMP_BUYER)]
_html_routes = {
    "tenant overview": ({"tab": "overview"}, _seller_ck), "tenant my deals": ({"tab": "mydeals"}, _seller_ck),
    "tenant active intros": ({"tab": "intros"}, _seller_ck), "tenant demand board": ({"tab": "demand"}, _seller_ck),
    "tenant company page": ({"company": "Varda Space"}, _seller_ck),
    "tenant buyer page": ({"buyer": "503"}, _seller_ck),
    "tenant compare index": ({"view": "compare"}, _seller_ck),
    "tenant compare company": ({"view": "compare", "company": "7001"}, _seller_ck),
    "buyer compare index": ({"view": "compare"}, _buyer_ck),
    "buyer compare company": ({"view": "compare", "company": "7001"}, _buyer_ck),
    "non-tenant not-enabled page": ({"tab": "overview"}, _buyer_ck),
    "sign-in page": ({"tab": "overview"}, []),
    "admin my deals": ({"key": ADMIN_KEY}, []), "admin overview": ({"key": ADMIN_KEY, "tab": "overview"}, []),
    "admin compare": ({"key": ADMIN_KEY, "view": "compare", "company": "7001"}, []),
    "admin client links": ({"key": ADMIN_KEY, "view": "client_links"}, []),
    "admin standing": ({"key": ADMIN_KEY, "view": "standing"}, []),
    "admin view_as overview": ({"key": ADMIN_KEY, "view_as": CMP_SELLER, "tab": "overview"}, []),
    "admin view_as compare": ({"key": ADMIN_KEY, "view_as": CMP_SELLER, "view": "compare", "company": "7001"}, []),
    "admin view_as buyer compare": ({"key": ADMIN_KEY, "view_as": CMP_BUYER, "view": "compare", "company": "7001"}, []),
}
for _rn, (_q, _ck) in _html_routes.items():
    _r = _req(_q, _ck)
    _b = _r.get("body") or ""
    check(f"disclosure footer exactly once, inside <body>: {_rn}",
          _r["headers"]["Content-Type"].startswith("text/html") and _b.count(lf.RMS_DISCLOSURE_MARKER) == 1
          and _b.index(lf.RMS_DISCLOSURE_MARKER) < _b.rindex("</body>"))
for _rn, (_q, _ck, _m, _bd) in {
        "tenants list": ({"key": ADMIN_KEY, "tenants": "list"}, [], "GET", None),
        "demand list": ({"key": ADMIN_KEY, "demand": "list"}, [], "GET", None),
        "standing json": ({"key": ADMIN_KEY, "view": "standing_json", "pid": "503"}, [], "GET", None),
        "compare_fee POST": ({"action": "compare_fee"}, _seller_ck, "POST", {"deal_id": "1", "field": "x", "value": 1}),
        "update_intro POST": ({"action": "update_intro"}, _seller_ck, "POST", {}),
}.items():
    _r = _req(_q, _ck, _m, _bd)
    check(f"disclosure: JSON endpoint has no footer: {_rn}",
          _r["headers"].get("Content-Type", "").startswith("application/json")
          and lf.RMS_DISCLOSURE_MARKER not in (_r.get("body") or ""))
_r_bad_login = _req({}, [], path="/login/not-a-valid-token")
check("disclosure: login-link handler response carries no footer",
      lf.RMS_DISCLOSURE_MARKER not in (_r_bad_login.get("body") or ""))
_cmp_note = '<p class="cmp-info-note">For informational purposes only. Actual fees may vary during onboarding.</p>'
_cn_buyer = _req({"view": "compare", "company": "7001"}, _buyer_ck)["body"]
_cn_seller = _req({"view": "compare", "company": "7001"}, _seller_ck)["body"]
_cn_admin = _req({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"]
check("compare info note: buyer, seller and admin, directly under the table (below the commission box)",
      all(h.count(_cmp_note) == 1 and h.index("</table></div>" + _cmp_note) > 0 for h in (_cn_buyer, _cn_seller, _cn_admin))
      and _cn_buyer.index('id="cmp-commission"') < _cn_buyer.index(_cmp_note))

# Seller "Update deal" button + admin nudge bell.
_ud_seller = _req({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
_ud_other = _req({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_OTHER)])["body"]
_ud_buyer = _req({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"]
_ud_admin = _req({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"]
check("compare 'Update deal': only on the tenant's own-firm row, signed update-form link (shared helper)",
      _ud_seller.count('class="cmp-update-btn"') == 1
      and f'href="{lf._esc(lf._deal_update_form_url("6001"))}" target="_blank" rel="noopener">Update deal</a>' in _ud_seller
      and _ud_other.count('class="cmp-update-btn"') == 2 and "deal_id=6001" not in _ud_other)
check("compare 'Update deal': on every admin row (incl. Hold); never for buyers",
      _ud_admin.count('class="cmp-update-btn"') == 4 and 'class="cmp-update-btn"' not in _ud_buyer)
check("compare bell: admin only, live rows only (no Hold row), script only for admin",
      _ud_admin.count('<button type="button" class="cmp-bell"') == 3
      and not any('<button type="button" class="cmp-bell"' in h for h in (_ud_seller, _ud_other, _ud_buyer))
      and "action=compare_nudge" in _ud_admin and "action=compare_nudge" not in _ud_buyer + _ud_seller)
_hold_tr = [tr for tr in _cmp_rows_html(_ud_admin) if ">Hold<" in tr][0]
check("compare bell: none on the Hold row", "cmp-bell" not in _hold_tr)

# Recipient filtering (Email Status custom_label_2447206, tenants only, blocklist).
_rf_people = {
    "1": {"id": 1, "first_name": "Ann", "email": "ann@example.com", "custom_fields": {}},
    "2": {"id": 2, "first_name": "Bo", "email": "bo@example.com",
          "custom_fields": {lf.EMAIL_STATUS_FIELD: [3940558]}},           # Bouncing
    "3": {"id": 3, "first_name": "Cy", "email": "cy@example.com",
          "custom_fields": {lf.EMAIL_STATUS_FIELD: 5141011}},             # Functioning
    "4": {"id": 4, "first_name": "Di", "email": "di@example.com",
          "custom_fields": {lf.EMAIL_STATUS_FIELD: [4781320]}},           # Unsubscribed
    "5": {"id": 5, "first_name": "Ed", "email": "ed@example.com", "custom_fields": {}},   # not a tenant
    "6": {"id": 6, "first_name": "Fa", "email": "fa@blocked.example", "custom_fields": {}},
    "7": {"id": 7, "first_name": "Gu", "email": "gu@example.com",
          "custom_fields": {lf.EMAIL_STATUS_FIELD: [4923706]}},           # In Progress -> allowed
    "8": {"id": 8, "first_name": "Ha", "email": "ha@example.com",
          "custom_fields": {lf.EMAIL_STATUS_FIELD: [3940678]}},           # Needed
}
_rf_saved = (lf._people_data, lf._resolve_tenant, set(lf.TENANT_BLOCKLIST))
lf._people_data = lambda: {"people": list(_rf_people.values()), "by_id": _rf_people}
lf._resolve_tenant = lambda e: None if e == "ed@example.com" else {"person_id": 1}
lf.TENANT_BLOCKLIST.add("fa@blocked.example")
_rf = lf._compare_nudge_recipients({"people": [{"id": i} for i in range(1, 9)],
                                    "custom_fields": {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_SELL_ID]}})
lf._people_data, lf._resolve_tenant = _rf_saved[0], _rf_saved[1]
lf.TENANT_BLOCKLIST.clear(); lf.TENANT_BLOCKLIST.update(_rf_saved[2])
check("compare bell recipients: tenants only; skip Bouncing/Blocked/Needed/Unavailable/Unsubscribed and blocklist; "
      "blank / Functioning / In Progress allowed",
      [r["email"] for r in _rf] == ["ann@example.com", "cy@example.com", "gu@example.com"]
      and lf.EMAIL_STATUS_SKIP_IDS == {3940558, 4943722, 3940678, 7214691, 4781320}
      and lf.EMAIL_STATUS_FIELD in lf.PEOPLE_SLIM_CUSTOM_FIELDS)
check("compare bell: disabled with 'No seller email on file' when nobody qualifies",
      lf._compare_bell_html({"hold": False, "deal": {"id": 9, "people": []}}, {}, "X")
      == '<button type="button" class="cmp-bell" disabled title="No seller email on file" '
         'aria-label="No seller email on file">🔔</button>')

# Email text: one fixed sentence, no rank; disclosure.
_ns, _nb = lf._compare_nudge_email("Sally", "Varda Space", "https://L")
_cta = ("See how your terms compare with the other offerings, and add or update your fees directly on the page "
        "to see how you rank.")
check("compare nudge email: subject, greeting, link, the one CTA sentence, signature, disclosure",
      _ns == "Varda Space: see how your SPV terms compare"
      and _nb.startswith("Hi Sally,\n\nBuyers can now compare every Varda Space SPV offering side by side. Please "
                         "visit this page to compare competing SPVs and see where yours ranks:\nhttps://L\n\n"
                         + _cta + "\n\nBest wishes,\nChad Gracia")
      and all(t in _nb for t in lf.RMS_DISCLOSURE_PARAGRAPHS)
      and _nb.index("Chad Gracia\n") < _nb.index(lf.RMS_DISCLOSURE_PARAGRAPHS[0])
      and not hasattr(lf, "_compare_nudge_rank"))


def _no_rank(text):
    return ("currently ranks" not in text and "isn't ranked" not in text and "add your fees" not in text
            and not re.search(r"#\d+ of \d+", text) and "$100K investment" not in text)


_np_min = json.loads(json.dumps(_cmp_d2))
_np_min["custom_fields"][lf.TICKET_MIN_FIELD] = 250_000   # below-min at $100K
_np_cases = {"ranked": _cmp_d1, "below-min": _np_min, "all-blank": _cmp_noval}
for _nk, _nd in _np_cases.items():
    _pv = lf._compare_nudge_preview(_nd, "Varda Space")
    check(f"compare nudge preview ({_nk}): the CTA sentence, no rank numbers or 'add your fees' text",
          bool(_pv) and all(_cta in m["body"] and _no_rank(m["body"]) for m in _pv))

# Personal login link lands on the compare page (allowlisted destination only).
_nl = lf._compare_nudge_link(CMP_SELLER, "7001")
_nl_tok = _nl.split("/login/", 1)[1].split("?", 1)[0]
_r_l = _req({"next": "compare", "company": "7001"}, path=f"/dashboard/login/{_nl_tok}")
_r_bad1 = _req({"next": "https://evil.example"}, path=f"/dashboard/login/{_nl_tok}")
_r_bad2 = _req({"next": "compare", "company": "7001&key=x"}, path=f"/dashboard/login/{_nl_tok}")
check("compare nudge link: login link + ?next=compare&company=<id> -> signed in on that compare page",
      _nl.startswith(lf.PUBLIC_BASE_URL + "/login/") and _nl.endswith("?next=compare&company=7001")
      and _r_l["statusCode"] == 302 and _r_l["headers"]["Location"] == f"{lf.PUBLIC_BASE_URL}/?view=compare&company=7001"
      and any(c.startswith("gg_id=") for c in _r_l["cookies"]))
check("compare nudge link: any other destination falls back to Overview",
      _r_bad1["headers"]["Location"].endswith("/?tab=overview") and _r_bad2["headers"]["Location"].endswith("/?tab=overview")
      and _req({}, path=f"/dashboard/login/{_nl_tok}")["headers"]["Location"].endswith("/?tab=overview"))

# POST ?action=compare_nudge: admin only, confirm required, sends, throttles; no Pipeline writes.
_nudge_pipe = []
_nudge_saved_urlopen = lf.urllib.request.urlopen
lf.urllib.request.urlopen = lambda req, timeout=15: _nudge_pipe.append(req.full_url) or _CmpResp(200, {})
ses_calls.clear(); _cmp_table.puts.clear()
_rn0 = _req({"action": "compare_nudge"}, method="POST", body={"key": ADMIN_KEY, "deal_id": "6001"})
_rn_t = _req({"action": "compare_nudge"}, [tenant_cookie(CMP_SELLER)], method="POST",
             body={"deal_id": "6001", "confirm": True})
_rn_bad = _req({"action": "compare_nudge"}, method="POST", body={"key": "wrong", "deal_id": "6001", "confirm": True})
check("compare nudge POST: without confirm -> 400; tenant / wrong key -> 403; nothing sent",
      _rn0["statusCode"] == 400 and _rn_t["statusCode"] == 403 and _rn_bad["statusCode"] == 403
      and not ses_calls and not _cmp_table.puts)
_rn1 = _req({"action": "compare_nudge"}, method="POST", body={"key": ADMIN_KEY, "deal_id": "6001", "confirm": True})
_m = ses_calls[-1] if ses_calls else {}
check("compare nudge POST: one email per recipient — From Chad, Reply-To + BCC cgracia@rainmakersecurities.com",
      _rn1["statusCode"] == 200 and json.loads(_rn1["body"])["sent"] == [CMP_SELLER] and len(ses_calls) == 1
      and _m["Source"] == '"Chad Gracia" <cgracia@graciagroup.com>'
      and _m["ReplyToAddresses"] == ["cgracia@rainmakersecurities.com"]
      and _m["Destination"] == {"ToAddresses": [CMP_SELLER], "BccAddresses": ["cgracia@rainmakersecurities.com"]})
_mb = _m.get("Message", {}).get("Body", {}).get("Text", {}).get("Data", "")
check("compare nudge POST: subject, rank sentence, personal compare link, disclosure in the sent email",
      _m["Message"]["Subject"]["Data"] == "Varda Space: see how your SPV terms compare"
      and _mb.startswith("Hi Sally,") and _cta in _mb and _no_rank(_mb)
      and "/login/" in _mb and "?next=compare&company=7001" in _mb and lf.RMS_DISCLOSURE_PARAGRAPHS[-1] in _mb)
_nrec = [p for p in _cmp_table.puts if p.get("sk") == "nudge#6001"]
check("compare nudge POST: throttle record (sent_at, recipients, actor) + audit item; no Pipeline writes",
      len(_nrec) == 1 and _nrec[0]["tenant"] == "__compare_nudge__" and _nrec[0]["recipients"] == [CMP_SELLER]
      and _nrec[0]["actor"] == "admin" and _nrec[0]["sent_at"]
      and any(str(p.get("sk", "")).startswith("audit#compare_nudge#6001#") for p in _cmp_table.puts)
      and not _nudge_pipe)
ses_calls.clear()
_rn2 = _req({"action": "compare_nudge"}, method="POST", body={"key": ADMIN_KEY, "deal_id": "6001", "confirm": True})
_ud_admin2 = _req({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"]
_sent_lbl = lf._compare_sent_label(datetime.now(timezone.utc))
check("compare nudge: 7-day throttle — second send 409, bell disabled showing 'Sent <Mon D>'",
      _rn2["statusCode"] == 409 and not ses_calls
      and f'<button type="button" class="cmp-bell" disabled title="{_sent_lbl}">🔔</button>'
          f'<span class="cmp-bell-sent">{_sent_lbl}</span>' in _ud_admin2)
_old = {"sent_epoch": time.time() - 8 * 86400}
_recent = {"sent_epoch": time.time() - 6 * 86400}
check("compare nudge: throttle window is 7 days",
      lf._compare_nudge_recent(_old) is None and lf._compare_nudge_recent(_recent) is not None)
lf.urllib.request.urlopen = _nudge_saved_urlopen

# Live-intro guard: buyer sees ONLY their introduced offering (server-side filtering).
_li_note = "You&#x27;re already in a deal on Varda Space. Other offerings are hidden while it&#x27;s in progress."
_li_note_raw = "You're already in a deal on Varda Space. Other offerings are hidden while it's in progress."
_li_deals = _cmp_s3.objs["deals.json"]["deals"]


def _li_buy(status_id, primary=True, stage=None, did=7101, people=(503, 502)):
    d = {"id": did, "name": "Varda buy", "company": {"id": 7001, "name": "Varda Space"},
         "deal_stage": {"id": stage or lf.STAGE_MATCHED}, "custom_fields": cf_status(status_id),
         "people": [{"id": p} for p in people], "updated_at": "2026/10/30 09:00:00 -0400"}
    if primary:
        d["primary_contact_id"] = 503
    return d


def _li_page(buy, cookies=None, query=None):
    _li_deals.append(buy)
    try:
        return _cmp_get(query or {"view": "compare", "company": "7001"},
                        cookies if cookies is not None else [tenant_cookie(CMP_BUYER)])["body"]
    finally:
        _li_deals.remove(buy)


def _has_note(html):
    return _li_note in html or _li_note_raw in html


_li_on = _li_page(_li_buy(7207579))
_li_rows = _cmp_rows_html(_li_on)
check("compare live-intro: buyer sees ONLY the introduced offering, with the 'Your current deal' chip",
      len(_li_rows) == 1 and '<div class="cmp-current-chip">Your current deal</div>' in _li_rows[0]
      and ('data-upfront="6.0"' in _li_rows[0] or 'data-upfront="7.0"' in _li_rows[0]))
check("compare live-intro: muted line under the table; no old banner; no offering count in the subtitle",
      _has_note(_li_on) and _li_on.index("</table>") < _li_on.index('class="cmp-hidden-note"')
      and "already been introduced" not in _li_on and "cmp-live-intro" not in _li_on
      and not re.search(r"\d+ live offering", _li_on))
check("compare live-intro: no other offering's terms anywhere in the response (server-side, not CSS)",
      not any(x in _li_on for x in ('data-upfront="4.0"', ">4.80x<", "$480K", "· Preferred", "3(c)(7)",
                                    "GP – selling own units", "Gross $33.00", "Round est.", "Offering C",
                                    'data-unranked="1"', "6001", "6005")))
_li_full = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"]
for _li_name, _li_sid, _li_stage in (("Closed", 7207587, None), ("Passed", 7207585, None),
                                     ("Withdrawn", 7207586, None), ("Matched (not yet introduced)", 7207578, None),
                                     ("Won stage", 7207579, sorted(lf.WON_STAGE_IDS)[0])):
    _li_t = _li_page(_li_buy(_li_sid, stage=_li_stage))
    check(f"compare live-intro: terminal / pre-intro buy deal ({_li_name}) -> full table, no note",
          len(_cmp_rows_html(_li_t)) == len(_cmp_rows_html(_li_full)) == 3 and not _has_note(_li_t))
check("compare live-intro: unmatched intro -> the line alone with 'Contact Chad about your current deal.'",
      (lambda h: _has_note(h) and "Contact Chad about your current deal." in h and 'id="cmp-table"' not in h
       and "Offering A" not in h and "$480K" not in h)(_li_page(_li_buy(7207579, people=(503,)))))
check("compare live-intro: seller (own-firm view) and unrelated tenant unaffected",
      len(_cmp_rows_html(_li_page(_li_buy(7207579), [tenant_cookie(CMP_OTHER)]))) == 3
      and len(_cmp_rows_html(_li_page(_li_buy(7207579), [tenant_cookie(CMP_SELLER)]))) == 3
      and not _has_note(_li_page(_li_buy(7207579), [tenant_cookie(CMP_SELLER)])))
_li_adm = _li_page(_li_buy(7207579), [], {"key": ADMIN_KEY, "view": "compare", "company": "7001"})
_li_va = _li_page(_li_buy(7207579), [], {"key": ADMIN_KEY, "view": "compare", "company": "7001", "view_as": CMP_BUYER})
check("compare live-intro: admin without view_as unaffected; admin view_as the buyer sees the filtered view",
      len(_cmp_rows_html(_li_adm)) == 4 and not _has_note(_li_adm)
      and len(_cmp_rows_html(_li_va)) == 1 and _has_note(_li_va))
check("compare live-intro: index still lists the company normally",
      "Varda Space" in _li_page(_li_buy(7207579), None, {"view": "compare"})
      and "3 offerings" in _li_page(_li_buy(7207579), None, {"view": "compare"}))
_li_solo = _li_page(_li_buy(7207579), None, {"view": "compare", "company": "7004"})
check("compare live-intro: other companies unaffected", not _has_note(_li_solo) and "cmp-current-chip\">" not in _li_solo)

# ── "View deal →" on every live row; buyer entries; "Ask Chad to beat this" ──
_vd_url = "https://trades.graciagroup.com/deal/{}"


def _vd_rows(html):
    """{deal id: row html} via the trades link each live row carries."""
    out = {}
    for tr in _cmp_rows_html(html):
        m = re.search(r'https://trades\.graciagroup\.com/deal/(\d+)', tr)
        out[m.group(1) if m else "none"] = tr
    return out


_vd_buyer = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"]
_vd_seller = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
_vd_admin = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"]
for _vd_name, _vd_html in (("buyer", _vd_buyer), ("seller", _vd_seller), ("admin", _vd_admin)):
    _vd_r = _vd_rows(_vd_html)
    _vd_live = [d for d in ("6001", "6002", "6005") if d in _vd_r]
    check(f"compare View deal ({_vd_name}): every live row carries the trades link (new tab) under the label",
          len(_vd_live) == 3 and all(
              (f'<a class="cmp-view" href="{_vd_url.format(d)}" target="_blank" rel="noopener"' in _vd_r[d])
              and _vd_r[d].index('class="cmp-label"') < _vd_r[d].index('class="cmp-view"')
              for d in _vd_live))
    _vd_blank = _vd_r.get("6005", "")
    check(f"compare View deal ({_vd_name}): all-blank row keeps 'Ask about fees →' (same URL), View deal hidden",
          'data-unranked="1"' in _vd_blank
          and f'<a class="cmp-ask" href="{_vd_url.format("6005")}" target="_blank" rel="noopener">Ask about fees →</a>'
          in _vd_blank
          and f'<a class="cmp-view" href="{_vd_url.format("6005")}" target="_blank" rel="noopener" hidden>' in _vd_blank
          and all('class="cmp-ask"' not in _vd_r[d] and ' hidden>View deal' not in _vd_r[d] for d in ("6001", "6002")))
check("compare View deal: Hold row (admin) gets no View deal link",
      all('class="cmp-view"' not in tr for tr in _cmp_rows_html(_vd_admin) if 'data-hold="1"' in tr))
check("compare View deal: no seller/firm names for buyers or other sellers' rows",
      not any(x in _vd_buyer for x in ("Alpha Capital", "Beta Partners", "Sally", "Otto"))
      and "Beta Partners" not in _vd_seller and "Otto" not in _vd_seller)
check("compare View deal: client script shows it when a row has fees, Ask when all blank",
      "'.cmp-view': st !== 'none' || !hasAsk" in lf.COMPARE_SCRIPT)
_vd_li = _li_page(_li_buy(7207579))
_vd_li_rows = _cmp_rows_html(_vd_li)
check("compare View deal: buyer with a live intro -> only the visible 'Your current deal' row, link shown",
      len(_vd_li_rows) == 1 and "cmp-current-chip" in _vd_li_rows[0]
      and re.search(r'<a class="cmp-view" href="https://trades\.graciagroup\.com/deal/600\d" target="_blank" '
                    r'rel="noopener">View deal →</a>', _vd_li_rows[0])
      and _vd_li.count('class="cmp-view"') == 1 and "6001" not in _vd_li and "6005" not in _vd_li)

# Add-entry UI: buyers (and admin view_as a buyer) only; never tenants/sellers/plain admin/live intro.
_en_add = "+ Add an offering you're comparing"
_en_note = "Your entries are visible only to you, in this browser."
check("compare entries: buyer gets the button, hidden inline form (name/upfront/mgmt/carry/valuation), note, script",
      'id="cmp-entries"' in _vd_buyer and _en_add in _vd_buyer and _en_note in _vd_buyer
      and '<form class="cmp-entry-form" id="cmp-entry-form" hidden' in _vd_buyer
      and all(f'name="{n}"' in _vd_buyer for n in ("name", "upfront", "mgmt", "carry", "val"))
      and 'maxlength="40"' in _vd_buyer and 'data-company="7001"' in _vd_buyer and 'data-max="5"' in _vd_buyer
      and "gg-compare-entries:" in _vd_buyer and "data-key=" not in _vd_buyer
      and _vd_buyer.index('id="cmp-entries"') < _vd_buyer.index('id="cmp-table"'))
_en_va = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001", "view_as": CMP_BUYER})["body"]
check("compare entries: admin view_as a buyer gets the UI (posting as that buyer)",
      'id="cmp-entries"' in _en_va and f'data-view-as="{CMP_BUYER}"' in _en_va and "gg-compare-entries:" in _en_va)
_en_va_t = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001", "view_as": CMP_SELLER})["body"]
for _en_name, _en_html in (("seller tenant", _vd_seller), ("other tenant", _cmp_get(
        {"view": "compare", "company": "7001"}, [tenant_cookie(CMP_OTHER)])["body"]),
                           ("plain admin", _vd_admin), ("admin view_as a tenant", _en_va_t)):
    check(f"compare entries: absent for {_en_name}",
          'id="cmp-entries"' not in _en_html and "Add an offering" not in _en_html
          and "gg-compare-entries" not in _en_html and "Ask Chad to beat this" not in _en_html)
for _en_name, _en_html in (("buyer", _vd_li), ("admin view_as the buyer", _li_page(
        _li_buy(7207579), [], {"key": ADMIN_KEY, "view": "compare", "company": "7001", "view_as": CMP_BUYER}))):
    check(f"compare entries: live intro ({_en_name}) -> no button, form, saved entries or beat-this",
          'id="cmp-entries"' not in _en_html and "Add an offering" not in _en_html
          and "gg-compare-entries" not in _en_html and "Ask Chad to beat this" not in _en_html
          and "Your entry" not in _en_html)
check("compare entries: localStorage only, every access in try/catch, never sent except via beat-this",
      lf.COMPARE_ENTRY_SCRIPT.count("window.localStorage") == 2
      and "try { list = JSON.parse(window.localStorage.getItem(STORE)" in lf.COMPARE_ENTRY_SCRIPT
      and "try { window.localStorage.setItem(STORE" in lf.COMPARE_ENTRY_SCRIPT
      and lf.COMPARE_ENTRY_SCRIPT.count("fetch(") == 1 and "?action=compare_beat" in lf.COMPARE_ENTRY_SCRIPT)
check("compare entries: max 5, name 40 chars, fees 0-50, chip / Edit / Remove / beat button text",
      "parseInt(box.getAttribute('data-max'), 10) || 5" in lf.COMPARE_ENTRY_SCRIPT
      and "e.name.length <= 40" in lf.COMPARE_ENTRY_SCRIPT and "v > 50" in lf.COMPARE_ENTRY_SCRIPT
      and "'Your entry · not verified'" in lf.COMPARE_ENTRY_SCRIPT and "'Edit'" in lf.COMPARE_ENTRY_SCRIPT
      and "'Remove'" in lf.COMPARE_ENTRY_SCRIPT and "'Ask Chad to beat this'" in lf.COMPARE_ENTRY_SCRIPT
      and "'Sent ✓ — Chad will be in touch'" in lf.COMPARE_ENTRY_SCRIPT
      and ".cmp-table tr.cmp-entry td { background: #eef2f7; }" in lf.COMPARE_CSS)
check("compare entries: never the Best chip, the green highlight or the buy-side chip",
      not any(x in lf.COMPARE_ENTRY_SCRIPT for x in ("cmp-best", "cmp-top", "cmp-bsa", "Buy-side"))
      and "if (isEntry(tr)) return 'ranked';" in lf.COMPARE_SCRIPT
      and "function showBest(r, isEntry) { return r === 1 && !isEntry; }" in lf.COMPARE_SCRIPT
      and "tr.classList.toggle('cmp-top', showBest(r, ent));" in lf.COMPARE_SCRIPT)
check("compare entries: vehicle '—'; fee cells have no Edit button (no Pipeline fee edits)",
      "td('vehicle', 'cmp-vehicle', undefined, document.createTextNode('—'))" in lf.COMPARE_ENTRY_SCRIPT
      and "cmp-edit-btn" not in lf.COMPARE_ENTRY_SCRIPT)
import tempfile as _en_tmp
for _en_sname, _en_src in (("COMPARE_SCRIPT", lf.COMPARE_SCRIPT), ("COMPARE_ENTRY_SCRIPT", lf.COMPARE_ENTRY_SCRIPT)):
    with _en_tmp.NamedTemporaryFile("w", suffix=".js", delete=False) as _f:
        _f.write(_en_src.replace("<script>", "").replace("</script>", ""))
    _en_chk = subprocess.run(["node", "--check", _f.name], capture_output=True, text=True)
    os.unlink(_f.name)
    check(f"compare entries: {_en_sname} parses (node --check)", _en_chk.returncode == 0)
_en_pure = lf.COMPARE_SCRIPT[lf.COMPARE_SCRIPT.index("// @@RANK_BEGIN"):lf.COMPARE_SCRIPT.index("// @@RANK_END")]
_en_js = _en_pure + """
console.log(JSON.stringify({
  tie: competitionRanks([480000, 480040, 410000]),
  entryTop: competitionRanks([500000, 480000, 410000]),
  t1: rankText(1, true), t3: rankText(3, true), live: rankText(2, false), none: rankText(null, false),
  bestEntry: showBest(1, true), bestLive: showBest(1, false), bestTwo: showBest(2, false)}));"""
_en_out = json.loads(subprocess.run(["node", "-e", _en_js], capture_output=True, text=True, check=True).stdout)
check("compare entries (client): ties share a rank, next skips; entry #1 shows '#1 (your entry)', no Best",
      _en_out["tie"] == [1, 1, 3] and _en_out["entryTop"] == [1, 2, 3] and _en_out["t1"] == "#1 (your entry)"
      and _en_out["t3"] == "#3 (your entry)" and _en_out["live"] == "#2" and _en_out["none"] == "—"
      and _en_out["bestEntry"] is False and _en_out["bestLive"] is True and _en_out["bestTwo"] is False)
# Server mirror (used in the beat-this email): same math and tie rule.
lf._req_cache_reset()
_en_entry = lf._compare_find_entry(lf._compare_offerings(False), "7001")
_en_rows, _en_ref = lf._compare_rows(_en_entry, "buyer")
_en_best = min((r for r in _en_rows if r["status"] == "ranked"), key=lambda r: r["rank"])
_en_tie = {"upfront": _en_best["upfront"] or 0, "mgmt": _en_best["mgmt"] or 0, "carry": _en_best["carry"] or 0,
           "valuation": _en_best["valuation"]}
_en_top = {"upfront": 0, "mgmt": 0, "carry": 0, "valuation": None}
_en_rr, _en_er = lf.compare_joint_ranks(_en_rows, [_en_top, _en_tie], 100_000, 5, 5, _en_ref)
check("compare entries (server mirror): entry beating everything is #1; best live offering keeps its true rank "
      "(#2, shared with a tied entry); next live rank skips",
      _en_er == [1, 2] and _en_rr[id(_en_best)] == 2
      and sorted(_en_rr.values())[1] == 4 and lf.compare_entry_rank_text(1) == "#1 (your entry)"
      and all(r["status"] != "ranked" for r in _en_rows if id(r) not in _en_rr))
_en_rr2, _en_er2 = lf.compare_joint_ranks(_en_rows, [{"upfront": 50, "mgmt": 5, "carry": 50, "valuation": None}],
                                          100_000, 5, 5, _en_ref)
check("compare entries (server mirror): a worse entry ranks last; live ranks unchanged",
      _en_er2 == [len(_en_rr2) + 1] and _en_rr2[id(_en_best)] == 1)

# "Ask Chad to beat this" only when the entry beats or ties the best LIVE offering.
_ab_rows, _ab_ref = lf._compare_rows(_en_entry, "buyer")
lf._compare_rank_rows(_ab_rows, 100_000, 5, 5, _ab_ref)
_ab_best = min((r for r in _ab_rows if r["status"] == "ranked"), key=lambda r: r["rank"])
check("compare beat rule (server mirror): beats -> True, ties -> True, worse -> False; other entries ignored",
      lf.compare_entry_beats_best(_ab_rows, _en_top, 100_000, 5, 5, _ab_ref)
      and lf.compare_entry_beats_best(_ab_rows, _en_tie, 100_000, 5, 5, _ab_ref)
      and not lf.compare_entry_beats_best(_ab_rows, {"upfront": 50, "mgmt": 5, "carry": 50, "valuation": None},
                                          100_000, 5, 5, _ab_ref))
_ab_unranked = [dict(r, status="none") for r in _ab_rows]
check("compare beat rule: no ranked live offerings -> the button shows (True), even for a poor entry",
      lf.compare_entry_beats_best([], {"upfront": 50, "mgmt": 5, "carry": 50, "valuation": None}, 100_000, 5, 5, None)
      and lf.compare_entry_beats_best(_ab_unranked, {"upfront": 50, "mgmt": 5, "carry": 50, "valuation": None},
                                      100_000, 5, 5, _ab_ref))
_ab_lim = [dict(r, status="min") if r is _ab_best else r for r in _ab_rows]
check("compare beat rule: a live row outside its ticket limits (not ranked) is ignored",
      lf.compare_entry_beats_best(_ab_lim, _en_tie, 100_000, 5, 5, _ab_ref) is True)
_ab_js = _en_pure + """
console.log(JSON.stringify({
  beats: beatsBest(500000, [480000, 410000]), tie: beatsBest(480000, [480040, 410000]),
  worse: beatsBest(479000, [480000]), none: beatsBest(1, []),
  entriesIgnored: beatsBest(480000, [480000])}));"""
_ab_out = json.loads(subprocess.run(["node", "-e", _ab_js], capture_output=True, text=True, check=True).stdout)
check("compare beat rule (client beatsBest): beats/ties true, worse false, no ranked live -> true",
      _ab_out == {"beats": True, "tie": True, "worse": False, "none": True, "entriesIgnored": True})
check("compare beat rule (client): recompute toggles button vs muted text from live rows only, on every "
      "investment/outcome/years change and entry add/edit",
      "var liveBacks = ranked.filter(function(tr) { return !isEntry(tr); })" in lf.COMPARE_SCRIPT
      and "var beats = beatsBest(tr.__back, liveBacks);" in lf.COMPARE_SCRIPT
      and "if (btn) btn.hidden = !(beats || sent);" in lf.COMPARE_SCRIPT
      and "if (no) no.hidden = beats || sent;" in lf.COMPARE_SCRIPT
      and "outcomeSel.addEventListener('change', recompute);" in lf.COMPARE_SCRIPT
      and "yearsSel.addEventListener('change', recompute);" in lf.COMPARE_SCRIPT
      and lf.COMPARE_SCRIPT.count("recompute();") >= 2
      and "window.ggCompare.recompute();" in lf.COMPARE_ENTRY_SCRIPT
      and "'cmp-beat-no', 'Our best offering already beats this.'" in lf.COMPARE_ENTRY_SCRIPT
      and ".cmp-beat-no {" in lf.COMPARE_CSS)
check("compare beat rule (client): 'Sent ✓' state stays regardless of later ranking changes",
      "if (e.sent) beat.setAttribute('data-sent', '1');" in lf.COMPARE_ENTRY_SCRIPT
      and "btn.setAttribute('data-sent', '1');" in lf.COMPARE_ENTRY_SCRIPT
      and "var sent = !!btn && btn.getAttribute('data-sent') === '1';" in lf.COMPARE_SCRIPT
      and "beat.disabled = !!e.sent;" in lf.COMPARE_ENTRY_SCRIPT)
check("compare beat rule (client): a server not_best refusal swaps in the muted text",
      "if (res.d && res.d.not_best) {" in lf.COMPARE_ENTRY_SCRIPT)

# POST ?action=compare_beat
_bt_pipe = []
_bt_saved_urlopen = lf.urllib.request.urlopen
lf.urllib.request.urlopen = lambda req, timeout=15: _bt_pipe.append(req.full_url) or _CmpResp(200, {})


def _bt_body(**kw):
    b = {"company": "7001", "name": "Broker X SPV", "upfront": 0, "mgmt": 0.5, "carry": 0, "valuation": None,
         "investment": 250000, "outcome": 5, "years": 5}
    b.update(kw)
    return b


def _bt_post(body, cookies=None):
    return _req({"action": "compare_beat"}, cookies, method="POST", body=body)


def _bt_items():
    return [i for i in _cmp_table.items if i.get("tenant") == "__compare_beat__"]


ses_calls.clear(); _cmp_table.puts.clear()
_cmp_table.items[:] = [i for i in _cmp_table.items if i.get("tenant") != "__compare_beat__"]
_bt_anon = _bt_post(_bt_body())
_bt_ten = _bt_post(_bt_body(), [tenant_cookie(CMP_SELLER)])
_bt_adm = _bt_post(_bt_body(key=ADMIN_KEY))
_bt_extra = _bt_post(_bt_body(deal_id="6001"), [tenant_cookie(CMP_BUYER)])
_bt_get = _req({"action": "compare_beat"}, [tenant_cookie(CMP_BUYER)])
check("compare beat: unidentified / tenant (seller) / admin without view_as / unknown field -> 403; GET -> 405; "
      "nothing sent or stored",
      _bt_anon["statusCode"] == 403 and _bt_ten["statusCode"] == 403 and _bt_adm["statusCode"] == 403
      and _bt_extra["statusCode"] == 403 and _bt_get["statusCode"] == 405 and not ses_calls and not _bt_items())
_bt_bad = [_bt_post(_bt_body(**kw), [tenant_cookie(CMP_BUYER)])["statusCode"]
           for kw in ({"upfront": 51}, {"carry": -1}, {"mgmt": ""}, {"name": ""}, {"name": "x" * 41},
                      {"valuation": 0}, {"investment": "abc"})]
check("compare beat: invalid name/fees (0-50, required)/valuation/investment -> 400, nothing sent",
      _bt_bad == [400] * 7 and not ses_calls)
_bt_li = _li_buy(7207579)
_li_deals.append(_bt_li)
try:
    _bt_r_li = _bt_post(_bt_body(), [tenant_cookie(CMP_BUYER)])
finally:
    _li_deals.remove(_bt_li)
check("compare beat: buyer with a live intro on the company -> rejected (409), nothing sent",
      _bt_r_li["statusCode"] == 409 and not ses_calls and not _bt_items())
_bt_puts0 = len(_cmp_table.puts)
_bt_nb = [_bt_post(_bt_body(name=f"Worse {i}", upfront=2, mgmt=1.5, carry=10), [tenant_cookie(CMP_BUYER)])
          for i in range(7)]
check("compare beat: entry that doesn't beat/tie the best live offering -> 409 'Our best offering already beats "
      "this.', no email, no rate-limit record (7 tries, limits untouched)",
      all(r["statusCode"] == 409 and json.loads(r["body"]) == {
          "error": "Our best offering already beats this.", "not_best": True} for r in _bt_nb)
      and not ses_calls and not _bt_items() and len(_cmp_table.puts) == _bt_puts0)
_bt1 = _bt_post(_bt_body(), [tenant_cookie(CMP_BUYER)])
_bm = ses_calls[-1] if ses_calls else {}
_bmb = _bm.get("Message", {}).get("Body", {}).get("Text", {}).get("Data", "")
check("compare beat: identified buyer -> one email to Chad (existing sender, Reply-To cgracia@rainmakersecurities.com)",
      _bt1["statusCode"] == 200 and json.loads(_bt1["body"]) == {"ok": True} and len(ses_calls) == 1
      and _bm["Source"] == lf.DEAL_STAGE_EMAIL_FROM
      and _bm["Destination"] == {"ToAddresses": ["cgracia@rainmakersecurities.com"]}
      and _bm["ReplyToAddresses"] == ["cgracia@rainmakersecurities.com"]
      and _bm["Message"]["Subject"]["Data"] == "Varda Space: buyer asks you to beat outside terms")
check("compare beat email: buyer name, email, Pipeline person link; terms labeled BUYER-ENTERED, UNVERIFIED",
      "Buyer: Bea Buyer" in _bmb and f"Email: {CMP_BUYER}" in _bmb
      and "Pipeline: https://app.pipelinecrm.com/people/503" in _bmb
      and "BUYER-ENTERED, UNVERIFIED TERMS" in _bmb and "Name: Broker X SPV" in _bmb
      and "Upfront: 0%" in _bmb and "Mgmt: 0.5%/yr" in _bmb and "Carry: 0%" in _bmb
      and "Settings: $250K investment · 5x outcome · 5 years to exit" in _bmb
      and "Rank among live offerings: #" in _bmb and "(your entry)" in _bmb)
check("compare beat email: live offerings with ranks at those settings + admin compare link (view_as the buyer)",
      re.search(r"Offering A: #\d", _bmb) and "Offering C: not ranked (fees not provided)" in _bmb
      and "https://app.pipelinecrm.com/deals/6001" in _bmb
      and f"{lf.COMPARE_ADMIN_BASE_URL}?key={ADMIN_KEY}&view=compare&company=7001&view_as=cmp-buyer%40example.org"
      in _bmb and "Hold" not in _bmb)
check("compare beat: rate-limit records under the dedicated __compare_beat__ prefix; no Pipeline writes",
      len(_bt_items()) == 2 and {i["sk"].split("#")[0] for i in _bt_items()} == {"beat", "beatlog"}
      and not _bt_pipe)
ses_calls.clear()
_bt_dup = _bt_post(_bt_body(investment=500000, outcome=10), [tenant_cookie(CMP_BUYER)])
check("compare beat: identical entry again within 24h -> 'Already sent — Chad will be in touch.', no email",
      _bt_dup["statusCode"] == 429 and json.loads(_bt_dup["body"]) == {
          "error": "Already sent — Chad will be in touch.", "limited": True} and not ses_calls)
_bt_more = [_bt_post(_bt_body(name=f"Broker {i}", **({"upfront": 4, "mgmt": 0} if i == 0 else {})),
                    [tenant_cookie(CMP_BUYER)])["statusCode"] for i in range(5)]
check("compare beat: an entry that only TIES the best live offering (4/0/0 vs Offering A) is sent",
      _bt_more[0] == 200)
check("compare beat: max 5 sends per buyer per 24h (6th distinct entry -> limited)",
      _bt_more == [200, 200, 200, 200, 429] and len(ses_calls) == 4
      and json.loads(_bt_post(_bt_body(name="Broker 9"), [tenant_cookie(CMP_BUYER)])["body"]).get("limited") is True)
_bt_log = next(i for i in _bt_items() if i["sk"] == f"beatlog#{CMP_BUYER}")
_bt_log["sends"] = [lf.Decimal(str(int(time.time() - 25 * 3600)))] * 5
for _i in _bt_items():
    if _i["sk"].startswith("beat#"):
        _i["sent_epoch"] = lf.Decimal(str(int(time.time() - 25 * 3600)))
ses_calls.clear()
_bt_after = _bt_post(_bt_body(), [tenant_cookie(CMP_BUYER)])
check("compare beat: both limits reset after 24h", _bt_after["statusCode"] == 200 and len(ses_calls) == 1)
ses_calls.clear()
_bt_va = _bt_post(_bt_body(name="Admin preview", key=ADMIN_KEY, view_as=CMP_BUYER))
_bt_va_t = _bt_post(_bt_body(name="Admin preview 2", key=ADMIN_KEY, view_as=CMP_SELLER))
check("compare beat: admin view_as a buyer can send (marked as an admin preview); view_as a tenant -> 403",
      _bt_va["statusCode"] == 200 and len(ses_calls) == 1
      and "admin preview as cmp-buyer@example.org" in ses_calls[0]["Message"]["Body"]["Text"]["Data"]
      and _bt_va_t["statusCode"] == 403)
check("compare beat: never writes Pipeline", not _bt_pipe)
lf.urllib.request.urlopen = _bt_saved_urlopen

# "Buy-side agreement required" marker (buyer/admin only; never ranking).
_bsa_chip = '<div class="cmp-bsa-chip">Buy-side agreement required</div>'
_bsa_note = ("The seller hasn&#x27;t signed with RMS. To proceed, you&#x27;d sign a buy-side agreement with us.",
             "The seller hasn't signed with RMS. To proceed, you'd sign a buy-side agreement with us.")


def _bsa_rows(html):
    return {re.search(r'data-v="([^"]+)"', tr).group(1): tr for tr in _cmp_rows_html(html)}


_bsa_sell = json.loads(json.dumps(_cmp_d1))
_bsa_sell["custom_fields"][lf.AGENT_AGREEMENT_FIELD] = [6354277]
_bsa_sell["updated_at"] = _cmp_ts(0)
_bsa_buy = json.loads(json.dumps(_cmp_d2))
_bsa_buy["custom_fields"][lf.AGENT_AGREEMENT_FIELD] = [6354274]
_bsa_buy["updated_at"] = _cmp_ts(0)
_bsa_none = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"]
_cmp_s3.objs["deal-fresh/6001.json"] = {"fetched_at": "2026-10-31T14:00:00+00:00", "deal": _bsa_sell}
_cmp_s3.objs["deal-fresh/6002.json"] = {"fetched_at": "2026-10-31T14:00:00+00:00", "deal": _bsa_buy}
_bsa_b = _bsa_rows(_cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])["body"])
_bsa_a = _bsa_rows(_cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001"})["body"])
_bsa_s = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"]
_bsa_o = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_OTHER)])["body"]
_bsa_vs = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7001", "view_as": CMP_SELLER})["body"]
check("compare BSA chip: buyer sees it on the unsigned row (with the muted line), not on 6354277 / 6354274 rows",
      _bsa_chip in _bsa_b["Offering C"] and any(n in _bsa_b["Offering C"] for n in _bsa_note)
      and _bsa_chip not in _bsa_b["Offering A"] and _bsa_chip not in _bsa_b["Offering B"])
check("compare BSA chip: admin sees it on unsigned live rows only (not Hold, not signed)",
      _bsa_chip in _bsa_a["Offering C"] and _bsa_chip not in _bsa_a["Offering A"]
      and _bsa_chip not in _bsa_a["Offering B"] and _bsa_chip not in _bsa_a["Hold"])
check("compare BSA chip: sellers / tenant views never see it", all(
      _bsa_chip not in h and "Buy-side agreement required" not in h.replace(lf.COMPARE_CSS, "")
      for h in (_bsa_s, _bsa_o, _bsa_vs)))
_bsa_unsigned_all = _bsa_rows(_bsa_none)
check("compare BSA chip: a #1 row can carry it; ranks / Best / values identical with and without the chip",
      _bsa_chip in _bsa_unsigned_all["Offering A"] and ">#1<" in _bsa_unsigned_all["Offering A"]
      and all(re.findall(r'cmp-rank-v">([^<]*)<', _bsa_unsigned_all[k]) == re.findall(r'cmp-rank-v">([^<]*)<', _bsa_b[k])
              and re.findall(r'cmp-back">([^<]*)<', _bsa_unsigned_all[k]) == re.findall(r'cmp-back">([^<]*)<', _bsa_b[k])
              for k in ("Offering A", "Offering B", "Offering C"))
      and [re.findall(r'cmp-rank-v">([^<]*)<', tr) for tr in _cmp_rows_html(_bsa_none)]
          == [re.findall(r'cmp-rank-v">([^<]*)<', tr) for tr in _cmp_rows_html(
              _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_SELLER)])["body"])])
for _k in ("deal-fresh/6001.json", "deal-fresh/6002.json"):
    _cmp_s3.objs.pop(_k, None)

# Fail soft.
_cmp_saved_off = lf._compare_offerings
lf._compare_offerings = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("s3 down"))
_r = _cmp_get({"view": "compare", "company": "7001"}, [tenant_cookie(CMP_BUYER)])
_r2 = _cmp_get({"view": "compare"}, [tenant_cookie(CMP_BUYER)])
check("compare: data failure -> 'Offerings are being updated — please check back shortly.' (company + index)",
      _r["statusCode"] == 200 and "Offerings are being updated — please check back shortly." in _r["body"]
      and "Offerings are being updated — please check back shortly." in _r2["body"])
check("compare: data failure never breaks the My Deals entry point", lf._compare_entry_html(_cmp_d1) == "")
lf._compare_offerings = _cmp_saved_off

# Admin strip: admin-only controls above the tenant header.
def _hdr(html):
    """The <header class="gg-nav">…</header> element only."""
    i = html.index('<header class="gg-nav">')
    return html[i:html.index("</header>", i) + len("</header>")]


_as_email = "strip.tenant@example.com"
_as_admin_tv = lf._nav_html("compare", "Strip Tenant", key=ADMIN_KEY, view_as=_as_email, edit_flag=False)
_as_admin_av = lf._nav_html("compare", "Strip Tenant", key=ADMIN_KEY, view_as=_as_email, edit_flag=True)
_as_admin_only = lf._nav_html("mydeals", "Admin", key=ADMIN_KEY, edit_flag=True)
_as_tenant = lf._nav_html("compare", "Strip Tenant")
check("admin strip: rendered with a valid admin key (picker, toggle, copy link inside; badge in Admin view)",
      all('<div class="gg-admin-strip" id="gg-admin-strip">' in h for h in (_as_admin_tv, _as_admin_av, _as_admin_only))
      and all(x in _as_admin_av[:_as_admin_av.index('<header class="gg-nav">')]
              for x in ('class="gg-admin-badge"', 'id="gg-tenant-search"', 'class="gg-view-toggle"',
                        'id="gg-copy-link-btn"'))
      and _as_admin_av.index("gg-admin-strip") < _as_admin_av.index('<header class="gg-nav">'))
check("admin strip: header row carries no admin controls (all moved into the strip)",
      not any(x in _hdr(_as_admin_av) for x in ("gg-admin-badge", "gg-tenant-search", "gg-view-toggle",
                                                "gg-copy-link-btn", "gg-admin-strip")))
check("admin strip: tenant sessions contain no admin-strip markup",
      "gg-admin-strip" not in _as_tenant and "gg-admin-badge" not in _as_tenant
      and "gg-copy-link-btn" not in _as_tenant and "gg-view-toggle" not in _as_tenant)
_as_real = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": {"view": "compare"},
                              "cookies": [tenant_cookie(CMP_SELLER)]}, None)["body"]
_as_prev = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": {"view": "compare", "key": ADMIN_KEY, "view_as": CMP_SELLER},
                              "cookies": []}, None)["body"]
check("admin strip: real tenant page has none; admin preview page has it, no visible link field",
      'id="gg-admin-strip"' not in _as_real and '<div class="gg-admin-strip' not in _as_real
      and '<div class="gg-admin-strip" id="gg-admin-strip">' in _as_prev
      and "gg-copy-link-input" not in _as_prev and 'id="gg-copy-link-btn"' in _as_prev)
def _hdr_norm(html, strip_suffix=""):
    """Header row with the admin link suffix, sso tokens and the viewer cell
    (admin keeps the plain name, tenants get the account menu — unchanged
    rule) normalized away."""
    h = _hdr(html).replace(strip_suffix, "") if strip_suffix else _hdr(html)
    h = re.sub(r"[?&](?:amp;)?sso=[^\"&]+", "", h)
    # Existing admin-preview rules (unchanged): Add deal's "Opens as" tooltip.
    h = re.sub(r' title="Opens as [^"]*"', "", h)
    return re.sub(r'<div class="gg-viewer">.*?</div>\n  </div>\n</header>', "VIEWER", h, flags=re.S)


_as_tenant_full = lf._nav_html("compare", "Strip Tenant", account_email=_as_email)
check("admin strip: tenant header markup identical with and without the strip (key/view_as link suffix aside)",
      _hdr_norm(_as_admin_tv, lf._tab_qs_suffix(ADMIN_KEY, _as_email)) == _hdr_norm(_as_tenant_full)
      and "VIEWER" in _hdr_norm(_as_tenant_full))
check("admin strip: CSS — slim dark-red bar that wraps; tabs one line, wrapping below 1280px (no clipping)",
      ".gg-admin-strip { background: #7a1f1f; color: #ffffff;" in lf.NAV_CSS
      and "min-height: 40px;" in lf.NAV_CSS and "flex-wrap: wrap;" in lf.NAV_CSS.split(".gg-admin-strip-inner {")[1][:300]
      and "max-width: 1280px;" in lf.NAV_CSS.split(".gg-nav-inner {")[1][:60]
      and "flex-wrap: wrap;" in lf.NAV_CSS.split(".gg-tabs {")[1][:80]
      and "white-space: nowrap;" in lf.NAV_CSS.split(".gg-tab {")[1][:60])
check("admin strip: no Research gaps link in the strip or the tab row",
      "Research gaps" not in _as_admin_only)


# ======================================================================
# SECTION: Sell-deal ownership (OWNERSHIP_RULE), closed-deal archive,
# ?view=ownership, Demand Board with Buy trade deals
# ======================================================================
OW_SAM, OW_SUE, OW_DOM, OW_RAY, OW_BOB, OW_GAIL, OW_GUS, OW_BEA, OW_OMAR = (
    801, 802, 803, 804, 806, 807, 808, 809, 810)
_ow_people = {"people": [
    # Ray first, so index order alone would make him the "owner" of anything he's linked to.
    {"id": OW_RAY, "full_name": "Ray Buyer", "email": "ray@raycap.com", "company_id": 9002,
     "company_name": "Ray Cap", "custom_fields": {}},
    {"id": OW_SAM, "full_name": "Sam Seller", "email": "sam@sellcap.com", "company_id": 9001,
     "company_name": "Sell Cap", "custom_fields": {}},
    {"id": OW_SUE, "full_name": "Sue Colleague", "email": "sue@othermail.io", "company_id": 9001,
     "company_name": "Sell Cap", "custom_fields": {}},
    {"id": OW_DOM, "full_name": "Dom Domain", "email": "dom@sellcap.com", "custom_fields": {}},
    {"id": OW_BOB, "full_name": "Bob Buyer", "email": "bob@gmail.com", "custom_fields": {}},
    {"id": OW_GAIL, "full_name": "Gail Gmail", "email": "gail@gmail.com", "custom_fields": {}},
    {"id": OW_GUS, "full_name": "Gus Gmail", "email": "gus@gmail.com", "custom_fields": {}},
    {"id": OW_BEA, "full_name": "Bea Buyonly", "email": "bea@beacap.com", "company_id": 9003,
     "company_name": "Bea Cap", "custom_fields": {}},
    {"id": OW_OMAR, "full_name": "Omar Buyer", "email": "omar@omarcap.com", "company_id": 9004,
     "company_name": "Omar Cap", "custom_fields": {}},
]}


def _ow_deal(did, company, stage, side, people, primary, status=None):
    cf = {lf.DEAL_SIDE_FIELD: [side]}
    if status is not None:
        cf[lf.INTRO_STATUS_FIELD] = status
    return {"id": did, "name": f"{company} block", "company": {"name": company}, "deal_stage": {"id": stage},
            "custom_fields": cf, "people": [{"id": p} for p in people], "primary_contact_id": primary,
            "primary_contact": {"id": primary}, "updated_at": "2026-08-01T00:00:00Z",
            "created_at": "2026/03/02 10:00:00 -0500"}


S, B = lf.DEAL_SIDE_SELL_ID, lf.DEAL_SIDE_BUY_ID
_ow_live = [
    _ow_deal(9101, "Alpha Co", lf.STAGE_FIRM, S, [OW_SAM, OW_SUE, OW_DOM, OW_RAY], OW_SAM),
    _ow_deal(9102, "Ray Own Co", lf.STAGE_FIRM, S, [OW_RAY], OW_RAY),
    _ow_deal(9103, "Beta Co", lf.STAGE_FIRM, S, [OW_SAM, OW_BOB], OW_SAM),            # 1:1 deal, Bob linked
    _ow_deal(9104, "Alpha Co", lf.STAGE_MATCHED, B, [OW_RAY, OW_SAM], OW_RAY, 7207579),  # Buy trade deal
    _ow_deal(9105, "Alpha Co", lf.STAGE_MATCHED, B, [OW_RAY], OW_RAY),                 # Ray's original Buy order
    _ow_deal(9106, "Gamma Co", lf.STAGE_FIRM, S, [OW_GAIL, OW_GUS], OW_GAIL),          # free mail: individual
    _ow_deal(9110, "Delta Co", lf.STAGE_MATCHED, B, [OW_BEA, OW_SAM], OW_BEA, 7207579),  # Bea only ever buys
    _ow_deal(9109, "Omega Co", lf.STAGE_MATCHED, B, [OW_OMAR, OW_SAM], OW_OMAR, 7207579),
]
# Closed Sell deals come from the closed-deals list (deals.json is live-only).
_ow_closed = [
    _ow_deal(9107, "Zeta Co", 111802, S, [OW_SAM], OW_SAM),
    _ow_deal(9108, "Omega Co", lf.OBSOLETE_STAGE_ID, S, [OW_SAM], OW_SAM),
]
_ow_saved_urlopen = lf.urllib.request.urlopen


def _ow_fixture(rule, interest=None):
    if rule is None:
        os.environ.pop("OWNERSHIP_RULE", None)
    else:
        os.environ["OWNERSHIP_RULE"] = rule
    s3, table = use_fixture({lf.PEOPLE_KEY: _ow_people,
                             lf.INTEREST_KEY: {"buy": interest if interest is not None else {}},
                             lf.DEALS_KEY: {"deals": _ow_live},
                             lf.CLOSED_DEALS_KEY: {"deals": _ow_closed, "last_updated": cd_iso(0)}},
                            ses=FakeSES())
    lf._closed_deals_cache["fetched_at"] = None
    lf._closed_deals_cache["deals"] = None
    lf.urllib.request.urlopen = _cd_raise
    lf._req_cache_reset()
    return s3, table


def _ow_deal_by_id(did):
    return next(d for d in lf.get_deals_list() if d["id"] == did)


def _ow_sell_ids(pid):
    return sorted(d["id"] for d in lf.get_firm_sell_deals(pid))


# --- the helper itself (rule-independent)
_ow_fixture(None)
check("ownership: closed Sell deals come from the closed-deals list in this fixture",
      {9107, 9108} <= {d["id"] for d in lf.get_deals_list()}
      and not any(d["id"] in (9107, 9108) for d in _ow_live))
check("ownership helper: Sell primary + firm colleague (company_id) + same corporate domain are owners; "
      "the linked buyer is a counterparty",
      lf.sell_deal_owner_person_ids(_ow_deal_by_id(9101)) == {OW_SAM, OW_SUE, OW_DOM})
check("ownership helper: 1:1 Sell deal -> only the seller owns it",
      lf.sell_deal_owner_person_ids(_ow_deal_by_id(9103)) == {OW_SAM})
check("ownership helper: free-mail people stay individual (gmail co-linked person is a counterparty)",
      lf.sell_deal_owner_person_ids(_ow_deal_by_id(9106)) == {OW_GAIL})
check("ownership helper: Buy deals never make anyone an owner",
      lf.sell_deal_owner_person_ids(_ow_deal_by_id(9104)) == frozenset()
      and lf._deal_owner_ids(_ow_deal_by_id(9104)) == frozenset())
check("ownership helper: primary_contact.id alone is enough; no primary at all -> every linked person",
      lf._deal_primary_contact_id({"primary_contact": {"id": "804"}}) == OW_RAY
      and lf.sell_deal_owner_person_ids(dict(_ow_deal_by_id(9101), primary_contact_id=None, primary_contact=None))
      == {OW_SAM, OW_SUE, OW_DOM, OW_RAY})

# --- legacy (default): old behavior
check("ownership: OWNERSHIP_RULE unset -> 'legacy'", lf._ownership_rule() == "legacy")
check("legacy: every linked person owns a Sell deal (Ray, Bob, Gus are tenants)",
      all(lf._resolve_tenant(e) is not None for e in ("ray@raycap.com", "bob@gmail.com", "gus@gmail.com")))
check("legacy: Ray sees Alpha Co's Sell deal in his book and may act on it",
      9101 in _ow_sell_ids(OW_RAY) and lf._tenant_can_act_on_deal("ray@raycap.com", _ow_deal_by_id(9101)))
check("legacy: Buy-deal-only person is never a tenant", lf._resolve_tenant("bea@beacap.com") is None)

# --- primary rule
_ow_fixture("primary")
check("primary: rule read from the env var", lf._ownership_rule() == "primary")
check("primary: seller + firm colleague + domain teammate are tenants and own Alpha Co",
      all(lf._resolve_tenant(e) is not None for e in ("sam@sellcap.com", "sue@othermail.io", "dom@sellcap.com"))
      and 9101 in _ow_sell_ids(OW_SAM) and 9101 in _ow_sell_ids(OW_SUE)
      and lf._tenant_can_act_on_deal("sue@othermail.io", _ow_deal_by_id(9101)))
check("primary: linked buyer on a 1:1 Sell deal is a counterparty -- not a tenant, no owner views/actions",
      lf._resolve_tenant("bob@gmail.com") is None
      and not lf._tenant_can_act_on_deal("bob@gmail.com", _ow_deal_by_id(9103))
      and lf._tenant_email_for_deal(_ow_deal_by_id(9103)) == "sam@sellcap.com")
check("primary: free-mail co-linked person gets no tenancy from someone else's Sell deal",
      lf._resolve_tenant("gus@gmail.com") is None and lf._resolve_tenant("gail@gmail.com") is not None)
check("primary: Ray-like buyer keeps tenancy for his own Sell deal only",
      lf._resolve_tenant("ray@raycap.com") is not None and _ow_sell_ids(OW_RAY) == [9102]
      and not lf._tenant_can_act_on_deal("ray@raycap.com", _ow_deal_by_id(9101)))
check("primary: Ray's Buy deals never show as his firm's intros (he's the buyer)",
      not any(d["id"] in (9104, 9105) for d in lf.get_firm_deals(OW_RAY)))
check("primary: the seller's firm sees the Buy trade deal as its intro, not Ray's original order",
      [d["id"] for d in lf.get_firm_matched_buy_deals(OW_SAM, "Alpha Co")] == [9104])
check("primary: Buy trade deal storage resolves to the seller, never the buyer (even though Ray indexes first)",
      lf._tenant_email_for_deal(_ow_deal_by_id(9104)) == "sam@sellcap.com"
      and lf._tenant_email_for_deal(_ow_deal_by_id(9101)) == "sam@sellcap.com")
check("primary: Buy deals grant no ownership -- Buy-only person is not a tenant",
      lf._resolve_tenant("bea@beacap.com") is None)
check("primary: compare 'Your offering' / nudge list use owners only (Ray excluded)",
      "ray@raycap.com" not in [r["email"] for r in lf._compare_nudge_recipients(_ow_deal_by_id(9101))]
      and "sam@sellcap.com" in [r["email"] for r in lf._compare_nudge_recipients(_ow_deal_by_id(9101))])
_ow_stage_calls = []
_ow_saved_stage = lf._pipeline_update_deal_stage, lf._read_identity_email
lf._pipeline_update_deal_stage = lambda deal_id, stage_id: (_ow_stage_calls.append((deal_id, stage_id)) or (True, None))
lf._read_identity_email = lambda event: "ray@raycap.com"
check("primary: counterparty Hold on the seller's live deal -> 403, no Pipeline call",
      lf._handle_deal_stage({"body": json.dumps({"deal_id": "9101", "target": "hold"})})["statusCode"] == 403
      and _ow_stage_calls == [])
lf._pipeline_update_deal_stage, lf._read_identity_email = _ow_saved_stage

# --- legacy again: Ray's old view is back
_ow_fixture("legacy")
check("legacy (explicit): Ray is treated as Alpha Co's owner exactly as before",
      9101 in _ow_sell_ids(OW_RAY) and lf._resolve_tenant("bob@gmail.com") is not None)

# --- closed Sell deals: read-only archive (both rules)
for _ow_rule in ("legacy", "primary"):
    _ow_s3, _ow_table = _ow_fixture(_ow_rule)
    _ow_stage_calls.clear()
    lf._pipeline_update_deal_stage = lambda deal_id, stage_id: (_ow_stage_calls.append((deal_id, stage_id))
                                                               or (True, None))
    lf._read_identity_email = lambda event: "sam@sellcap.com"
    _ow_codes = {(did, tgt): lf._handle_deal_stage({"body": json.dumps({"deal_id": did, "target": tgt})})["statusCode"]
                 for did in ("9107", "9108") for tgt in ("hold", "cancel", "reactivate", "reopen")}
    check(f"closed ({_ow_rule}): tenant stage writes / Re-Open on Won + Obsolete (closed-list) deals -> 409, "
          "nothing written",
          set(_ow_codes.values()) == {409} and _ow_stage_calls == [] and not _ow_table.updates)
    _ow_dl = lf._handle_update_intro({"body": json.dumps({"deal_id": "9108", "deadline": "2030-01-01"})})
    check(f"closed ({_ow_rule}): tenant deadline edit on a closed deal -> 409", _ow_dl["statusCode"] == 409)
    _ow_saved_status = lf._pipeline_update_deal_status
    _ow_status_calls = []
    lf._pipeline_update_deal_status = lambda *a, **k: (_ow_status_calls.append(a) or (True, None))
    _ow_in = lf._handle_update_intro({"body": json.dumps({"deal_id": "9109", "flag": "stalled"})})
    check(f"closed ({_ow_rule}): tenant intro status write on an intro of a closed Sell deal -> 409, no Pipeline call",
          _ow_in["statusCode"] == 409 and json.loads(_ow_in["body"])["error"] == lf.CLOSED_DEAL_READ_ONLY_MSG
          and _ow_status_calls == [])
    lf._read_identity_email = lambda event: None
    _ow_adm = lf._handle_deal_stage({"body": json.dumps({"deal_id": "9108", "target": "reopen", "key": ADMIN_KEY})})
    check(f"closed ({_ow_rule}): admin Re-Open still works (200, Pipeline PUT to Inquiry)",
          _ow_adm["statusCode"] == 200 and _ow_stage_calls == [("9108", lf.STAGE_INQUIRY)])
    _ow_adm_in = lf._handle_update_intro({"body": json.dumps({"deal_id": "9109", "flag": "stalled", "key": ADMIN_KEY})})
    check(f"closed ({_ow_rule}): admin intro status write on the same intro is not blocked",
          _ow_adm_in["statusCode"] == 200)
    lf._pipeline_update_deal_status = _ow_saved_status
    lf._pipeline_update_deal_stage, lf._read_identity_email = _ow_saved_stage

_ow_fixture("primary")
_ow_t = lf._resolve_tenant("sam@sellcap.com")
_ow_md = body_only(lf.render_my_deals_page("Sam", deals=lf.get_firm_deals(OW_SAM), key=None, view_as=None,
                                           edit_mode=False, person_id=OW_SAM, anon_key_email="sam@sellcap.com"))
_ow_arch = _ow_md.split('<details class="closed-out-section mydeals-archived">')[1].split("</details>")[0]
check("closed UI: My Deals archived rows (closed-list deals) carry no Update/Reopen/update-form link",
      "Zeta Co" in _ow_arch and "Omega Co" in _ow_arch and "Reopen" not in _ow_arch
      and lf.DEAL_UPDATE_FORM_URL not in _ow_arch and "update-cancel-btn" not in _ow_arch)
_ow_cp = lf.render_company_page("Omega Co", "Sam", _ow_t, "sam@sellcap.com", "mydeals")
check("closed UI: tenant company page of a closed deal has no Re-Open, Reopen, update link or editors",
      'class="reopen-deal-btn"' not in _ow_cp and "Reopen &rarr;" not in _ow_cp
      and "?deal_id=9108" not in _ow_cp and "dc-deadline-edit" not in _ow_cp and "dc-net-edit" not in _ow_cp)
_ow_cp_admin = lf.render_company_page("Omega Co", "Admin", _ow_t, "sam@sellcap.com", "mydeals",
                                      key=ADMIN_KEY, view_as="sam@sellcap.com", edit_mode=True)
check("closed UI: admin Admin view keeps Re-Open Deal and Reopen on the same card",
      'class="reopen-deal-btn" data-deal-id="9108"' in _ow_cp_admin and "Reopen &rarr;" in _ow_cp_admin)

# --- ?view=ownership
_ow_fixture("legacy")
_ow_rep = lf.ownership_report()
check("ownership page: computed under the primary rule even while the flag is legacy -- retag lists the "
      "live Sell deals with 2+ firms (Alpha, Beta, Gamma), never Ray's own, Buy deals or closed deals",
      [r["deal_id"] for r in _ow_rep["retag"]] == ["9101", "9103", "9106"])
_ow_alpha = _ow_rep["retag"][0]
check("ownership page: retag row carries company, deal name, Pipeline link, primary and the other linked people",
      _ow_alpha["company"] == "Alpha Co" and _ow_alpha["url"] == "https://app.pipelinecrm.com/deals/9101"
      and _ow_alpha["primary"]["email"] == "sam@sellcap.com"
      and [(o["name"], o["email"], o["firm"]) for o in _ow_alpha["others"]] == [("Ray Buyer", "ray@raycap.com", "Ray Cap")])
check("ownership page: access changes = Ray (keeps own tenancy), Bob and Gus (lose it), with the reason",
      sorted((a["person_id"], a["deal"]["deal_id"], a["keeps_tenancy"]) for a in _ow_rep["access"])
      == [(OW_RAY, "9101", True), (OW_BOB, "9103", False), (OW_GUS, "9106", False)]
      and all(a["reason"] == "not primary / not at primary's firm" for a in _ow_rep["access"]))
_ow_page = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": {"key": ADMIN_KEY, "view": "ownership"}}, None)
check("ownership page: admin GET renders both sections with the exact retag header; only POST is the review mark",
      _ow_page["statusCode"] == 200 and "Live Sell deals to retag (3)" in _ow_page["body"]
      and lf.OWNERSHIP_RETAG_HEADER.replace("'", "&#x27;") in _ow_page["body"].replace("'", "&#x27;")
      and "Access changes when the switch is on (3 people, 3 deal links)" in _ow_page["body"]
      and "<form" not in _ow_page["body"]
      and re.findall(r"fetch\('([^']*)'", _ow_page["body"]) == ["?action=ownership_review"])
check("ownership page: non-admin -> 403",
      lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                         "queryStringParameters": {"view": "ownership"},
                         "cookies": [tenant_cookie("sam@sellcap.com")]}, None)["statusCode"] == 403)
check("ownership page: linked from the admin strip only",
      "view=ownership" in lf._nav_html("overview", "Admin", key=ADMIN_KEY)
      and "view=ownership" not in lf._nav_html("overview", "Sam", account_email="sam@sellcap.com"))

# --- Demand Board with a Buy trade deal present
_ow_fixture("primary", interest={"Alpha Co": [OW_RAY]})
_ow_row = next(r for r in lf._build_table() if r["company"] == "Alpha Co")
check("demand: buyer with an original Buy order AND a Buy trade deal counts once (Demand Board total)",
      _ow_row["total"] == 1)
check("demand: Buyer Demand tiles list the buyer once", [b["person_id"] for b in lf.get_company_buyer_details("Alpha Co")]
      == [OW_RAY])
_ow_fixture("primary", interest={"Alpha Co": [OW_RAY, OW_RAY, OW_SAM]})
_ow_row = next(r for r in lf._build_table() if r["company"] == "Alpha Co")
check("demand: duplicate interest ids count once and the seller linked to the Buy trade deal is never a buyer",
      _ow_row["total"] == 1 and [b["person_id"] for b in lf.get_company_buyer_details("Alpha Co")] == [OW_RAY]
      and lf._trade_deal_sellers_by_company()["alpha co"] == {str(OW_SAM)})
check("demand: a buyer who is primary on a Buy deal is never dropped as a 'seller'",
      str(OW_RAY) not in lf._trade_deal_sellers_by_company().get("alpha co", set()))

os.environ.pop("OWNERSHIP_RULE", None)
lf.urllib.request.urlopen = _ow_saved_urlopen
reset_caches()

# ======================================================================
# SECTION: deal-note owner never the buyer (buyer who is also a seller tenant)
# ======================================================================
_dn_names = ("_deal_is_sell", "_buy_deal_side_ids", "_seller_email_order", "_tenant_index_req", "_firm_person_ids",
             "get_deals_list", "_is_matched_or_later_buy_deal", "_deal_linked_person_ids", "_tenant_index",
             "_tenant_team", "get_intro_details", "get_my_matched_buy_deals", "_resolve_intro_status",
             "_team_owned_buy_deals")
_dn_saved = {n: getattr(lf, n) for n in _dn_names}
DN_BUYER, DN_SELLER, DN_VIEWAS_PID = 1309687264, 7001, 7002
DN_BUYER_EMAIL, DN_SELLER_EMAIL, DN_VIEWAS_EMAIL = "abishek@t2d3.capital", "sella@sellerco.com", "vas@vasco.com"
_dn_deal = {"id": 9901, "name": "Varda buy", "company": {"name": "Varda"}, "primary_contact_id": DN_BUYER}
_dn_linked = {DN_BUYER}
lf._deal_is_sell = lambda d: False
lf._buy_deal_side_ids = lambda d: set(_dn_linked)
lf._deal_linked_person_ids = lambda d: set(_dn_linked)
lf._tenant_index_req = lambda: {}
lf._seller_email_order = lambda idx: {DN_BUYER: (0, DN_BUYER_EMAIL), DN_SELLER: (1, DN_SELLER_EMAIL)}
lf._firm_person_ids = lambda pid: frozenset({pid})
lf.get_deals_list = lambda *a, **k: [_dn_deal]
lf._is_matched_or_later_buy_deal = lambda d: True
lf._tenant_index = lambda: {DN_SELLER_EMAIL: {"name": "Sella Co"}, DN_BUYER_EMAIL: {"name": "Abishek Surendran"}}
lf._tenant_team = lambda e: {"domain": e.split("@")[1], "member_emails": [e]} if e else None
lf.get_intro_details = lambda *a, **k: ({}, None)
lf.get_my_matched_buy_deals = lambda pid: [_dn_deal]
lf._team_owned_buy_deals = lambda pid, e: [(_dn_deal, False)]
lf._resolve_intro_status = lambda d, e: {"disclosed": True}

_dn_admin = lf._buyer_deal_note_inputs_html(DN_BUYER, None, None, True)
check("deal notes: buyer who is a seller tenant never gets a card for his own intro (no other seller -> no card)",
      _dn_admin == "" and lf._tenant_email_for_deal(_dn_deal, exclude_person_ids={DN_BUYER}) is None)
check("deal notes: owner write partition never the buyer (update_intro / can_act helper)",
      lf._buy_deal_owner_email(_dn_deal) is None)
_dn_linked = {DN_BUYER, DN_SELLER}
_dn_admin = lf._buyer_deal_note_inputs_html(DN_BUYER, None, None, True)
check("deal notes: admin card resolves to the real seller, never the buyer or his team",
      "Deal notes: Varda · Sella Co" in _dn_admin and "Abishek" not in _dn_admin
      and "t2d3.capital" not in _dn_admin and "sellerco.com" in _dn_admin
      and lf._buy_deal_owner_email(_dn_deal) == DN_SELLER_EMAIL)
_dn_tenant_va = {"person_id": DN_VIEWAS_PID, "name": "VAS"}
_dn_va = lf._buyer_deal_note_inputs_html(DN_BUYER, _dn_tenant_va, DN_VIEWAS_EMAIL, True, view_as=DN_VIEWAS_EMAIL)
check("deal notes: admin with view_as gets the view_as tenant's cards + visibility text",
      "Deal notes: Varda</h2>" in _dn_va and "Visible to your team at vasco.com and Gracia Group." in _dn_va
      and "Sella Co" not in _dn_va)
_dn_self = lf._buyer_deal_note_inputs_html(DN_BUYER, {"person_id": DN_BUYER}, DN_BUYER_EMAIL, False)
check("deal notes: the buyer viewing his own page as a tenant gets no deal-note card", _dn_self == "")
for _n, _f in _dn_saved.items():
    setattr(lf, _n, _f)
reset_caches()


# ======================================================================
# SECTION: ownership page "Reviewed" marks (Dynamo only)
# ======================================================================
def _rv_post(body):
    lf._req_cache_reset()
    return lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": {"action": "ownership_review"},
                              "body": json.dumps(body)}, None)


def _rv_page():
    lf._req_cache_reset()
    return lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": {"key": ADMIN_KEY, "view": "ownership"}}, None)["body"]


def _rv_rows(page, section):
    return re.findall(r'<tr class="ow-row" data-section="' + section + r'" data-deal-id="(\d+)" '
                      r'data-reviewed="([01])">(.*?)</tr>', page, flags=re.S)


def _rv_progress(page, section):
    m = re.search(r'id="ow-progress-' + section + r'" data-section="' + section + r'"><span class="ow-done">(\d+)'
                  r'</span> of <span class="ow-total">(\d+)</span> reviewed', page)
    return (int(m.group(1)), int(m.group(2))) if m else None


_rv_s3, _rv_table = _ow_fixture("legacy")
_rv_net = []
lf.urllib.request.urlopen = lambda *a, **k: (_rv_net.append(a) or _cd_raise())
ses_before = len(ses_calls)
_rv_p0 = _rv_page()
check("review: every row in both sections has an unticked 'Reviewed' checkbox, Hide reviewed on by default",
      len(_rv_rows(_rv_p0, "retag")) == 3 and len(_rv_rows(_rv_p0, "access")) == 3
      and _rv_p0.count('class="ow-rv-box"') == 6 and " checked> Reviewed" not in _rv_p0
      and '<input type="checkbox" id="ow-hide-reviewed" checked> Hide reviewed' in _rv_p0)
check("review: progress 'X of N reviewed' under each heading (0 of 3 / 0 of 3)",
      _rv_progress(_rv_p0, "retag") == (0, 3) and _rv_progress(_rv_p0, "access") == (0, 3))

_rv_r = _rv_post({"key": ADMIN_KEY, "deal_id": "9101", "reviewed": True})
_rv_rec = next((i for i in _rv_table.items if i.get("sk") == "review#9101"), None)
check("review: tick saves immediately -> 200 + Dynamo record {deal_id, reviewed_at, actor, fingerprint}",
      _rv_r["statusCode"] == 200 and json.loads(_rv_r["body"])["label"].startswith("Reviewed ")
      and _rv_rec is not None and _rv_rec["tenant"] == lf.OWNERSHIP_REVIEW_PARTITION
      and _rv_rec["deal_id"] == "9101" and _rv_rec["reviewed"] is True and _rv_rec["actor"] == "admin"
      and _rv_rec["reviewed_at"].endswith("Z")
      and _rv_rec["fingerprint"] == f"{lf.DEAL_SIDE_SELL_ID}|{OW_SAM}|{OW_SAM},{OW_SUE},{OW_DOM},{OW_RAY}"
      and any(str(p.get("sk", "")).startswith("audit#ownership_review#9101#") for p in _rv_table.puts))
_rv_p1 = _rv_page()
_rv_retag1 = {i: (rv, body) for i, rv, body in _rv_rows(_rv_p1, "retag")}
_rv_dt = lf._parse_dt(_rv_rec["reviewed_at"])
check("review: persists across loads -- ticked with 'Reviewed <Mon D>' in both sections",
      _rv_retag1["9101"][0] == "1" and 'data-deal-id="9101" checked> Reviewed' in _rv_retag1["9101"][1]
      and f"Reviewed {_rv_dt.strftime('%b')} {_rv_dt.day}" in _rv_retag1["9101"][1]
      and all(rv == "1" for i, rv, _b in _rv_rows(_rv_p1, "access") if i == "9101"))
check("review: progress counts per section (1 of 3 retag, 1 of 3 access)",
      _rv_progress(_rv_p1, "retag") == (1, 3) and _rv_progress(_rv_p1, "access") == (1, 3))
check("review: Hide reviewed filters client-side on data-reviewed (script hides reviewed rows, toggle re-applies)",
      "r.hidden = !!(h && r.getAttribute('data-reviewed') === '1')" in _rv_p1
      and "hide.addEventListener('change', apply)" in _rv_p1
      and "fetch('?action=ownership_review'" in _rv_p1 and f'var OW_KEY = "{ADMIN_KEY}"' in _rv_p1)

_rv_r = _rv_post({"key": ADMIN_KEY, "deal_id": "9101", "reviewed": False})
_rv_p2 = _rv_page()
check("review: unticking brings the row back (data-reviewed 0) and keeps the old review for history",
      _rv_r["statusCode"] == 200 and all(rv == "0" for i, rv, _b in _rv_rows(_rv_p2, "retag") if i == "9101")
      and _rv_progress(_rv_p2, "retag") == (0, 3)
      and next(i for i in _rv_table.items if i.get("sk") == "review#9101")["reviewed_at"] == _rv_rec["reviewed_at"])

_rv_post({"key": ADMIN_KEY, "deal_id": "9103", "reviewed": True})
# Bob is dropped from the 1:1 deal and Ray linked instead -> fingerprint changes.
_rv_changed = [dict(d, people=[{"id": OW_SAM}, {"id": OW_RAY}]) if d["id"] == 9103 else d for d in _ow_live]
_rv_s3.objs[lf.DEALS_KEY] = {"deals": _rv_changed}
reset_caches()
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
_rv_p3 = _rv_page()
_rv_beta = [(rv, b) for i, rv, b in _rv_rows(_rv_p3, "retag") if i == "9103"]
check("review: fingerprint change -> unticked with amber 'Changed since review', counted as not reviewed",
      _rv_beta and _rv_beta[0][0] == "0" and "Changed since review" in _rv_beta[0][1]
      and 'data-deal-id="9103" checked' not in _rv_beta[0][1] and _rv_progress(_rv_p3, "retag")[0] == 0
      and next(i for i in _rv_table.items if i.get("sk") == "review#9103")["reviewed"] is True)

_rv_n = len(_rv_table.puts)
check("review: non-admin POST rejected (no key / wrong key) -> 403, nothing written",
      _rv_post({"deal_id": "9101", "reviewed": True})["statusCode"] == 403
      and _rv_post({"key": "nope", "deal_id": "9101", "reviewed": True})["statusCode"] == 403
      and len(_rv_table.puts) == _rv_n)
check("review: bad body -> 400, unknown deal -> 404, GET -> 405",
      _rv_post({"key": ADMIN_KEY, "deal_id": "9101", "reviewed": "yes"})["statusCode"] == 400
      and _rv_post({"key": ADMIN_KEY, "deal_id": "123456", "reviewed": True})["statusCode"] == 404
      and lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                             "queryStringParameters": {"action": "ownership_review"}}, None)["statusCode"] == 405)
_rv_s3.objs[lf.DEALS_KEY] = {"deals": [dict(d, custom_fields={lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID]})
                                      if d["id"] == 9103 else d for d in _rv_changed]}
reset_caches()
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
_rv_p4 = _rv_page()
check("review: a deal retagged to Buy drops off both sections; its record is ignored",
      "9103" not in [i for i, _rv, _b in _rv_rows(_rv_p4, "retag") + _rv_rows(_rv_p4, "access")]
      and _rv_progress(_rv_p4, "retag")[1] == 2)
check("review: no Pipeline calls and no emails from any review action",
      _rv_net == [] and len(ses_calls) == ses_before)

os.environ.pop("OWNERSHIP_RULE", None)
lf.urllib.request.urlopen = _ow_saved_urlopen
reset_caches()


# ======================================================================
# SECTION: admin strip Ownership badge (unreviewed deal count)
# ======================================================================
def _ob_strip(key=ADMIN_KEY, **kw):
    lf._req_cache_reset()
    html = lf._nav_html("overview", "Admin", key=key, **kw)
    m = re.search(r'view=ownership"[^>]*>Ownership(.*?)</a>', html, flags=re.S)
    return html, (m.group(1) if m else None)


def _ob_count(inner):
    m = re.search(r'<span class="gg-admin-strip-badge"[^>]*>(\d+)</span>', inner or "")
    return int(m.group(1)) if m else None


_ob_s3, _ob_table = _ow_fixture("legacy")
_ob_saved_urlopen = lf.urllib.request.urlopen
lf.urllib.request.urlopen = lambda *a, **k: _cd_raise()
check("ownership badge: 3 distinct unreviewed deals across both sections -> red pill 'Ownership 3'",
      _ob_count(_ob_strip()[1]) == 3 and ".gg-admin-strip .gg-admin-strip-badge {" in lf.NAV_CSS
      and "background: #DC2626" in lf.NAV_CSS.split(".gg-admin-strip-badge {")[1][:200])
_rv_post({"key": ADMIN_KEY, "deal_id": "9101", "reviewed": True})
_rv_post({"key": ADMIN_KEY, "deal_id": "9103", "reviewed": True})
check("ownership badge: reviewed deals drop out of the count (3 -> 1)", _ob_count(_ob_strip()[1]) == 1)
_ob_s3.objs[lf.DEALS_KEY] = {"deals": [dict(d, people=[{"id": OW_SAM}, {"id": OW_RAY}]) if d["id"] == 9103 else d
                                      for d in _ow_live]}
reset_caches()
lf._closed_deals_cache["fetched_at"] = None
lf._closed_deals_cache["deals"] = None
check("ownership badge: 'Changed since review' counts as unreviewed (1 -> 2)", _ob_count(_ob_strip()[1]) == 2)
_rv_post({"key": ADMIN_KEY, "deal_id": "9103", "reviewed": True})
_rv_post({"key": ADMIN_KEY, "deal_id": "9106", "reviewed": True})
_ob_html0, _ob_inner0 = _ob_strip()
check("ownership badge: hidden at 0 (plain 'Ownership' link, no pill)",
      _ob_inner0 == "" and "gg-admin-strip-badge" not in _ob_html0)
_rv_post({"key": ADMIN_KEY, "deal_id": "9106", "reviewed": False})
check("ownership badge: count is the same number the page's own computation gives",
      _ob_count(_ob_strip()[1]) == 1
      == len({d["deal_id"] for d in lf.ownership_report()["retag"] + [a["deal"] for a in lf.ownership_report()["access"]]
              if d["review"] != "reviewed"}))
lf._req_cache_reset()
check("ownership badge: never for tenants / buyers (no admin strip, no badge, no count computed)",
      "gg-admin-strip-badge" not in lf._nav_html("overview", "Sam", account_email="sam@sellcap.com")
      and "view=ownership" not in lf._nav_html("overview", "Sam", account_email="sam@sellcap.com")
      and lf._ownership_badge_html(None) == "" and lf._ownership_badge_html("wrong-key") == "")
_ob_saved_report = lf.ownership_report
lf.ownership_report = lambda: (_ for _ in ()).throw(RuntimeError("dynamo down"))
_ob_html_fail, _ob_inner_fail = _ob_strip()
lf.ownership_report = _ob_saved_report
check("ownership badge: computation failure -> link still renders, no badge",
      _ob_inner_fail == "" and 'view=ownership' in _ob_html_fail and "gg-admin-strip-badge" not in _ob_html_fail)
_ob_calls = []
lf.ownership_report = lambda: (_ob_calls.append(1), _ob_saved_report())[1]
lf._req_cache_reset()
lf._nav_html("overview", "Admin", key=ADMIN_KEY)
lf._nav_html("mydeals", "Admin", key=ADMIN_KEY)
lf.ownership_report = _ob_saved_report
check("ownership badge: computed at most once per request (memoized)", len(_ob_calls) == 1)

os.environ.pop("OWNERSHIP_RULE", None)
lf.urllib.request.urlopen = _ow_saved_urlopen
reset_caches()

# ======================================================================
# Generic onboarding link: "Add your first position" + deal-fresh instant access
# ======================================================================
import html as _ob_html_mod
import urllib.parse as _ob_up


def _np_href(body):
    m = re.search(r'<a class="gg-btn" href="([^"]+)"[^>]*>Add your first position', body)
    return _ob_html_mod.unescape(m.group(1)) if m else None


def _np_sso_email(href):
    if not href or not href.startswith(lf.ADD_DEAL_FORM_URL + "&sso="):
        return None
    return lf._verify_sso_handoff(_ob_up.unquote(href.split("&sso=", 1)[1]))


_np_people = {"people": [
    {"id": 1501, "full_name": "Sal Seller", "email": "sal@sellerfund.com", "company_id": 9101,
     "company_name": "Seller Fund", "custom_fields": {}},
    {"id": 1502, "full_name": "Nina New", "email": "nina@newco.com", "company_id": 9102,
     "company_name": "NewCo Capital", "custom_fields": {}},
    {"id": 1503, "full_name": "Pete Pipe", "email": "pete@pipeco.com",
     "emails": [{"address": "pete.alt@gmail.com"}], "company_id": 9103,
     "company_name": "PipeCo", "custom_fields": {}},
    {"id": 1504, "full_name": "Ivan Broker", "email": "ivan@brokerco2.com", "company_id": 9104,
     "company_name": "BrokerCo", "custom_fields": _ir_cf([6577160])},
    {"id": 1505, "full_name": "Rita Ref", "email": "rita@refclient.com", "company_id": 9105,
     "company_name": "Ref Client", "custom_fields": _ir_cf(None, [lf.PDR_REFERRAL_CLIENT])},
    {"id": 1506, "full_name": "Rae Maker", "email": "rae2@rainmakersecurities.com", "company_id": 9106,
     "company_name": "Rae LLC", "custom_fields": {}},
    {"id": 1507, "full_name": "Pia Platform", "email": "pia2@equityzen.com", "company_id": 9107,
     "company_name": "EquityZen", "custom_fields": {}},
    {"id": 1508, "full_name": "Bo Buyer", "email": "bo@buyerco.com", "company_id": 9108,
     "company_name": "BuyerCo", "custom_fields": {}},
]}
_np_deals = [_tt_sell(995001, "Existing Co", 1501)]


def _np_fresh_sell(did, pid, email=None, name=None, side="sell"):
    d = {"id": did, "name": f"New {did}", "company": {"name": f"Fresh Co {did}"},
         "deal_stage": {"id": lf.STAGE_HOLD},
         "custom_fields": cf_sell() if side == "sell" else cf_status(None),
         "primary_contact_id": pid, "people": [{"id": pid}], "updated_at": "2026-11-09T10:00:00Z",
         "created_at": "2026/11/01 10:00:00 +0000"}
    pc = {"id": pid}
    if email is not None:
        pc["email"] = email
    if name is not None:
        pc["name"] = name
    d["primary_contact"] = pc
    return d


def _np_fixture(fresh=(), listable=True):
    objs = {lf.PEOPLE_KEY: _np_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": list(_np_deals)}}
    for d in fresh:
        objs[f"deal-fresh/{d['id']}.json"] = {"fetched_at": "2026-11-09T10:00:00+00:00", "deal": d}
    s3, table = use_fixture(objs)
    if listable:
        s3 = FakeS3List(objs)
        FakeBoto3.S3 = s3
        reset_caches()
    return s3, table


_saved_np_ir = lf.INTERMEDIARY_RULE_ENABLED
lf.INTERMEDIARY_RULE_ENABLED = True

# --- 1. Not-a-tenant page: button for unblocked, nothing for blocked ---
_np_fixture()
_np_body = _tt_get("nina@newco.com")["body"]
_np_h = _np_href(_np_body)
check("onboarding: unblocked non-tenant sees 'Add your first position' button",
      _np_h is not None and lf.NOT_ENABLED_MESSAGE in _np_body)
check("onboarding: button is the New Order (_add_deal_url) link signed for the viewer",
      _np_sso_email(_np_h) == "nina@newco.com")
check("onboarding: mailto sell-order line replaced for the unblocked non-tenant",
      "Submit a sell order" not in _np_body and "mailto:" not in _np_body.split("rms-disclosure")[0])
check("onboarding: raised headline still on the page",
      lf._message_page("Not enabled", lf.NOT_ENABLED_MESSAGE, show_sell_cta=True,
                       add_position_url="https://x/y").count("Add your first position") == 1)
for _np_b_email, _np_b_kind in (("ivan@brokerco2.com", "intermediary"), ("rita@refclient.com", "referral_client"),
                                ("rae2@rainmakersecurities.com", "rainmaker"), ("pia2@equityzen.com", "platform")):
    lf._req_cache_reset()
    check(f"onboarding: {_np_b_kind} block reason detected", lf._tenant_block_reason(_np_b_email) == _np_b_kind)
    _np_bb = _tt_get(_np_b_email)["body"]
    check(f"onboarding: blocked {_np_b_kind} sees no Add-position button", "Add your first position" not in _np_bb)
_np_rita = _tt_get("rita@refclient.com")["body"]
check("onboarding: referral_client page unchanged (still the mailto sell-order line)",
      "Submit a sell order" in _np_rita and lf.NOT_ENABLED_MESSAGE in _np_rita)
_saved_np_secret = lf.IDENTITY_SECRET
lf.IDENTITY_SECRET = ""
_np_nosecret = lf._message_page("Not enabled", lf.NOT_ENABLED_MESSAGE, show_sell_cta=True,
                                add_position_url=lf._add_deal_url("nina@newco.com"))
lf.IDENTITY_SECRET = _saved_np_secret
check("onboarding: no IDENTITY_SECRET -> no broken button, mailto fallback",
      "Add your first position" not in _np_nosecret and "Submit a sell order" in _np_nosecret)

# --- 2. Instant access from the deal-fresh overlay ---
_np_s3, _ = _np_fixture([_np_fresh_sell(996001, 1502, email="Nina@NewCo.com", name="Nina N.")])
lf._req_cache_reset()
_np_t = lf._resolve_tenant("nina@newco.com")
check("fresh: Sell deal with matching primary_contact.email grants tenancy (case-insensitive)",
      _np_t is not None and _np_t["person_id"] == 1502 and _np_t["name"] == "Nina N."
      and _np_t["company_name"] == "NewCo Capital" and _np_t["company_id"] == 9102 and _np_t["team_domain"] is None)
check("fresh: not written to the hourly index", "nina@newco.com" not in lf._tenant_index())
_np_put_before = len(_np_s3.put_calls)
_np_r = _tt_get("nina@newco.com")
check("fresh: dashboard renders instead of the not-a-tenant page",
      _np_r["statusCode"] == 200 and lf.NOT_ENABLED_MESSAGE not in _np_r["body"]
      and "Add your first position" not in _np_r["body"])
check("fresh: nothing written for the fresh-tenant check",
      not [c for c in _np_s3.put_calls[_np_put_before:] if "fresh" in c["Key"] or "tenant" in c["Key"]])

_np_fixture([_np_fresh_sell(996002, 1503)])  # no primary_contact.email; id -> people-slim emails
lf._req_cache_reset()
_np_p = lf._resolve_tenant("pete.alt@gmail.com")
check("fresh: primary_contact_id -> people-slim email match (any email on the record)",
      _np_p is not None and _np_p["person_id"] == 1503 and _np_p["name"] == "Pete Pipe"
      and lf._resolve_tenant("PETE@pipeco.com") is not None)

_np_fixture([_np_fresh_sell(996003, 1508, email="bo@buyerco.com", side="buy")])
lf._req_cache_reset()
check("fresh: Buy deal never grants tenancy", lf._resolve_tenant("bo@buyerco.com") is None)
check("fresh: Buy deal -> still the not-a-tenant page",
      lf.NOT_ENABLED_MESSAGE in _tt_get("bo@buyerco.com")["body"])

_np_fixture([_np_fresh_sell(996004, 1502, email="nina@newco.com")])
lf._req_cache_reset()
check("fresh: non-matching email gets nothing", lf._resolve_tenant("someone@else.com") is None
      and lf._resolve_tenant("sal@sellerfund.com") is not None)

_np_fixture([_np_fresh_sell(996005, 1504, email="ivan@brokerco2.com"),
             _np_fresh_sell(996006, 1505, email="rita@refclient.com"),
             _np_fresh_sell(996007, 1506, email="rae2@rainmakersecurities.com")])
lf._req_cache_reset()
check("fresh: blocked people never get tenancy from a fresh Sell deal",
      all(lf._resolve_tenant(e) is None for e in ("ivan@brokerco2.com", "rita@refclient.com",
                                                     "rae2@rainmakersecurities.com")))
check("fresh: blocked intermediary keeps the Partner Desk page",
      "partner-desk" in _tt_get("ivan@brokerco2.com")["body"])

_np_fixture([_np_fresh_sell(996008, 1502, email="nina@newco.com")])
lf.TENANT_BLOCKLIST.add("nina@newco.com")
lf._req_cache_reset()
check("fresh: TENANT_BLOCKLIST wins", lf._resolve_tenant("nina@newco.com") is None)
lf.TENANT_BLOCKLIST.discard("nina@newco.com")

_np_fixture([_np_fresh_sell(996009, 1502, email="nina@newco.com")], listable=False)  # LIST unavailable
lf._req_cache_reset()
check("fresh: overlay LIST failure -> old behavior (not a tenant)", lf._resolve_tenant("nina@newco.com") is None)
check("fresh: overlay failure -> not-a-tenant page with the Add-position button",
      _np_href(_tt_get("nina@newco.com")["body"]) is not None)

_np_s3f, _ = _np_fixture([_np_fresh_sell(996010, 1502, email="nina@newco.com")])
_np_s3f.get_object = lambda Bucket, Key: (_ for _ in ()).throw(RuntimeError("s3 down")) \
    if Key.startswith("deal-fresh/") else FakeS3.get_object(_np_s3f, Bucket, Key)
lf._req_cache_reset()
check("fresh: overlay GET failure -> not a tenant", lf._resolve_tenant("nina@newco.com") is None)

_np_s3m, _ = _np_fixture([_np_fresh_sell(996011, 1502, email="nina@newco.com")])
_np_lists = []
_np_orig_list = _np_s3m.list_objects_v2
_np_s3m.list_objects_v2 = lambda **kw: (_np_lists.append(1) if kw.get("Prefix") == lf.DEAL_FRESH_PREFIX else None,
                                         _np_orig_list(**kw))[1]
lf._req_cache_reset()
lf._resolve_tenant("nina@newco.com"); lf._resolve_tenant("nobody@x.com"); lf._resolve_tenant("nina@newco.com")
check("fresh: one LIST per request (memoized)", len(_np_lists) == 1)

_np_s3t, _ = _np_fixture([_np_fresh_sell(996012, 1502, email="nina@newco.com")])
_np_tl = []
_np_orig_tl = _np_s3t.list_objects_v2
_np_s3t.list_objects_v2 = lambda **kw: (_np_tl.append(1) if kw.get("Prefix") == lf.DEAL_FRESH_PREFIX else None,
                                         _np_orig_tl(**kw))[1]
lf._req_cache_reset()
check("fresh: existing tenant unchanged and never touches the overlay",
      lf._resolve_tenant("sal@sellerfund.com")["person_id"] == 1501
      and lf._resolve_tenant("sal@sellerfund.com").get("fresh") is None and _np_tl == [])
_np_sal = _tt_get("sal@sellerfund.com")
check("fresh: existing tenant dashboard unchanged", _np_sal["statusCode"] == 200 and "Existing Co" in _np_sal["body"]
      and lf.NOT_ENABLED_MESSAGE not in _np_sal["body"])

lf.INTERMEDIARY_RULE_ENABLED = _saved_np_ir
reset_caches()

# ======================================================================
# Stranger approval gate (New Order self-sign-ups need Chad's approval)
# ======================================================================
_ap_people = {"people": [
    {"id": 2001, "full_name": "Stan Stranger", "email": "stan@newfund.com", "company_id": 9201,
     "company_name": "New Fund", "created_at": "2026/11/08 10:00:00 +0000", "custom_fields": {}},
    {"id": 2002, "full_name": "Ellie Existing", "email": "ellie@oldco.com", "company_id": 9202,
     "company_name": "Old Co", "created_at": "2025/01/15 09:00:00 +0000", "custom_fields": {}},
    {"id": 2003, "full_name": "Carl Chadmade", "email": "carl@chadmade.com", "company_id": 9203,
     "company_name": "Chadmade", "created_at": "2026/11/08 11:00:00 +0000", "custom_fields": {}},
    {"id": 2004, "full_name": "Ivan Broker", "email": "ivan@brokerco3.com", "company_id": 9204,
     "company_name": "BrokerCo3", "created_at": "2026/11/08 10:00:00 +0000", "custom_fields": _ir_cf([6577160])},
    {"id": 2005, "full_name": "Rita Reject", "email": "rita@rejectme.com", "company_id": 9205,
     "company_name": "RejectMe", "created_at": "2026/11/08 10:30:00 +0000", "custom_fields": {}},
    {"id": 2006, "full_name": "Mia Mixed", "email": "mia@mixedco.com", "company_id": 9206,
     "company_name": "MixedCo", "created_at": "2026/11/08 10:00:00 +0000", "custom_fields": {}},
    {"id": 2007, "full_name": "Nora Nodate", "email": "nora@nodate.com", "company_id": 9207,
     "company_name": "NoDate", "custom_fields": {}},
    {"id": 2008, "full_name": "Tess Teammate", "email": "tess@newfund.com", "company_id": 9208,
     "company_name": "Other Shell", "created_at": "2024/01/01 00:00:00 +0000", "custom_fields": {}},
]}
_ap_deals = [_tt_sell(997001, "Stan Co", 2001), _tt_sell(997002, "Ellie Co", 2002),
             _tt_sell(997003, "Carl Co", 2003), _tt_sell(997004, "Ivan Co", 2004),
             _tt_sell(997005, "Rita Co", 2005), _tt_sell(997061, "Mia Self", 2006),
             _tt_sell(997062, "Mia Chad", 2006), _tt_sell(997007, "Nora Co", 2007)]


def _ap_attest(did, pid, email, at="2026-11-08T12:00:00Z"):
    return {"deal_id": did, "person_id": pid, "email": email, "side": "sell", "text": "x", "attested_at": at}


def _ap_objs(extra=None):
    objs = {lf.PEOPLE_KEY: _ap_people, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": list(_ap_deals)},
            "attestations/997001.json": _ap_attest(997001, 2001, "stan@newfund.com"),
            "attestations/997002.json": _ap_attest(997002, 2002, "ellie@oldco.com"),
            "attestations/997004.json": _ap_attest(997004, 2004, "ivan@brokerco3.com"),
            "attestations/997005.json": _ap_attest(997005, 2005, "rita@rejectme.com"),
            "attestations/997061.json": _ap_attest(997061, 2006, "mia@mixedco.com"),
            "attestations/997007.json": _ap_attest(997007, 2007, "nora@nodate.com")}
    objs.update(extra or {})
    return objs


def _ap_fixture(extra=None, items=None):
    ses_calls.clear()
    return use_fixture(_ap_objs(extra), table_items=items, ses=FakeSES())


def _ap_status(email):
    lf._req_cache_reset()
    return lf._tenant_access_status(email)[0]


def _ap_post(body):
    return lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": {"action": "tenant_approval"},
                              "body": json.dumps(body)}, None)


def _ap_approval_ses():
    return [c for c in ses_calls if "Blockbook approval needed" in c["Message"]["Subject"]["Data"]]


_saved_ap_ir = lf.INTERMEDIARY_RULE_ENABLED
lf.INTERMEDIARY_RULE_ENABLED = True

# --- Rule 1: stranger pending, on every path ---
_, _ap_table = _ap_fixture()
check("approval: stranger (all deals self-created, record made <24h before attesting) is pending",
      _ap_status("stan@newfund.com") == "pending")
lf._req_cache_reset()
check("approval: pending stranger is not a tenant for any _resolve_tenant caller",
      lf._resolve_tenant("stan@newfund.com") is None)
_ap_page = _tt_get("stan@newfund.com")
_ap_body = _ap_page["body"]
check("approval: pending page text",
      "Thanks — we&#x27;ve received your position." in _ap_body.replace("we've", "we&#x27;ve")
      and lf.PENDING_APPROVAL_MESSAGE in _ap_body)
check("approval: pending page has Sign out + RMS footer, no dashboard data",
      ">Sign out</a>" in _ap_body and 'class="rms-disclosure"' in _ap_body and "Stan Co" not in _ap_body
      and "Add your first position" not in _ap_body and "gg-tabs" not in _ap_body)
for _ap_q in ({"tab": "demand"}, {"tab": "overview"}, {"view": "compare"}, {"welcome": "1"}):
    _ap_qb = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                "queryStringParameters": dict(_ap_q),
                                "cookies": [tenant_cookie("stan@newfund.com")]}, None)["body"]
    check(f"approval: pending stranger gets the pending page on {_ap_q}",
          lf.PENDING_APPROVAL_MESSAGE in _ap_qb and "cmp-table" not in _ap_qb and "Welcome to Blockbook" not in _ap_qb)
_ap_beat = lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                              "queryStringParameters": {"action": "compare_beat"},
                              "body": json.dumps({"company": "Stan Co", "name": "X", "upfront": 1, "mgmt": 1,
                                                  "carry": 10, "investment": "100k", "outcome": 5, "years": 5}),
                              "cookies": [tenant_cookie("stan@newfund.com")]}, None)
check("approval: pending stranger can't use compare_beat (403)", _ap_beat["statusCode"] == 403)

# --- Rule 5: one email per stranger ---
_ap_mails = _ap_approval_ses()
check("approval: first pending hit emails Chad once (to cgracia@ only)",
      len(_ap_mails) == 1 and _ap_mails[0]["Destination"]["ToAddresses"] == ["cgracia@rainmakersecurities.com"]
      and _ap_mails[0]["Source"] == lf.DEAL_STAGE_EMAIL_FROM)
_ap_mail_body = _ap_mails[0]["Message"]["Body"]["Text"]["Data"] if _ap_mails else ""
check("approval: email subject names the person",
      bool(_ap_mails) and _ap_mails[0]["Message"]["Subject"]["Data"]
      == "Blockbook approval needed: Stan Stranger (stan@newfund.com)")
check("approval: email lists the self-created deal + approvals link with the env admin key",
      "https://app.pipelinecrm.com/deals/997001" in _ap_mail_body and "Stan Co" in _ap_mail_body
      and lf.COMPARE_ADMIN_BASE_URL.rstrip("/") + "/?key=" + ADMIN_KEY + "&view=approvals" in _ap_mail_body)
check("approval: dedupe record written in Dynamo",
      any(i.get("sk") == "notified#2001" for i in _ap_table.items))
_tt_get("stan@newfund.com"); _tt_get("stan@newfund.com")
check("approval: repeat pending hits send no more email (deduped per person)", len(_ap_approval_ses()) == 1)

# --- Rule 2: everyone else unchanged ---
check("approval: existing contact (record long before the New Order) keeps instant access",
      _ap_status("ellie@oldco.com") == "ok" and _tt_get("ellie@oldco.com")["statusCode"] == 200
      and "Ellie Co" in _tt_get("ellie@oldco.com")["body"])
check("approval: Chad-created Sell deal (no attestation) unaffected even for a new record",
      _ap_status("carl@chadmade.com") == "ok" and "Carl Co" in _tt_get("carl@chadmade.com")["body"])
check("approval: one non-self-created Sell deal is enough (not a stranger)", _ap_status("mia@mixedco.com") == "ok")
check("approval: blocked intermediary still gets the block page (blocks win)",
      _ap_status("ivan@brokerco3.com") == "none" and "partner-desk" in _tt_get("ivan@brokerco3.com")["body"]
      and lf.PENDING_APPROVAL_MESSAGE not in _tt_get("ivan@brokerco3.com")["body"])
lf.TENANT_BLOCKLIST.add("stan@newfund.com")
check("approval: TENANT_BLOCKLIST wins over pending", _ap_status("stan@newfund.com") == "none")
lf.TENANT_BLOCKLIST.discard("stan@newfund.com")
check("approval: domain teammate of an unapproved stranger gets no tenant access",
      _ap_status("tess@newfund.com") == "none"
      and lf.NOT_ENABLED_MESSAGE in _tt_get("tess@newfund.com")["body"])
check("approval: no emails for the unaffected people", len(_ap_approval_ses()) == 1)

# --- Rule 4: admin page, badge, approve / reject ---
_ap_admin = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                               "queryStringParameters": {"key": ADMIN_KEY, "view": "approvals"}}, None)
check("approval page: lists the pending stranger with deal link and buttons",
      _ap_admin["statusCode"] == 200 and "Stan Stranger" in _ap_admin["body"] and "stan@newfund.com" in _ap_admin["body"]
      and "https://app.pipelinecrm.com/deals/997001" in _ap_admin["body"] and 'data-status="approved"' in _ap_admin["body"]
      and 'data-status="rejected"' in _ap_admin["body"] and "Nov 8, 2026" in _ap_admin["body"])
check("approval page: existing contact / Chad-created / blocked people are not listed",
      all(n not in _ap_admin["body"] for n in ("Ellie Existing", "Carl Chadmade", "Ivan Broker", "Mia Mixed")))
check("approval page: non-admin 403", lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
      "queryStringParameters": {"key": "nope", "view": "approvals"}}, None)["statusCode"] == 403)
lf._req_cache_reset()
_ap_nav = lf._nav_html("overview", "Admin", key=ADMIN_KEY)
_ap_badge = re.search(r'view=approvals"[^>]*>Approvals <span class="gg-admin-strip-badge"[^>]*>(\d+)</span>', _ap_nav)
check("approval badge: Approvals link with the pending count (Stan, Rita, Nora)",
      _ap_badge is not None and _ap_badge.group(1) == "3")
lf._req_cache_reset()
check("approval badge: never for tenants / wrong key", lf._approvals_badge_html("nope") == ""
      and "view=approvals" not in lf._nav_html("overview", "Sam", account_email="sam@sellcap.com"))
check("approval POST: wrong key 403", _ap_post({"key": "nope", "person_id": "2001", "status": "approved"})["statusCode"] == 403)
check("approval POST: bad status 400", _ap_post({"key": ADMIN_KEY, "person_id": "2001", "status": "maybe"})["statusCode"] == 400)
check("approval POST: GET 405", lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
      "queryStringParameters": {"action": "tenant_approval"}}, None)["statusCode"] == 405)
_ap_puts_before = len(_ap_table.puts)
_ap_ok = _ap_post({"key": ADMIN_KEY, "person_id": "2001", "status": "approved"})
check("approval POST: approve 200", _ap_ok["statusCode"] == 200 and json.loads(_ap_ok["body"])["status"] == "approved")
check("approval POST: record + audit item written",
      any(i.get("sk") == "approve#2001" and i.get("status") == "approved" and i.get("actor") == "admin"
          for i in _ap_table.items)
      and any(str(p.get("sk", "")).startswith("audit#tenant_approval#2001#") for p in _ap_table.puts[_ap_puts_before:]))
lf._approval_container["status"].clear()   # another container: Dynamo is the source
_ap_after = _tt_get("stan@newfund.com")
check("approval: approved stranger gets the dashboard immediately",
      _ap_status("stan@newfund.com") == "ok" and _ap_after["statusCode"] == 200 and "Stan Co" in _ap_after["body"]
      and lf.PENDING_APPROVAL_MESSAGE not in _ap_after["body"])
check("approval: approved stranger's teammate regains team access", _ap_status("tess@newfund.com") == "ok")
_ap_rej = _ap_post({"key": ADMIN_KEY, "person_id": "2005", "status": "rejected"})
_ap_rita = _tt_get("rita@rejectme.com")["body"]
check("approval: rejected stranger gets the plain not-a-tenant page, no Add-position button, no mailto",
      _ap_rej["statusCode"] == 200 and _ap_status("rita@rejectme.com") == "rejected"
      and lf.NOT_ENABLED_MESSAGE in _ap_rita and "Add your first position" not in _ap_rita
      and "Submit a sell order" not in _ap_rita and lf.PENDING_APPROVAL_MESSAGE not in _ap_rita)
check("approval: rejected stranger sent no approval email", len(_ap_approval_ses()) == 1)
lf._req_cache_reset()
_ap_admin2 = render = lf.render_approvals_page(ADMIN_KEY)
check("approval page: rejected listed under Rejected with an Approve button; approved no longer listed",
      "Rita Reject" in _ap_admin2 and "Rejected (1)" in _ap_admin2 and "Stan Stranger" not in _ap_admin2)

# --- Rule 3: fail closed for new access only ---
_, _ap_t2 = _ap_fixture(items=[{"tenant": lf.TENANT_APPROVAL_PARTITION, "sk": "approve#2002", "status": "approved",
                                "actor": "seed"}])
lf._s3_client().list_objects_v2 = lambda **kw: (_ for _ in ()).throw(RuntimeError("AccessDenied"))
check("fail closed: LIST unavailable -> stranger pending", _ap_status("stan@newfund.com") == "pending")
check("fail closed: LIST unavailable -> un-approved would-be tenant pending (even Chad-created)",
      _ap_status("carl@chadmade.com") == "pending")
check("fail closed: LIST unavailable -> grandfathered/approved person unaffected", _ap_status("ellie@oldco.com") == "ok")
lf._req_cache_reset()
check("fail closed: approvals page says the list is unavailable",
      "could not be read" in lf.render_approvals_page(ADMIN_KEY))
_ap_fixture()
check("fail closed: created_at unavailable -> pending", _ap_status("nora@nodate.com") == "pending")
_, _ap_t3 = _ap_fixture()
lf._s3_client().get_object = (lambda _orig: (lambda Bucket, Key: (_ for _ in ()).throw(RuntimeError("s3 down"))
                              if Key.startswith("attestations/") else _orig(Bucket, Key)))(lf._s3_client().get_object)
check("fail closed: attested_at unavailable -> pending (existing contact can't be proven)",
      _ap_status("ellie@oldco.com") == "pending")
check("fail closed: Chad-created deals unaffected when only the record GET fails", _ap_status("carl@chadmade.com") == "ok")

# --- Fresh (deal-fresh instant) path ---
_ap_fresh_deal = {"id": 997099, "name": "Brand New sell", "company": {"name": "Brand New Co"},
                  "deal_stage": {"id": lf.STAGE_INQUIRY}, "custom_fields": cf_sell(), "primary_contact_id": 2099,
                  "primary_contact": {"id": 2099, "name": "Bree New", "email": "bree@brandnew.com"},
                  "people": [{"id": 2099}], "created_at": "2026/11/08 12:00:00 +0000", "updated_at": "2026/11/08 12:00:00 +0000"}
_ap_fixture({"deal-fresh/997099.json": {"fetched_at": "2026-11-08T12:00:01+00:00", "deal": _ap_fresh_deal},
             "attestations/997099.json": _ap_attest(997099, 2099, "bree@brandnew.com")})
FakeBoto3.S3 = FakeS3List(FakeBoto3.S3.objs)
reset_caches()
check("fresh path: brand-new New Order seller (not in people.json yet) is pending, not instant",
      _ap_status("bree@brandnew.com") == "pending")
check("fresh path: pending page shown", lf.PENDING_APPROVAL_MESSAGE in _tt_get("bree@brandnew.com")["body"])

# --- Grandfather seed ---
_, _ap_t4 = _ap_fixture()
lf._approval_container["seeded"] = False
check("seed: Stan (a tenant under the old rules at deploy) is grandfathered", _ap_status("stan@newfund.com") == "ok")
_ap_seeded = {i["sk"] for i in _ap_t4.items if str(i.get("sk", "")).startswith("approve#")}
check("seed: an approved record for every current tenant person (incl. teammates), actor seed",
      _ap_seeded == {f"approve#{p}" for p in (2001, 2002, 2003, 2005, 2006, 2007, 2008)}
      and all(i.get("status") == "approved" and i.get("actor") == "seed"
              for i in _ap_t4.items if str(i.get("sk", "")).startswith("approve#")))
check("seed: blocked people are not seeded", "approve#2004" not in _ap_seeded)
check("seed: marker + one audit item",
      any(i.get("sk") == "seeded" for i in _ap_t4.items)
      and sum(1 for p in _ap_t4.puts if str(p.get("sk", "")).startswith("audit#tenant_approval#seed#")) == 1)
_ap_n_puts = len(_ap_t4.puts)
lf._approval_container["seeded"] = False
_ap_status("ellie@oldco.com")
check("seed: idempotent (marker present -> no second seed)", len(_ap_t4.puts) == _ap_n_puts)
_ap_t4.items = [i for i in _ap_t4.items if i.get("sk") != "seeded"]
lf._approval_container["seeded"] = False
_ap_status("ellie@oldco.com")
check("seed: re-run without the marker writes no duplicate approvals",
      sum(1 for p in _ap_t4.puts[_ap_n_puts:] if str(p.get("sk", "")).startswith("approve#")) == 0)
_, _ap_t5 = _ap_fixture()
lf._approval_container["seeded"] = False
_ap_t5.query = lambda **kw: (_ for _ in ()).throw(RuntimeError("dynamo down"))
check("seed: seed failure -> nothing enforced yet (old behavior), logged",
      _ap_status("stan@newfund.com") == "ok" and lf._approval_container["seeded"] is False)
_ap_q_calls = []
_ap_t5.query = lambda **kw: (_ap_q_calls.append(1), (_ for _ in ()).throw(RuntimeError("dynamo down")))[1]
_ap_status("stan@newfund.com")
check("seed: no retry storm -- a failed seed waits APPROVAL_SEED_RETRY_SECONDS before retrying", _ap_q_calls == [])
lf._approval_container["seed_failed_at"] = time.monotonic() - lf.APPROVAL_SEED_RETRY_SECONDS - 1
del _ap_t5.query
check("seed: retried after the backoff and then enforced",
      _ap_status("stan@newfund.com") == "ok" and lf._approval_container["seeded"] is True
      and any(i.get("sk") == "seeded" for i in _ap_t5.items))
_, _ap_t6 = _ap_fixture()
lf._approval_container["seeded"] = False
lf._task_warm()
check("seed: the warm task seeds at deploy", any(i.get("sk") == "seeded" for i in _ap_t6.items))

lf.INTERMEDIARY_RULE_ENABLED = _saved_ap_ir
reset_caches()

# ======================================================================
# Per-deal Visibility (custom_label_4013323): My Deals badge + Compare SPVs
# ======================================================================
check("visibility: constants are the spec's",
      lf.VISIBILITY_FIELD == "custom_label_4013323" and (lf.VIS_ALL, lf.VIS_INTERESTED, lf.VIS_PRIVATE)
      == (7223456, 7223457, 7223458))
check("visibility: normalise int / numeric string / '.0' / 1-element list",
      lf._normalize_visibility(7223458) == lf.VIS_PRIVATE and lf._normalize_visibility("7223457") == lf.VIS_INTERESTED
      and lf._normalize_visibility("7223458.0") == lf.VIS_PRIVATE and lf._normalize_visibility([7223457]) == lf.VIS_INTERESTED
      and lf._normalize_visibility(["7223456"]) == lf.VIS_ALL)
check("visibility: blank / None / [] / junk / unknown id / bool -> VIS_ALL",
      all(lf._normalize_visibility(v) == lf.VIS_ALL for v in (None, "", " ", [], "abc", 12345, True, {"x": 1})))


def _vis_reset(overrides=None):
    lf._visibility_overrides_cache.update({"at": None, "data": {}})
    lf._req_cache_reset()


def _vis_cf(deal, v):
    d = json.loads(json.dumps(deal))
    if v is not None:
        d["custom_fields"][lf.VISIBILITY_FIELD] = v
    return d


# My Deals badge (no deal-fresh / overrides in this fixture -> deal record).
use_fixture({lf.PEOPLE_KEY: {"people": []}, lf.INTEREST_KEY: {"buy": {}}, lf.DEALS_KEY: {"deals": []}})
_vis_reset()
check("badge: blank visibility -> unchanged 'Live · shown to buyers'",
      lf._my_deal_visibility_badge_html(deal_full, lf.CEF_YES_ID, False)
      == '<span class="visibility-badge live">Live · shown to buyers</span>')
check("badge: VIS_ALL -> 'Live · shown to buyers'",
      lf._my_deal_visibility_badge_html(_vis_cf(deal_full, [lf.VIS_ALL]), lf.CEF_YES_ID, False)
      == '<span class="visibility-badge live">Live · shown to buyers</span>')
check("badge: VIS_PRIVATE -> 'Private · not shown to buyers' (held style)",
      lf._my_deal_visibility_badge_html(_vis_cf(deal_full, [lf.VIS_PRIVATE]), lf.CEF_YES_ID, False)
      == '<span class="visibility-badge held">Private · not shown to buyers</span>')
check("badge: VIS_INTERESTED -> 'Live · interested investors only'",
      lf._my_deal_visibility_badge_html(_vis_cf(deal_full, "7223457"), lf.CEF_YES_ID, False)
      == '<span class="visibility-badge live">Live · interested investors only</span>')
check("badge: Hold keeps priority over Private",
      lf._my_deal_visibility_badge_html(_vis_cf(deal_full, [lf.VIS_PRIVATE]), lf.CEF_YES_ID, True)
      == '<span class="visibility-badge held">Held · not shown to buyers</span>')
check("badge: terms-incomplete keeps priority over Interested-only",
      lf._my_deal_visibility_badge_html(_vis_cf(deal_no_terms, [lf.VIS_INTERESTED]), lf.CEF_YES_ID, False)
      == '<span class="visibility-badge terms-incomplete">Not live · awaiting deal terms</span>')
check("badge: sold keeps priority over Private",
      lf._my_deal_visibility_badge_html(_vis_cf(deal_full, [lf.VIS_PRIVATE]), None, False, is_won=True)
      == '<span class="visibility-badge sold">Sold &#10003;</span>')
_vis_d = _vis_cf(deal_full, None)
_vis_d["id"] = 77001
lf._visibility_overrides_cache.update({"at": time.time(), "data": {"77001": lf.VIS_PRIVATE}})
lf._req_cache_reset()
check("badge: visibility-overrides.json wins over a blank deal record",
      "Private · not shown to buyers" in lf._my_deal_visibility_badge_html(_vis_d, lf.CEF_YES_ID, False))
_vis_reset()

# Compare SPVs: one company, six offerings.
_vis_v1 = _vis_cf(_cmp_deal(6101, "Vis Co", 7101, 501, lf.STAGE_FIRM, {lf.SELLER_FEE_FIELD: 4}), "7223458.0")
_vis_v2 = _cmp_deal(6102, "Vis Co", 7101, 502, lf.STAGE_INQUIRY, {lf.SELLER_FEE_FIELD: 5})
_vis_v3 = _vis_cf(_cmp_deal(6103, "Vis Co", 7101, 502, lf.STAGE_MATCHED, {lf.SELLER_FEE_FIELD: 6}), [lf.VIS_INTERESTED])
_vis_v4 = _vis_cf(_cmp_deal(6104, "Vis Co", 7101, 502, lf.STAGE_FIRM, {lf.SELLER_FEE_FIELD: 3}), [lf.VIS_ALL])
_vis_v5 = _cmp_deal(6105, "Vis Co", 7101, 502, lf.STAGE_FIRM, {lf.SELLER_FEE_FIELD: 2})
_vis_v6 = _vis_cf(_cmp_deal(6106, "Vis Co", 7101, 502, lf.STAGE_FIRM, {lf.SELLER_FEE_FIELD: 1}), "7223456")
_vis_v4_fresh = _vis_cf(_vis_v4, [lf.VIS_INTERESTED])
_vis_v4_fresh["updated_at"] = _cmp_ts(18)
_vis_objs = {"people.json": _cmp_people, "interest_people.json": {"buy": {}}, "companies.json": {"companies": []},
             "deals.json": {"deals": [_vis_v1, _vis_v2, _vis_v3, _vis_v4, _vis_v5, _vis_v6]},
             "deal-fresh/6104.json": {"fetched_at": "2026-10-29T13:00:00+00:00", "deal": _vis_v4_fresh},
             lf.VISIBILITY_OVERRIDES_KEY: {"6105": {"v": lf.VIS_PRIVATE, "at": "2026-10-29T13:00:00+00:00"},
                                           "6102": {"v": "junk", "at": "2026-10-29T13:00:00+00:00"}}}
use_fixture(_vis_objs, ses=FakeSES())
FakeBoto3.S3 = FakeS3List(_vis_objs)
reset_caches()
_vis_reset()
_vis_admin_idx = _cmp_get({"key": ADMIN_KEY, "view": "compare"})["body"]
_vis_buyer_idx = _cmp_get({"view": "compare"}, [tenant_cookie(CMP_BUYER)])["body"]
_vis_s1_idx = _cmp_get({"view": "compare"}, [tenant_cookie(CMP_SELLER)])["body"]
_vis_s2_idx = _cmp_get({"view": "compare"}, [tenant_cookie(CMP_OTHER)])["body"]
check("compare visibility: admin sees all 6 offerings (Private / Interested-only included)",
      "6 offerings" in _vis_admin_idx)
check("compare visibility: buyer sees only the All-investors offerings (blank, explicit, junk override) -> 2",
      "Vis Co" in _vis_buyer_idx and "2 offerings" in _vis_buyer_idx)
check("compare visibility: seller A sees own Private offering + 2 public ones -> 3 (not B's restricted ones)",
      "3 offerings" in _vis_s1_idx)
check("compare visibility: seller B sees own Interested/Private/overridden ones but not A's Private -> 5",
      "5 offerings" in _vis_s2_idx)
_vis_admin_pg = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7101", "edit": "1"})["body"]
_vis_buyer_pg = _cmp_get({"view": "compare", "company": "7101"}, [tenant_cookie(CMP_BUYER)])["body"]
check("compare visibility: buyer company page lists 2 live offerings, no Offering C",
      "2 live offerings." in _vis_buyer_pg and "Offering C" not in _vis_buyer_pg
      and "trades.graciagroup.com/deal/6101" not in _vis_buyer_pg
      and "trades.graciagroup.com/deal/6103" not in _vis_buyer_pg
      and "trades.graciagroup.com/deal/6104" not in _vis_buyer_pg
      and "trades.graciagroup.com/deal/6105" not in _vis_buyer_pg
      and "trades.graciagroup.com/deal/6102" in _vis_buyer_pg)
check("compare visibility: admin rows labelled Private / Interested only",
      "Private · " in _vis_admin_pg and "Interested only · " in _vis_admin_pg)
_vis_reset()
check("compare count: restricted offerings not counted (deal-fresh-free snapshot + overrides), own deal counted",
      lf._compare_offering_count(_vis_v2) == 3 and lf._compare_offering_count(_vis_v1) == 4)
_vis_reset()
_vis_saved = lf._visibility_overrides
lf._visibility_overrides = lambda: (_ for _ in ()).throw(RuntimeError("boom"))
_vis_buf = io.StringIO()
with contextlib.redirect_stdout(_vis_buf):
    _vis_fs = [lf._deal_visibility(_vis_v1), lf._deal_visibility(_vis_v3)]
lf._visibility_overrides = _vis_saved
check("visibility fail-soft: lookup error -> VIS_ALL (no filtering), one log line",
      _vis_fs == [lf.VIS_ALL, lf.VIS_ALL]
      and _vis_buf.getvalue().count("visibility: lookup failed; no visibility filtering") == 1)
_vis_reset()
reset_caches()

# ======================================================================
# Active buyers (Demand Board): 12-month signals, rebuild_interest_activity
# task (click summary + first-seen ledger), admin/tenant layouts.
# ======================================================================
_ab_now = datetime.now(timezone.utc)


def _ab_pts(days_ago):
    """Pipeline timestamp format, days_ago before now."""
    return (_ab_now - timedelta(days=days_ago)).strftime("%Y/%m/%d %H:%M:%S +0000")


def _ab_iso(days_ago):
    return (_ab_now - timedelta(days=days_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _ab_date(days_ago):
    return (_ab_now - timedelta(days=days_ago)).date().isoformat()


AB_SELLER = "ab-seller@example.com"
_ab_old = _ab_pts(1200)
_ab_people = {"people": [{"id": 9001, "full_name": "Abe Seller", "email": AB_SELLER, "company_id": 8001,
                          "company_name": "Seller Firm", "custom_fields": {}, "created_at": _ab_old}]
              + [{"id": pid, "full_name": f"Buyer {pid}", "email": f"b{pid}@example.org", "custom_fields": {},
                  "created_at": _ab_old, "updated_at": _ab_pts(1)} for pid in
                 (9101, 9102, 9103, 9104, 9105, 9107, 9108, 9109, 9110, 9111, 9112, 9113)
                 + tuple(range(9120, 9130)) + tuple(range(9140, 9145))]
              + [{"id": 9106, "full_name": "New Person", "email": "b9106@example.org", "custom_fields": {},
                  "created_at": _ab_pts(20), "updated_at": _ab_pts(1)}]}
_ab_people["people"][-2]["updated_at"] = _ab_pts(0)   # recent person updated_at alone is never a signal


def _ab_buy(did, company, pid, created, extra=None, updated=None):
    cf = {lf.DEAL_SIDE_FIELD: [lf.DEAL_SIDE_BUY_ID]}
    cf.update(extra or {})
    return {"id": did, "name": f"{company} buy {did}", "company": {"id": 7700, "name": company},
            "deal_stage": {"id": lf.STAGE_INQUIRY}, "custom_fields": cf, "people": [{"id": pid}],
            "primary_contact_id": pid, "created_at": created, "updated_at": updated or _ab_old}


_ab_deals = {"deals": [
    {"id": 8800, "name": "Seller Target sell", "company": {"id": 7701, "name": "Seller Target"},
     "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": cf_sell(), "people": [{"id": 9001}],
     "primary_contact_id": 9001, "created_at": _ab_old, "updated_at": _ab_old},
    _ab_buy(8801, "Alpha Active", 9101, _ab_pts(30)),                                        # a: created_at
    _ab_buy(8802, "Alpha Active", 9102, _ab_old,
            {lf.LAST_CONFIRMED_FIELD: (_ab_now - timedelta(days=10)).strftime("%Y/%m/%d")}),  # a: Last Confirmed
    _ab_buy(8803, "Alpha Active", 9103, _ab_old, updated=_ab_pts(1)),                        # updated_at only
    _ab_buy(8804, "Alpha Active", 9199, _ab_pts(5)),                                         # not an interest buyer
    _ab_buy(8805, "Gamma Co", 9140, _ab_old),
]}
_AB_SPV = {lf.STRUCTURE_FIELD: [lf.SPV_STRUCTURE_ID]}


def _ab_sell(did, company, cid, pid, stage, vis=None):
    cf = dict(_AB_SPV)
    if vis is not None:
        cf[lf.VISIBILITY_FIELD] = vis
    return {"id": did, "name": f"{company} sell {did}", "company": {"id": cid, "name": company},
            "deal_stage": {"id": stage}, "custom_fields": cf_sell(cf), "people": [{"id": pid}],
            "primary_contact_id": pid, "created_at": _ab_old, "updated_at": _ab_old}


_ab_deals["deals"] += [
    _ab_sell(8901, "Gamma Co", 7720, 9002, lf.STAGE_FIRM),                       # public
    _ab_sell(8902, "Gamma Co", 7720, 9002, lf.STAGE_FIRM, lf.VIS_PRIVATE),       # someone else's Private
    _ab_sell(8903, "Gamma Co", 7720, 9001, lf.STAGE_FIRM, lf.VIS_INTERESTED),    # the tenant's own, Interested-only
    _ab_sell(8904, "Gamma Co", 7720, 9002, lf.STAGE_HOLD),                       # Hold: admin only
    _ab_sell(8905, "Beta Co", 7730, 9002, lf.STAGE_INQUIRY),
]
_ab_companies = {"companies": [
    {"id": 7720, "name": "Gamma Co", "custom_fields": {}}, {"id": 7730, "name": "Beta Co", "custom_fields": {}},
    {"id": 7740, "name": "Dead Co", "custom_fields": {lf.RMS_RESTRICTED_FIELD: [lf.RMS_RESTRICTED_ID]}}]}
_ab_interest = {"buy": {
    "Alpha Active": [9101, 9102, 9103, 9104, 9105, 9106, 9109, 9110],
    "Gamma Co": list(range(9120, 9130)),
    "Beta Co": [9111, 9112, 9113],
    "Dead Co": [9107, 9108],
    "Zed Dead": [9140, 9141, 9142, 9143, 9144],
}}
_ab_activity = {"clicks": {"Alpha Active": {"9104": _ab_iso(3), "9105": _ab_iso(500)},
                           "Gamma Co": {"9120": _ab_iso(40)}, "beta co": {"9111": _ab_iso(100)}},
                "processed_days": [], "earliest_day": None, "built_at": _ab_iso(0)}
_ab_first_seen = {"pairs": {"Alpha Active": {"9109": _ab_date(5), "9110": None},
                            "Dead Co": {"9107": _ab_date(400), "9108": None}}, "baseline_at": _ab_iso(600)}


def _ab_fixture(with_files=True):
    objs = {"people.json": json.loads(json.dumps(_ab_people)), "interest_people.json": json.loads(json.dumps(_ab_interest)),
            "deals.json": json.loads(json.dumps(_ab_deals)), "companies.json": json.loads(json.dumps(_ab_companies))}
    if with_files:
        objs[lf.INTEREST_ACTIVITY_KEY] = json.loads(json.dumps(_ab_activity))
        objs[lf.INTEREST_FIRST_SEEN_KEY] = json.loads(json.dumps(_ab_first_seen))
    s3, table = use_fixture(objs)
    lf._data_cache.clear()
    lf._people_cache.update({"version": None, "people": None, "by_id": None})
    lf._s3_version_cache.clear()
    lf._req_cache_reset()
    return s3, table


def _ab_rows():
    lf._req_cache_reset()
    lf._cache.update({"version": None, "table": None})
    return {r["company"]: r for r in lf.get_company_table()}


_ab_fixture()
_ab_t = _ab_rows()
check("active buyers: Alpha = 5 of 8 (deal created, Last Confirmed, click, person created, first-seen)",
      (_ab_t["Alpha Active"]["active"], _ab_t["Alpha Active"]["total"]) == (5, 8))
_ab_sig = lf._active_buyer_signals(lf._people_list(), lf.get_deals_list())
check("active signal a: Buy deal created_at in window counts; Last Confirmed (YYYY/MM/DD) counts",
      {"9101", "9102"} <= _ab_sig["deals"]["alpha active"])
check("active signal a: deal updated_at is ignored (old created_at, no Last Confirmed)",
      "9103" not in _ab_sig["deals"]["alpha active"] and "9140" not in _ab_sig["deals"].get("gamma co", set()))
check("active signal b: recent human click counts, a 500-day-old click doesn't; company match is case-insensitive",
      _ab_sig["clicks"]["alpha active"] == {"9104"} and _ab_sig["clicks"]["beta co"] == {"9111"})
check("active signal c: person created_at in window counts; person updated_at alone never does",
      "9106" in _ab_sig["created"] and "9144" not in _ab_sig["created"] and "9103" not in _ab_sig["created"])
check("active signal d: recent first_seen counts; baseline null and 400-day-old dates never do",
      _ab_sig["first_seen"]["alpha active"] == {"9109"} and "dead co" not in _ab_sig["first_seen"])
check("active buyers: a recent Buy-deal person outside the interest list never counts (active <= total)",
      all(r["active"] <= r["total"] for r in _ab_t.values()) and _ab_t["Gamma Co"]["active"] == 1
      and _ab_t["Beta Co"]["active"] == 1 and _ab_t["Dead Co"]["active"] == 0 and _ab_t["Zed Dead"]["active"] == 0)
check("active buyers: cache version tuple includes both activity files",
      lf.INTEREST_ACTIVITY_KEY in lf._req_cache["object_version"]
      and lf.INTEREST_FIRST_SEEN_KEY in lf._req_cache["object_version"])

_ab_fixture(with_files=False)
_ab_t2 = _ab_rows()
check("active buyers: missing activity/first-seen files fail soft (signals b and d contribute nothing)",
      (_ab_t2["Alpha Active"]["active"], _ab_t2["Beta Co"]["active"]) == (3, 0))

# --- Admin layout
_ab_fixture()
_ab_table = lf.get_company_table()
_ab_admin = lf.render_page(_ab_table, "Admin", key=ADMIN_KEY, view_as=None, anon_key_email="admin",
                           tenant_picker=True, edit_mode=True)
_AB_NAME_RE = r'<td class="company" data-name="[^"]*"><a [^>]*>([^<]+)</a>'
_ab_order = re.findall(_AB_NAME_RE, _ab_admin)
_ab_div = _ab_admin.find('id="board-divider"')
check("admin Demand Board: 'Active (12 mo)' column directly after Company",
      re.search(r'>Company<span class="arrow"></span></th>\s*<th class="num" data-key="active" '
                r'data-type="number">Active \(12 mo\)<', _ab_admin) is not None)
check("admin Demand Board: order active desc, then total desc, then name; Non-Recent block below the divider",
      _ab_order == ["Alpha Active", "Gamma Co", "Beta Co", "Zed Dead", "Dead Co"]
      and _ab_admin.find(">Beta Co<") < _ab_div < _ab_admin.find(">Zed Dead<"))
check("admin Demand Board: divider labelled Non-Recent with the muted sub-line, spanning all 7 columns",
      '<td colspan="7"><div class="nr-title">Non-Recent</div>'
      '<div class="nr-sub">No buyer activity in the past 12 months</div>' in _ab_admin)
check("admin Demand Board: Non-Recent rows keep their real totals",
      re.search(r'>Zed Dead</a></td><td class="num">0</td><td class="num">5</td>', _ab_admin) is not None)
check("admin Demand Board: existing sub line kept + muted 'Interest data status' link (admin only)",
      "5 companies with interested buyers" in _ab_admin
      and '<a href="?view=activity&amp;key=test-admin-key">Interest data status</a>' in _ab_admin)
check("admin Demand Board: sort/search script works per block (both tbodies, divider toggled)",
      "board-body-nonrecent" in _ab_admin and "divider.hidden" in _ab_admin and "groups.forEach" in _ab_admin
      and "getAttribute('data-name')" in _ab_admin)

# --- Tenant layout (now live): ranked by active, but no active number anywhere
check("tenant active ranking is ON", lf.DEMAND_ACTIVE_FOR_TENANTS is True)
_ab_on = lf.render_page(_ab_table, "Abe", anon_key_email=AB_SELLER, active_layout=True, account_email=AB_SELLER)
_ab_on_thead = _ab_on[_ab_on.find("<thead>"):_ab_on.find("</thead>")]
_ab_on_tables = _ab_on[_ab_on.find("<thead>"):_ab_on.find("</table>")]
check("tenant layout: no 'Active' header or data-key=active; headers Company/Total/Qualified/Demand/Offers",
      "Active" not in _ab_on_thead and 'data-key="active"' not in _ab_on
      and [h for h in re.findall(r'data-type="\w+">([^<]+)<', _ab_on_thead)]
      == ["Company", "Total buyer interest", "Qualified buyers", "Total Potential Demand", "Offers"])
_ab_alpha_row = re.search(r'<tr><td class="company" data-name="Alpha Active">.*?</tr>', _ab_on).group(0)
check("tenant layout: Alpha row carries total/qualified/demand/offers cells only (active 5 never rendered)",
      re.findall(r'<td class="num[^"]*"[^>]*>([^<]*)', _ab_alpha_row)[:2] == ["8", "0"]
      and len(re.findall(r"<td", _ab_alpha_row)) == 5 and ">5<" not in _ab_alpha_row)
check("tenant layout: sub-header is exactly the ranking/firm-bids line with the trades link (new tab)",
      '<p class="sub">Ranked by recent investor interest. Counts include every investor who has expressed any '
      'form of interest in the name and are not firm bids. To see firm bids, visit '
      '<a href="https://trades.graciagroup.com" target="_blank" rel="noopener">trades.graciagroup.com</a>.</p>'
      in _ab_on and "companies with" not in _ab_on)
check("tenant layout: order active desc/total/name; Non-Recent rows below the divider with em dashes",
      re.findall(_AB_NAME_RE, _ab_on) == ["Alpha Active", "Gamma Co", "Beta Co", "Zed Dead"]
      and _ab_on.find(">Beta Co<") < _ab_on.find('id="board-divider"') < _ab_on.find(">Zed Dead<")
      and re.search(r'data-name="Zed Dead">.*?</td><td class="num" data-sort="0">—</td>'
                    r'<td class="num" data-sort="0">—</td><td class="num" data-sort="0">—</td>', _ab_on))
check("tenant layout: Non-Recent divider sub-line for tenants, spanning 5 columns",
      '<td colspan="5"><div class="nr-title">Non-Recent</div>'
      '<div class="nr-sub">No new investor interest in the past 12 months</div>' in _ab_on)
check("tenant layout: no wording about clicks, tracking or activity",
      not re.search(r"click|track|activity", _ab_on_tables + _ab_on[_ab_on.find("<h1>"):_ab_on.find("<thead>")], re.I))
check("tenant layout: RMS Restricted company removed entirely (rows, search); admin keeps it with a red tag",
      "Dead Co" not in _ab_on and "RMS Restricted" not in _ab_on
      and re.search(r'>Dead Co</a> <span class="rms-tag">RMS Restricted</span></td>', _ab_admin) is not None
      and _ab_admin.count("rms-tag\">") == 1)

# "I have shares": signed New Order link + side/company id, new tab; none without a link.
_ab_btns = re.findall(r'<a class="ihs-btn" href="([^"]+)" target="_blank" rel="noopener"( title="[^"]*")?>'
                      r'I have shares</a>', _ab_on)
check("I have shares: one button per tenant row (both blocks), New Order link + &side=sell&company_id",
      len(_ab_btns) == 4 and all(u.startswith("https://desk.graciagroup.com/update/?action=new&amp;sso=")
                                 for u, _t in _ab_btns)
      and any(u.endswith("&amp;side=sell&amp;company_id=7720") for u, _t in _ab_btns)
      and all(not t for _u, t in _ab_btns))
_ab_saved_tok = lf._make_handoff_token
lf._make_handoff_token = lambda email: None
_ab_nobtn = lf.render_page(_ab_table, "Abe", anon_key_email=AB_SELLER, active_layout=True, account_email=AB_SELLER)
lf._make_handoff_token = _ab_saved_tok
check("I have shares: no button when _add_deal_url returns None", "ihs-btn\"" not in _ab_nobtn
      and "I have shares" not in _ab_nobtn)
_ab_va = lf.render_page(_ab_table, "Abe", key=ADMIN_KEY, view_as=AB_SELLER, anon_key_email=AB_SELLER,
                        active_layout=True)
check("I have shares: admin view_as gets the 'Opens as <email>' tooltip like + Add deal",
      f'title="Opens as {AB_SELLER}">I have shares</a>' in _ab_va)
check("I have shares: search/sort read data-name, so the button text never matches a search",
      "var name = cell.getAttribute('data-name');" in _ab_on and ".ihs-btn { display: block" in _ab_on)


# --- Request path: offers + preview
def _ab_get(query, cookies=None):
    lf._req_cache_reset()
    lf._cache.update({"version": None, "table": None})
    resp = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                              "queryStringParameters": query, "cookies": cookies or []}, None)
    return re.sub(r"sso=[A-Za-z0-9_\-]+", "sso=X", resp.get("body") or "")


def _ab_cmp_rows(page):
    tbody = page[page.find("<tbody"):page.rfind("</tbody>")]
    return len(re.findall(r'<tr class="(?![^"]*cmp-divider)[^"]*"', tbody))


with contextlib.redirect_stdout(io.StringIO()):
    _ab_t_plain = _ab_get({"tab": "demand"}, [tenant_cookie(AB_SELLER)])
    _ab_t_prev = _ab_get({"tab": "demand", "preview_active": "1"}, [tenant_cookie(AB_SELLER)])
    _ab_adm_prev = _ab_get({"tab": "demand", "key": ADMIN_KEY, "view_as": AB_SELLER, "preview_active": "1"})
    _ab_adm_plain = _ab_get({"tab": "demand", "key": ADMIN_KEY, "view_as": AB_SELLER})
    _ab_adm_full = _ab_get({"tab": "demand", "key": ADMIN_KEY})
    _ab_bad_prev = _ab_get({"tab": "demand", "key": "wrong-key", "view_as": AB_SELLER, "preview_active": "1"})
    _ab_cmp_t = _ab_get({"view": "compare", "company": "7720"}, [tenant_cookie(AB_SELLER)])
    _ab_cmp_a = _ab_get({"view": "compare", "company": "7720", "key": ADMIN_KEY})
check("tenant request: Demand Board renders the ranked layout with no active number",
      "Demand Board" in _ab_t_plain and "Ranked by recent investor interest." in _ab_t_plain
      and 'data-key="active"' not in _ab_t_plain and "Dead Co" not in _ab_t_plain)
check("tenant request: preview_active=1 is ignored for a non-admin (page identical)", _ab_t_prev == _ab_t_plain)
check("admin view_as (with or without preview_active) shows the tenant layout, never the admin column",
      "Ranked by recent investor interest." in _ab_adm_prev and "Active (12 mo)" not in _ab_adm_prev
      and "Ranked by recent investor interest." in _ab_adm_plain)
check("preview_active with a wrong key never renders a Demand Board", "Ranked by recent" not in _ab_bad_prev
      and "Active (12 mo)" not in _ab_bad_prev)
_ab_t_gamma = re.search(r'data-name="Gamma Co".*?</tr>', _ab_t_plain).group(0)
_ab_t_beta = re.search(r'data-name="Beta Co".*?</tr>', _ab_t_plain).group(0)
check("Offers (tenant): Gamma = 2 (public + own Interested-only; Private and Hold never counted) = Compare rows",
      '<td class="num offers" data-sort="2"><a class="offers-link" href="?view=compare&amp;company=7720">'
      'Compare 2 offers</a></td>' in _ab_t_gamma and _ab_cmp_rows(_ab_cmp_t) == 2)
check("Offers (tenant): one offering -> 'View 1 offer'; none -> empty cell sorting as 0",
      ">View 1 offer</a></td>" in _ab_t_beta
      and re.search(r'data-name="Zed Dead".*?<td class="num offers" data-sort="0"></td></tr>', _ab_t_plain))
check("Offers (admin): link beside the unchanged Sellers number, admin's own count (Hold + Private) = Compare rows",
      re.search(r'data-name="Gamma Co".*?<td class="num" data-sort="4">4 <a class="offers-link" '
                r'href="\?view=compare&amp;company=7720&amp;key=test-admin-key">Compare 4 offers</a></td>',
                _ab_adm_full) is not None and _ab_cmp_rows(_ab_cmp_a) == 4)
_ab_counts_t = lf._demand_offer_counts("tenant", frozenset({9001}), frozenset())
_ab_counts_b = lf._demand_offer_counts("buyer", frozenset(), frozenset())
check("Offers: counts per role never include hidden deals (tenant 2 incl. own restricted, buyer 1, admin 4)",
      _ab_counts_t["gamma co"][0] == 2 and _ab_counts_b["gamma co"][0] == 1
      and lf._demand_offer_counts("admin")["gamma co"][0] == 4)

# --- Admin ?view=activity
with contextlib.redirect_stdout(io.StringIO()):
    _ab_act_t = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                   "queryStringParameters": {"view": "activity"},
                                   "cookies": [tenant_cookie(AB_SELLER)]}, None)
    _ab_act_va = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                    "queryStringParameters": {"view": "activity", "view_as": AB_SELLER}}, None)
    _ab_act_bad = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                     "queryStringParameters": {"view": "activity", "key": "nope"}}, None)
    _ab_run_bad = lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                                     "queryStringParameters": {"action": "activity_run"},
                                     "body": json.dumps({"key": "nope"}), "cookies": [tenant_cookie(AB_SELLER)]}, None)
    _ab_act_ok = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                    "queryStringParameters": {"view": "activity", "key": ADMIN_KEY}}, None)
check("?view=activity: denied for tenants, view_as without key and a wrong key; Run now 403 without the key",
      all(r["statusCode"] == 403 for r in (_ab_act_t, _ab_act_va, _ab_act_bad, _ab_run_bad))
      and "Interest data status" not in (_ab_act_t.get("body") or ""))
check("?view=activity: admin page renders with the Run now button and status",
      _ab_act_ok["statusCode"] == 200 and "Interest data status" in _ab_act_ok["body"]
      and 'id="ac-run"' in _ab_act_ok["body"] and "Earliest click day" in _ab_act_ok["body"])


# --- rebuild_interest_activity task
class _AbMissing(Exception):
    def __init__(self, key):
        super().__init__(f"NoSuchKey: {key}")
        self.response = {"Error": {"Code": "NoSuchKey"}}


class FakeS3Clicks(FakeS3):
    def __init__(self, objs):
        super().__init__(objs)
        self.gets = []
        self.fail_keys = set()

    def get_object(self, Bucket, Key):
        self.gets.append(Key)
        if Key in self.fail_keys:
            raise RuntimeError("AccessDenied")
        if Key not in self.objs:
            raise _AbMissing(Key)
        return super().get_object(Bucket, Key)

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None, Delimiter=None):
        keys = sorted(k for k in self.objs if k.startswith(Prefix))
        if Delimiter:
            prefixes = sorted({Prefix + k[len(Prefix):].split(Delimiter, 1)[0] + Delimiter
                               for k in keys if Delimiter in k[len(Prefix):]})
            return {"CommonPrefixes": [{"Prefix": p} for p in prefixes], "IsTruncated": False}
        return {"Contents": [{"Key": k} for k in keys], "IsTruncated": False}


class _AbCtx:
    def __init__(self, ms):
        self.ms = ms

    def get_remaining_time_in_millis(self):
        return self.ms


_ab_today, _ab_yday, _ab_oldday = _ab_date(0), _ab_date(1), _ab_date(200)


def _ab_click(day, n, pid, did, verdict, ts=None):
    return (f"click-log/{day}/{n:06d}-{pid}.json",
            {"ts": ts or f"{day}T12:00:{n % 60:02d}Z", "pid": pid, "did": did, "verdict": verdict, "reason": "r"})


_ab_clicks = dict([
    _ab_click(_ab_oldday, 1, 9112, 8801, "human"),        # Alpha (old day, still inside the window)
    _ab_click(_ab_oldday, 2, 9113, 8801, "scanner"),      # scanner -> skipped
    _ab_click(_ab_oldday, 3, 9112, 99999, "human"),       # unknown deal -> skipped
    _ab_click(_ab_yday, 4, 9108, 8805, "Human"),           # Gamma
    _ab_click(_ab_today, 5, 9112, 8801, "human"),          # later click, same pair -> latest kept
    _ab_click(_ab_today, 6, 9107, 8801, "automated"),
])


def _ab_task_fixture(ledger=None):
    objs = {"people.json": json.loads(json.dumps(_ab_people)), "interest_people.json": json.loads(json.dumps(_ab_interest)),
            "deals.json": json.loads(json.dumps(_ab_deals)), "companies.json": {"companies": []}}
    objs.update(json.loads(json.dumps(_ab_clicks)))
    if ledger is not None:
        objs[lf.INTEREST_FIRST_SEEN_KEY] = ledger
    use_fixture(objs)
    s3 = FakeS3Clicks(objs)
    FakeBoto3.S3 = s3
    reset_caches()
    lf._data_cache.clear()
    lf._s3_version_cache.clear()
    return s3


_ab_s3 = _ab_task_fixture()
with contextlib.redirect_stdout(io.StringIO()):
    _ab_r1 = lf.lambda_handler({"task": "rebuild_interest_activity"}, _AbCtx(60000))
_ab_act = _ab_s3.objs[lf.INTEREST_ACTIVITY_KEY]
check("interest task: returns without rendering a page", "statusCode" not in _ab_r1 and _ab_r1["task"] == "rebuild_interest_activity")
check("interest task: only human clicks on known deals, latest click per pair, mapped via the combined deals list",
      _ab_act["clicks"] == {"Alpha Active": {"9112": f"{_ab_today}T12:00:05Z"},
                            "Gamma Co": {"9108": f"{_ab_yday}T12:00:04Z"}})
check("interest task: processed_days cursor excludes today/yesterday; earliest_day + built_at recorded",
      _ab_act["processed_days"] == [_ab_oldday] and _ab_act["earliest_day"] == _ab_oldday
      and _ab_act["built_at"] and _ab_act["complete"] is True)
check("interest task: verdict values seen are reported; human clicks counted",
      sorted(_ab_r1["clicks"]["verdicts"]) == ["Human", "automated", "human", "scanner"]
      and _ab_r1["clicks"]["human_clicks"] == 4 and _ab_r1["clicks"]["counted"] == 3
      and _ab_r1["clicks"]["unknown_deal"] == 1 and _ab_r1["clicks"]["days_processed"] == 3)
check("interest task: never writes or deletes click-log objects",
      not any(c["Key"].startswith("click-log/") for c in _ab_s3.put_calls)
      and all(k in _ab_s3.objs for k in _ab_clicks))
check("interest task: summary counts active vs Non-Recent and lists the top companies",
      _ab_r1["summary"]["active"] + _ab_r1["summary"]["non_recent"] == _ab_r1["summary"]["companies"]
      and _ab_r1["summary"]["top"][0][0] == "Alpha Active")
_ab_s3.gets.clear()
with contextlib.redirect_stdout(io.StringIO()):
    _ab_r2 = lf.lambda_handler({"task": "rebuild_interest_activity"}, _AbCtx(60000))
check("interest task: idempotent re-run; processed days are not re-read, today + yesterday always are",
      _ab_s3.objs[lf.INTEREST_ACTIVITY_KEY]["clicks"] == _ab_act["clicks"]
      and not any(k.startswith(f"click-log/{_ab_oldday}/") for k in _ab_s3.gets)
      and any(k.startswith(f"click-log/{_ab_today}/") for k in _ab_s3.gets)
      and any(k.startswith(f"click-log/{_ab_yday}/") for k in _ab_s3.gets))

# Time budget: an (almost) exhausted Lambda stops cleanly, saves, finishes next run.
_ab_s3 = _ab_task_fixture()
with contextlib.redirect_stdout(io.StringIO()):
    _ab_r3 = lf.lambda_handler({"task": "rebuild_interest_activity"}, _AbCtx(1))
_ab_act3 = _ab_s3.objs[lf.INTEREST_ACTIVITY_KEY]
check("interest task: out of time -> stops cleanly, progress saved as incomplete",
      _ab_act3["complete"] is False and _ab_act3["processed_days"] == [] and "summary" not in _ab_r3)
with contextlib.redirect_stdout(io.StringIO()):
    lf.lambda_handler({"task": "rebuild_interest_activity"}, _AbCtx(60000))
check("interest task: the next run finishes the backlog",
      _ab_s3.objs[lf.INTEREST_ACTIVITY_KEY]["complete"] is True
      and _ab_s3.objs[lf.INTEREST_ACTIVITY_KEY]["processed_days"] == [_ab_oldday])

# First-seen ledger
_ab_led = _ab_s3.objs[lf.INTEREST_FIRST_SEEN_KEY]
check("first-seen: first run records every current interest pair with null (baseline) + baseline_at",
      _ab_led["baseline_at"] and _ab_led["pairs"]["Alpha Active"]["9101"] is None
      and sum(len(v) for v in _ab_led["pairs"].values()) == 28
      and all(v is None for p in _ab_led["pairs"].values() for v in p.values()))
_ab_s3.objs["interest_people.json"]["buy"]["Alpha Active"] = [9101, 9113]   # 9113 new, others vanished
_ab_s3.objs["interest_people.json"]["buy"]["New Co"] = [9111]
lf._data_cache.clear()
with contextlib.redirect_stdout(io.StringIO()):
    _ab_r4 = lf.lambda_handler({"task": "rebuild_interest_activity"}, _AbCtx(60000))
_ab_led2 = _ab_s3.objs[lf.INTEREST_FIRST_SEEN_KEY]
check("first-seen: new pairs get today's UTC date; existing entries never overwritten; vanished pairs kept",
      _ab_led2["pairs"]["Alpha Active"]["9113"] == _ab_today and _ab_led2["pairs"]["New Co"] == {"9111": _ab_today}
      and _ab_led2["pairs"]["Alpha Active"]["9101"] is None and "9110" in _ab_led2["pairs"]["Alpha Active"]
      and _ab_led2["baseline_at"] == _ab_led["baseline_at"] and _ab_r4["first_seen"]["added"] == 2)
_ab_s3.fail_keys = {lf.INTEREST_FIRST_SEEN_KEY, lf.INTEREST_ACTIVITY_KEY}
_ab_puts = len(_ab_s3.put_calls)
_ab_puts_data = [c["Key"] for c in _ab_s3.put_calls]
_ab_buf = io.StringIO()
with contextlib.redirect_stdout(_ab_buf):
    _ab_r5 = lf.lambda_handler({"task": "rebuild_interest_activity"}, _AbCtx(60000))
check("interest task: a failed read (not missing) writes nothing and logs one line per file",
      not any(c["Key"] in (lf.INTEREST_FIRST_SEEN_KEY, lf.INTEREST_ACTIVITY_KEY) for c in _ab_s3.put_calls[_ab_puts:])
      and _ab_r5["first_seen"]["ok"] is False and _ab_r5["clicks"]["ok"] is False
      and "interest-first-seen: read failed" in _ab_buf.getvalue() and "interest-activity: read failed" in _ab_buf.getvalue())
_ab_s3.fail_keys = set()
check("interest task: a denied read is reported in plain words (action + key, no trace)",
      _ab_r5["first_seen"]["error"] == "Access denied: s3:GetObject on s3://full-pipeline-cache/"
      "syndicate-dash/interest-first-seen.json" and _ab_r5["first_seen"]["denied"] is True
      and "Traceback" not in _ab_buf.getvalue())
_ab_s3.fail_keys = {lf.INTEREST_ACTIVITY_REPORT_KEY}
with contextlib.redirect_stdout(io.StringIO()):
    _ab_pg = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                "queryStringParameters": {"view": "activity", "key": ADMIN_KEY}}, None)["body"]
check("?view=activity: AccessDenied shown as the denied action and key, nothing else",
      '<div class="ac-err">Access denied: s3:GetObject on s3://full-pipeline-cache/'
      'syndicate-dash/interest-activity-report.json</div>' in _ab_pg and "Traceback" not in _ab_pg)
_ab_s3.fail_keys = set()


def _ab_run(budget):
    saved = lf.ACTIVITY_RUN_BUDGET_S
    lf.ACTIVITY_RUN_BUDGET_S = budget
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            r = lf.lambda_handler({"requestContext": {"http": {"method": "POST"}}, "rawPath": "/",
                                   "queryStringParameters": {"action": "activity_run"},
                                   "body": json.dumps({"key": ADMIN_KEY})}, _AbCtx(600000))
    finally:
        lf.ACTIVITY_RUN_BUDGET_S = saved
    return r["statusCode"], json.loads(r["body"])


_ab_s3 = _ab_task_fixture()
_ab_rc1, _ab_rr1 = _ab_run(1e-9)
_ab_rep1 = _ab_s3.objs[lf.INTEREST_ACTIVITY_REPORT_KEY]
check("Run now: hard budget respected -- an exhausted budget stops cleanly, saves progress, reports more to do",
      lf.ACTIVITY_RUN_BUDGET_S == 20 and _ab_rc1 == 200 and _ab_rr1["complete"] is False
      and _ab_rr1["report_saved"] is True and _ab_s3.objs[lf.INTEREST_ACTIVITY_KEY]["complete"] is False
      and _ab_rep1["summary"] is None)
with contextlib.redirect_stdout(io.StringIO()):
    _ab_pg2 = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                 "queryStringParameters": {"view": "activity", "key": ADMIN_KEY}}, None)["body"]
check("?view=activity: incomplete run shows 'More to process — press Run now again'",
      "More to process — press Run now again" in _ab_pg2)
_ab_rc2, _ab_rr2 = _ab_run(20)
_ab_rep2 = _ab_s3.objs[lf.INTEREST_ACTIVITY_REPORT_KEY]
with contextlib.redirect_stdout(io.StringIO()):
    _ab_pg3 = lf.lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/",
                                 "queryStringParameters": {"view": "activity", "key": ADMIN_KEY}}, None)["body"]
check("Run now: a repeat press continues and completes; report persisted with the summary",
      _ab_rr2["complete"] is True and _ab_rep2["clicks"]["complete"] is True
      and _ab_rep2["summary"]["top"][0][0] == "Alpha Active" and _ab_rep2["summary_at"])
check("?view=activity: complete run shows Complete, earliest day, verdicts, top 25 and Impossible Foods line",
      '<span class="ac-status done">Complete</span>' in _ab_pg3 and _ab_oldday in _ab_pg3
      and "Human, automated, human, scanner" in _ab_pg3 and "<td>Alpha Active</td>" in _ab_pg3
      and "Impossible Foods (Active / Total)" in _ab_pg3)
check("interest task: also chained after rebuild_slim and registered as its own task",
      "rebuild_interest_activity" in lf.OUT_OF_BAND_TASKS
      and "_task_rebuild_interest_activity(context, summary=False)" in open(lf.__file__).read())
reset_caches()
lf._data_cache.clear()
lf._s3_version_cache.clear()

# ======================================================================
# Compare: Unconfirmed rule + intermediary gate
# ======================================================================
from datetime import date as _uc_date
lf._restore_log_cache.update({"by_deal": {}, "loaded_at": time.time()})


def _uc_d(extra=None, upd="2026/09/30 12:00:00 +0000", stage=lf.STAGE_FIRM, did=1):
    return {"id": did, "deal_stage": {"id": stage}, "updated_at": upd, "custom_fields": dict(extra or {})}


_UC_TODAY = _uc_date(2026, 11, 16)   # updated_at above = 47 days earlier
_GP = {lf.SELLER_ROLE_FIELD: [7020357]}
check("unconfirmed: default threshold 60 days (47 days old -> confirmed, effective = updated_at date)",
      lf.unconfirmed_status(_uc_d(), _UC_TODAY) == (False, _uc_date(2026, 9, 30)))
check("unconfirmed: Seller Role GP new allocation 7020357 -> 30 days (47 days old -> Unconfirmed)",
      lf.unconfirmed_status(_uc_d(_GP), _UC_TODAY) == (True, _uc_date(2026, 9, 30))
      and lf.unconfirmed_status(_uc_d({lf.SELLER_ROLE_FIELD: [{"id": "7020357"}]}), _UC_TODAY)[0] is True)
check("unconfirmed: Refresh field overrides both (40 -> Unconfirmed; 50 on a GP deal -> confirmed)",
      lf.unconfirmed_status(_uc_d({lf.REFRESH_FIELD: "40"}), _UC_TODAY)[0] is True
      and lf.unconfirmed_status(_uc_d({lf.REFRESH_FIELD: 50, **_GP}), _UC_TODAY)[0] is False)
check("unconfirmed: Refresh 0 (or negative) -> never Unconfirmed",
      lf.unconfirmed_status(_uc_d({lf.REFRESH_FIELD: 0}, upd="2025/01/01 00:00:00 +0000"), _UC_TODAY) == (False, None)
      and lf.unconfirmed_status(_uc_d({lf.REFRESH_FIELD: "-5"}, upd=""), _UC_TODAY) == (False, None))
check("unconfirmed: Hold / closed / archived never Unconfirmed; no dates at all -> Unconfirmed with no date",
      lf.unconfirmed_status(_uc_d(stage=lf.STAGE_HOLD, upd=""), _UC_TODAY) == (False, None)
      and lf.unconfirmed_status({**_uc_d(upd=""), "deal_stage": {"id": 1, "name": "Won"}}, _UC_TODAY) == (False, None)
      and lf.unconfirmed_status({**_uc_d(upd=""), "is_archived": True}, _UC_TODAY) == (False, None)
      and lf.unconfirmed_status(_uc_d(upd=""), _UC_TODAY) == (True, None))
check("unconfirmed: effective date = newer of Last Confirmed (either format) and updated_at",
      lf.unconfirmed_status(_uc_d({lf.LAST_CONFIRMED_FIELD: "2026-11-10", **_GP}), _UC_TODAY)
      == (False, _uc_date(2026, 11, 10))
      and lf.unconfirmed_status(_uc_d({lf.LAST_CONFIRMED_FIELD: "2026/01/02"}), _UC_TODAY)[1] == _uc_date(2026, 9, 30))
check("unconfirmed: unparseable input fails soft (False, None)",
      lf.unconfirmed_status(_uc_d({lf.LAST_CONFIRMED_FIELD: "soon"}), _UC_TODAY) == (False, None)
      and lf.unconfirmed_status(_uc_d(upd="yesterday"), _UC_TODAY) == (False, None))
# Restore exception.
lf._restore_log_cache.update({"by_deal": {"9": {"deal_id": 9, "action": "restored", "at": "2026-09-30T12:00:00Z"},
                                          "8": {"deal_id": 8, "action": "obsoleted", "at": "2026-09-30T12:00:00Z"}},
                              "loaded_at": time.time()})
_uc_old_lc = {lf.LAST_CONFIRMED_FIELD: "2026/06/01"}
_UC_T2 = _uc_date(2026, 10, 5)
check("unconfirmed restore: updated_at within 15 min of a 'restored' entry does not count (Last Confirmed alone)",
      lf.unconfirmed_status(_uc_d(_uc_old_lc, upd="2026/09/30 12:10:00 +0000", did=9), _UC_T2)
      == (True, _uc_date(2026, 6, 1))
      and lf.unconfirmed_status(_uc_d({}, upd="2026/09/30 12:15:00 +0000", did=9), _UC_T2) == (True, None))
check("unconfirmed restore: updated_at more than 15 min after the restore counts again",
      lf.unconfirmed_status(_uc_d(_uc_old_lc, upd="2026/09/30 12:20:00 +0000", did=9), _UC_T2)
      == (False, _uc_date(2026, 9, 30)))
check("unconfirmed restore: latest entry not 'restored' -> updated_at counts as usual",
      lf.unconfirmed_status(_uc_d(_uc_old_lc, upd="2026/09/30 12:10:00 +0000", did=8), _UC_T2)
      == (False, _uc_date(2026, 9, 30)))
_uc_log = {"entries": [{"deal_id": 9, "action": "restored", "at": "2026-09-30T12:00:00Z"},
                       {"deal_id": 9, "action": "obsoleted", "at": "2026-09-01T12:00:00Z"},
                       {"deal_id": "7", "action": "obsoleted", "at": "2026-09-01T12:00:00Z"}]}
use_fixture({"obsolete-review/log.json": _uc_log})
check("unconfirmed restore log: parsed to the latest entry per deal (by 'at'), read from S3",
      lf._restore_log_latest()["9"]["action"] == "restored" and lf._restore_log_latest()["7"]["action"] == "obsoleted")
use_fixture({})
check("unconfirmed restore log: missing log fails soft -> no restores, rule still works (never raises)",
      lf._restore_log_latest() == {}
      and lf.unconfirmed_status(_uc_d(did=9), _UC_TODAY) == (False, _uc_date(2026, 9, 30)))
use_fixture({"obsolete-review/log.json": "not json {"})
check("unconfirmed restore log: malformed log fails soft too",
      lf._restore_log_latest() == {} and lf.unconfirmed_status(_uc_d(did=9), _UC_TODAY)[0] is False)

# Page fixture: Uncon Co (7101).
UC_A, UC_B, UC_C, UC_BUYER = "uc-a@example.com", "uc-b@example.com", "uc-c@example.com", "uc-buyer@example.org"
_uc_people = {"people": [
    {"id": 601, "full_name": "Ann A", "email": UC_A, "company_id": 9101, "company_name": "A Fund", "custom_fields": {}},
    {"id": 602, "full_name": "Ben B", "email": UC_B, "company_id": 9102, "company_name": "B Fund", "custom_fields": {}},
    {"id": 603, "full_name": "Cat C", "email": UC_C, "company_id": 9103, "company_name": "C Fund", "custom_fields": {}},
    {"id": 604, "full_name": "Bo Broker", "email": "bo@example.net", "company_id": 9104, "company_name": "Brokerage",
     "custom_fields": {lf.TRANSACTOR_TYPE_FIELD: [6577160], lf.PARTNER_DESK_RESPONSE_FIELD: [7218528]}},
    {"id": 605, "full_name": "Bea Buyer", "email": UC_BUYER, "company_id": 9105, "company_name": "Buyer LLC",
     "custom_fields": {}}]}
_uc_fees = lambda up, mg, ca, val: {lf.SELLER_FEE_FIELD: up, lf.MGMT_FEE_FIELD: mg, lf.CARRY_FIELD: ca,
                                    lf.EST_VAL_FIELD: val}
_uc_ok = _cmp_deal(8001, "Uncon Co", 7101, 601, lf.STAGE_FIRM, _uc_fees(4, 0, 0, 5.0))
_uc_ok["updated_at"] = _cmp_ts(10)
_uc_stale = _cmp_deal(8002, "Uncon Co", 7101, 602, lf.STAGE_FIRM, _uc_fees(0, 0, 0, 4.0))  # best terms, stale
_uc_stale["updated_at"] = _cmp_ts(90)
_uc_cp = _cmp_deal(8003, "Uncon Co", 7101, 603, lf.STAGE_FIRM,
                   {**_uc_fees(0, 0, 0, 3.0), lf.CP_DIRECT_FIELD: [{"id": 5080987}]})
_uc_cp["updated_at"] = _cmp_ts(5)
_uc_tt = _cmp_deal(8004, "Uncon Co", 7101, 604, lf.STAGE_FIRM, _uc_fees(1, 0, 0, 5.0))
_uc_tt["updated_at"] = _cmp_ts(5)
_uc_lc = _cmp_deal(8005, "Uncon Co", 7101, 602, lf.STAGE_INQUIRY,
                   {**_uc_fees(7, 0, 15, 6.0),
                    lf.LAST_CONFIRMED_FIELD: (datetime.now(timezone.utc) - timedelta(days=5)).strftime("%Y/%m/%d")})
_uc_lc["updated_at"] = _cmp_ts(70)
_uc_objs = {"people.json": _uc_people, "interest_people.json": {"buy": {}}, "companies.json": {"companies": []},
            "deals.json": {"deals": [_uc_ok, _uc_stale, _uc_cp, _uc_tt, _uc_lc]}}
use_fixture(_uc_objs, ses=FakeSES())
FakeBoto3.S3 = FakeS3List(_uc_objs)
reset_caches()
check("intermediary: CP Direct? = No (5080987) -> intermediary deal",
      lf._compare_is_intermediary_deal(_uc_cp) is True and lf._compare_is_intermediary_deal(_uc_ok) is False)
check("intermediary: linked person with an intermediary Transactor Type -> intermediary (Partner – Registered "
      "does not exempt)", lf._compare_is_intermediary_deal(_uc_tt) is True)
check("intermediary: fails soft to False",
      lf._compare_is_intermediary_deal({"id": 1, "custom_fields": None, "people": "x"}) is False)
_uc_b = _cmp_get({"view": "compare", "company": "7101"}, [tenant_cookie(UC_BUYER)])["body"]
_uc_ad = _cmp_get({"key": ADMIN_KEY, "view": "compare", "company": "7101"})["body"]
_uc_brows = _cmp_rows_html(_uc_b)
_uc_arows = _cmp_rows_html(_uc_ad)


def _uc_row(rows, deal_id):
    return next((r for r in rows if f"/deal/{deal_id}\"" in r), "")


_uc_b_stale = _uc_row(_uc_brows, 8002)
check("compare unconfirmed (buyer): stale row never ranked or Best though it has the best terms",
      'data-group="3"' in _uc_b_stale and '<span class="cmp-rank-v">—</span>' in _uc_b_stale
      and '<span class="cmp-best" hidden>Best</span>' in _uc_b_stale and "cmp-top" not in _uc_b_stale.split(">", 1)[0]
      and '<span class="cmp-rank-v">#1</span><span class="cmp-best">Best</span>' in _uc_row(_uc_brows, 8001)
      and _best_ok(_uc_b))
check("compare unconfirmed (buyer): amber clock + dated text ('not recently confirmed' without a date), View deal kept, values visible",
      'class="cmp-clock"' in _uc_b_stale and "stroke=\"#C2410C\"" in _uc_b_stale
      and (f"Unconfirmed — last confirmed {lf._compare_date_text((datetime.now(timezone.utc) - timedelta(days=90)).date())}."
           " This offering may no longer be available.") in _uc_b_stale
      and lf._compare_unconfirmed_text(None)
      == "Unconfirmed — not recently confirmed. This offering may no longer be available."
      and 'class="cmp-view" href="https://trades.graciagroup.com/deal/8002"' in _uc_b_stale
      and 'class="cmp-view" href="https://trades.graciagroup.com/deal/8002" target="_blank" rel="noopener">' in _uc_b_stale
      and "cmp-unconf" in _uc_b_stale.split(">", 1)[0] and "2-Layer" not in _uc_b_stale and "$4.0B" in _uc_b_stale)
check("compare unconfirmed: rendered under an 'Unconfirmed' divider after the fees divider",
      _uc_b.index('data-divider="2" hidden') < _uc_b.index('<tr class="cmp-divider" data-divider="3"><td colspan="9">'
                                                          'Unconfirmed</td></tr>') < _uc_b.index("/deal/8002\"")
      and 'data-divider="4"' not in _uc_b)
check("compare: 'Last confirmed <Mon D, YYYY>' from the effective date (Last Confirmed field beats older updated_at)",
      f'Last confirmed {lf._compare_date_text((datetime.now(timezone.utc) - timedelta(days=5)).date())}<'
      in _uc_row(_uc_brows, 8005) and "days ago" not in _uc_b and "Updated " not in _uc_b)
check("compare unconfirmed: dated message 'last confirmed <date>'",
      lf._compare_unconfirmed_text(_uc_date(2026, 9, 3))
      == "Unconfirmed — last confirmed Sep 3, 2026. This offering may no longer be available.")
check("compare unconfirmed: excluded from the reference valuation when a confirmed row has one (ref 5.0, not 4.0)",
      'data-ref="5.0"' in _uc_b and 'data-ref="5.0"' in _uc_ad)
check("compare intermediary (buyer): gated deals never reach the page (no ids, chips, rows)",
      "8003" not in _uc_b and "8004" not in _uc_b and "Intermediary" not in _uc_b and len(_uc_brows) == 3)
check("compare intermediary (admin): rows kept, unranked, under 'Intermediary — hidden from clients', grey chip",
      len(_uc_arows) == 5 and _uc_ad.count('<div class="cmp-inter-chip">Intermediary</div>') == 2
      and all('data-group="4"' in _uc_row(_uc_arows, d) and '<span class="cmp-rank-v">—</span>' in _uc_row(_uc_arows, d)
              for d in (8003, 8004))
      and _uc_ad.index('<tr class="cmp-divider" data-divider="3">') < _uc_ad.index(
          '<tr class="cmp-divider" data-divider="4"><td colspan="9">Intermediary — hidden from clients</td></tr>')
      < _uc_ad.index("Pipeline #8003"))


def _uc_rank(row):
    return re.search(r'<span class="cmp-rank-v">([^<]*)</span>', row).group(1)


check("compare intermediary (admin): ranking of the other rows matches what clients see",
      all(_uc_rank(_uc_row(_uc_arows, d)) == _uc_rank(_uc_row(_uc_brows, d)) for d in (8001, 8002, 8005))
      and _uc_rank(_uc_row(_uc_arows, 8001)) == "#1")
lf._req_cache_reset()
_uc_cnt_b = lf._demand_offer_counts("buyer", frozenset(), frozenset())
_uc_cnt_a = lf._demand_offer_counts("admin")
lf._req_cache_reset()
_uc_bidx = _cmp_get({"view": "compare"}, [tenant_cookie(UC_BUYER)])["body"]
check("compare counts: buyer Offers = 3 = page rows = index; admin = 5 = admin page rows",
      _uc_cnt_b["uncon co"][0] == 3 == len(_uc_brows) and "3 offerings" in _uc_bidx
      and _uc_cnt_a["uncon co"][0] == 5 == len(_uc_arows))
lf._req_cache_reset()
check("compare counts: 'Compare all N' entry button skips other firms' intermediary deals, keeps the row's own",
      lf._compare_offering_count(_uc_ok) == 3 and lf._compare_offering_count(_uc_cp) == 4)
_uc_c = _cmp_get({"view": "compare", "company": "7101"}, [tenant_cookie(UC_C)])["body"]
_uc_c_own = _uc_row(_cmp_rows_html(_uc_c), 8003)
check("compare intermediary (tenant): own firm's intermediary deal shown as 'Your offering'; others' gated",
      '<div class="cmp-label">Your offering</div>' in _uc_c_own and "8004" not in _uc_c
      and "Intermediary" not in _uc_c and len(_cmp_rows_html(_uc_c)) == 4)
lf._req_cache_reset()
check("compare intermediary (tenant): visible offerings filter keeps own, drops others' (scope check)",
      [d["id"] for d in lf._compare_visible_offerings(lf._compare_offerings(False), "tenant",
                                                      frozenset({603}))["7101"]["deals"]] == [8001, 8002, 8003, 8005])
_uc_bown = _cmp_get({"view": "compare", "company": "7101"}, [tenant_cookie(UC_B)])["body"]
_uc_bown_row = _uc_row(_cmp_rows_html(_uc_bown), 8002)
check("compare unconfirmed (tenant own row): 'Please confirm…' next to Update deal, no generic notice, unranked",
      '<div class="cmp-label">Your offering</div>' in _uc_bown_row
      and re.search(r'>Update deal</a> <span class="cmp-unconf-own">.*?Please confirm this offering is still '
                    r'available\.</span>', _uc_bown_row) is not None
      and "This offering may no longer be available." not in _uc_bown_row
      and '<div class="cmp-rank" hidden>' in _uc_bown_row and 'data-group="3"' in _uc_bown_row)
# Server ranking at other settings: an Unconfirmed row is never ranked.
lf._req_cache_reset()
_uc_entry = lf._compare_find_entry(lf._compare_offerings(False), "7101")
_uc_rows, _uc_ref = lf._compare_rows(_uc_entry, "buyer")
_uc_ok_all = True
for _inv in (50_000, 100_000, 1_000_000):
    for _out in (2, 5, 10):
        lf._compare_rank_rows(_uc_rows, _inv, _out, 3, _uc_ref)
        _st = next(r for r in _uc_rows if r["deal"]["id"] == 8002)
        _uc_ok_all &= _st["status"] == "unconfirmed" and _st["rank"] is None and _uc_rows[-1] is _st
check("compare unconfirmed (server): never ranked at any investment / outcome / years; stays last",
      _uc_ok_all and lf.compare_rank_status({"unconfirmed": True, "fee_status": "complete", "hold": False}, 1)
      == "unconfirmed")
check("compare unconfirmed: beat-this ranking ignores it (joint ranks over ranked rows only)",
      8002 not in [r["deal"]["id"] for r in _uc_rows if id(r) in lf.compare_joint_ranks(
          _uc_rows, [], 100_000, 5, 5, _uc_ref)[0]])
# JS mirror (pure helpers in the @@RANK block) + the wiring that uses them.
_uc_pure = lf.COMPARE_SCRIPT[lf.COMPARE_SCRIPT.index("// @@RANK_BEGIN"):lf.COMPARE_SCRIPT.index("// @@RANK_END")]
_uc_js = _uc_pure + """
console.log(JSON.stringify({u: fixedStatus(true, false), i: fixedStatus(false, true), both: fixedStatus(true, true),
  none: fixedStatus(false, false), gu: groupOf('unconfirmed'), gi: groupOf('intermediary'), gn: groupOf('none'),
  gr: groupOf('ranked')}));"""
_uc_jo = json.loads(subprocess.run(["node", "-e", _uc_js], capture_output=True, text=True, check=True).stdout)
check("compare unconfirmed (client mirror): fixed status/group helpers",
      _uc_jo == {"u": "unconfirmed", "i": "intermediary", "both": "intermediary", "none": None,
                 "gu": "3", "gi": "4", "gn": "2", "gr": "0"})
_uc_status_fn = lf.COMPARE_SCRIPT[lf.COMPARE_SCRIPT.index("  function status(tr) {"):]
_uc_status_fn = _uc_status_fn[:_uc_status_fn.index("\n  }\n")]
check("compare unconfirmed (client): status() returns the fixed status before fees/ticket checks; only 'ranked' "
      "rows get a rank, so investment/outcome/years changes never rank them",
      _uc_status_fn.index("fixedStatus(") < _uc_status_fn.index("feeStatus(tr) === 'none'")
      < _uc_status_fn.index("return 'ranked';", _uc_status_fn.index("fixedStatus("))
      and "if (st === 'ranked') ranked.push(tr);" in lf.COMPARE_SCRIPT
      and "var r = tr.__st === 'ranked' ? tr.__rank : null;" in lf.COMPARE_SCRIPT
      and "'.cmp-rank': st !== 'none' && !fixed" in lf.COMPARE_SCRIPT)
reset_caches()
lf._restore_log_cache.update({"by_deal": None, "loaded_at": 0.0})

print(f"\n{passed} passed, {failed} failed")
if failed:
    raise SystemExit(1)
