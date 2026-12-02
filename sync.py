import os
import time
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv
from supabase import create_client

load_dotenv()
t = os.environ["GH_TOKEN"]
print("Begint goed:", t.startswith("github_pat_"), "| Lengte:", len(t))

GH = "https://api.github.com"
REPO = os.environ["GH_REPO"]
HEADERS = {
    "Authorization": f"Bearer {os.environ['GH_TOKEN']}",
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28"
}
sb = create_client(os.environ["SUPABASE_URL"], os.environ['SUPABASE_KEY'])

def now():
    return datetime.now(timezone.utc).isoformat()

def get_with_retry(url, params=None, tries=3):
    for attempt in range(1, tries + 1):
        try:
            r = requests.get(url, headers=HEADERS, params=params, timeout=30)
            print("Limiet:", r.headers.get("X-RateLimit-Limit"))
            if r.status_code in (403, 429) and r.headers.get("X-RateLimit-Remaining") == "0":
                wait = int(r.headers["X-RateLimit-Reset"]) - int(time.time()) + 1
                print(f"Limiet bereikt, {wait} seconden wachten")
                time.sleep(max(wait, 1))
                continue
            r.raise_for_status()
            return r
        except requests.RequestException as e:
            print(f"Poging {attempt} mislukt: {e}")
            if attempt == tries:
                raise
            time.sleep(2 ** attempt)   # even wachten: 2, dan 4 seconden
    raise RuntimeError("Na drie pogingen geen antwoord")

def fetch_issues(since=None):
    url = f"{GH}/repos/{REPO}/issues"
    params = {"state": "all", "per_page": 100, "sort": "updated", "direction": "asc"}
    if since:
        params["since"] = since
    while url:
        r = get_with_retry(url, params)
        yield from r.json()
        url = r.links.get("next", {}).get("url")
        params = None

def save_raw(items):
    rows = [{"source": "github", "external_id": str(i["id"]), "payload": i}for i in items]
    sb.table("raw_record").insert(rows).execute()

def to_clean(i):
    return {
        "external_id": str(i["id"]),
        "number":      i["number"],
        "title":       i["title"],
        "state":       i["state"],
        "is_pr":       "pull_request" in i,
        "author":      (i.get("user") or {}).get("login"),
        "labels":      [l["name"] for l in i["labels"]],
        "created_at":  i["created_at"],
        "updated_at":  i["updated_at"],
    }

def save_clean(items):
    rows = [to_clean(i) for i in items]
    sb.table("issue").upsert(rows, on_conflict="external_id").execute()

def last_cursor():
    res = (sb.table("sync_run").select("cursor")
             .eq("source", "github").eq("status", "ok")
             .order("finished_at", desc=True).limit(1).execute())
    return res.data[0]["cursor"] if res.data else None

def run():
    run_row = sb.table("sync_run").insert(
        {"source": "github", "started_at": now(), "status": "running"}).execute().data[0]
    since = last_cursor()
    print(f"Ophalen sinds: {since or 'het begin'}")
    try:
        items = list(fetch_issues(since))
        if items:
            save_raw(items)
            save_clean(items)
        cursor = max((i["updated_at"] for i in items), default=since)
        sb.table("sync_run").update({"status": "ok", "finished_at": now(),
            "records": len(items), "cursor": cursor}).eq("id", run_row["id"]).execute()
        print(f"Klaar: {len(items)} issues opgehaald")
    except Exception as e:
        sb.table("sync_run").update({"status": "failed", "finished_at": now(),
            "error": str(e)[:500]}).eq("id", run_row["id"]).execute()
        print("Mislukt, zie de tabel sync_run")
        raise

if __name__ == "__main__":
    run()