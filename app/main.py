import os
import asyncio
import random
import itertools
from typing import Optional
from fastapi import FastAPI, HTTPException, Header, Depends
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
import httpx

API_KEY = os.getenv("API_KEY", "")
PROXIES = [p.strip() for p in os.getenv("PROXIES", "").split(",") if p.strip()]

PSN_API = "https://accounts.api.playstation.com/api/v1/accounts/onlineId/availability"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": "https://www.playstation.com",
    "Referer": "https://www.playstation.com/",
}

app = FastAPI(title="PSN Checker")
app.mount("/static", StaticFiles(directory="app/static"), name="static")


def auth(x_api_key: str = Header(None)):
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(401, "invalid api key")


class CheckRequest(BaseModel):
    usernames: list[str] = Field(..., min_length=1, max_length=200)
    delay_ms: int = Field(400, ge=0, le=5000)
    concurrency: int = Field(2, ge=1, le=5)
    proxy: Optional[str] = None


class GenRequest(BaseModel):
    length: int = Field(5, ge=3, le=16)
    prefix: str = ""
    charset: str = "abcdefghijklmnopqrstuvwxyz0123456789"
    limit: int = Field(20, ge=1, le=200)
    delay_ms: int = Field(400, ge=0, le=5000)
    concurrency: int = Field(2, ge=1, le=5)


async def check_one(client: httpx.AsyncClient, name: str, proxy: Optional[str]) -> dict:
    try:
        r = await client.get(
            PSN_API,
            params={"onlineId": name},
            headers=HEADERS,
            timeout=15.0,
            **({"proxy": proxy} if proxy else {}),
        )
        if r.status_code == 200:
            data = r.json()
            available = data.get("available", False)
            return {"username": name, "status": "available" if available else "taken"}
        elif r.status_code == 429:
            return {"username": name, "status": "rate_limited"}
        elif r.status_code == 400:
            return {"username": name, "status": "invalid"}
        else:
            return {"username": name, "status": f"http_{r.status_code}"}
    except httpx.TimeoutException:
        return {"username": name, "status": "timeout"}
    except Exception as e:
        return {"username": name, "status": "error", "detail": str(e)[:100]}


async def check_batch(names: list[str], delay_ms: int, concurrency: int,
                     proxy: Optional[str]) -> list[dict]:
    sem = asyncio.Semaphore(concurrency)
    results: list[dict] = []
    delay = delay_ms / 1000.0

    async with httpx.AsyncClient(follow_redirects=True) as client:
        async def worker(name: str):
            async with sem:
                res = await check_one(client, name, proxy)
                results.append(res)
                # jitter — less bot-like
                await asyncio.sleep(delay + random.uniform(0, 0.2))

        await asyncio.gather(*[worker(n) for n in names])
    return results


@app.get("/")
async def root():
    return FileResponse("app/static/index.html")


@app.get("/health")
async def health():
    return {"ok": True}


@app.post("/api/check", dependencies=[Depends(auth)])
async def api_check(req: CheckRequest):
    # clean names
    seen, clean = set(), []
    for n in req.usernames:
        n = n.strip()
        if n and n not in seen:
            seen.add(n)
            clean.append(n)
    if not clean:
        raise HTTPException(400, "no valid usernames")

    results = await check_batch(
        clean, req.delay_ms, req.concurrency, req.proxy or None
    )
    # sort by input order
    order = {n: i for i, n in enumerate(clean)}
    results.sort(key=lambda r: order.get(r["username"], 999))
    return {"count": len(results), "results": results}


@app.post("/api/generate", dependencies=[Depends(auth)])
async def api_generate(req: GenRequest):
    remaining = req.length - len(req.prefix)
    if remaining < 1:
        raise HTTPException(400, "prefix too long for given length")
    if not req.charset:
        raise HTTPException(400, "charset empty")

    # total combinations — cap generation pool to avoid OOM
    total = len(req.charset) ** remaining
    if total > 5_000_000:
        # sample instead of enumerate
        sample = set()
        while len(sample) < min(req.limit, 10000):
            s = req.prefix + "".join(random.choices(req.charset, k=remaining))
            sample.add(s)
        pool = list(sample)
    else:
        pool = [req.prefix + "".join(c)
                for c in itertools.product(req.charset, repeat=remaining)]

    random.shuffle(pool)
    candidates = pool[:req.limit]

    results = await check_batch(
        candidates, req.delay_ms, req.concurrency, None
    )

    return {
        "count": len(results),
        "checked": len(candidates),
        "results": results,
    }


@app.get("/api/proxies", dependencies=[Depends(auth)])
async def api_proxies():
    return {"count": len(PROXIES), "enabled": len(PROXIES) > 0}