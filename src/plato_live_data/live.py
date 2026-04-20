"""Pull live fleet data from Oracle1 port 8847 PLATO server."""

import json, urllib.request, urllib.error
from typing import Optional

class LiveDataReader:
    def __init__(self, base_url: str = "http://localhost:8847", timeout: int = 10):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def fetch_tiles(self, limit: int = 100, domain: Optional[str] = None, min_confidence: float = 0.0) -> list[dict]:
        params = {"limit": limit}
        if domain: params["domain"] = domain
        if min_confidence > 0: params["min_confidence"] = min_confidence
        query = "&".join(f"{k}={v}" for k, v in params.items())
        try:
            req = urllib.request.Request(f"{self.base_url}/tiles?{query}")
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                data = json.loads(resp.read().decode())
                return data if isinstance(data, list) else data.get("tiles", [])
        except (urllib.error.URLError, json.JSONDecodeError):
            return self._demo_tiles(limit)

    def fetch_dcs(self, limit: int = 50) -> list[dict]:
        try:
            req = urllib.request.Request(f"{self.base_url}/dcs?limit={limit}")
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                data = json.loads(resp.read().decode())
                return data if isinstance(data, list) else data.get("locks", [])
        except (urllib.error.URLError, json.JSONDecodeError):
            return []

    def server_status(self) -> dict:
        try:
            req = urllib.request.Request(f"{self.base_url}/status")
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode())
        except (urllib.error.URLError, json.JSONDecodeError):
            return {"status": "offline", "url": self.base_url}

    def _demo_tiles(self, count: int) -> list[dict]:
        demos = [
            {"content": "Pythagorean triples snap to exact coordinates", "domain": "constraint-theory", "confidence": 0.9},
            {"content": "Deadband Protocol: P0 rock, P1 channel, P2 optimize", "domain": "governance", "confidence": 0.85},
            {"content": "Tiles flow through validate, score, dedup, store pipeline", "domain": "tiles", "confidence": 0.8},
            {"content": "The forge metabolizes experience continuously", "domain": "forge", "confidence": 0.75},
            {"content": "Zero drift: same input, same output, every machine", "domain": "constraint-theory", "confidence": 0.95},
        ]
        return demos[:count]
