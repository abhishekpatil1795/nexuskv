"""Verify a running standalone or distributed deployment over both public interfaces."""

import argparse
import asyncio
import base64
import os
import uuid

import httpx

from nexuskv.client import Client


async def smoke(port: int, url: str, count: int) -> None:
    key = f"smoke-{uuid.uuid4().hex}"
    value = b"\x00\xff\r\n"
    token = os.getenv("NEXUS_CLIENT_TOKEN", "")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    async with httpx.AsyncClient(base_url=url, headers=headers, trust_env=False) as http:
        async with Client(port=port, token=token) as tcp:
            assert (await http.get("/health/ready")).raise_for_status().json()["ready"]
            assert await tcp.execute("PING") == "PONG"
            assert await tcp.execute("SET", key, value, "PX", 60000) == "OK"
            response = (await http.get(f"/v1/kv/{key}")).raise_for_status().json()
            assert base64.b64decode(response["value_b64"]) == value
            report = (await http.get("/v1/cluster/nodes")).raise_for_status().json()
            assert len(report["nodes"]) == count
            assert all(node["available"] for node in report["nodes"])
            assert "nexuskv_replication_lag" in (await http.get("/metrics")).raise_for_status().text
            assert (await http.get("/openapi.json")).raise_for_status().json()["info"][
                "title"
            ] == "NexusKV"
            assert (await http.get("/")).raise_for_status().text.count("Cluster overview") == 1
            assert await tcp.execute("DEL", key) == 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("--url", default="http://127.0.0.1:3000")
    parser.add_argument("--nodes", type=int, default=6)
    args = parser.parse_args()
    asyncio.run(smoke(args.port, args.url, args.nodes))
    print("NexusKV deployment smoke passed")
