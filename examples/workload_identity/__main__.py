"""Connect a Fitz worker using a deployment-assigned identity."""

import asyncio
import os
import sys
from contextlib import AsyncExitStack
from pathlib import Path

from fitz_py import Client

from . import aws_provider, azure_provider, google_provider, is_wss, projected_provider


def required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Set {name}")
    return value


async def run() -> None:
    endpoint = required("FITZ_ENDPOINT")
    if not is_wss(endpoint):
        raise ValueError("Set FITZ_ENDPOINT to a wss:// URL with no user information")

    async with AsyncExitStack() as lifetime:
        match required("FITZ_IDENTITY"):
            case "aws":
                import boto3
                from botocore.config import Config

                region = required("AWS_REGION")
                if region.lower() == "aws-global":
                    raise ValueError("AWS_REGION must select a regional STS endpoint")
                sts = await asyncio.to_thread(
                    boto3.client,
                    "sts",
                    region_name=region,
                    config=Config(
                        connect_timeout=3, read_timeout=5, retries={"total_max_attempts": 2}
                    ),
                )
                lifetime.callback(sts.close)
                provider = aws_provider(sts, required("FITZ_AUDIENCE"))
            case "azure":
                from azure.identity.aio import ManagedIdentityCredential

                scope = required("FITZ_AZURE_SCOPE")
                if not scope.endswith("/.default"):
                    raise ValueError("FITZ_AZURE_SCOPE must end in /.default")
                credential = await lifetime.enter_async_context(
                    ManagedIdentityCredential(client_id=os.environ.get("AZURE_CLIENT_ID"))
                )
                provider = azure_provider(credential, scope)
            case "google":
                provider = google_provider(required("FITZ_AUDIENCE"))
            case "kubernetes":
                provider = projected_provider(Path(required("FITZ_TOKEN_FILE")))
            case _:
                raise ValueError("FITZ_IDENTITY must be aws, azure, google, or kubernetes")

        await lifetime.enter_async_context(Client(endpoint, token_provider=provider))
        print("Connected to Fitz. Press Ctrl+C to close.", flush=True)  # noqa: T201
        await asyncio.Event().wait()


def main() -> int:
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        return 0
    except Exception:  # noqa: BLE001 -- provider exceptions can contain credential material
        sys.stderr.write(
            "Fitz connection failed. Check the endpoint, identity, and broker grant.\n"
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
