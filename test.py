import asyncio
import httpx
from hazard_backend import process_district, DISTRICTS

async def main():
    async with httpx.AsyncClient() as client:
        res = await process_district(client, DISTRICTS[0])
        print(res)

asyncio.run(main())
