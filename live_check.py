"""Run on your machine to confirm live FDIC connectivity: python live_check.py"""
import asyncio, fdic_mcp as f
async def main():
    r = await f.search_banks(states=["TX"], min_assets_millions=1000, limit=5)
    print(f"{r['total_matches']} active TX banks over $1B. Top 5:")
    for b in r["banks"]: print(f"  {b['NAME']:<45} {b['CITY']:<15} {b['ASSET_fmt']}  CERT {b['CERT']}")
    print("Latest financials quarter:", await f._latest_repdte())
asyncio.run(main())
