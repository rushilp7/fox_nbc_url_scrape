# @title Install Dependencies & Run Scraper
# !pip install aiohttp pandas asyncio

import aiohttp
import asyncio
import pandas as pd
import re
import random
import os
import time
from datetime import datetime


OUTPUT_FILE = "news_slugs_master.csv"

# Phase 1: Blitz (Fast, for easy targets)
P1_CONFIG = {
    'concurrency': 10,     # Aggressive parallelism
    'base_wait': 4.0,      # Short wait
    'retries': 2,          # Give up quickly
    'timeout': 15,
    'backoff_factor': 2
}

# Phase 2: Rescue (Slow, for stubborn/blocked targets)
P2_CONFIG = {
    'concurrency': 3,      # Very low parallelism
    'base_wait': 8.0,      # Long wait between attempts
    'retries': 5,          # Try hard
    'timeout': 30,
    'backoff_factor': 3.0
}

# 10 Distinct User Agents
USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0',
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:109.0) Gecko/20100101 Firefox/121.0',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 14_1) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Safari/605.1.15',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Mozilla/5.0 (X11; Linux x86_64; rv:109.0) Gecko/20100101 Firefox/121.0',
    'Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Mobile/15E148 Safari/604.1',
    'Mozilla/5.0 (iPad; CPU OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) CriOS/120.0.6099.119 Mobile/15E148 Safari/604.1',
    'Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36'
]

# Regex Patterns
XML_LOC_PATTERN = re.compile(r'<loc>(https?://[^<]+)</loc>') 
RCNA_PATTERN = re.compile(r'-rcna\w+$')

def get_headers():
    return {
        'User-Agent': random.choice(USER_AGENTS),
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    }

def extract_slug(url):
    try:
        clean = url.split('?')[0].rstrip('/')
        slug = clean.split('/')[-1]
        slug = RCNA_PATTERN.sub('', slug)
        return slug
    except:
        return ""

async def fetch_sitemap(session, task_info, semaphore, config):
    """
    Worker function to fetch a single sitemap.
    Returns: (Success_Bool, Data_List, Task_Info)
    """
    url = task_info['url']
    source = task_info['source']
    current_wait = config['base_wait']
    
    async with semaphore:
        # Initial jitter
        await asyncio.sleep(random.uniform(0.5, 2.0))
        
        for attempt in range(1, config['retries'] + 1):
            try:
                # Throttle
                await asyncio.sleep(random.uniform(current_wait, current_wait * 1.5))
                
                async with session.get(url, headers=get_headers(), timeout=config['timeout']) as response:
                    if response.status == 200:
                        content = await response.text()
                        found_urls = XML_LOC_PATTERN.findall(content)
                        
                        rows = []
                        for link in found_urls:
                            rows.append({
                                'source': source,
                                'url': link,
                                'slug': extract_slug(link)
                            })
                        return True, rows, task_info
                    
                    elif response.status in [403, 429, 503]:
                        # Optional: Print attempt-level errors if you want deep debugging
                        # print(f"   [Debug] {source.upper()} Blocked {response.status} on Att {attempt}")
                        pass

            except Exception as e:
                pass

            if attempt < config['retries']:
                current_wait *= config['backoff_factor']

    return False, [], task_info

async def run_batch(session, map_list, phase_name, config):
    """
    Runs sitemaps and logs/saves IMMEDIATELY upon completion of each map.
    """
    if not map_list:
        print(f"[{phase_name}] No maps to process.")
        return []

    print(f"\n>>> STARTING {phase_name.upper()} (Maps: {len(map_list)} | Conc: {config['concurrency']})")
    
    sem = asyncio.Semaphore(config['concurrency'])
    tasks = []
    
    # Create Task objects
    for item in map_list:
        coro = fetch_sitemap(session, item, sem, config)
        tasks.append(asyncio.create_task(coro))
    
    failed_items = []
    total_saved_phase = 0
    
    # Process tasks AS THEY COMPLETE (Real-time logging)
    for future in asyncio.as_completed(tasks):
        success, rows, info = await future
        
        # Clean URL for logging display
        short_url = info['url'].split('?')[0].split('/')[-1]
        if 'page=' in info['url']:
            short_url += f"?page={info['url'].split('page=')[-1]}"
            
        src = info['source'].upper()
        
        if success:
            if rows:
                # Immediate Save
                df = pd.DataFrame(rows)
                header = not os.path.exists(OUTPUT_FILE)
                df.to_csv(OUTPUT_FILE, mode='a', header=header, index=False)
                
                count = len(rows)
                total_saved_phase += count
                print(f"[{phase_name}] [{src}] \u2705 Saved {count} slugs | {short_url}")
            else:
                print(f"[{phase_name}] [{src}] \u26A0\ufe0f Empty map | {short_url}")
        else:
            failed_items.append(info)
            print(f"[{phase_name}] [{src}] \u274C FAILED | {short_url}")

    print(f"[{phase_name}] Finished. Total Saved: {total_saved_phase}. Failures: {len(failed_items)}")
    return failed_items

async def get_nbc_submaps(session):
    index_url = "https://www.nbcnews.com/sitemap/nbcnews/sitemap-index"
    print("...Fetching NBC Sitemap Index...")
    try:
        async with session.get(index_url, headers=get_headers()) as r:
            if r.status == 200:
                txt = await r.text()
                all_maps = XML_LOC_PATTERN.findall(txt)
                article_maps = [u for u in all_maps if "article" in u or "archive" in u]
                print(f"-> Found {len(article_maps)} NBC sitemaps.")
                return [{'url': u, 'source': 'nbc'} for u in article_maps]
            else:
                print(f"-> Failed to fetch NBC Index: {r.status}")
                return []
    except Exception as e:
        print(f"-> NBC Index Exception: {e}")
        return []

async def main():
    start_time = time.time()
    
    if not os.path.exists(OUTPUT_FILE):
        with open(OUTPUT_FILE, 'w') as f:
            f.write("source,url,slug\n")

    async with aiohttp.ClientSession() as session:
        # 1. Prep
        fox_maps = [{'url': f"https://www.foxnews.com/sitemap.xml?type=articles&page={i}", 'source': 'fox'} for i in range(2, 164)]
        fox_maps.append({'url':'https://www.foxnews.com/sitemap.xml?type=articles', 'source':'fox'})
        nbc_maps = await get_nbc_submaps(session)
        
        all_maps = fox_maps + nbc_maps
        random.shuffle(all_maps)
        
        # 2. Blitz
        failed_phase1 = await run_batch(session, all_maps, "Phase 1", P1_CONFIG)
        
        # 3. Rescue
        if failed_phase1:
            print("\n!!! Initiating Rescue Protocol...")
            print("...Cooling down 10s...")
            await asyncio.sleep(10)
            
            final_failures = await run_batch(session, failed_phase1, "Phase 2", P2_CONFIG)
            
            if final_failures:
                print(f"\n\u274C PERMANENT FAILURES ({len(final_failures)}):")
                for f in final_failures:
                    print(f" - {f['url']}")
            else:
                print("\n\u2b50 ALL RESCUED.")

    print(f"\nTotal Runtime: {(time.time() - start_time):.2f}s")

if __name__ == "__main__":
    await main()
