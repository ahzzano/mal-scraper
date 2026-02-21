import asyncio
import aiohttp

import random

import pandas as pd
import json

from bs4 import BeautifulSoup
from bs4.element import Tag, NavigableString

MAX_CONCURRENT = 3
DELAY = 0.75
VISITED = set()
MAX_TRIES = 5
ENTRIES = {}

def if_keys(dict, key):
    v_key = key 
    if v_key not in dict.keys():
        v_key = f'{key}s'
    
    if v_key not in dict.keys():
        v_key = ''

    return v_key

def add_recommendation(r):
    if r['id'] in ENTRIES.keys():
        return {
            'id': r['id'],
            'title': ENTRIES[r['id']]['Title'],
        }
    else:
        return None

def output_to_file():
    to_anime_csv = []
    to_anime_with_recos = []
    for e in ENTRIES.values():
        genre_key = if_keys(e, 'Genre')
        theme_key = if_keys(e, 'Theme')
        row = {
            'id': e['id'],
            'title': e['Title'],
            'titleJapanese': e['Japanese'],
            'type': e['Type'],
            'episodes': e['Episodes'],
            'score': float(e['Score'][0]),
            'duration': e['Duration'],
            'broadcastDate': e['Aired'],
        }

        if genre_key:
            row['genre'] = e[genre_key]
        
        if theme_key:
            row['themes'] = e[theme_key]

        to_anime_csv.append(row)

        with_recommendations = {
            'id': e['id'],
            'title': e['Title'],
            'recommendations': list(filter(lambda i: not i is None, map(add_recommendation, e['Recommended'])))
        }

        to_anime_with_recos.append(with_recommendations)

    df = pd.DataFrame(to_anime_csv)
    df.to_csv('anime.csv', index=False)

    with open('animerecos.json', 'w') as file:
        json.dump(to_anime_with_recos, file, indent=4)

def extract_field(div):
    info_name = div.find("span")
    if info_name is None:
        return None

    info_name = info_name.get_text().strip().removesuffix(':')

    values = []
    for c in div.children:
        if isinstance(c, Tag) and c.name == 'span':
            if c.get_text().strip().removesuffix(':') == info_name:
                continue
            text = c.get_text().strip()
            if text:
                values.append(text)

        if isinstance(c, Tag) and c.name == 'a':
            text = c.get_text().strip()
            if text:
                values.append(text)
        
        if isinstance(c, NavigableString):
            text = c.strip()
            if text:
                values.append(text)
    
    return (info_name, values)

async def fetch(session, url, semaphore):
    attempt = 0
    backoff = 2
    while attempt < MAX_TRIES:
        try:
            async with semaphore:
                async with session.get(url, timeout=10) as response:
                    if response.status in (403, 429):
                        print('Fetch failed. Restarting...')
                        raise aiohttp.ClientResponseError(
                            status=response.status,
                            request_info=response.request_info,
                            history=response.history
                        )
                    html = await response.text()

                    # polite delay
                    await asyncio.sleep(random.uniform(0.5, 3))  
                    return html

        except (aiohttp.ClientConnectionError, asyncio.TimeoutError):
            attempt += 1
            wait_time = attempt * backoff
            await asyncio.sleep(wait_time)

    return None


async def get_user_recs(session, url, semaphore):
    html = await fetch(session, url, semaphore)
    soup = BeautifulSoup(html, features="html.parser")
    strong = soup.select("a:has(> strong)")[::2]
    linked = []
    for i in strong:
        next_url = i.get('href')
        next_id = next_url.split('/')[4]
        linked.append({
            'id': int(next_id),
            'url': next_url
        })
    return linked


async def parse_anime(session, url, semaphore, queue):
    id = int(url.split('/')[4])
    html = await fetch(session, url, semaphore)

    if html == None:
        return None

    soup = BeautifulSoup(html, features="html.parser")
    title_bar = soup.find('div', itemprop='name').find('h1')

    if title_bar is None:
        print(f'Unknown Title for URL: {url}')
        title_bar = ''
        return None
    else:
        title_bar = title_bar.get_text()

    information = {
        'id': id,
        'Title': title_bar
    }

    leftside = soup.find('div', class_='leftside')
    leftside_info = leftside.find_all('div', class_="spaceit_pad")
    for i in leftside_info:
        name, values = extract_field(i)

        if len(values) == 1:
            information[name] = values[0]
        else:
            information[name] = values

    description = soup.find('p', itemprop="description").get_text().strip()
    information['Synopsis'] = description
    information['Recommended'] = await get_user_recs(session, url + '/userrecs', semaphore)
    return information

async def worker(session, semaphore, queue):
    while True:
        url, id = await queue.get()
        if id in VISITED:
            title = ENTRIES[id]['Title']
            print(f'Already discovered {title}')
            queue.task_done()
            continue
            
        VISITED.add(id)
        anime = await parse_anime(session, url, semaphore, queue)

        if anime is None:
            print(f'Skipping ID {id}...')
            queue.task_done()
            continue
            
        ENTRIES[id] = anime
        en_title = anime['Title']
        l = len(ENTRIES)
        print(f'[{l}] Discovered "{en_title}"')

        for recos in anime['Recommended']:
            await queue.put((recos['url'], recos['id']))

        queue.task_done()


async def main():
    queue = asyncio.Queue(maxsize=50)
    await queue.put(('https://myanimelist.net/anime/37987/Violet_Evergarden_Movie'  , 37987))
    await queue.put(('https://myanimelist.net/anime/5081/Bakemonogatari'            , 5081))
    semaphore = asyncio.Semaphore(MAX_CONCURRENT)

    async with aiohttp.ClientSession(headers={'User-Agent': 'Mozilla/5.0'}) as session:
        print('Running Tasks')
        tasks = [asyncio.create_task(worker(session, semaphore, queue)) for _ in range(MAX_CONCURRENT)]

        try: 
            await queue.join()
        except asyncio.CancelledError:
            print('Cancelling. Saving results')

        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

if __name__ == "__main__":
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(main())
    except KeyboardInterrupt:
        print('Cancelling tasks')
        for task in asyncio.all_tasks(loop):
            task.cancel()
        loop.run_until_complete(asyncio.sleep(0.1))

    output_to_file()
