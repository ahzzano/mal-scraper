import asyncio
import aiohttp

from bs4 import BeautifulSoup
from bs4.element import Tag, NavigableString

MAX_CONCURRENT = 3
DELAY = 0.75
VISITED = set()
ENTRIES = {}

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
    async with semaphore:
        async with session.get(url) as response:
            html = await response.text()
            await asyncio.sleep(DELAY)
            return html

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
            print('')
            queue.task_done()
            continue
            
        VISITED.add(id)
        anime = await parse_anime(session, url, semaphore, queue)
        ENTRIES[id] = anime

        if anime is None:
            print(f'Skipping ID {id}...')
            queue.task_done()
            continue
            
        en_title = anime['Title']
        print(f'Discovered "{en_title}"')

        for recos in anime['Recommended']:
            await queue.put((recos['url'], recos['id']))


        queue.task_done()


async def main():
    queue = asyncio.Queue()
    await queue.put(('https://myanimelist.net/anime/37987/Violet_Evergarden_Movie', 37987))
    semaphore = asyncio.Semaphore(MAX_CONCURRENT)

    async with aiohttp.ClientSession(headers={'User-Agent': 'Mozilla/5.0'}) as session:
        print('Running Tasks')
        tasks = [asyncio.create_task(worker(session, semaphore, queue)) for _ in range(MAX_CONCURRENT)]
        await queue.join()

        for task in tasks:
            task.cancel()

if __name__ == "__main__":
    asyncio.run(main())
