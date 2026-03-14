import os
import re
import requests
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse

LOCAL_RAW_DIR = "/usr/local/airflow/survey_outputs/raw"


def scrape_and_upload():
    BASE_URL = 'https://survey.stackoverflow.co/'
    response = requests.get(BASE_URL)
    soup = BeautifulSoup(response.content, 'html.parser')
    search_words = ['Download Full Data Set (CSV)']

    print(f'Scraping base URL: {BASE_URL}')
    print(f'HTTP Status Code: {response.status_code}')

    survey_links = {}

    for link in soup.find_all('a', href=True):
        if any(word in link.text for word in search_words):
            href = link['href']
            full_url = urljoin(BASE_URL, href) if href.startswith('./') else href

            year_match = re.search(r'(20[0-9]{2})', href)
            year = year_match.group(1) if year_match else 'unknown'

            survey_links[year] = full_url
            print(f'Found {year} survey: {full_url}')
            download_to_local(full_url)

    return survey_links


def download_to_local(url, destination_filename=None):
    try:
        os.makedirs(LOCAL_RAW_DIR, exist_ok=True)

        if destination_filename is None:
            destination_filename = os.path.basename(urlparse(url).path)

        local_path = os.path.join(LOCAL_RAW_DIR, destination_filename)

        print(f"Downloading {url}...")
        response = requests.get(url, stream=True)
        response.raise_for_status()

        with open(local_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)

        print(f"Saved to {local_path}")
        return local_path
    except Exception as e:
        print(f"Error in download_to_local: {str(e)}")
        raise
