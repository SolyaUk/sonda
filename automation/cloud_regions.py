"""
cloud_regions.py - in which region does a cloud keep an address? Amazon and Google say it themselves (v1.0, 2026-12-25)

Their servers do not answer to ping, and their routers have no names. But both clouds publish which addresses belong to
which region, so that customers can write rules for their firewalls. Read once a day by geo_watch.py for the addresses that
nothing else can prove. A region is a group of data centers around one city, REGIONS tells which one; addresses outside of the
city of their region (Amazon calls these local zones) are left out.
"""

import ipaddress
import json
import logging
import time
from pathlib import Path

import requests

logger = logging.getLogger("cloud_regions")

LISTS = {"Amazon": "https://ip-ranges.amazonaws.com/ip-ranges.json", "Google": "https://www.gstatic.com/ipranges/cloud.json"}
READ_S = 86400
RETRY_S = 3600
REGIONS = {
    "Amazon": {"us-east-1": ("US", "Ashburn"), "us-west-1": ("US", "San Jose"), "us-west-2": ("US", "Boardman"), "ca-central-1": ("CA", "Montreal"),
               "eu-central-1": ("DE", "Frankfurt am Main"), "eu-central-2": ("CH", "Zurich"), "eu-west-1": ("IE", "Dublin"), "eu-west-2": ("GB", "London"),
               "eu-west-3": ("FR", "Paris"), "eu-north-1": ("SE", "Stockholm"), "ap-northeast-1": ("JP", "Tokyo"), "ap-northeast-2": ("KR", "Seoul"),
               "ap-northeast-3": ("JP", "Osaka"), "ap-southeast-1": ("SG", "Singapore"), "ap-southeast-2": ("AU", "Sydney"), "ap-east-1": ("HK", "Hong Kong"),
               "sa-east-1": ("BR", "São Paulo"), "me-central-1": ("AE", "Dubai")},
    "Google": {"us-central1": ("US", "Omaha"), "us-east4": ("US", "Ashburn"), "us-south1": ("US", "Dallas"), "us-west2": ("US", "Los Angeles"),
               "us-west3": ("US", "Salt Lake City"), "us-west4": ("US", "Las Vegas"), "northamerica-northeast1": ("CA", "Montreal"), "northamerica-northeast2": ("CA", "Toronto"),
               "europe-west2": ("GB", "London"), "europe-west3": ("DE", "Frankfurt am Main"), "europe-west6": ("CH", "Zurich"), "europe-west9": ("FR", "Paris"),
               "europe-west10": ("DE", "Berlin"), "europe-central2": ("PL", "Warsaw"), "europe-southwest1": ("ES", "Madrid"), "asia-east2": ("HK", "Hong Kong"),
               "asia-northeast1": ("JP", "Tokyo"), "asia-northeast2": ("JP", "Osaka"), "asia-northeast3": ("KR", "Seoul"), "asia-southeast1": ("SG", "Singapore"),
               "australia-southeast1": ("AU", "Sydney"), "southamerica-east1": ("BR", "São Paulo")},      # us-central1 is Council Bluffs, across the river from Omaha
}


def networks(cloud, doc):
    """[(network, region)] of one list."""
    if cloud == "Amazon":
        return [(p["ip_prefix"], p["region"]) for p in doc["prefixes"] if p["region"] == p["network_border_group"]]
    return [(p["ipv4Prefix"], p["scope"]) for p in doc["prefixes"] if p.get("ipv4Prefix")]


class Regions:
    def __init__(self, cities=None, get=None):
        """cities: {country: {city: [latitude, longitude]}}, get(url) -> the list"""
        self.cities = cities or json.loads(Path(__file__).with_name("cities.json").read_text(encoding="utf-8"))
        self.get = get or self.download
        self.known, self.next = {}, {cloud: 0 for cloud in LISTS}      # cloud -> {prefix length: {network as a number: region}}

    @staticmethod
    def download(url):
        r = requests.get(url, timeout=60)
        r.raise_for_status()
        return r.json()

    def refresh(self):
        """Once a day; a list that cannot be read now leaves the old one."""
        for cloud, url in LISTS.items():
            if time.time() < self.next[cloud]:
                continue
            try:
                known = {}
                for text, region in networks(cloud, self.get(url)):
                    net = ipaddress.IPv4Network(text)
                    known.setdefault(net.prefixlen, {})[int(net.network_address)] = region
                self.known[cloud], self.next[cloud] = known, time.time() + READ_S
            except Exception as e:
                logger.warning(f"{cloud} does not say where its addresses are: {type(e).__name__}")
                self.next[cloud] = time.time() + RETRY_S

    def of(self, address):
        """{"cloud", "name": region, "place": {...}} or None."""
        try:
            number = int(ipaddress.IPv4Address(address))
        except ValueError:
            return None
        for cloud, known in self.known.items():
            for length in sorted(known, reverse=True):                 # the smallest network first
                region = known[length].get(number >> (32 - length) << (32 - length))
                if region:
                    country, city = REGIONS[cloud].get(region, (None, None))
                    at = self.cities.get(country, {}).get(city)
                    return {"cloud": cloud, "name": region, "place": {"city": city, "country_code": country, "latitude": at[0], "longitude": at[1]}} if at else None
        return None
