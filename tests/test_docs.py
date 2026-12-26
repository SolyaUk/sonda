"""The pages of the repository: every link between them leads somewhere, and what they say about files is true."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PAGES = [ROOT / p for p in ("README.md", "CHANGELOG.md", "docs/DATA.md", "analyzer/README.md", "automation/README.md", "systemd/README.md")]
LINK = re.compile(r"\]\(([^)\s]+)\)")


def outside_code(text):
    return re.sub(r"(?ms)^```.*?^```", "", text)


def anchors(page):
    """The names that GitHub gives to the headings of a page."""
    found = []
    for title in re.findall(r"(?m)^#{1,6} (.+)$", outside_code(page.read_text(encoding="utf-8"))):
        title = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", title).strip().lower()
        name = re.sub(r"[^\w\- ]", "", title).replace(" ", "-")
        found.append(name if name not in found else f"{name}-{found.count(name)}")
    return found


def test_links_between_pages_lead_somewhere():
    broken = []
    for page in PAGES:
        for link in LINK.findall(outside_code(page.read_text(encoding="utf-8"))):
            if re.match(r"[a-z]+:", link):
                continue
            path, _, anchor = link.partition("#")
            target = (page.parent / path).resolve() if path else page
            if not target.exists() or (anchor and anchor not in anchors(target)):
                broken.append((page.name, link))
    assert not broken, broken


def test_every_program_is_in_the_layout():
    layout = (ROOT / "README.md").read_text(encoding="utf-8").split("## Repository Layout")[1].split("\n## ")[0]
    missing = [p.name for folder in ("analyzer", "automation") for p in sorted((ROOT / folder).glob("*.py")) if p.name not in layout]
    assert not missing, missing


def test_the_version_is_the_same_everywhere():
    version = re.search(r'(?m)^ANALYZER_VERSION\s*=\s*"([\d.]+)"', (ROOT / "analyzer/solana_analyzer.py").read_text(encoding="utf-8")).group(1)
    newest = re.search(r"(?m)^## .*\((?:[\d.]+ to )?([\d.]+)\)$", (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")).group(1)
    cited = re.search(r"(?m)^version: ([\d.]+)$", (ROOT / "CITATION.cff").read_text(encoding="utf-8")).group(1)
    assert version == newest == cited
