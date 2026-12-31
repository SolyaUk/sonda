"""The pages of the repository: every link between them leads somewhere, and what they say about files is true."""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PAGES = [ROOT / p for p in ("README.md", "CHANGELOG.md", "docs/DATA.md", "docs/FIELDS.md", "docs/METHODS.md", "docs/ARCHITECTURE.md", "analyzer/README.md", "automation/README.md", "systemd/README.md")]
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


def test_every_field_of_a_snapshot_is_explained():
    """What _build_record() and calculate_metrics() of the analyzer publish has its line in docs/FIELDS.md."""
    code = (ROOT / "analyzer/solana_analyzer.py").read_text(encoding="utf-8")
    body = lambda name: re.search(rf"(?ms)^    def {name}\(.*?(?=^    def )", code).group(0)
    explained = set(re.findall(r"\w+", " ".join(re.findall(r"`([^`]+)`", outside_code((ROOT / "docs/FIELDS.md").read_text(encoding="utf-8"))))))
    record = set(re.findall(r'"(\w+)":|\["(\w+)"\]\s*(?:=|,)', body("_build_record")))
    record = {a or b for a, b in record}
    assert {"identity_pubkey", "geolocation", "dz_capacity", "co_hosted_with", "since_exact", "mainnet_pubkey"} <= record      # the pattern still finds them
    figures = set(re.findall(r'(?m)^            "(\w+)": ', body("calculate_metrics")))
    assert {"validators", "chain", "sol_usd", "providers"} <= figures
    assert not (record | figures) - explained, sorted((record | figures) - explained)


def test_every_column_of_the_light_files_is_explained():
    import split_snapshot
    for name, columns in (("cards.json", split_snapshot.CARD_FIELDS), ("check.json", split_snapshot.CHECK_FIELDS)):
        page = (ROOT / "docs/FIELDS.md").read_text(encoding="utf-8").split(f"\n## `{name}`")[1].split("\n## ")[0]
        named = re.findall(r"`(\w+)`", "\n".join(line.split("|")[1] for line in page.splitlines() if line.startswith("| `")))
        assert sorted(named) == sorted(columns), name


def test_every_program_is_in_the_layout():
    layout = (ROOT / "docs/ARCHITECTURE.md").read_text(encoding="utf-8").split("## Repository Layout")[1].split("\n## ")[0]
    missing = [p.name for folder in ("analyzer", "automation") for p in sorted((ROOT / folder).glob("*.py")) if p.name not in layout]
    assert not missing, missing


def test_the_version_is_the_same_everywhere():
    version = re.search(r'(?m)^ANALYZER_VERSION\s*=\s*"([\d.]+)"', (ROOT / "analyzer/solana_analyzer.py").read_text(encoding="utf-8")).group(1)
    newest = re.search(r"(?m)^## .*\((?:[\d.]+ to )?([\d.]+)\)$", (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")).group(1)
    cited = re.search(r"(?m)^version: ([\d.]+)$", (ROOT / "CITATION.cff").read_text(encoding="utf-8")).group(1)
    assert version == newest == cited


def test_the_notebook_draws_from_tables_that_are_there():
    import datasets
    book = json.loads((ROOT / "examples/where_solana_stands.ipynb").read_text(encoding="utf-8"))
    code = ["".join(cell["source"]) for cell in book["cells"] if cell["cell_type"] == "code"]
    for source in code:
        compile(source, "notebook", "exec")
    asked = set(re.findall(r'table\("(\w+)"\)', "\n".join(code)))
    assert asked == {"countries", "providers", "network", "clients", "outages"} and asked <= set(datasets.TABLES)
    columns = {column for name in asked for column in datasets.TABLES[name][2]}
    for column in ("continent", "stake_pct", "provider", "validators", "nakamoto_validators", "half_within_km", "begin", "cities", "minutes", "announced"):
        assert column in columns and f'"{column}"' in "\n".join(code), column
    assert not [o for cell in book["cells"] for o in cell.get("outputs", []) if o["output_type"] == "error"]


def test_the_front_page_stays_short_and_leads_to_every_method():
    page, methods = (ROOT / "README.md").read_text(encoding="utf-8"), ROOT / "docs/METHODS.md"
    assert len(page) < 25_000                                                                    # it was 84,000 once, and nobody reads that
    named = set(re.findall(r"docs/METHODS\.md#([\w-]+)", page))
    left_out = [a for a in anchors(methods)[1:] if a not in named]
    assert left_out == ["network-nodes-5000-per-scan-on-mainnet", "geolocation-4-source-cross-verification"], left_out
