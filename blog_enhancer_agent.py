#!/usr/bin/env python3
"""
blog_enhancer_agent.py — enhance existing blog posts from manual instructions.

This module is deliberately separate from blog_optimizer_agent.py.

* The optimizer works from GSC recommendations and keeps a post's layout and
  paragraph count intact.
* This agent only touches rows of a brand CSV whose `instructions` column is
  filled in (instructions are separated by "||"). Those instructions may ask
  for things the optimizer forbids, such as a new section, an FAQ or a
  Prerequisites subsection, so this agent may add sections where an
  instruction asks for one.

Hard rule shared with the rest of the project: this agent never creates or
changes code. Every fenced code block and Hugo shortcode is replaced with a
placeholder before the model sees the post and restored byte-for-byte
afterwards; any new code block, gist, highlight shortcode or <pre>/<code>
block in the model's output rejects the whole post. Instructions that only
ask for code are reported as skipped; for mixed instructions only the prose
part is applied.

Usage:
    python3 blog_enhancer_agent.py --sourcepath /path/to/blog-repo \
        --brand aspose-cloud [--daily-limit 3] [--url URL] [--dry-run]
"""

import argparse
import asyncio
import csv
import difflib
import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import yaml

# Shared, already battle-tested helpers. Importing the optimizer module also
# loads .env and creates the LLM client with the same service key.
import blog_optimizer_agent as opt

INSTRUCTIONS_COLUMN = "instructions"
INSTRUCTION_SEPARATOR = "||"
DEFAULT_DAILY_LIMIT = 3  # posts per UTC day, all brands together
MAX_ATTEMPTS_PER_SLOT = 3  # rejected attempts don't use the limit, so cap LLM work per run
RECOMMENDED_ACTION_CODE = "ENHANCER"

ENHANCER_LOG_FIELDS = [
    "url",
    "slug",
    "domain",
    "instructions_hash",
    "applied_on",
    "status",
    "applied",
    "skipped",
]

# Front matter keys the instructions may never change.
PROTECTED_FRONT_MATTER_KEYS = {
    "date", "url", "author", "authors", "draft", "categories",
    "publishDate", "publishdate", "expiryDate", "expirydate", "aliases",
}

LLM_TIMEOUT_SECONDS = 180.0
LLM_MAX_TOKENS = 12000
REWRITE_ATTEMPTS = 2  # first try + one retry with the rejection reasons
MIN_BODY_LENGTH_RATIO = 0.85  # guards against a truncated rewrite

PLACEHOLDER_FMT = "@@PROTECTED_{n}@@"
PLACEHOLDER_RE = re.compile(r"@@PROTECTED_(\d+)@@")
FRONT_MATTER_RE = re.compile(r"^---\s*\n(.*?)\n---\s*\n(.*)", re.DOTALL)


# ----------------------------------------------------------------------------
# CSV
# ----------------------------------------------------------------------------
def split_instructions(raw: str) -> list[str]:
    """Split a CSV cell into individual instructions."""
    if not raw:
        return []
    return [part.strip() for part in str(raw).split(INSTRUCTION_SEPARATOR) if part.strip()]


def instructions_hash(instructions: list[str]) -> str:
    joined = "\n".join(" ".join(item.split()) for item in instructions)
    return hashlib.sha1(joined.encode("utf-8")).hexdigest()[:12]


def find_instructions_column(fieldnames) -> str | None:
    for col in fieldnames or []:
        if col and col.strip().lower() == INSTRUCTIONS_COLUMN:
            return col
    return None


def load_enhancement_rows(csv_path: Path, brand_domains: list[str] | None = None) -> list[dict]:
    """Return [{url, instructions}] for rows with a non-empty instructions cell."""
    rows: list[dict] = []
    if not csv_path.exists():
        print(f"CSV file not found: {csv_path}")
        return rows

    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        url_column = opt.choose_url_column(reader.fieldnames)
        instructions_column = find_instructions_column(reader.fieldnames)
        if not url_column or not instructions_column:
            print(f"No '{INSTRUCTIONS_COLUMN}' column in {csv_path}; nothing to do.")
            return rows

        seen = set()
        for row in reader:
            url = (row.get(url_column) or "").strip()
            items = split_instructions(row.get(instructions_column) or "")
            if not url or not items:
                continue
            if opt.has_language_code_prefix(url):
                print(f"  Skipping translated URL: {url}")
                continue
            if brand_domains and not any(domain in url for domain in brand_domains):
                print(f"  Skipping URL outside brand domains: {url}")
                continue
            key = opt.normalize_optimization_url(url)
            if key in seen:
                print(f"  Duplicate row ignored (first one wins): {url}")
                continue
            seen.add(key)
            rows.append({"url": url, "instructions": items})
    return rows


# ----------------------------------------------------------------------------
# Enhancer log (what has already been applied)
# ----------------------------------------------------------------------------
def enhancer_log_path(domain_info: dict) -> Path:
    log_file_path, _ = opt.get_log_file_path(domain_info)
    return log_file_path.with_name(f"{log_file_path.stem}_enhancer.csv")


def load_enhancer_log(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with open(path, "r", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def already_handled(path: Path, url: str, digest: str) -> dict | None:
    target = opt.normalize_optimization_url(url)
    for row in load_enhancer_log(path):
        if (
            opt.normalize_optimization_url(row.get("url", "")) == target
            and row.get("instructions_hash") == digest
        ):
            return row
    return None


def utc_today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def count_applied_today(log_dir: str | None = None) -> int:
    """Posts edited today (UTC) across every brand's enhancer log."""
    today = utc_today()
    total = 0
    for path in Path(log_dir or opt.LOG_DIR).glob("*/*_enhancer.csv"):
        for row in load_enhancer_log(path):
            if row.get("applied_on") == today and row.get("status") == "applied":
                total += 1
    return total


def append_enhancer_log(path: Path, record: dict) -> None:
    rows = load_enhancer_log(path)
    rows.append(record)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=ENHANCER_LOG_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


# ----------------------------------------------------------------------------
# Code protection
# ----------------------------------------------------------------------------
_FENCE_OPEN_RE = re.compile(r"^(\s*)(`{3,}|~{3,})")
_PAIRED_CODE_SHORTCODE_RE = re.compile(
    r"\{\{[<%]\s*(highlight|code)\b.*?[>%]\}\}.*?\{\{[<%]\s*/\s*\1\s*[>%]\}\}",
    re.DOTALL | re.IGNORECASE,
)
_SHORTCODE_RE = re.compile(r"\{\{[<%].*?[>%]\}\}", re.DOTALL)
_HTML_CODE_BLOCK_RE = re.compile(r"<pre\b.*?</pre>", re.DOTALL | re.IGNORECASE)


def _fenced_block_spans(text: str) -> list[tuple[int, int]]:
    """Character spans of fenced code blocks (``` or ~~~), closers matched properly."""
    spans = []
    lines = text.splitlines(keepends=True)
    offset = 0
    open_start = None
    open_fence = None
    for line in lines:
        if open_start is None:
            m = _FENCE_OPEN_RE.match(line)
            if m:
                open_start = offset
                open_fence = m.group(2)
        else:
            stripped = line.strip()
            if stripped.startswith(open_fence[0] * len(open_fence)) and set(stripped) <= {open_fence[0]}:
                end = offset + len(line.rstrip("\r\n"))
                spans.append((open_start, end))
                open_start = None
                open_fence = None
        offset += len(line)
    if open_start is not None:  # unterminated fence: protect to end of file
        spans.append((open_start, len(text)))
    return spans


def mask_protected(body: str) -> tuple[str, list[str]]:
    """
    Replace code blocks and shortcodes with placeholders.
    Returns (masked_body, originals) where originals[n-1] is PROTECTED_n.
    """
    originals: list[str] = []

    def _stash(segment: str) -> str:
        originals.append(segment)
        return PLACEHOLDER_FMT.format(n=len(originals))

    # 1. Fenced blocks (computed on the raw body, replaced back-to-front).
    pieces = []
    last = 0
    for start, end in _fenced_block_spans(body):
        pieces.append(body[last:start])
        pieces.append(("FENCE", body[start:end]))
        last = end
    pieces.append(body[last:])

    stage = []
    for piece in pieces:
        if isinstance(piece, tuple):
            stage.append(_stash(piece[1]))
        else:
            stage.append(piece)
    masked = "".join(stage)

    # 2. Paired code shortcodes, <pre> blocks, then any remaining shortcode.
    masked = _PAIRED_CODE_SHORTCODE_RE.sub(lambda m: _stash(m.group(0)), masked)
    masked = _HTML_CODE_BLOCK_RE.sub(lambda m: _stash(m.group(0)), masked)
    masked = _SHORTCODE_RE.sub(lambda m: _stash(m.group(0)), masked)

    # Renumber so placeholders run 1..n in reading order.
    ordered: list[str] = []

    def _renumber(m: re.Match) -> str:
        ordered.append(originals[int(m.group(1)) - 1])
        return PLACEHOLDER_FMT.format(n=len(ordered))

    masked = PLACEHOLDER_RE.sub(_renumber, masked)
    return masked, ordered


def find_new_code(masked_output: str) -> list[str]:
    """Code that the model added on its own (nothing here was in the masked input)."""
    problems = []
    if _fenced_block_spans(masked_output):
        problems.append("new fenced code block")
    if re.search(r"\{\{[<%]\s*(gist|highlight|code)\b", masked_output, re.IGNORECASE):
        problems.append("new gist/highlight/code shortcode")
    if re.search(r"<pre\b|<code\b", masked_output, re.IGNORECASE):
        problems.append("new <pre>/<code> HTML block")
    return problems


def restore_protected(masked_output: str, originals: list[str]) -> tuple[str | None, list[str]]:
    """Put protected segments back. Every placeholder must appear once, in order."""
    found = [int(n) for n in PLACEHOLDER_RE.findall(masked_output)]
    expected = list(range(1, len(originals) + 1))
    problems = []
    if sorted(found) != expected:
        missing = sorted(set(expected) - set(found))
        dupes = sorted({n for n in found if found.count(n) > 1})
        extra = sorted(set(found) - set(expected))
        if missing:
            problems.append(f"protected blocks removed: {missing}")
        if dupes:
            problems.append(f"protected blocks duplicated: {dupes}")
        if extra:
            problems.append(f"unknown placeholders: {extra}")
    elif found != expected:
        problems.append("protected code blocks were reordered")
    if problems:
        return None, problems

    restored = PLACEHOLDER_RE.sub(lambda m: originals[int(m.group(1)) - 1], masked_output)
    return restored, []


# ----------------------------------------------------------------------------
# Validation of the rewritten post
# ----------------------------------------------------------------------------
_LINK_RE = re.compile(r"(?<!!)\[[^\]]*\]\(([^)\s]+)[^)]*\)")
_IMAGE_RE = re.compile(r"!\[[^\]]*\]\(([^)\s]+)[^)]*\)")


def split_front_matter(content: str) -> tuple[dict | None, str, str]:
    match = FRONT_MATTER_RE.match(content)
    if not match:
        return None, "", content
    yaml_text, body = match.groups()
    try:
        data = yaml.safe_load(yaml_text) or {}
    except yaml.YAMLError:
        data = None
    return data, yaml_text, body


def validate_enhanced_post(original: str, enhanced: str) -> list[str]:
    """Return a list of problems; empty means the post is safe to write."""
    problems = []
    orig_meta, _, orig_body = split_front_matter(original)
    new_meta, _, new_body = split_front_matter(enhanced)

    if new_meta is None:
        return ["front matter is missing or not valid YAML"]
    orig_meta = orig_meta or {}

    missing_keys = sorted(set(orig_meta) - set(new_meta))
    if missing_keys:
        problems.append(f"front matter keys removed: {missing_keys}")
    for key in PROTECTED_FRONT_MATTER_KEYS & set(orig_meta):
        if str(orig_meta.get(key)) != str(new_meta.get(key)):
            problems.append(f"protected front matter key changed: {key}")

    new_links = set(_LINK_RE.findall(new_body))
    lost_links = sorted(set(_LINK_RE.findall(orig_body)) - new_links)
    if lost_links:
        problems.append(f"links removed: {lost_links}")

    new_images = set(_IMAGE_RE.findall(new_body))
    lost_images = sorted(set(_IMAGE_RE.findall(orig_body)) - new_images)
    if lost_images:
        problems.append(f"images removed: {lost_images}")

    if len(new_body.strip()) < MIN_BODY_LENGTH_RATIO * len(orig_body.strip()):
        problems.append(
            f"body shrank from {len(orig_body.strip())} to {len(new_body.strip())} characters "
            "(looks truncated)"
        )
    return problems


_HEADING_RE = re.compile(r"^(#{1,6})\s+(.*?)\s*(\{#[^}]*\})?\s*$")
_INLINE_CODE_RE = re.compile(r"`([^`\n]+)`")
_VERSION_RE = re.compile(r"(?<![\w.])\d+\.\d+(?:\.\d+)*(?![\w.])")
# Headings that describe the edit instead of the content ("Missing steps", "New angle").
_META_HEADING_RE = re.compile(
    r"\b(missing|new angle|instructions?|(as )?requested|additional (details|info|information|steps)|extra (details|info|section))\b",
    re.IGNORECASE,
)


def _headings(body: str) -> list[tuple[int, str]]:
    found = []
    for i, line in enumerate(body.splitlines()):
        m = _HEADING_RE.match(line)
        if m:
            found.append((i, m.group(2).strip()))
    return found


def quality_problems(original: str, enhanced: str) -> list[str]:
    """
    Writing problems seen in practice: literal keyword stuffing, headings that
    name the edit, empty new sections, and details the model made up.
    """
    problems = []
    orig_meta, _, orig_body = split_front_matter(original)
    new_meta, _, new_body = split_front_matter(enhanced)
    orig_meta, new_meta = orig_meta or {}, new_meta or {}

    title = str(new_meta.get("title") or "")
    if title and title != str(orig_meta.get("title") or "") and title[:1].islower():
        problems.append(f"title starts in lowercase (looks like a pasted search query): {title!r}")

    orig_lines = {line.strip() for line in orig_body.splitlines() if line.strip()}
    orig_heading_texts = {text.lower() for _, text in _headings(orig_body)}
    new_lines = new_body.splitlines()
    headings = _headings(new_body)
    for idx, (line_no, text) in enumerate(headings):
        if text.lower() in orig_heading_texts:
            continue
        letters = [c for c in text if c.isalpha()]
        if letters and text == text.lower():
            problems.append(f"new heading is all lowercase (looks like a pasted search query): {text!r}")
        if _META_HEADING_RE.search(text):
            problems.append(f"new heading describes the edit instead of the content: {text!r}")
        end = headings[idx + 1][0] if idx + 1 < len(headings) else len(new_lines)
        section = [l.strip() for l in new_lines[line_no + 1:end] if l.strip()]
        if not any(l not in orig_lines and not PLACEHOLDER_RE.fullmatch(l) for l in section):
            problems.append(f"new heading has no new content of its own: {text!r}")

    # Identifiers and version numbers in new prose must already exist in the post (code included).
    original_text = original
    added_text = "\n".join(l for l in new_lines if l.strip() and l.strip() not in orig_lines)
    added_text += "\n" + "\n".join(
        str(new_meta.get(k) or "") for k in ("title", "seoTitle", "description", "summary")
        if str(new_meta.get(k) or "") != str(orig_meta.get(k) or "")
    )
    invented = sorted({t for t in _INLINE_CODE_RE.findall(added_text) if t not in original_text})
    if invented:
        problems.append(f"names in backticks that appear nowhere in the post or its code: {invented}")
    versions = sorted({v for v in _VERSION_RE.findall(added_text) if v not in original_text})
    if versions:
        problems.append(f"version numbers that appear nowhere in the post or its code: {versions}")
    return problems


# ----------------------------------------------------------------------------
# Prompts
# ----------------------------------------------------------------------------
TRIAGE_SYSTEM = (
    "You sort editorial instructions for a technical blog post. "
    "You never write code. Reply with JSON only."
)


def build_triage_prompt(post_excerpt: str, instructions: list[str]) -> str:
    numbered = "\n".join(f"{i}. {text}" for i, text in enumerate(instructions, 1))
    return f"""An editor sent instructions for improving an existing blog post.
Our agent may edit prose, headings, lists, front matter text (title, seoTitle,
description, summary) and may add new prose sections (e.g. Prerequisites, FAQ,
a section on a new angle). It must NEVER create, edit, extend or remove code:
no code blocks, no code samples, no changes to existing code, no new method
calls written as code.

For each instruction decide:
- "apply":   it can be done entirely with prose/structure changes.
- "partial": part of it needs code; keep only the prose part.
- "skip":    it can only be done by writing or changing code.

For "apply" and "partial", put in "apply_text" the exact task our agent should
do, rewritten so it contains no request for code. For "skip", leave
"apply_text" empty. Always give a short "reason".

Examples:
- "Add one complete, runnable code example and any missing steps"
  -> partial, apply_text: "Add any missing steps as prose".
- "Define the variable `x` before calling Foo()" -> skip.
- "Add a Prerequisites subsection listing the .NET version and NuGet package"
  -> apply.

POST (code blocks replaced by @@PROTECTED_n@@ placeholders):
{post_excerpt}

INSTRUCTIONS:
{numbered}

Reply with JSON exactly in this shape:
{{"instructions": [{{"index": 1, "decision": "apply|partial|skip", "apply_text": "...", "reason": "..."}}]}}"""


REWRITE_SYSTEM = """You are a careful technical editor for a Hugo blog. You MUST:
1. Apply ONLY the editor tasks you are given, and nothing else
2. NEVER write, change, extend or remove code; never add code blocks, gists or code samples
3. Keep every @@PROTECTED_n@@ placeholder exactly once, on its own line, in the original order
4. Keep YAML front matter field names; never change date, url, author, categories or draft
5. Keep every existing link and image
6. Return the complete markdown file starting with --- and nothing else"""


def build_reference_block(originals: list[str]) -> str:
    """Protected segments shown read-only, so new prose can describe the code accurately."""
    if not originals:
        return "(none)"
    return "\n\n".join(f"[@@PROTECTED_{n}@@]\n{segment}" for n, segment in enumerate(originals, 1))


def build_rewrite_prompt(masked_content: str, tasks: list[str], current_lastmod: str,
                         originals: list[str] | None = None, feedback: list[str] | None = None) -> str:
    numbered = "\n".join(f"{i}. {text}" for i, text in enumerate(tasks, 1))
    feedback_block = ""
    if feedback:
        issues = "\n".join(f"- {item}" for item in feedback)
        feedback_block = f"""
YOUR PREVIOUS ATTEMPT WAS REJECTED FOR THESE REASONS. Start again from the
original post and avoid every one of them:
{issues}
"""
    return f"""Apply the editor's tasks below to this blog post.
{feedback_block}
WHAT YOU MAY DO:
- Add new sections, subsections, paragraphs or lists when a task asks for it
  (for example a Prerequisites subsection, an FAQ section, or a section that
  covers a new angle). Place each new section where a reader would expect it.
- Rewrite existing prose, headings, title, seoTitle, description and summary
  when a task asks for it.
- Mention package names, versions or method names in inline `backticks` inside
  prose when a task asks for it.

WHAT YOU MUST NOT DO:
- Do not create, edit or remove any code. Every @@PROTECTED_n@@ line stands for
  code or a shortcode that must stay untouched: keep each one exactly once, on
  its own line, in the same order. Never write ``` or ~~~ fences, {{{{< gist >}}}},
  {{{{< highlight >}}}}, <pre> or <code> blocks.
- Do not make changes no task asks for. Keep the rest of the post as it is.
- Do not remove links, images, or front matter fields.
- Do not change 'date', 'url', 'author', 'categories' or 'draft'.
- Keep 'lastmod' as: {current_lastmod}
- Do not add emojis or icons.
- Do not wrap the output in code fences.

HOW TO WRITE:
- When a task names a search phrase (for example "crop image java"), work it in
  as natural, correctly capitalised English ("Crop an Image in Java"). Never
  paste the raw phrase into a title or heading, and never prefix it to a title.
- Every heading must describe its content to a reader. Never name the edit
  itself ("Missing steps", "Additional details", "New angle", "As requested").
- Every new heading needs its own new paragraphs, steps or list items under
  it. Do not put a new heading on top of existing content.
- One section may cover several tasks; don't add near-duplicate sections.
- Only state facts the post or its code (below) supports: method names,
  parameters, options, package names and version numbers. If the post doesn't
  say something (e.g. the exact .NET version), don't invent it; describe it
  generally instead ("a supported .NET version").

EDITOR TASKS:
{numbered}

READ-ONLY CODE AND SHORTCODES (for reference only; never copy or change them,
the post keeps them as @@PROTECTED_n@@ lines):
{build_reference_block(originals or [])}

ORIGINAL POST:
{masked_content}

Return the complete updated blog post starting with "---"."""


# ----------------------------------------------------------------------------
# LLM calls
# ----------------------------------------------------------------------------
async def call_llm(system: str, user: str, max_tokens: int, stats: dict, max_retries: int = 3) -> str | None:
    delay = 2
    for attempt in range(1, max_retries + 1):
        try:
            if attempt > 1:
                await asyncio.sleep(delay)
                delay *= 2
            stats["api_call_count"] = stats.get("api_call_count", 0) + 1
            response = await opt.client.chat.completions.create(
                model=opt.MODEL_NAME,
                messages=[
                    {"role": "system", "content": system},
                    {"role": "user", "content": user},
                ],
                temperature=0.2,
                max_tokens=max_tokens,
                timeout=LLM_TIMEOUT_SECONDS,
            )
            usage = getattr(response, "usage", None)
            if usage is not None:
                stats["token_usage"] = stats.get("token_usage", 0) + (getattr(usage, "total_tokens", 0) or 0)
            choice = response.choices[0]
            if getattr(choice, "finish_reason", None) == "length":
                print(f"  LLM output was cut off (attempt {attempt}/{max_retries}).")
                continue
            text = (choice.message.content or "").strip()
            if text:
                return text
            print(f"  Empty LLM response (attempt {attempt}/{max_retries}).")
        except Exception as exc:  # network, timeout, API errors
            print(f"  LLM error (attempt {attempt}/{max_retries}): {exc}")
    return None


def parse_triage(raw: str, count: int) -> list[dict] | None:
    if not raw:
        return None
    match = re.search(r"\{.*\}", raw, re.DOTALL)
    if not match:
        return None
    try:
        data = json.loads(match.group(0))
    except json.JSONDecodeError:
        return None
    items = data.get("instructions") if isinstance(data, dict) else None
    if not isinstance(items, list):
        return None

    by_index = {}
    for item in items:
        try:
            idx = int(item.get("index"))
        except (TypeError, ValueError, AttributeError):
            continue
        decision = str(item.get("decision", "")).strip().lower()
        if decision not in {"apply", "partial", "skip"}:
            decision = "skip"
        apply_text = str(item.get("apply_text") or "").strip()
        if decision != "skip" and not apply_text:
            decision = "skip"
        by_index[idx] = {
            "decision": decision,
            "apply_text": apply_text if decision != "skip" else "",
            "reason": str(item.get("reason") or "").strip(),
        }
    if set(by_index) != set(range(1, count + 1)):
        return None
    return [by_index[i] for i in range(1, count + 1)]


# ----------------------------------------------------------------------------
# One post
# ----------------------------------------------------------------------------
def check_rewrite(output: str, masked_content: str, originals: list[str], content: str):
    """Clean, check for new code, restore protected blocks, validate. Returns (final, problems)."""
    cleaned = opt.clean_optimized_content(output, masked_content)
    new_code = find_new_code(split_front_matter(cleaned)[2] or cleaned)
    if new_code:
        return None, new_code

    restored, restore_problems = restore_protected(cleaned, originals)
    if restored is None:
        return None, restore_problems

    sanitized, _ = opt.sanitize_yaml_front_matter(restored)
    problems = validate_enhanced_post(content, sanitized) + quality_problems(content, sanitized)
    if problems:
        return None, problems
    return sanitized.rstrip("\n") + "\n", []


async def enhance_post(md_file: Path, url: str, instructions: list[str], stats: dict, dry_run: bool = False) -> dict:
    """Apply instructions to one post. Returns a result dict with status and details."""
    result = {"status": "error", "applied": [], "skipped": [], "problems": []}

    with open(md_file, "r", encoding="utf-8") as f:
        original_content = f.read()

    healthy, health_msg = opt.check_yaml_front_matter_health(md_file)
    if not healthy:
        print(f"  Pre-flight YAML issue: {health_msg}; sanitizing first.")
        original_content, _ = opt.sanitize_yaml_front_matter(original_content)
        if split_front_matter(original_content)[0] is None:
            result["problems"].append("front matter could not be repaired")
            return result

    content = opt.ensure_and_update_lastmod_field(original_content)
    meta, yaml_text, body = split_front_matter(content)
    if meta is None:
        result["problems"].append("no valid front matter")
        return result

    masked_body, originals = mask_protected(body)
    masked_content = f"---\n{yaml_text}\n---\n{masked_body}"
    print(f"  Protected {len(originals)} code block(s)/shortcode(s) from editing.")

    # 1. Triage: which instructions are in scope (no code)?
    triage_raw = await call_llm(TRIAGE_SYSTEM, build_triage_prompt(masked_content, instructions), 2000, stats)
    triage = parse_triage(triage_raw, len(instructions))
    if triage is None:
        result["problems"].append("could not classify instructions")
        return result

    tasks = []
    for text, item in zip(instructions, triage):
        label = f"[{item['decision']}] {text}"
        print(f"  {label}\n      -> {item['reason']}")
        if item["decision"] == "skip":
            result["skipped"].append(f"{text} (reason: {item['reason'] or 'needs code'})")
        else:
            tasks.append(item["apply_text"])
            result["applied"].append(item["apply_text"])
            if item["decision"] == "partial":
                result["skipped"].append(f"code part of: {text}")

    if not tasks:
        print("  Every instruction needs code; nothing to apply.")
        result["status"] = "nothing_applicable"
        return result

    # 2. Rewrite with code masked out; one retry with the problems as feedback.
    final = None
    feedback: list[str] = []
    for attempt in range(1, REWRITE_ATTEMPTS + 1):
        prompt = build_rewrite_prompt(masked_content, tasks, str(meta.get("lastmod", "")),
                                      originals=originals, feedback=feedback)
        output = await call_llm(REWRITE_SYSTEM, prompt, LLM_MAX_TOKENS, stats)
        if not output:
            result["problems"] = ["no usable LLM response"]
            return result
        final, problems = check_rewrite(output, masked_content, originals, content)
        if final is not None:
            break
        print(f"  Rewrite attempt {attempt}/{REWRITE_ATTEMPTS} rejected:")
        for problem in problems:
            print(f"    - {problem}")
        feedback = problems
        result["problems"] = problems
    if final is None:
        return result
    result["problems"] = []

    if dry_run:
        diff = difflib.unified_diff(
            original_content.splitlines(), final.splitlines(),
            fromfile=f"{md_file} (before)", tofile=f"{md_file} (after)", lineterm="",
        )
        print("\n".join(diff))
    else:
        with open(md_file, "w", encoding="utf-8") as f:
            f.write(final)

    result["status"] = "applied"
    return result


# ----------------------------------------------------------------------------
# Run
# ----------------------------------------------------------------------------
async def main(args) -> dict:
    brand_config = opt.BRAND_CONFIG[args.brand]
    csv_path = Path(brand_config["csv_file"])
    stats = {"applied": 0, "nothing_applicable": 0, "already_done": 0, "no_file": 0,
             "rejected": 0, "token_usage": 0, "api_call_count": 0}

    print("=" * 60)
    print("BLOG ENHANCER AGENT (manual instructions, no code changes)")
    print(f"Brand: {args.brand}  CSV: {csv_path}"
          f"{'  DRY RUN' if args.dry_run else ''}")
    print("=" * 60)

    rows = load_enhancement_rows(csv_path, brand_config["domains"])
    if args.url:
        wanted = opt.normalize_optimization_url(args.url)
        rows = [r for r in rows if opt.normalize_optimization_url(r["url"]) == wanted]
    print(f"Rows with instructions: {len(rows)}")

    used_today = count_applied_today()
    remaining = max(args.daily_limit - used_today, 0)
    print(f"Daily limit (all brands): {args.daily_limit}; used today: {used_today}; remaining: {remaining}")

    edited = 0
    attempts = 0
    max_attempts = remaining * MAX_ATTEMPTS_PER_SLOT
    for row in rows:
        if edited >= remaining:
            print(f"\nDaily limit of {args.daily_limit} post(s) reached; remaining rows wait for the next run.")
            break
        if attempts >= max_attempts:
            print(f"\nStopped after {attempts} attempts in this run; remaining rows wait for the next run.")
            break

        url, instructions = row["url"], row["instructions"]
        digest = instructions_hash(instructions)
        domain_info = opt.extract_domain_info(url, args.brand)
        log_path = enhancer_log_path(domain_info)
        slug = opt.extract_slug_from_url(url)

        print(f"\n--- {url}  ({len(instructions)} instruction(s), hash {digest})")
        previous = already_handled(log_path, url, digest)
        if previous:
            print(f"  Already handled on {previous.get('applied_on')} ({previous.get('status')}); skipping.")
            stats["already_done"] += 1
            continue

        md_file, _publish_date = opt.find_blog_post_by_url(args.sourcepath, url, domain_info, brand_config)
        if not md_file:
            stats["no_file"] += 1
            continue

        attempts += 1
        result = await enhance_post(Path(md_file), url, instructions, stats, dry_run=args.dry_run)
        status = result["status"]
        if status == "applied":
            edited += 1

        if status == "error":
            stats["rejected"] += 1
            print("  REJECTED, file left unchanged:")
            for problem in result["problems"]:
                print(f"    - {problem}")
            continue  # not logged, so it is retried on the next run

        stats[status] += 1
        if args.dry_run:
            print(f"  Dry run: {status}; nothing written or logged.")
            continue

        append_enhancer_log(log_path, {
            "url": url,
            "slug": slug,
            "domain": domain_info["full_domain"],
            "instructions_hash": digest,
            "applied_on": utc_today(),
            "status": status,
            "applied": " || ".join(result["applied"]),
            "skipped": " || ".join(result["skipped"]),
        })
        if status == "applied":
            # Shared logs, so the optimizer's cooldown and the metrics see this edit.
            opt.update_optimization_log(domain_info, slug, url, recommended_action=RECOMMENDED_ACTION_CODE)
            print(f"  Applied and saved: {md_file}")

    print("\n" + "=" * 60)
    print("SUMMARY")
    for key in ("applied", "nothing_applicable", "already_done", "no_file", "rejected"):
        print(f"  {key}: {stats[key]}")
    print(f"  api_calls: {stats['api_call_count']}  tokens: {stats['token_usage']}")
    print("=" * 60)
    return stats


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Apply manual CSV instructions to existing blog posts (never writes code).")
    parser.add_argument("--sourcepath", required=True, help="Path to the blog repository")
    parser.add_argument("--brand", required=True, choices=sorted(opt.BRAND_CONFIG))
    parser.add_argument(
        "--daily-limit", type=int, default=DEFAULT_DAILY_LIMIT,
        help=f"Max posts edited per UTC day across ALL brands (default {DEFAULT_DAILY_LIMIT})",
    )
    parser.add_argument("--url", help="Only process this URL")
    parser.add_argument("--dry-run", action="store_true", help="Print the diff; write nothing")
    return parser.parse_args(argv)


if __name__ == "__main__":
    # Rejected posts are left untouched and retried next run, so a rejection
    # does not fail the job (other posts' edits and logs still get committed).
    asyncio.run(main(parse_args()))
    sys.exit(0)
