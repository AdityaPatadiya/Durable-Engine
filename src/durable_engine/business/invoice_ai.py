"""Offline semantic label matching. Values must come from the submitted text."""

from __future__ import annotations

import hashlib
import os
import re
import sys
import tempfile
from pathlib import Path
from typing import Any
from urllib.request import urlopen

MODEL = "sentence-transformers/all-MiniLM-L6-v2"
REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
BASE = f"https://huggingface.co/{MODEL}/resolve/{REVISION}/"
WEIGHTS = "model_quint8_avx2.onnx"
FILES = {
    WEIGHTS: (
        BASE + "onnx/" + WEIGHTS,
        "b941bf19f1f1283680f449fa6a7336bb5600bdcd5f84d10ddc5cd72218a0fd21",
    ),
    "tokenizer.json": (
        BASE + "tokenizer.json",
        "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037",
    ),
    "LICENSE": (
        "https://www.apache.org/licenses/LICENSE-2.0.txt",
        "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30",
    ),
}
DIRECTORY = Path(
    os.environ.get("DURABLE_MODEL_DIR") or Path.home() / ".cache/durable-engine/minilm"
)


def ready() -> bool:
    return all((DIRECTORY / name).is_file() for name in FILES)


def install() -> None:
    DIRECTORY.mkdir(parents=True, exist_ok=True)
    for name, (url, digest) in FILES.items():
        dest = DIRECTORY / name
        if dest.is_file() and hashlib.sha256(dest.read_bytes()).hexdigest() == digest:
            continue
        with urlopen(url, timeout=90) as source:
            data = source.read(32 * 1024 * 1024)
        if hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("Unexpected model artifact: " + name)
        with tempfile.NamedTemporaryFile(dir=DIRECTORY, delete=False) as tmp:
            tmp.write(data)
        os.chmod(tmp.name, 0o644)
        os.replace(tmp.name, dest)


# Semantic prototypes and distractors. Similarities are not probabilities.
LABELS = {
    "invoice_number": [
        "invoice number",
        "tax invoice id",
        "bill reference",
        "invoice no",
        "billing document number",
        "bill no",
    ],
    "po_number": [
        "purchase order number",
        "PO ref",
        "buyer order id",
        "your order reference",
        "PO no",
    ],
    "supplier_id": [
        "supplier id",
        "vendor reference",
        "vendor code",
        "seller identifier",
        "supplier registration number",
    ],
    "total": [
        "grand total",
        "amount due",
        "total payable",
        "balance payable",
        "total amount including tax",
        "net payable",
    ],
    "currency": ["currency", "billing currency", "currency code"],
    "date": ["invoice date", "issued on", "date of issue", "billing date"],
    "sku": [
        "SKU",
        "item code",
        "product id",
        "article number",
        "material code",
        "part no",
        "stock keeping unit",
    ],
    "quantity": ["qty", "quantity", "units", "number of pieces", "units supplied"],
    "unit_price": ["unit price", "price per unit", "unit cost", "rate", "each price", "price each"],
    "ignore": [
        "line total",
        "amount",
        "item description",
        "description",
        "date due",
        "delivery date",
        "subtotal",
        "customer id",
        "bank account",
        "ship to",
        "tax amount",
        "payment terms",
        "discount",
        "shipping",
        "supplier name",
    ],
}


def classify(labels: list[str]) -> dict[str, tuple[str, float]]:
    import numpy as np
    import onnxruntime as ort
    from tokenizers import Tokenizer

    for name in [WEIGHTS, "tokenizer.json"]:
        if hashlib.sha256((DIRECTORY / name).read_bytes()).hexdigest() != FILES[name][1]:
            raise ValueError("Unexpected model artifact")
    tokenizer = Tokenizer.from_file(str(DIRECTORY / "tokenizer.json"))
    tokenizer.enable_truncation(max_length=24)
    tokenizer.enable_padding()
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = opts.inter_op_num_threads = 1
    opts.enable_cpu_mem_arena = False
    session = ort.InferenceSession(
        str(DIRECTORY / WEIGHTS), opts, providers=["CPUExecutionProvider"]
    )
    prototypes = [(kind, text) for kind, examples in LABELS.items() for text in examples]
    phrases = [text for _, text in prototypes] + labels
    batches = []
    for offset in range(0, len(phrases), 16):
        tokens = tokenizer.encode_batch(phrases[offset : offset + 16])
        ids = np.asarray([t.ids for t in tokens], dtype=np.int64)
        mask = np.asarray([t.attention_mask for t in tokens], dtype=np.int64)
        hidden = session.run(
            None, {"input_ids": ids, "attention_mask": mask, "token_type_ids": np.zeros_like(ids)}
        )[0]
        pooled = (hidden * mask[:, :, None]).sum(axis=1) / mask.sum(axis=1, keepdims=True)
        batches.append(pooled / np.linalg.norm(pooled, axis=1, keepdims=True))
    vectors = np.concatenate(batches)
    scores = vectors[len(prototypes) :] @ vectors[: len(prototypes)].T
    result = {}
    for label, row in zip(labels, scores, strict=True):
        best: dict[str, float] = {}
        for (kind, _), score in zip(prototypes, row, strict=True):
            best[kind] = max(best.get(kind, 0), float(score))
        first, second = sorted(best, key=lambda k: best[k], reverse=True)[:2]
        if first != "ignore" and best[first] >= 0.57 and best[first] - best[second] >= 0.055:
            result[label] = (first, round(min(1, best[first]), 3))
    return result


def clean(raw: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", raw.casefold()).strip()


def cells(line: str) -> list[str]:
    return [v.strip() for v in re.split(r"[|;\t]| {2,}", line.strip()) if v.strip()]


def amount(value: str) -> str:
    value = re.sub(r"^(?:[A-Z]{3}\s*|[₹$€£]\s*)", "", value.strip())
    if not re.fullmatch(
        r"(?:\d{1,10}|\d{1,3}(?:,\d{2,3})+,\d{3}|\d{1,3},\d{3})(?:\.\d{1,2})?", value
    ):
        raise ValueError("Ambiguous amount")
    return value.replace(",", "")


def understand(text: str, fields: dict[str, Any], layout: str = "") -> dict[str, Any]:
    if not ready():
        return {"state": "unavailable", "suggestions": []}
    lines = [s.strip() for s in text.splitlines() if s.strip() and len(s) < 512][:400]
    if layout and layout != text:
        lines.extend([s.strip() for s in layout.splitlines() if s.strip() and len(s) < 512][:400])
    pairs: list[tuple[str, str, int]] = []
    tables = []
    for i, line in enumerate(lines):
        row = cells(line)
        if len(row) >= 3 and any(re.search("[a-zA-Z]", x) for x in row):
            tables.append((i, row))
        if len(row) == 2 and not any(":" in c for c in row):
            pairs.append((row[0], row[1], i))
        for item in row if len(row) > 1 and all(":" in v for v in row) else [line]:
            pair = re.fullmatch(
                r"([A-Za-z][A-Za-z .#/_-]{0,54}?)"
                r"\s*(?:[:=]|\s[-–]\s|\s+(?=[A-Za-z-]*\d))\s*(.{1,120})",
                item,
            )
            if pair:
                pairs.append((pair[1], pair[2].strip(), i))
        if len(row) == 1 and re.fullmatch("[A-Za-z .#/_-]{3,45}", line) and i + 1 < len(lines):
            pairs.append((line, lines[i + 1], i))
    labels = list(
        dict.fromkeys(
            clean(label)
            for label in [k for k, _, _ in pairs] + [h for _, headers in tables for h in headers]
            if re.search("[a-zA-Z]", label) and not re.search(r"\d", label)
        )
    )[:128]
    matches = classify(labels) if labels else {}
    suggestions = []
    options: dict[str, dict[str, Any]] = {}
    for i, headers in tables:
        if fields.get("items"):
            break
        columns = {n: matches[clean(h)] for n, h in enumerate(headers) if clean(h) in matches}
        needed = {"sku", "quantity", "unit_price"}
        if not needed.issubset({k for k, _ in columns.values()}):
            if len(columns) >= 2 and i + 1 < len(lines):
                vals = cells(lines[i + 1])
                if len(vals) == len(headers):
                    pairs.extend((headers[n], vals[n], i + 1) for n in columns)
            continue
        positions = {k: n for n, (k, _) in columns.items() if k in needed}
        if sum(k in needed for k, _ in columns.values()) != 3:
            continue
        items = []
        for line in lines[i + 1 : i + 101]:
            values = cells(line)
            if len(values) != len(headers):
                break
            try:
                sku = values[positions["sku"]]
                qty = values[positions["quantity"]]
                if not qty.isdigit() or not 0 < int(qty) <= 1000000 or len(sku) > 100:
                    break
                items.append(
                    {
                        "sku": sku,
                        "quantity": int(qty),
                        "unit_price": amount(values[positions["unit_price"]]),
                    }
                )
            except ValueError:
                break
        if items:
            fields["items"] = items
            suggestions.append(
                {
                    "field": "items",
                    "label": lines[i],
                    "line": i + 1,
                    "similarity": min(columns[n][1] for n in positions.values()),
                    "value": f"{len(items)} rows",
                }
            )
            break
    for label, value, i in pairs:
        key, score = matches.get(clean(label), ("", 0.0))
        if not key or key in {"sku", "quantity", "unit_price"} or key in fields:
            continue
        if key == "total":
            try:
                value = amount(value)
            except ValueError:
                continue
        elif key == "currency":
            if not re.fullmatch("[A-Z]{3}", value):
                continue
        elif key == "date":
            if not re.search(r"\d", value) or len(value) > 32:
                continue
        elif not re.fullmatch(r"[\w./-]{1,100}", value):
            continue
        if score > options.get(key, {}).get("similarity", 0):
            options[key] = {
                "field": key,
                "label": label,
                "line": i + 1,
                "value": value,
                "similarity": score,
            }
    for key, option in options.items():
        fields[key] = option["value"]
        suggestions.append(option)
    return {"state": "analyzed", "model": MODEL, "suggestions": suggestions}


if __name__ == "__main__" and sys.argv[1:] == ["--install"]:
    install()
