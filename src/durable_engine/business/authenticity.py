"""Offline PDF signature integrity and administrator-approved supplier certificates."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from durable_engine.durable.store import ConflictError, Journal

SCHEMA = """
CREATE TABLE IF NOT EXISTS document_issuers (
 partner_id TEXT PRIMARY KEY, policy TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS approved_partner_docs ON documents(partner_id,state,updated);
CREATE INDEX IF NOT EXISTS matching_document_hash ON documents(sha256);
"""


class Policy(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    partner_id: str = Field(min_length=1, max_length=100)
    certificate_pem: str = Field(default="", max_length=16384)
    enabled: bool = True
    require_signed: bool = False
    version: int = Field(ge=0)


def current(db: sqlite3.Connection, partner: str) -> dict[str, Any]:
    row = db.execute(
        "SELECT policy FROM document_issuers WHERE partner_id=?", (partner,)
    ).fetchone()
    return json.loads(row[0]) if row else {}


def save(db: sqlite3.Connection, body: dict[str, Any], actor: str) -> dict[str, Any]:
    from cryptography import x509
    from cryptography.hazmat.primitives.hashes import SHA256

    obj = Policy.model_validate(body)
    partner = obj.partner_id.strip()
    if not partner:
        raise ValueError("Enter the partner identifier")
    policy = current(db, partner)
    if obj.version != policy.get("version", 0):
        raise ConflictError("The issuer policy changed. Reopen the issuer settings.")
    pem = obj.certificate_pem.strip()
    if pem:
        if not (
            pem.startswith("-----BEGIN CERTIFICATE-----")
            and pem.endswith("-----END CERTIFICATE-----")
            and pem.count("-----BEGIN") == 1
        ):
            raise ValueError("Provide one public X.509 certificate in PEM format")
        try:
            cert = x509.load_pem_x509_certificate(pem.encode())
            policy.update(
                fingerprint=cert.fingerprint(SHA256()).hex(),
                subject=cert.subject.rfc4514_string()[:500],
                issuer=cert.issuer.rfc4514_string()[:500],
                expires=cert.not_valid_after_utc.timestamp(),
                starts=cert.not_valid_before_utc.timestamp(),
            )
        except ValueError as exc:
            raise ValueError("Invalid public X.509 certificate") from exc
    if not policy:
        raise ValueError("A public certificate is required for a new supplier")
    if obj.enabled and not policy["starts"] <= time.time() <= policy["expires"]:
        raise ValueError("Certificate is expired or not yet valid")
    policy.update(
        partner_id=partner,
        version=obj.version + 1,
        enabled=obj.enabled,
        require_signed=obj.require_signed,
        actor=actor,
        updated=time.time(),
    )
    db.execute("INSERT OR REPLACE INTO document_issuers VALUES(?,?)", (partner, json.dumps(policy)))
    Journal.audit(db, "document.issuer_changed", partner, policy)
    return policy


def inspect_pdf(path: Path) -> dict[str, Any]:
    from pyhanko.pdf_utils.reader import PdfFileReader
    from pyhanko.sign.validation import validate_pdf_signature
    from pyhanko.sign.validation.settings import KeyUsageConstraints
    from pyhanko.sign.validation.status import SignatureCoverageLevel
    from pyhanko_certvalidator import ValidationContext

    with path.open("rb") as src:
        reader = PdfFileReader(src, strict=True)
        signatures = reader.embedded_signatures
        if not signatures:
            return {"integrity": "unsigned"}
        if len(signatures) != 1 or len(reader.embedded_regular_signatures) != 1:
            return {"integrity": "unsupported"}
        signature = signatures[0]
        cert = signature.signer_cert
        # The embedded leaf is used ONLY for signature mechanics. Trust is
        # decided separately against the current supplier pin in assess().
        context = ValidationContext(trust_roots=[cert], allow_fetching=False)
        status = validate_pdf_signature(
            signature,
            signer_validation_context=context,
            ts_validation_context=context,
            key_usage_settings=KeyUsageConstraints(
                key_usage={"digital_signature", "non_repudiation"}, match_all_key_usages=False
            ),
        )
        intact = status.bottom_line and status.coverage == SignatureCoverageLevel.ENTIRE_FILE
        return {
            "integrity": "intact" if intact else "invalid",
            "fingerprint": hashlib.sha256(cert.dump()).hexdigest(),
            "subject": cert.subject.human_friendly[:500],
            "issuer": cert.issuer.human_friendly[:500],
            "starts": cert.not_valid_before.timestamp(),
            "expires": cert.not_valid_after.timestamp(),
        }


def inspect_file(path: Path, extension: str) -> dict[str, Any]:
    with path.open("rb") as src:
        if extension != ".pdf" and b"%PDF-" not in src.read(1024):
            return {"integrity": "unsigned"}
    try:
        result = subprocess.run(
            [sys.executable, "-m", __name__, str(path)], capture_output=True, timeout=20
        )
        if not result.returncode and len(result.stdout) < 16384:
            return dict(json.loads(result.stdout))
    except (ValueError, subprocess.SubprocessError, OSError):
        pass
    return {"integrity": "unreadable"}


def assess(db: sqlite3.Connection, partner: str, evidence: dict[str, Any]) -> dict[str, Any]:
    policy = current(db, partner)
    required = policy.get("require_signed", False)
    integrity = evidence["integrity"]
    if integrity == "intact":
        if not evidence["starts"] <= time.time() <= evidence["expires"]:
            state = "expired"
        elif policy.get("enabled") and policy["fingerprint"] == evidence["fingerprint"]:
            state = "verified"
        else:
            state = "untrusted"
    else:
        state = integrity
    message = {
        "expired": "The signer certificate is outside its validity period.",
        "untrusted": "The signer does not match an active certificate for this partner.",
        "verified": "The signature covers the entire PDF and matches the partner certificate.",
        "unsigned": "A signed PDF is required for this partner."
        if required
        else "No PDF signature. Issuer identity is unverified.",
        "unsupported": "Submit a PDF with one standard document signature.",
        "unreadable": "Could not verify PDF signature information. Request a readable PDF.",
        "invalid": "Signature validation failed or later changes are present.",
        "unchecked": "This older PDF must be checked before approval.",
    }[state]
    return {
        **evidence,
        "state": state,
        "required": required,
        "policy_version": policy.get("version", 0),
        "message": message,
        "blocked": state != "verified" and (state != "unsigned" or required),
    }


if __name__ == "__main__":
    import resource

    resource.setrlimit(resource.RLIMIT_AS, (512 * 1024**2,) * 2)
    resource.setrlimit(resource.RLIMIT_CPU, (12, 12))
    print(json.dumps(inspect_pdf(Path(sys.argv[1]))))
