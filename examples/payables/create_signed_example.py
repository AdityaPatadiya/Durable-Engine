"""Create a fictional signed PDF for a disposable workspace. The private key is discarded."""

import tempfile
from pathlib import Path

LINES = [
    {"sku": "A", "quantity": 4, "unit_price": "20.00"},
    {"sku": "B", "quantity": 1, "unit_price": "25.00"},
]


def signed_invoice():
    import io
    from datetime import UTC, datetime, timedelta

    from asn1crypto import keys
    from asn1crypto import x509 as asn
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives import serialization as ser
    from cryptography.hazmat.primitives.asymmetric import rsa
    from pyhanko.pdf_utils.incremental_writer import IncrementalPdfFileWriter
    from pyhanko.sign import signers
    from pyhanko_certvalidator.registry import SimpleCertificateStore

    from durable_engine.business.documents import sample_pdf

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "Acme signer")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .serial_number(1)
        .public_key(key.public_key())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=7))
        .add_extension(
            x509.KeyUsage(True, True, False, False, False, False, False, None, None), True
        )
        .sign(key, hashes.SHA256())
    )
    signer = signers.SimpleSigner(
        asn.Certificate.load(cert.public_bytes(ser.Encoding.DER)),
        keys.PrivateKeyInfo.load(
            key.private_bytes(ser.Encoding.DER, ser.PrivateFormat.PKCS8, ser.NoEncryption())
        ),
        SimpleCertificateStore(),
    )
    source = sample_pdf(
        {"id": "PO1", "partner_id": "acme", "currency": "INR", "items": LINES, "total": "105.00"},
        {"supplier_name": "Acme", "invoice_number": "AC-54"},
    )
    output = io.BytesIO()
    signers.sign_pdf(
        IncrementalPdfFileWriter(io.BytesIO(source)),
        signers.PdfSignatureMetadata(field_name="Signature1"),
        signer=signer,
        output=output,
    )
    return cert.public_bytes(ser.Encoding.PEM).decode(), output.getvalue()


if __name__ == "__main__":
    certificate, pdf = signed_invoice()
    folder = Path(tempfile.mkdtemp(prefix="durable-signed-"))
    (folder / "acme-public.pem").write_text(certificate, encoding="ascii")
    (folder / "acme-signed.pdf").write_bytes(pdf)
    (folder / "acme-changed.pdf").write_bytes(pdf.replace(b"AC-54", b"AC-55"))
    print(folder)
