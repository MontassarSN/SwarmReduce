import _path  
import datetime
import ipaddress
import os
import shutil
import subprocess

from common import config


def with_openssl(crt: str, key: str) -> bool:
    if not shutil.which("openssl"):
        return False
    cmd = ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", crt,
           "-days", "365", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"]
    return subprocess.run(cmd, capture_output=True).returncode == 0


def with_cryptography(crt: str, key: str) -> None:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(private.public_key())
            .serial_number(x509.random_serial_number()).not_valid_before(now)
            .not_valid_after(now + datetime.timedelta(days=365))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost"),
                           x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), critical=False)
            .sign(private, hashes.SHA256()))
    with open(key, "wb") as f:
        f.write(private.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL,
                                      serialization.NoEncryption()))
    with open(crt, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))


if __name__ == "__main__":
    os.makedirs(config.CERT_DIR, exist_ok=True)
    crt, key = os.path.join(config.CERT_DIR, "server.crt"), os.path.join(config.CERT_DIR, "server.key")
    if not with_openssl(crt, key):
        try:
            with_cryptography(crt, key)
        except ImportError:
            raise SystemExit("need either the `openssl` command or: pip install cryptography")
    print(f"certificate written: {crt}\nprivate key written: {key}  (keep it secret, never commit it)")
