"""Stands in for Microsoft Entra ID and the subscription list, which `az login` needs. It has no Service Bus routes.

Usage: sign_in.py HOST DIRECTORY. Writes its certificate to DIRECTORY/sign-in.pem, then listens on port 443.
"""
import datetime
import json
import os
import ssl
import sys
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

# Made-up ids. commands.sh has the same.
TENANT = "11111111-1111-1111-1111-111111111111"
SUBSCRIPTION = "22222222-2222-2222-2222-222222222222"

host, directory = sys.argv[1:]


def create_certificate():
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, host)])
    now = datetime.datetime.now(datetime.timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(host)]), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .sign(key, hashes.SHA256())
    )
    private = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    return certificate.public_bytes(serialization.Encoding.PEM), private


class Handler(BaseHTTPRequestHandler):
    def answer(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        path = urlsplit(self.path).path
        authority = f"https://{host}/{TENANT}"
        answers = {
            ("GET", f"/{TENANT}/v2.0/.well-known/openid-configuration"): {
                "issuer": f"{authority}/v2.0",
                "authorization_endpoint": f"{authority}/oauth2/v2.0/authorize",
                "token_endpoint": f"{authority}/oauth2/v2.0/token",
            },
            ("POST", f"/{TENANT}/oauth2/v2.0/token"): {
                "token_type": "Bearer", "expires_in": 86400, "access_token": "made-up-token"},
            ("GET", "/subscriptions"): {
                "value": [{
                    "id": f"/subscriptions/{SUBSCRIPTION}", "subscriptionId": SUBSCRIPTION, "tenantId": TENANT,
                    "displayName": "made-up", "state": "Enabled"}]},
        }
        body = answers.get((self.command, path))
        content = json.dumps(body or {"error": {"code": "NotFound", "message": path}}).encode()
        self.send_response(200 if body else 404)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    do_GET = do_POST = answer


certificate, private_key = create_certificate()
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
with tempfile.NamedTemporaryFile() as file:
    file.write(private_key + certificate)
    file.flush()
    context.load_cert_chain(file.name)
server = ThreadingHTTPServer(("", 443), Handler)
server.socket = context.wrap_socket(server.socket, server_side=True)
# The port is open before the file appears, so a client that has the certificate can connect.
temporary = os.path.join(directory, ".sign-in.pem")
with open(temporary, "wb") as file:
    file.write(certificate)
os.rename(temporary, os.path.join(directory, "sign-in.pem"))
server.serve_forever()
